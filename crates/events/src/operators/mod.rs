//! Stream operators for event streams.
//!
//! [`EventStreamExt`] is implemented for every [`Stream`], so the operators work on
//! [`EventStream`](crate::EventStream), the items of a
//! [`StrictEventStream`](crate::StrictEventStream) and any other stream.
//!
//! Only operators that `futures_util::StreamExt` lacks live here. For the rest use the standard
//! adapters: `map`, `filter` and `then` transform a stream, `chunks` batches it into fixed-size
//! `Vec`s (the last batch may be smaller and is never empty), and `ready_chunks` batches
//! whatever is already available.

mod group;

#[cfg(feature = "time")]
mod debounce;
#[cfg(feature = "time")]
mod throttle;

use std::hash::Hash;
use std::num::NonZeroUsize;

use futures_core::Stream;

pub use group::GroupByKey;

#[cfg(feature = "time")]
pub use debounce::Debounce;
#[cfg(feature = "time")]
pub use throttle::Throttle;

/// A hand-fed source for the timing tests.
#[cfg(all(test, feature = "time"))]
pub(crate) mod testing {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use futures_core::Stream;
    use tokio::sync::mpsc;

    /// A stream of whatever its sender sends; it ends when the sender is dropped.
    pub(crate) struct Feed<T>(mpsc::UnboundedReceiver<T>);

    impl<T> Stream for Feed<T> {
        type Item = T;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
            self.0.poll_recv(cx)
        }
    }

    pub(crate) fn feed<T>() -> (mpsc::UnboundedSender<T>, Feed<T>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (tx, Feed(rx))
    }
}

/// How many source items an adapter consumes in one poll before it yields to the executor.
const POLL_BUDGET: usize = 128;

/// The budget of `throttle`, which reads everything ready before it emits. It is above the
/// default stream capacity, so the whole backlog of a default stream is read in one poll.
#[cfg(feature = "time")]
const DRAIN_BUDGET: usize = 1024;

/// Operators for event streams, implemented for every [`Stream`].
///
/// The adapters poll the source through `Pin<&mut Self>` without `unsafe`, so they implement
/// [`Stream`] when the source is [`Unpin`] (all streams of this crate are). Pin other sources
/// with `Box::pin` first.
pub trait EventStreamExt: Stream {
    /// Emits the most recent item once the source has been quiet for `quiet`.
    ///
    /// Every new item replaces the pending one and restarts the wait. When the source ends, a
    /// pending item is emitted at once and the stream then ends, so the last event is never
    /// lost. With a zero `quiet` items pass through immediately.
    ///
    /// Requires the `time` feature and a tokio runtime with the time driver enabled.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use pawells_events::{EventBus, EventStreamExt};
    /// use futures_util::StreamExt;
    ///
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() {
    /// let bus = EventBus::new();
    /// let mut settled = bus.stream().debounce(Duration::from_millis(100));
    ///
    /// bus.publish("a");
    /// bus.publish("ab");
    /// bus.publish("abc");
    ///
    /// assert_eq!(settled.next().await, Some("abc"));
    /// # }
    /// ```
    #[cfg(feature = "time")]
    fn debounce(self, quiet: std::time::Duration) -> Debounce<Self>
    where
        Self: Sized,
    {
        Debounce::new(self, quiet)
    }

    /// Emits at most one item per `interval`.
    ///
    /// The first item after an idle period is emitted immediately. Items that arrive while the
    /// interval is running collapse into one trailing emission of the most recent item when
    /// the interval ends, which starts the next interval. When the source ends, a pending
    /// trailing item is emitted at once and the stream then ends. With a zero `interval`
    /// items pass through immediately.
    ///
    /// After the first item, everything the source has ready is read before one is emitted,
    /// so a slow consumer gets the latest item and skips older ones.
    ///
    /// Requires the `time` feature and a tokio runtime with the time driver enabled.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use pawells_events::{EventBus, EventStreamExt};
    /// use futures_util::StreamExt;
    ///
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() {
    /// let bus = EventBus::new();
    /// let mut smoothed = bus.stream().throttle(Duration::from_millis(100));
    ///
    /// bus.publish(1);
    /// assert_eq!(smoothed.next().await, Some(1)); // leading edge, immediately
    ///
    /// bus.publish(2);
    /// bus.publish(3);
    /// assert_eq!(smoothed.next().await, Some(3)); // trailing edge, after the interval
    /// # }
    /// ```
    #[cfg(feature = "time")]
    fn throttle(self, interval: std::time::Duration) -> Throttle<Self>
    where
        Self: Sized,
    {
        Throttle::new(self, interval)
    }

    /// Batches items per key.
    ///
    /// `key_fn` assigns every item a key. Each key accumulates its own group; a group is
    /// yielded as `(key, items)` the moment it holds `flush_size` items, and the next item with
    /// that key starts a new group. When the source ends, every non-empty group is yielded in
    /// the order its first item arrived, then the stream ends. Items keep their arrival order
    /// within a group.
    ///
    /// At most [`GroupByKey::DEFAULT_MAX_GROUPS`] groups accumulate at once (change it with
    /// [`GroupByKey::max_groups`]); a new key beyond that evicts the oldest pending group as an
    /// early partial batch, so distinct keys cannot grow memory without limit. Finding the
    /// oldest group is O(1) amortized: an arrival index holds a clone of each group's key,
    /// which is why `K` is [`Clone`].
    ///
    /// # Examples
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use pawells_events::EventStreamExt;
    /// use futures_util::{stream, StreamExt};
    ///
    /// # futures_util::FutureExt::now_or_never(async {
    /// let flush = NonZeroUsize::new(2).unwrap();
    /// let batches: Vec<_> = stream::iter(["a1", "b1", "a2", "c1", "b2", "a3"])
    ///     .group_by_key(|item| item.chars().next(), flush)
    ///     .collect()
    ///     .await;
    ///
    /// assert_eq!(
    ///     batches,
    ///     [
    ///         (Some('a'), vec!["a1", "a2"]),
    ///         (Some('b'), vec!["b1", "b2"]),
    ///         (Some('c'), vec!["c1"]), // end of stream: remaining groups, first-seen order
    ///         (Some('a'), vec!["a3"]),
    ///     ]
    /// );
    /// # });
    /// ```
    fn group_by_key<K, F>(self, key_fn: F, flush_size: NonZeroUsize) -> GroupByKey<Self, K, F>
    where
        Self: Sized,
        F: FnMut(&Self::Item) -> K,
        K: Hash + Eq + Clone,
    {
        GroupByKey::new(self, key_fn, flush_size)
    }
}

impl<S: Stream + ?Sized> EventStreamExt for S {}

/// A waker that counts its wakes, for the poll-budget tests.
#[cfg(test)]
pub(crate) mod wake_counter {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Wake, Waker};

    /// Counts how often a waker built from it is woken.
    pub(crate) struct WakeCounter(AtomicUsize);

    impl WakeCounter {
        /// How often the waker was woken so far.
        pub(crate) fn wakes(&self) -> usize {
            self.0.load(Ordering::SeqCst)
        }
    }

    impl Wake for WakeCounter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A fresh counter and a waker that bumps it.
    pub(crate) fn counting_waker() -> (Arc<WakeCounter>, Waker) {
        let counter = Arc::new(WakeCounter(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&counter));
        (counter, waker)
    }
}
