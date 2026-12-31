//! Splitting the events of a bus into two streams with one subscription.

use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::bus::{EventBus, discard_payload};
use crate::channel::Channel;
use crate::error::HandlerError;
use crate::locks::lock;
use crate::stream::{DropPolicy, EventStream};
use crate::subscription::Subscription;

/// The capacity of each side of [`EventBus::partition`] (the bus-wide default capacity).
const DEFAULT_CAPACITY: usize = crate::bus::DEFAULT_CAPACITY;

/// What the two streams of a partition share: the single bus subscription. It is released when
/// the last stream lets go of its `Arc`.
pub(crate) struct Shared {
    subscription: Mutex<Option<Subscription>>,
    /// The predicate panicked: no further events are routed.
    poisoned: AtomicBool,
}

impl Shared {
    fn new() -> Self {
        Self {
            subscription: Mutex::new(None),
            poisoned: AtomicBool::new(false),
        }
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    /// Stops routing and unsubscribes from the bus now.
    fn poison(&self) {
        self.poisoned.store(true, Ordering::Release);
        let subscription = lock(&self.subscription).take();
        // Dropped outside the lock: unsubscribing touches the bus registry.
        drop(subscription);
    }
}

/// Seals both channels when the bus drops the handler (bus closed or dropped, or the
/// subscription released), so the consumers observe the end.
struct SealOnDrop<E> {
    matching: Arc<Channel<E>>,
    rest: Arc<Channel<E>>,
}

impl<E> Drop for SealOnDrop<E> {
    fn drop(&mut self) {
        self.matching.seal();
        self.rest.seal();
    }
}

impl<E: Clone + Send + Sync + 'static> EventBus<E> {
    /// Splits the bus into two streams with one subscription: the first receives the events
    /// `predicate` accepts, the second receives the rest. Every event goes to exactly one side.
    ///
    /// Each side holds at most 1000 events and discards the oldest when full, so a side that
    /// is never read cannot grow without bound; use [`partition_with`](Self::partition_with)
    /// to choose the capacity and policy. [`EventStream::dropped`] counts the discards.
    ///
    /// Reading only one side is fine. The subscription is released when **both** streams
    /// have been dropped or closed; until then the unread side keeps receiving (and
    /// discarding), so drop or [`close`](EventStream::close) a side you will not read.
    ///
    /// The predicate runs inline on the publisher's thread. If it panics, the panic is
    /// contained, the event is routed to neither side, and both streams end at once
    /// (queued events are discarded) and the subscription is released;
    /// [`EventStream::predicate_panicked`] then reports `true` on both sides, which tells this
    /// end apart from a closed bus. Closing the bus ends both streams after the events already
    /// queued.
    ///
    /// # Examples
    ///
    /// ```
    /// use pawells_events::EventBus;
    /// use futures_util::{FutureExt, StreamExt};
    ///
    /// let bus = EventBus::new();
    /// let (mut even, mut odd) = bus.partition(|n: &u32| n.is_multiple_of(2));
    ///
    /// for n in 1..=4 {
    ///     bus.publish(n);
    /// }
    ///
    /// assert_eq!(even.next().now_or_never(), Some(Some(2)));
    /// assert_eq!(even.next().now_or_never(), Some(Some(4)));
    /// assert_eq!(odd.next().now_or_never(), Some(Some(1)));
    /// assert_eq!(bus.subscription_count(), 1); // one subscription for both sides
    ///
    /// drop(even);
    /// drop(odd);
    /// assert_eq!(bus.subscription_count(), 0);
    /// ```
    pub fn partition<P>(&self, predicate: P) -> (EventStream<E>, EventStream<E>)
    where
        P: Fn(&E) -> bool + Send + Sync + 'static,
    {
        self.partition_channels(predicate, DEFAULT_CAPACITY, DropPolicy::DropOldest)
    }

    /// Like [`partition`](Self::partition), with the capacity of each side and the
    /// [`DropPolicy`] applied when a side is full.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use pawells_events::{DropPolicy, EventBus};
    /// use futures_util::{FutureExt, StreamExt};
    ///
    /// let bus = EventBus::new();
    /// let capacity = NonZeroUsize::new(1).unwrap();
    /// let (mut small, rest) = bus.partition_with(|n: &u32| *n < 10, capacity, DropPolicy::DropNewest);
    ///
    /// bus.publish(1);
    /// bus.publish(2);
    /// bus.publish(30);
    ///
    /// assert_eq!(small.dropped(), 1);
    /// assert_eq!(small.next().now_or_never(), Some(Some(1)));
    /// assert_eq!(rest.len(), 1);
    /// ```
    pub fn partition_with<P>(
        &self,
        predicate: P,
        capacity: NonZeroUsize,
        policy: DropPolicy,
    ) -> (EventStream<E>, EventStream<E>)
    where
        P: Fn(&E) -> bool + Send + Sync + 'static,
    {
        self.partition_channels(predicate, capacity.get(), policy)
    }

    fn partition_channels<P>(
        &self,
        predicate: P,
        capacity: usize,
        policy: DropPolicy,
    ) -> (EventStream<E>, EventStream<E>)
    where
        P: Fn(&E) -> bool + Send + Sync + 'static,
    {
        let matching = Arc::new(Channel::new(Some(capacity), policy.overflow()));
        let rest = Arc::new(Channel::new(Some(capacity), policy.overflow()));
        let shared = Arc::new(Shared::new());

        let guard = SealOnDrop {
            matching: Arc::clone(&matching),
            rest: Arc::clone(&rest),
        };
        let link: Weak<Shared> = Arc::downgrade(&shared);
        let handler = move |event: &E| -> Result<(), HandlerError> {
            // Once both streams are gone the entry is about to be removed.
            let Some(shared) = link.upgrade() else {
                return Ok(());
            };
            if shared.is_poisoned() {
                return Ok(());
            }
            match catch_unwind(AssertUnwindSafe(|| predicate(event))) {
                Ok(accepted) => {
                    let side = if accepted {
                        &guard.matching
                    } else {
                        &guard.rest
                    };
                    // A side that was closed (or dropped) refuses the event: skip the clone.
                    if !side.is_sealed() {
                        side.push(event.clone());
                    }
                }
                Err(payload) => {
                    discard_payload(payload);
                    shared.poison();
                    guard.matching.close();
                    guard.rest.close();
                }
            }
            Ok(())
        };

        // On a closed bus the handler is dropped here, which seals both channels.
        let subscription = self.add_callback(handler, None, None);
        *lock(&shared.subscription) = Some(subscription);
        if shared.is_poisoned() {
            shared.poison();
        }

        (
            EventStream::with_shared(matching, Arc::clone(&shared)),
            EventStream::with_shared(rest, shared),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    fn cap(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    #[test]
    fn each_event_goes_to_exactly_one_side() {
        let bus = EventBus::new();
        let (mut even, mut odd) = bus.partition(|n: &u32| n.is_multiple_of(2));
        for n in 1..=6 {
            bus.publish(n);
        }
        let evens: Vec<_> = std::iter::from_fn(|| even.next().now_or_never().flatten()).collect();
        let odds: Vec<_> = std::iter::from_fn(|| odd.next().now_or_never().flatten()).collect();
        assert_eq!(evens, [2, 4, 6]);
        assert_eq!(odds, [1, 3, 5]);
    }

    #[test]
    fn uses_one_subscription_released_when_both_sides_are_gone() {
        let bus = EventBus::<u32>::new();
        let (a, b) = bus.partition(|_| true);
        assert_eq!(bus.subscription_count(), 1);
        drop(a);
        assert_eq!(bus.subscription_count(), 1);
        drop(b);
        assert_eq!(bus.subscription_count(), 0);
    }

    #[test]
    fn closing_both_sides_releases_the_subscription() {
        let bus = EventBus::<u32>::new();
        let (mut a, mut b) = bus.partition(|_| true);
        a.close();
        assert_eq!(bus.subscription_count(), 1);
        b.close();
        assert_eq!(bus.subscription_count(), 0);
    }

    #[test]
    fn the_unread_side_is_bounded_by_default() {
        let bus = EventBus::new();
        let (mut read, unread) = bus.partition(|n: &u32| n.is_multiple_of(2));
        for n in 0..4_000 {
            bus.publish(n);
            read.next().now_or_never();
        }
        assert_eq!(unread.len(), DEFAULT_CAPACITY);
        assert_eq!(unread.dropped(), 1_000);
    }

    #[test]
    fn closing_the_bus_ends_both_after_the_queued_events() {
        let bus = EventBus::new();
        let (mut yes, mut no) = bus.partition(|n: &u32| *n > 1);
        bus.publish(1);
        bus.publish(2);
        bus.close().unwrap();
        assert_eq!(yes.next().now_or_never(), Some(Some(2)));
        assert_eq!(yes.next().now_or_never(), Some(None));
        assert_eq!(no.next().now_or_never(), Some(Some(1)));
        assert_eq!(no.next().now_or_never(), Some(None));
    }

    #[test]
    fn a_closed_bus_yields_ended_streams() {
        let bus = EventBus::<u32>::new();
        bus.close().unwrap();
        let (mut a, mut b) = bus.partition(|_| true);
        assert_eq!(a.next().now_or_never(), Some(None));
        assert_eq!(b.next().now_or_never(), Some(None));
    }

    #[test]
    fn dropping_the_last_bus_handle_ends_both_sides() {
        let bus = EventBus::<u32>::new();
        let (mut a, mut b) = bus.partition(|_| true);
        drop(bus);
        assert_eq!(a.next().now_or_never(), Some(None));
        assert_eq!(b.next().now_or_never(), Some(None));
    }

    #[test]
    fn a_panicking_predicate_closes_the_pair_and_releases_the_subscription() {
        let bus = EventBus::new();
        let (mut a, mut b) = bus.partition(|n: &u32| {
            assert!(*n != 2, "boom");
            *n == 1
        });
        bus.publish(1);
        bus.publish(2);
        assert_eq!(bus.subscription_count(), 0);
        assert_eq!(a.next().now_or_never(), Some(None));
        assert_eq!(b.next().now_or_never(), Some(None));
        bus.publish(3);
        assert_eq!(a.next().now_or_never(), Some(None));
    }

    #[test]
    fn predicate_panicked_reports_the_panic_on_both_sides_only() {
        let bus = EventBus::new();
        let (a, b) = bus.partition(|n: &u32| {
            assert!(*n != 2, "boom");
            true
        });
        let (healthy, _rest) = bus.partition(|_: &u32| true);
        let plain = bus.stream();
        bus.publish(1);
        assert!(!a.predicate_panicked() && !b.predicate_panicked());
        bus.publish(2);
        assert!(a.predicate_panicked() && b.predicate_panicked());
        assert!(!healthy.predicate_panicked() && !plain.predicate_panicked());

        // A bus close is not a predicate panic.
        let (mut c, d) = bus.partition(|_: &u32| true);
        bus.close().unwrap();
        assert!(!d.predicate_panicked());
        c.close();
        assert!(!c.predicate_panicked());
    }

    #[test]
    fn a_predicate_panic_racing_with_partition_releases_every_poisoned_pair() {
        use std::sync::atomic::AtomicBool;

        let bus = EventBus::<u32>::new();
        let done = Arc::new(AtomicBool::new(false));
        let pairs = std::thread::scope(|scope| {
            let publisher = {
                let (bus, done) = (bus.clone(), Arc::clone(&done));
                scope.spawn(move || {
                    let mut n = 0_u32;
                    while !done.load(Ordering::Acquire) {
                        bus.publish(n);
                        n = n.wrapping_add(1);
                    }
                })
            };
            let partitioner = {
                let (bus, done) = (bus.clone(), Arc::clone(&done));
                scope.spawn(move || {
                    let pairs: Vec<_> = (0..200)
                        .map(|_| bus.partition(|_: &u32| -> bool { panic!("always") }))
                        .collect();
                    done.store(true, Ordering::Release);
                    pairs
                })
            };
            let pairs = partitioner.join().unwrap();
            publisher.join().unwrap();
            pairs
        });
        // Every pair whose predicate panicked released its subscription, including those that
        // panicked before the subscription was stored in `Shared`.
        let live = pairs
            .iter()
            .filter(|(a, b)| {
                assert_eq!(a.predicate_panicked(), b.predicate_panicked());
                !a.predicate_panicked()
            })
            .count();
        assert_eq!(bus.subscription_count(), live);
        bus.publish(0);
        assert_eq!(bus.subscription_count(), 0);
        drop(pairs);
        assert_eq!(bus.subscription_count(), 0);
    }

    #[test]
    fn capacity_and_policy_apply_to_both_sides() {
        let bus = EventBus::new();
        let (mut low, mut high) =
            bus.partition_with(|n: &u32| *n < 10, cap(2), DropPolicy::DropOldest);
        for n in [1, 2, 3, 20, 21, 22] {
            bus.publish(n);
        }
        assert_eq!((low.dropped(), high.dropped()), (1, 1));
        assert_eq!(low.next().now_or_never(), Some(Some(2)));
        assert_eq!(high.next().now_or_never(), Some(Some(21)));
    }

    /// Counts its clones.
    struct Counted(Arc<std::sync::atomic::AtomicUsize>);

    impl Clone for Counted {
        fn clone(&self) -> Self {
            self.0.fetch_add(1, Ordering::Relaxed);
            Self(Arc::clone(&self.0))
        }
    }

    #[test]
    fn each_routed_event_is_cloned_once() {
        let clones = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let bus = EventBus::new();
        let (left, right) = bus.partition(|_: &Counted| true);
        for _ in 0..10 {
            bus.publish(Counted(Arc::clone(&clones)));
        }
        assert_eq!(clones.load(Ordering::Relaxed), 10);
        assert_eq!((left.len(), right.len()), (10, 0));
    }

    #[test]
    fn a_closed_or_dropped_side_costs_no_clone() {
        let clones = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let bus = EventBus::new();
        let (mut accepted, rejected) = bus.partition(|_: &Counted| true);
        accepted.close();
        bus.publish(Counted(Arc::clone(&clones)));
        assert_eq!(clones.load(Ordering::Relaxed), 0);
        assert_eq!(rejected.len(), 0);
        assert_eq!(bus.subscription_count(), 1);

        // Dropping a side closes it as well: its queue is freed and it is skipped.
        let (keep, gone) = bus.partition(|_: &Counted| true);
        bus.publish(Counted(Arc::clone(&clones)));
        assert_eq!(clones.load(Ordering::Relaxed), 1);
        drop(keep);
        bus.publish(Counted(Arc::clone(&clones)));
        assert_eq!(clones.load(Ordering::Relaxed), 1);
        assert!(gone.is_empty());
        assert!(!gone.is_ended());
        drop(gone);
        drop(rejected);
        assert_eq!(bus.subscription_count(), 0);
    }
}
