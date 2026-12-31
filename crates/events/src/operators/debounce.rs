//! Quiet-period debouncing.

use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_core::Stream;
use futures_core::stream::FusedStream;
use tokio::time::{Instant, Sleep, sleep_until};

use super::POLL_BUDGET;

/// Roughly thirty years: the deadline used when `now + quiet` would overflow.
const FAR_FUTURE: Duration = Duration::from_secs(60 * 60 * 24 * 365 * 30);

/// The instant `after` past `from`; about thirty years ahead when that overflows, and `from`
/// itself if even that overflows. Never panics.
pub(super) fn deadline_after(from: Instant, after: Duration) -> Instant {
    from.checked_add(after)
        .or_else(|| from.checked_add(FAR_FUTURE))
        .unwrap_or(from)
}

/// A stream that emits the latest item after the source has been quiet, created by
/// [`debounce`](crate::EventStreamExt::debounce).
///
/// Each source item replaces the pending one and restarts the quiet period. When the source
/// ends, a pending item is emitted at once and the stream then ends. There is no maximum wait:
/// a source that keeps producing items more often than `quiet` never lets the period elapse,
/// so nothing is emitted until it pauses or ends. Use
/// [`throttle`](crate::EventStreamExt::throttle) when a steady stream must still yield. Dropping the stream drops
/// its timer.
///
/// It is a [`Stream`] when the source and its items are [`Unpin`]; pin other sources with
/// `Box::pin` first.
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
/// let mut debounced = bus.stream().debounce(Duration::from_millis(50));
///
/// bus.publish(1);
/// bus.publish(2);
/// assert_eq!(debounced.next().await, Some(2));
///
/// bus.publish(3);
/// bus.close().unwrap();
/// assert_eq!(debounced.next().await, Some(3)); // the pending 3 is flushed when the bus closes
/// assert_eq!(debounced.next().await, None);
/// # }
/// ```
#[must_use = "streams do nothing unless polled"]
pub struct Debounce<S: Stream> {
    source: S,
    quiet: Duration,
    pending: Option<S::Item>,
    timer: Option<Pin<Box<Sleep>>>,
    done: bool,
    /// How often the timer was (re)started; lets the tests check one reset per poll.
    #[cfg(test)]
    timer_resets: usize,
}

impl<S: Stream> Debounce<S> {
    pub(crate) fn new(source: S, quiet: Duration) -> Self {
        Self {
            source,
            quiet,
            pending: None,
            timer: None,
            done: false,
            #[cfg(test)]
            timer_resets: 0,
        }
    }

    /// Whether an item is waiting for the quiet period to elapse.
    #[must_use]
    pub fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    /// Restarts the quiet period from now.
    fn restart_timer(&mut self) {
        #[cfg(test)]
        {
            self.timer_resets += 1;
        }
        let deadline = deadline_after(Instant::now(), self.quiet);
        match &mut self.timer {
            Some(timer) => timer.as_mut().reset(deadline),
            None => self.timer = Some(Box::pin(sleep_until(deadline))),
        }
    }
}

impl<S> Stream for Debounce<S>
where
    S: Stream + Unpin,
    S::Item: Unpin,
{
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<S::Item>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }

        let mut exhausted = true;
        // The timer is restarted once per poll, after the burst read here: only the last item
        // of the burst decides the deadline.
        let mut received = false;
        for _ in 0..POLL_BUDGET {
            match Pin::new(&mut this.source).poll_next(cx) {
                Poll::Ready(Some(item)) => {
                    if this.quiet.is_zero() {
                        return Poll::Ready(Some(item));
                    }
                    this.pending = Some(item);
                    received = true;
                }
                Poll::Ready(None) => {
                    // The source ended: emit the pending item now, then end on the next poll.
                    this.done = true;
                    this.timer = None;
                    return Poll::Ready(this.pending.take());
                }
                Poll::Pending => {
                    exhausted = false;
                    break;
                }
            }
        }
        if received {
            this.restart_timer();
        }

        if this.pending.is_some()
            && let Some(timer) = &mut this.timer
            && timer.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(this.pending.take());
        }
        if exhausted {
            // The source still has items ready: let other tasks run, then continue. Only when
            // returning `Pending`: a returned item makes the consumer poll again anyway.
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }
}

impl<S> FusedStream for Debounce<S>
where
    S: Stream + Unpin,
    S::Item: Unpin,
{
    fn is_terminated(&self) -> bool {
        self.done
    }
}

impl<S: Stream> fmt::Debug for Debounce<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Debounce")
            .field("quiet", &self.quiet)
            .field("pending", &self.pending.is_some())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EventStreamExt;
    use crate::operators::testing::{Feed, feed};
    use futures_util::{FutureExt, StreamExt, stream};
    use tokio::sync::mpsc;
    use tokio::time::advance;

    const QUIET: Duration = Duration::from_millis(100);

    fn source() -> (mpsc::UnboundedSender<u32>, Debounce<Feed<u32>>) {
        let (tx, rx) = feed();
        (tx, rx.debounce(QUIET))
    }

    #[tokio::test(start_paused = true)]
    async fn a_burst_collapses_to_its_last_item() {
        let (tx, mut debounced) = source();
        for n in 1..=3 {
            tx.send(n).unwrap();
        }
        assert_eq!(debounced.next().await, Some(3));
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_is_emitted_before_the_quiet_period() {
        let (tx, mut debounced) = source();
        tx.send(1).unwrap();
        assert!(debounced.next().now_or_never().is_none());
        assert!(debounced.has_pending());
        advance(QUIET - Duration::from_millis(10)).await;
        assert!(debounced.next().now_or_never().is_none());
        advance(Duration::from_millis(10)).await;
        assert_eq!(debounced.next().now_or_never(), Some(Some(1)));
        assert!(!debounced.has_pending());
    }

    #[tokio::test(start_paused = true)]
    async fn each_item_restarts_the_quiet_period() {
        let (tx, mut debounced) = source();
        tx.send(1).unwrap();
        assert!(debounced.next().now_or_never().is_none());
        advance(Duration::from_millis(60)).await;
        tx.send(2).unwrap();
        assert!(debounced.next().now_or_never().is_none());
        advance(Duration::from_millis(60)).await;
        // 120 ms after the first item but only 60 ms after the second.
        assert!(debounced.next().now_or_never().is_none());
        advance(Duration::from_millis(50)).await;
        assert_eq!(debounced.next().now_or_never(), Some(Some(2)));
    }

    #[tokio::test(start_paused = true)]
    async fn separate_bursts_emit_separately() {
        let (tx, mut debounced) = source();
        tx.send(1).unwrap();
        assert_eq!(debounced.next().await, Some(1));
        tx.send(2).unwrap();
        tx.send(3).unwrap();
        assert_eq!(debounced.next().await, Some(3));
    }

    #[tokio::test(start_paused = true)]
    async fn a_pending_item_is_emitted_when_the_source_ends() {
        let (tx, mut debounced) = source();
        tx.send(1).unwrap();
        assert!(debounced.next().now_or_never().is_none());
        drop(tx);
        assert_eq!(debounced.next().await, Some(1));
        assert_eq!(debounced.next().await, None);
        assert!(debounced.is_terminated());
        assert!(!debounced.has_pending());
        assert_eq!(debounced.next().await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_source_end_ends_the_stream() {
        let (tx, mut debounced) = source();
        drop(tx);
        assert_eq!(debounced.next().await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_zero_quiet_period_passes_items_through() {
        let (tx, rx) = feed();
        let mut debounced = rx.debounce(Duration::ZERO);
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        assert_eq!(debounced.next().now_or_never(), Some(Some(1)));
        assert_eq!(debounced.next().now_or_never(), Some(Some(2)));
    }

    #[tokio::test(start_paused = true)]
    async fn the_timer_wakes_a_pending_consumer() {
        let (tx, mut debounced) = source();
        let consumer = tokio::spawn(async move { debounced.next().await });
        tokio::task::yield_now().await;
        tx.send(7).unwrap();
        assert_eq!(consumer.await.unwrap(), Some(7));
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_item_wakes_the_consumer_while_nothing_is_pending() {
        let (tx, mut debounced) = source();
        let consumer = tokio::spawn(async move { debounced.next().await });
        tokio::task::yield_now().await;
        advance(Duration::from_secs(10)).await;
        tx.send(1).unwrap();
        assert_eq!(consumer.await.unwrap(), Some(1));
    }

    #[tokio::test(start_paused = true)]
    async fn composes_with_a_finite_stream() {
        let mut debounced = stream::iter([1, 2, 3]).debounce(QUIET);
        // The source ends in the same poll that read the items: the latest one is flushed.
        assert_eq!(debounced.next().await, Some(3));
        assert_eq!(debounced.next().await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_ready_burst_resets_the_timer_once_and_emits_its_last_item_after_quiet() {
        let (tx, mut debounced) = source();
        for n in 1..=100 {
            tx.send(n).unwrap();
        }
        assert!(debounced.next().now_or_never().is_none());
        assert_eq!(debounced.timer_resets, 1);
        advance(QUIET - Duration::from_millis(1)).await;
        assert!(debounced.next().now_or_never().is_none());
        assert_eq!(debounced.timer_resets, 1);
        advance(Duration::from_millis(1)).await;
        assert_eq!(debounced.next().now_or_never(), Some(Some(100)));
        assert!(debounced.next().now_or_never().is_none());
        assert_eq!(debounced.timer_resets, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_burst_over_the_poll_budget_resets_once_per_poll() {
        // A plain iterator (tokio's channel has a cooperative budget of its own), kept open.
        let burst = u32::try_from(POLL_BUDGET * 2 + 10).unwrap();
        let mut debounced = stream::iter(1..=burst)
            .chain(stream::pending())
            .debounce(QUIET);
        // Three polls read the burst (two full budgets and the rest), one reset each.
        for resets in 1..=3 {
            assert!(debounced.next().now_or_never().is_none());
            assert_eq!(debounced.timer_resets, resets);
        }
        advance(QUIET).await;
        assert_eq!(debounced.next().now_or_never(), Some(Some(burst)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_poll_without_new_items_does_not_reset_the_timer() {
        let (tx, mut debounced) = source();
        tx.send(1).unwrap();
        assert!(debounced.next().now_or_never().is_none());
        advance(Duration::from_millis(50)).await;
        assert!(debounced.next().now_or_never().is_none());
        assert_eq!(debounced.timer_resets, 1);
        advance(Duration::from_millis(50)).await;
        assert_eq!(debounced.next().now_or_never(), Some(Some(1)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_burst_is_flushed_when_the_source_ends() {
        let (tx, mut debounced) = source();
        for n in 1..=100 {
            tx.send(n).unwrap();
        }
        drop(tx);
        // The burst and the end arrive in one poll: no timer is started at all.
        assert_eq!(debounced.next().await, Some(100));
        assert_eq!(debounced.next().await, None);
        assert_eq!(debounced.timer_resets, 0);
    }

    #[test]
    fn deadline_saturates_instead_of_overflowing() {
        let now = Instant::now();
        assert!(deadline_after(now, Duration::MAX) > now);
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_consumer_gets_the_latest_item_of_the_backlog() {
        let (tx, mut debounced) = source();
        tx.send(1).unwrap();
        assert_eq!(debounced.next().await, Some(1));
        for n in 2..=4 {
            tx.send(n).unwrap();
            advance(Duration::from_millis(30)).await;
        }
        advance(QUIET * 5).await;
        assert_eq!(debounced.next().await, Some(4));
    }

    #[test]
    fn debug_reports_the_pending_state() {
        let (_tx, debounced) = source();
        assert!(format!("{debounced:?}").contains("pending"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_poll_stops_after_the_budget_and_wakes_itself_once() {
        let (counter, waker) = crate::operators::wake_counter::counting_waker();
        let mut cx = Context::from_waker(&waker);
        let mut debounced = stream::iter(0..200_u32).debounce(QUIET);

        assert!(Pin::new(&mut debounced).poll_next(&mut cx).is_pending());
        assert_eq!(counter.wakes(), 1);
        // Exactly one budget was read: the last item read is pending, 72 are left.
        assert_eq!(debounced.pending, Some(127));
        assert_eq!(debounced.timer_resets, 1);
        let rest: Vec<u32> = (&mut debounced.source).collect().now_or_never().unwrap();
        assert_eq!(rest, (128..200).collect::<Vec<_>>());
    }
}
