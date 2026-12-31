//! Rate limiting.

use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_core::Stream;
use futures_core::stream::FusedStream;
use tokio::time::{Instant, Sleep, sleep_until};

use super::DRAIN_BUDGET;
use super::debounce::deadline_after;

/// A stream that emits at most one item per interval, created by
/// [`throttle`](crate::EventStreamExt::throttle).
///
/// The first item after an idle period is emitted at once and opens an interval. Items that
/// arrive during the interval replace one another; the latest is emitted when the interval
/// ends, and that emission opens the next interval. When the source ends, a pending trailing
/// item is emitted at once and the stream then ends. Dropping the stream drops its timer.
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
/// let mut throttled = bus.stream().throttle(Duration::from_millis(100));
///
/// for n in 1..=5 {
///     bus.publish(n);
/// }
/// assert_eq!(throttled.next().await, Some(1)); // leading edge
/// assert_eq!(throttled.next().await, Some(5)); // trailing edge: the latest of 2..=5
/// # }
/// ```
#[must_use = "streams do nothing unless polled"]
pub struct Throttle<S: Stream> {
    source: S,
    interval: Duration,
    /// When the last item was emitted.
    last: Option<Instant>,
    pending: Option<S::Item>,
    timer: Option<Pin<Box<Sleep>>>,
    done: bool,
}

impl<S: Stream> Throttle<S> {
    pub(crate) fn new(source: S, interval: Duration) -> Self {
        Self {
            source,
            interval,
            last: None,
            pending: None,
            timer: None,
            done: false,
        }
    }

    /// Whether a trailing item is waiting for the interval to end.
    #[must_use]
    pub fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    /// Whether an item arriving at `now` may be emitted immediately.
    fn window_open(&self, now: Instant) -> bool {
        self.last
            .is_none_or(|last| now.saturating_duration_since(last) >= self.interval)
    }

    /// Arms the timer for the end of the running interval.
    fn arm_timer(&mut self, last: Instant) {
        let deadline = deadline_after(last, self.interval);
        match &mut self.timer {
            Some(timer) => timer.as_mut().reset(deadline),
            None => self.timer = Some(Box::pin(sleep_until(deadline))),
        }
    }
}

impl<S> Stream for Throttle<S>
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
        for _ in 0..DRAIN_BUDGET {
            match Pin::new(&mut this.source).poll_next(cx) {
                Poll::Ready(Some(item)) => {
                    // The leading edge: the first item of all, and every item of a zero
                    // interval, is yielded without reading further.
                    if this.last.is_none() || this.interval.is_zero() {
                        this.last = Some(Instant::now());
                        return Poll::Ready(Some(item));
                    }
                    this.pending = Some(item);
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
        // Everything ready has been read, so the pending item is the latest. It is yielded at
        // once when its window is over, whether or not the timer has been polled.
        if this.pending.is_some()
            && let Some(last) = this.last
        {
            let now = Instant::now();
            if this.window_open(now) {
                // Disarmed so that it cannot wake the task for nothing later.
                this.timer = None;
                this.last = Some(now);
                return Poll::Ready(this.pending.take());
            }
            if this.timer.is_none() {
                this.arm_timer(last);
            }
        }
        if this.pending.is_some()
            && let Some(timer) = &mut this.timer
            && timer.as_mut().poll(cx).is_ready()
        {
            this.last = Some(Instant::now());
            this.timer = None;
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

impl<S> FusedStream for Throttle<S>
where
    S: Stream + Unpin,
    S::Item: Unpin,
{
    fn is_terminated(&self) -> bool {
        self.done
    }
}

impl<S: Stream> fmt::Debug for Throttle<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Throttle")
            .field("interval", &self.interval)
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

    const INTERVAL: Duration = Duration::from_millis(100);

    fn source() -> (mpsc::UnboundedSender<u32>, Throttle<Feed<u32>>) {
        let (tx, rx) = feed();
        (tx, rx.throttle(INTERVAL))
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_item_is_emitted_immediately() {
        let (tx, mut throttled) = source();
        tx.send(1).unwrap();
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
    }

    #[tokio::test(start_paused = true)]
    async fn items_inside_the_window_collapse_into_one_trailing_item() {
        let (tx, mut throttled) = source();
        tx.send(1).unwrap();
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
        for n in 2..=4 {
            tx.send(n).unwrap();
        }
        assert!(throttled.next().now_or_never().is_none());
        assert!(throttled.has_pending());
        advance(Duration::from_millis(90)).await;
        assert!(throttled.next().now_or_never().is_none());
        advance(Duration::from_millis(10)).await;
        assert_eq!(throttled.next().now_or_never(), Some(Some(4)));
        assert!(!throttled.has_pending());
    }

    #[tokio::test(start_paused = true)]
    async fn the_trailing_emission_opens_a_new_window() {
        let (tx, mut throttled) = source();
        tx.send(1).unwrap();
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
        tx.send(2).unwrap();
        assert_eq!(throttled.next().await, Some(2));
        // 2 was emitted at the end of the first window; 3 must wait for a full new one.
        tx.send(3).unwrap();
        assert!(throttled.next().now_or_never().is_none());
        assert_eq!(throttled.next().await, Some(3));
    }

    #[tokio::test(start_paused = true)]
    async fn an_item_after_an_idle_window_is_emitted_immediately() {
        let (tx, mut throttled) = source();
        tx.send(1).unwrap();
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
        advance(INTERVAL * 2).await;
        tx.send(2).unwrap();
        assert_eq!(throttled.next().now_or_never(), Some(Some(2)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_newer_item_after_the_window_discards_the_stale_pending_one() {
        let (tx, mut throttled) = source();
        tx.send(1).unwrap();
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
        for n in 2..=4 {
            tx.send(n).unwrap();
        }
        assert!(throttled.next().now_or_never().is_none());
        assert!(throttled.has_pending());
        // The window ends, but the timer is not polled before the next item arrives.
        advance(INTERVAL).await;
        tx.send(5).unwrap();
        assert_eq!(throttled.next().now_or_never(), Some(Some(5)));
        assert!(!throttled.has_pending());
        // No stale 4 follows, not even when the source ends.
        assert!(throttled.next().now_or_never().is_none());
        advance(INTERVAL * 2).await;
        assert!(throttled.next().now_or_never().is_none());
        drop(tx);
        assert_eq!(throttled.next().await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn never_more_than_one_item_per_interval() {
        let (tx, mut throttled) = source();
        let mut stamps = Vec::new();
        for n in 0..10 {
            tx.send(n).unwrap();
            if let Some(Some(_)) = throttled.next().now_or_never() {
                stamps.push(Instant::now());
            }
            advance(Duration::from_millis(30)).await;
        }
        assert!(!stamps.is_empty());
        assert!(stamps.windows(2).all(|pair| pair[1] - pair[0] >= INTERVAL));
    }

    #[tokio::test(start_paused = true)]
    async fn a_pending_item_is_emitted_when_the_source_ends() {
        let (tx, mut throttled) = source();
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
        assert!(throttled.next().now_or_never().is_none());
        drop(tx);
        assert_eq!(throttled.next().await, Some(2));
        assert_eq!(throttled.next().await, None);
        assert!(throttled.is_terminated());
        assert!(!throttled.has_pending());
    }

    #[tokio::test(start_paused = true)]
    async fn a_zero_interval_passes_items_through() {
        let (tx, rx) = feed();
        let mut throttled = rx.throttle(Duration::ZERO);
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
        assert_eq!(throttled.next().now_or_never(), Some(Some(2)));
    }

    #[tokio::test(start_paused = true)]
    async fn the_timer_wakes_a_pending_consumer() {
        let (tx, mut throttled) = source();
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        let consumer = tokio::spawn(async move {
            let first = throttled.next().await;
            let second = throttled.next().await;
            (first, second)
        });
        assert_eq!(consumer.await.unwrap(), (Some(1), Some(2)));
    }

    #[tokio::test(start_paused = true)]
    async fn composes_with_a_finite_stream() {
        let mut throttled = stream::iter([1, 2, 3]).throttle(INTERVAL);
        // The leading item passes; the latest of the rest is flushed when the source ends.
        assert_eq!(throttled.next().await, Some(1));
        assert_eq!(throttled.next().await, Some(3));
        assert_eq!(throttled.next().await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_superseded_trailing_item_disarms_its_timer() {
        let (tx, mut throttled) = source();
        tx.send(1).unwrap();
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
        tx.send(2).unwrap();
        assert!(throttled.next().now_or_never().is_none());
        assert!(throttled.timer.is_some());
        // The window ends before the timer is polled again; the next item supersedes 2.
        advance(INTERVAL).await;
        tx.send(3).unwrap();
        assert_eq!(throttled.next().now_or_never(), Some(Some(3)));
        assert!(throttled.timer.is_none());
        assert!(!throttled.has_pending());
    }

    #[tokio::test(start_paused = true)]
    async fn the_task_is_woken_only_when_a_poll_returns_pending_with_items_left() {
        let (counter, waker) = crate::operators::wake_counter::counting_waker();
        let mut cx = Context::from_waker(&waker);
        let mut throttled = stream::iter(0..5_000_u32).throttle(INTERVAL);

        // The leading item is returned at once: no self-wake.
        assert_eq!(
            Pin::new(&mut throttled).poll_next(&mut cx),
            Poll::Ready(Some(0))
        );
        assert_eq!(counter.wakes(), 0);
        // The window is running and the source stays ready: a full budget is read, then the
        // task wakes itself to continue.
        assert!(Pin::new(&mut throttled).poll_next(&mut cx).is_pending());
        assert_eq!(counter.wakes(), 1);
        let mut wakes = 1;
        let trailing = loop {
            match Pin::new(&mut throttled).poll_next(&mut cx) {
                Poll::Ready(item) => break item,
                Poll::Pending => {
                    wakes += 1;
                    assert_eq!(counter.wakes(), wakes);
                }
            }
        };
        // The source ended in the last poll: the trailing item is returned without a wake.
        assert_eq!(trailing, Some(4_999));
        assert_eq!(counter.wakes(), wakes);
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_consumer_gets_the_latest_item_of_the_backlog() {
        let (tx, mut throttled) = source();
        tx.send(1).unwrap();
        assert_eq!(throttled.next().now_or_never(), Some(Some(1)));
        for n in 2..=4 {
            tx.send(n).unwrap();
            advance(Duration::from_millis(30)).await;
        }
        advance(INTERVAL * 5).await;
        assert_eq!(throttled.next().now_or_never(), Some(Some(4)));
        assert!(!throttled.has_pending());
    }

    #[tokio::test(start_paused = true)]
    async fn a_source_that_is_always_ready_cannot_hold_back_the_output() {
        let mut throttled = stream::repeat(7_u32).throttle(INTERVAL);
        assert_eq!(throttled.next().await, Some(7));
        advance(INTERVAL).await;
        assert_eq!(throttled.next().now_or_never(), Some(Some(7)));
    }

    #[test]
    fn debug_reports_the_pending_state() {
        let (_tx, throttled) = source();
        assert!(format!("{throttled:?}").contains("interval"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_poll_stops_after_the_budget_and_wakes_itself_once() {
        let (counter, waker) = crate::operators::wake_counter::counting_waker();
        let mut cx = Context::from_waker(&waker);
        let mut throttled = stream::iter(0..2_000_u32).throttle(INTERVAL);
        // An interval is running, so no item leaves at once and the loop reaches the budget.
        throttled.last = Some(Instant::now());

        assert!(Pin::new(&mut throttled).poll_next(&mut cx).is_pending());
        assert_eq!(counter.wakes(), 1);
        // Exactly one budget was read: the last item read is pending, the rest is left.
        assert_eq!(throttled.pending, Some(1023));
        let rest: Vec<u32> = (&mut throttled.source).collect().now_or_never().unwrap();
        assert_eq!(rest, (1024..2_000).collect::<Vec<_>>());
    }
}
