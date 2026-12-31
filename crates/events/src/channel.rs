//! The queue behind every stream: a mutex-protected `VecDeque` plus a single waker.
//!
//! The producer side (`push`, `seal`) and the consumer side (`poll_recv`, `close`) meet only
//! inside the mutex, and the waker is stored under the same lock that `push` uses to check it,
//! so a wakeup cannot be lost. Wakers are invoked, and discarded events dropped, after the lock
//! is released.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};

use crate::error::BufferOverflowError;
use crate::locks::lock;

/// The queue capacity kept after a burst: when the queue runs empty while its capacity is
/// above [`SHRINK_ABOVE`], it is shrunk to this.
const RETAINED_CAPACITY: usize = 64;
/// See [`RETAINED_CAPACITY`]; four times it, so a queue hovering near the retained capacity
/// does not reallocate on every burst.
const SHRINK_ABOVE: usize = 4 * RETAINED_CAPACITY;

/// What a full queue does with the next event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Overflow {
    DropOldest,
    DropNewest,
    /// Latch a [`BufferOverflowError`] and stop accepting events.
    Fail,
}

/// Everything [`Channel::drain_ready`] took: the queued events in order, then the overflow
/// error when one was latched behind them.
pub(crate) struct Ready<E> {
    pub(crate) events: VecDeque<E>,
    pub(crate) overflow: Option<BufferOverflowError>,
}

/// One step of consumption.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Next<E> {
    Event(E),
    Overflow(BufferOverflowError),
    End,
}

struct State<E> {
    queue: VecDeque<E>,
    waker: Option<Waker>,
    /// No further events are accepted; queued events (and a latched overflow) still drain.
    sealed: bool,
    /// The consumer has seen the end; every later poll is `End`.
    done: bool,
    overflow: Option<BufferOverflowError>,
}

pub(crate) struct Channel<E> {
    capacity: Option<usize>,
    overflow: Overflow,
    dropped: AtomicU64,
    /// Mirrors `State::sealed` (set under the lock, never cleared): lets a producer skip
    /// building an event for a channel that refuses it, without taking the lock.
    sealed: AtomicBool,
    state: Mutex<State<E>>,
}

impl<E> Channel<E> {
    pub(crate) fn new(capacity: Option<usize>, overflow: Overflow) -> Self {
        Self {
            capacity,
            overflow,
            dropped: AtomicU64::new(0),
            sealed: AtomicBool::new(false),
            state: Mutex::new(State {
                queue: VecDeque::new(),
                waker: None,
                sealed: false,
                done: false,
                overflow: None,
            }),
        }
    }

    /// Offers an event. Returns `false` when the channel no longer accepts events (sealed,
    /// closed, or just overflowed), so the caller can unregister it.
    pub(crate) fn push(&self, event: E) -> bool {
        let (waker, alive, discarded) = {
            let mut state = lock(&self.state);
            self.admit(&mut state, event)
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        drop(discarded);
        alive
    }

    fn admit(&self, state: &mut State<E>, event: E) -> (Option<Waker>, bool, Option<E>) {
        if state.sealed || state.done {
            return (None, false, Some(event));
        }
        match self.capacity {
            Some(capacity) if state.queue.len() >= capacity => match self.overflow {
                Overflow::DropOldest => {
                    let oldest = state.queue.pop_front();
                    state.queue.push_back(event);
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                    (state.waker.take(), true, oldest)
                }
                Overflow::DropNewest => {
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                    (None, true, Some(event))
                }
                Overflow::Fail => {
                    state.overflow = Some(BufferOverflowError::new(capacity));
                    self.mark_sealed(state);
                    (state.waker.take(), false, Some(event))
                }
            },
            _ => {
                state.queue.push_back(event);
                (state.waker.take(), true, None)
            }
        }
    }

    /// Sets `sealed` in the state and its lock-free mirror; called with the lock held.
    fn mark_sealed(&self, state: &mut State<E>) {
        state.sealed = true;
        self.sealed.store(true, Ordering::Release);
    }

    /// Whether the channel refuses further events (sealed, closed by the consumer, or
    /// overflowed). Lock-free and conservative: `false` may already be stale, in which case
    /// [`push`](Self::push) refuses the event under the lock.
    pub(crate) fn is_sealed(&self) -> bool {
        self.sealed.load(Ordering::Acquire)
    }

    /// Stops accepting events. Already queued events (and a latched overflow) are still
    /// delivered before the consumer sees the end.
    pub(crate) fn seal(&self) {
        let waker = {
            let mut state = lock(&self.state);
            self.mark_sealed(&mut state);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Consumer-side close: discards everything queued and ends the stream at once.
    pub(crate) fn close(&self) {
        let (queue, waker) = {
            let mut state = lock(&self.state);
            self.mark_sealed(&mut state);
            state.done = true;
            state.overflow = None;
            (std::mem::take(&mut state.queue), state.waker.take())
        };
        drop(queue);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Takes the next item, or registers the task's waker and returns `Pending`.
    ///
    /// Executor code (`Waker::clone`, and the drop of a replaced waker) never runs under the
    /// lock: when a new waker must be stored, the lock is released, the waker cloned, and the
    /// state re-checked under the lock before the clone is stored, so a push in between is
    /// not missed. `will_wake` only compares the wakers' data and vtable pointers.
    pub(crate) fn poll_recv(&self, cx: &mut Context<'_>) -> Poll<Next<E>> {
        // Declared before the guard, so it is dropped after the lock is released.
        let mut fresh: Option<Waker> = None;
        loop {
            let mut state = lock(&self.state);
            if let Some(next) = Self::ready(&mut state) {
                return Poll::Ready(next);
            }
            if state
                .waker
                .as_ref()
                .is_some_and(|waker| waker.will_wake(cx.waker()))
            {
                return Poll::Pending;
            }
            match fresh.take() {
                Some(waker) => {
                    let previous = state.waker.replace(waker);
                    drop(state);
                    drop(previous);
                    return Poll::Pending;
                }
                None => {
                    drop(state);
                    fresh = Some(cx.waker().clone());
                }
            }
        }
    }

    /// Takes the next item if one is ready now. Never touches the stored waker, so a task
    /// pending on the channel is still woken afterwards.
    pub(crate) fn try_recv(&self) -> Option<Next<E>> {
        Self::ready(&mut lock(&self.state))
    }

    /// The item a poll yields now, if any; marks the end as seen.
    fn ready(state: &mut State<E>) -> Option<Next<E>> {
        if state.done {
            return Some(Next::End);
        }
        if let Some(event) = state.queue.pop_front() {
            Self::release_burst(&mut state.queue);
            return Some(Next::Event(event));
        }
        if let Some(error) = state.overflow.take() {
            state.done = true;
            return Some(Next::Overflow(error));
        }
        if state.sealed {
            state.done = true;
            return Some(Next::End);
        }
        None
    }

    /// Gives back the memory of a burst: an empty queue whose capacity grew above
    /// [`SHRINK_ABOVE`] is shrunk to [`RETAINED_CAPACITY`]. The queue is empty, so no event is
    /// dropped under the lock.
    fn release_burst(queue: &mut VecDeque<E>) {
        if queue.is_empty() && queue.capacity() > SHRINK_ABOVE {
            queue.shrink_to(RETAINED_CAPACITY);
        }
    }

    /// Takes everything ready now under one lock: the queued events in order and, behind them,
    /// a latched overflow. Marks the end as seen exactly as polling item by item would: when
    /// the overflow is taken, or when the channel is sealed (the queue is then empty). Never
    /// touches the stored waker.
    pub(crate) fn drain_ready(&self) -> Ready<E> {
        let mut state = lock(&self.state);
        if state.done {
            return Ready {
                events: VecDeque::new(),
                overflow: None,
            };
        }
        let events = std::mem::take(&mut state.queue);
        let overflow = state.overflow.take();
        if overflow.is_some() || state.sealed {
            state.done = true;
        }
        Ready { events, overflow }
    }

    pub(crate) fn len(&self) -> usize {
        lock(&self.state).queue.len()
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub(crate) fn is_terminated(&self) -> bool {
        let state = lock(&self.state);
        state.done || (state.sealed && state.queue.is_empty() && state.overflow.is_none())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::task::Wake;

    struct CountingWaker(AtomicUsize);

    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn recv<E>(channel: &Channel<E>) -> Poll<Next<E>> {
        channel.poll_recv(&mut Context::from_waker(Waker::noop()))
    }

    fn drain<E>(channel: &Channel<E>) -> Vec<E> {
        let mut out = Vec::new();
        while let Poll::Ready(Next::Event(event)) = recv(channel) {
            out.push(event);
        }
        out
    }

    #[test]
    fn unbounded_queue_is_fifo() {
        let channel = Channel::new(None, Overflow::DropOldest);
        for n in 0..100 {
            assert!(channel.push(n));
        }
        assert_eq!(channel.len(), 100);
        assert_eq!(drain(&channel), (0..100).collect::<Vec<_>>());
        assert_eq!(channel.dropped(), 0);
    }

    #[test]
    fn drop_oldest_discards_the_head() {
        let channel = Channel::new(Some(2), Overflow::DropOldest);
        for n in 1..=3 {
            assert!(channel.push(n));
        }
        assert_eq!(drain(&channel), [2, 3]);
        assert_eq!(channel.dropped(), 1);
    }

    #[test]
    fn drop_newest_discards_the_incoming_event() {
        let channel = Channel::new(Some(2), Overflow::DropNewest);
        for n in 1..=3 {
            assert!(channel.push(n));
        }
        assert_eq!(drain(&channel), [1, 2]);
        assert_eq!(channel.dropped(), 1);
    }

    #[test]
    fn capacity_one_keeps_exactly_one_event() {
        let oldest = Channel::new(Some(1), Overflow::DropOldest);
        let newest = Channel::new(Some(1), Overflow::DropNewest);
        for n in 1..=4 {
            oldest.push(n);
            newest.push(n);
        }
        assert_eq!(drain(&oldest), [4]);
        assert_eq!(oldest.dropped(), 3);
        assert_eq!(drain(&newest), [1]);
        assert_eq!(newest.dropped(), 3);
    }

    #[test]
    fn fail_latches_the_error_after_the_queued_events() {
        let channel = Channel::new(Some(2), Overflow::Fail);
        assert!(channel.push(1));
        assert!(channel.push(2));
        assert!(!channel.push(3));
        assert!(!channel.push(4));
        assert_eq!(recv(&channel), Poll::Ready(Next::Event(1)));
        assert_eq!(recv(&channel), Poll::Ready(Next::Event(2)));
        assert_eq!(
            recv(&channel),
            Poll::Ready(Next::Overflow(BufferOverflowError::new(2)))
        );
        assert_eq!(recv(&channel), Poll::Ready(Next::End));
        assert_eq!(recv(&channel), Poll::Ready(Next::End));
    }

    #[test]
    fn fail_with_capacity_one_overflows_on_the_second_event() {
        let channel = Channel::new(Some(1), Overflow::Fail);
        assert!(channel.push(1));
        assert!(!channel.push(2));
        assert_eq!(recv(&channel), Poll::Ready(Next::Event(1)));
        assert_eq!(
            recv(&channel),
            Poll::Ready(Next::Overflow(BufferOverflowError::new(1)))
        );
    }

    #[test]
    fn seal_delivers_queued_events_then_ends() {
        let channel = Channel::new(None, Overflow::DropOldest);
        channel.push(1);
        channel.seal();
        assert!(!channel.push(2));
        assert!(!channel.is_terminated());
        assert_eq!(recv(&channel), Poll::Ready(Next::Event(1)));
        assert!(channel.is_terminated());
        assert_eq!(recv(&channel), Poll::Ready(Next::End));
    }

    #[test]
    fn close_discards_queued_events() {
        let channel = Channel::new(None, Overflow::DropOldest);
        channel.push(1);
        channel.close();
        assert_eq!(channel.len(), 0);
        assert_eq!(recv(&channel), Poll::Ready(Next::End));
        assert!(!channel.push(2));
    }

    #[test]
    fn push_wakes_a_pending_consumer() {
        let counter = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&counter));
        let channel = Channel::new(None, Overflow::DropOldest);
        assert!(
            channel
                .poll_recv(&mut Context::from_waker(&waker))
                .is_pending()
        );
        channel.push(1);
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
        assert_eq!(recv(&channel), Poll::Ready(Next::Event(1)));
    }

    #[test]
    fn seal_and_close_wake_a_pending_consumer() {
        let counter = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&counter));

        let sealed = Channel::<u8>::new(None, Overflow::DropOldest);
        assert!(
            sealed
                .poll_recv(&mut Context::from_waker(&waker))
                .is_pending()
        );
        sealed.seal();
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);

        let closed = Channel::<u8>::new(None, Overflow::DropOldest);
        assert!(
            closed
                .poll_recv(&mut Context::from_waker(&waker))
                .is_pending()
        );
        closed.close();
        assert_eq!(counter.0.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn a_new_waker_replaces_the_stored_one() {
        let first = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let second = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let channel = Channel::new(None, Overflow::DropOldest);
        for counter in [&first, &second] {
            let waker = Waker::from(Arc::clone(counter));
            assert!(
                channel
                    .poll_recv(&mut Context::from_waker(&waker))
                    .is_pending()
            );
        }
        channel.push(1);
        assert_eq!(first.0.load(Ordering::SeqCst), 0);
        assert_eq!(second.0.load(Ordering::SeqCst), 1);
        // A ready event is returned without touching the stored waker.
        let waker = Waker::from(Arc::clone(&first));
        assert_eq!(
            channel.poll_recv(&mut Context::from_waker(&waker)),
            Poll::Ready(Next::Event(1))
        );
    }

    #[test]
    fn repolling_with_the_same_waker_keeps_one_registration() {
        let counter = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&counter));
        let channel = Channel::new(None, Overflow::DropOldest);
        for _ in 0..3 {
            assert!(
                channel
                    .poll_recv(&mut Context::from_waker(&waker))
                    .is_pending()
            );
        }
        channel.push(1);
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn drain_ready_takes_the_queue_and_leaves_an_open_channel_running() {
        let channel = Channel::new(None, Overflow::DropOldest);
        for n in 1..=3 {
            channel.push(n);
        }
        let ready = channel.drain_ready();
        assert_eq!(Vec::from(ready.events), [1, 2, 3]);
        assert!(ready.overflow.is_none());
        assert!(!channel.is_terminated());
        assert!(channel.push(4));
        assert_eq!(recv(&channel), Poll::Ready(Next::Event(4)));
    }

    #[test]
    fn drain_ready_of_a_sealed_channel_ends_it() {
        let channel = Channel::new(None, Overflow::DropOldest);
        channel.push(1);
        channel.seal();
        assert_eq!(Vec::from(channel.drain_ready().events), [1]);
        assert!(channel.is_terminated());
        assert_eq!(recv(&channel), Poll::Ready(Next::End));
        assert!(channel.drain_ready().events.is_empty());
    }

    #[test]
    fn drain_ready_returns_a_latched_overflow_after_the_events_once() {
        let channel = Channel::new(Some(2), Overflow::Fail);
        for n in 1..=3 {
            channel.push(n);
        }
        let ready = channel.drain_ready();
        assert_eq!(Vec::from(ready.events), [1, 2]);
        assert_eq!(ready.overflow, Some(BufferOverflowError::new(2)));
        assert!(channel.is_terminated());
        let again = channel.drain_ready();
        assert!(again.events.is_empty() && again.overflow.is_none());
        assert_eq!(recv(&channel), Poll::Ready(Next::End));
    }

    #[test]
    fn drain_ready_does_not_touch_the_stored_waker() {
        let counter = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&counter));
        let channel = Channel::new(None, Overflow::DropOldest);
        assert!(
            channel
                .poll_recv(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(channel.drain_ready().events.is_empty());
        channel.push(1);
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn an_emptied_queue_releases_the_capacity_of_a_burst() {
        let channel = Channel::new(None, Overflow::DropOldest);
        for n in 0..10_000 {
            channel.push(n);
        }
        assert_eq!(drain(&channel).len(), 10_000);
        let capacity = lock(&channel.state).queue.capacity();
        assert!(capacity <= SHRINK_ABOVE, "kept {capacity}");

        // A queue that never grew past the threshold keeps its capacity.
        for n in 0..10 {
            channel.push(n);
        }
        let before = lock(&channel.state).queue.capacity();
        assert_eq!(drain(&channel).len(), 10);
        assert_eq!(lock(&channel.state).queue.capacity(), before);
    }

    #[test]
    fn is_sealed_mirrors_every_way_a_channel_stops_accepting() {
        let sealed = Channel::<u8>::new(None, Overflow::DropOldest);
        assert!(!sealed.is_sealed());
        sealed.seal();
        assert!(sealed.is_sealed());

        let closed = Channel::<u8>::new(None, Overflow::DropOldest);
        closed.close();
        assert!(closed.is_sealed());

        let overflowed = Channel::new(Some(1), Overflow::Fail);
        overflowed.push(1);
        assert!(!overflowed.is_sealed());
        overflowed.push(2);
        assert!(overflowed.is_sealed());
    }
}
