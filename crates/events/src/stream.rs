//! Backpressured event streams.

use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_core::Stream;
use futures_core::stream::FusedStream;

use crate::channel::{Channel, Next, Overflow};
use crate::error::BufferOverflowError;
use crate::partition::Shared;
use crate::subscription::Registration;

/// What a bounded stream does with an event that arrives while its queue is full.
///
/// Either way the discarded event is counted by [`EventStream::dropped`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DropPolicy {
    /// Discard the oldest queued event to make room for the incoming one.
    DropOldest,
    /// Discard the incoming event and keep the queue as it is.
    DropNewest,
}

impl DropPolicy {
    pub(crate) fn overflow(self) -> Overflow {
        match self {
            Self::DropOldest => Overflow::DropOldest,
            Self::DropNewest => Overflow::DropNewest,
        }
    }
}

/// A stream of events from an [`EventBus`](crate::EventBus), created by
/// [`stream`](crate::EventBus::stream), [`bounded_stream`](crate::EventBus::bounded_stream),
/// [`filtered_stream`](crate::EventBus::filtered_stream),
/// [`bounded_filtered_stream`](crate::EventBus::bounded_filtered_stream),
/// [`unbounded_stream`](crate::EventBus::unbounded_stream) or
/// [`unbounded_filtered_stream`](crate::EventBus::unbounded_filtered_stream), or by
/// [`partition`](crate::EventBus::partition) (two streams, one subscription).
///
/// A stream is eager: it receives every event published after it was created, whether or not
/// anyone is polling it. It ends (`None`) after the bus closes, once the events already queued
/// have been delivered, or immediately after [`close`](Self::close). Dropping it unsubscribes.
///
/// # Examples
///
/// ```
/// use pawells_events::EventBus;
///
/// let bus = EventBus::new();
/// let mut stream = bus.stream();
///
/// bus.publish("hello");
/// assert_eq!(stream.try_next(), Some("hello"));
/// // Nothing queued: the stream is not ready, and not ended.
/// assert_eq!(stream.try_next(), None);
/// assert!(!stream.is_ended());
///
/// bus.close().unwrap();
/// assert!(stream.is_ended());
/// assert!(stream.drain().is_empty());
/// ```
#[must_use = "dropping the stream unsubscribes it"]
pub struct EventStream<E> {
    channel: Arc<Channel<E>>,
    registration: Registration,
    /// The subscription shared with the other half of a partition, if this is one.
    shared: Option<Arc<Shared>>,
}

impl<E> EventStream<E> {
    pub(crate) fn new(channel: Arc<Channel<E>>, registration: Registration) -> Self {
        Self {
            channel,
            registration,
            shared: None,
        }
    }

    /// One half of a partition: the bus subscription lives until both halves let go of it.
    pub(crate) fn with_shared(channel: Arc<Channel<E>>, shared: Arc<Shared>) -> Self {
        Self {
            channel,
            registration: Registration::inert(),
            shared: Some(shared),
        }
    }

    /// The number of events queued and not yet polled.
    #[must_use]
    pub fn len(&self) -> usize {
        self.channel.len()
    }

    /// Whether no event is queued.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The number of events discarded because the queue was full. Always `0` for an
    /// unbounded stream.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.channel.dropped()
    }

    /// Whether this stream is one side of a [`partition`](crate::EventBus::partition) whose
    /// predicate panicked. Such a stream has ended (its queue was discarded and the shared
    /// subscription released); this tells that end apart from a closed bus or an unsubscribed
    /// stream. Always `false` for a stream that is not a partition side, and after
    /// [`close`](Self::close).
    ///
    /// # Examples
    ///
    /// ```
    /// use pawells_events::EventBus;
    ///
    /// let bus = EventBus::new();
    /// let (yes, no) = bus.partition(|n: &u32| {
    ///     assert!(*n != 13, "unlucky");
    ///     *n > 5
    /// });
    /// bus.publish(1);
    /// assert!(!yes.predicate_panicked());
    /// bus.publish(13); // the predicate panics: both sides end
    /// assert!(yes.predicate_panicked() && no.predicate_panicked());
    /// assert!(yes.is_ended() && no.is_ended());
    /// assert_eq!(bus.subscription_count(), 0);
    /// ```
    #[must_use]
    pub fn predicate_panicked(&self) -> bool {
        self.shared
            .as_ref()
            .is_some_and(|shared| shared.is_poisoned())
    }

    /// Unsubscribes from the bus, discards the queued events and ends the stream: every later
    /// poll yields `None`.
    pub fn close(&mut self) {
        self.registration.release();
        self.channel.close();
        self.shared = None;
    }

    /// Returns the next event if one is ready now, without waiting.
    ///
    /// `None` means nothing is ready: the stream may still receive events or may have ended,
    /// which [`is_ended`](Self::is_ended) tells apart.
    pub fn try_next(&mut self) -> Option<E> {
        match self.channel.try_recv() {
            Some(Next::Event(event)) => Some(event),
            Some(Next::Overflow(_) | Next::End) | None => None,
        }
    }

    /// Waits for the next event; `None` only once the stream has ended.
    ///
    /// Equivalent to polling through [`Stream`], without importing `futures`.
    pub async fn next(&mut self) -> Option<E> {
        poll_fn(|cx| match self.channel.poll_recv(cx) {
            Poll::Ready(Next::Event(event)) => Poll::Ready(Some(event)),
            Poll::Ready(Next::Overflow(_) | Next::End) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        })
        .await
    }

    /// Takes every event that is ready now, in order, without waiting.
    ///
    /// The queue is taken in one step under a single lock, so the cost does not grow with a
    /// lock round trip per event. A sealed stream whose queue this empties has ended
    /// afterwards, as if each event had been polled.
    pub fn drain(&mut self) -> Vec<E> {
        Vec::from(self.channel.drain_ready().events)
    }

    /// Whether the stream has ended: the end was reached (every queued event delivered after
    /// the bus closed) or [`close`](Self::close) was called. An ended stream never yields again.
    #[must_use]
    pub fn is_ended(&self) -> bool {
        self.channel.is_terminated()
    }
}

impl<E> Drop for EventStream<E> {
    fn drop(&mut self) {
        // A partition side shares its subscription with the other side, which may live on:
        // close the channel so the router stops cloning events into it and its queue is freed
        // now. A plain stream unsubscribes through its `Registration` instead.
        if self.shared.is_some() {
            self.channel.close();
        }
    }
}

impl<E> Stream for EventStream<E> {
    type Item = E;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<E>> {
        match self.channel.poll_recv(cx) {
            Poll::Ready(Next::Event(event)) => Poll::Ready(Some(event)),
            Poll::Ready(Next::Overflow(_) | Next::End) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<E> FusedStream for EventStream<E> {
    fn is_terminated(&self) -> bool {
        self.channel.is_terminated()
    }
}

impl<E> fmt::Debug for EventStream<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventStream")
            .field("len", &self.len())
            .field("dropped", &self.dropped())
            .finish()
    }
}

/// A bounded stream that reports overflow instead of discarding events, created by
/// [`strict_stream`](crate::EventBus::strict_stream).
///
/// Items are `Result<E, BufferOverflowError>`. When an event arrives while the queue is full,
/// that event is discarded, the overflow is latched and the stream unsubscribes. The events
/// queued before the overflow are delivered first, then one `Err(BufferOverflowError)`, then the
/// stream ends. A consumer therefore always learns that the sequence it saw has a gap.
///
/// # Examples
///
/// ```
/// use std::num::NonZeroUsize;
/// use pawells_events::EventBus;
///
/// let bus = EventBus::new();
/// let mut stream = bus.strict_stream(NonZeroUsize::new(2).unwrap());
///
/// for n in 1..=3 {
///     bus.publish(n);
/// }
///
/// let items = stream.drain();
/// assert_eq!(items.len(), 3);
/// assert_eq!(items[0].as_ref().ok(), Some(&1));
/// assert_eq!(items[1].as_ref().ok(), Some(&2));
/// assert_eq!(items[2].as_ref().unwrap_err().capacity, 2);
/// assert!(stream.is_ended());
/// ```
#[must_use = "dropping the stream unsubscribes it"]
pub struct StrictEventStream<E> {
    channel: Arc<Channel<E>>,
    registration: Registration,
}

impl<E> StrictEventStream<E> {
    pub(crate) fn new(channel: Arc<Channel<E>>, registration: Registration) -> Self {
        Self {
            channel,
            registration,
        }
    }

    /// The number of events queued and not yet polled (a latched overflow is not counted).
    #[must_use]
    pub fn len(&self) -> usize {
        self.channel.len()
    }

    /// Whether no event is queued.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Unsubscribes from the bus, discards the queued events and any latched overflow, and
    /// ends the stream: every later poll yields `None`.
    pub fn close(&mut self) {
        self.registration.release();
        self.channel.close();
    }

    /// Returns the next item if one is ready now, without waiting: `Some(Ok(event))`, or the
    /// latched `Some(Err(overflow))` once the events queued before it have been taken.
    ///
    /// `None` means nothing is ready: the stream may still receive events or may have ended,
    /// which [`is_ended`](Self::is_ended) tells apart.
    pub fn try_next(&mut self) -> Option<Result<E, BufferOverflowError>> {
        match self.channel.try_recv() {
            Some(Next::Event(event)) => Some(Ok(event)),
            Some(Next::Overflow(error)) => Some(Err(error)),
            Some(Next::End) | None => None,
        }
    }

    /// Waits for the next item; `None` only once the stream has ended.
    ///
    /// Equivalent to polling through [`Stream`], without importing `futures`.
    pub async fn next(&mut self) -> Option<Result<E, BufferOverflowError>> {
        poll_fn(|cx| match self.channel.poll_recv(cx) {
            Poll::Ready(Next::Event(event)) => Poll::Ready(Some(Ok(event))),
            Poll::Ready(Next::Overflow(error)) => Poll::Ready(Some(Err(error))),
            Poll::Ready(Next::End) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        })
        .await
    }

    /// Takes every item that is ready now, in order, without waiting. A latched overflow
    /// error is the last item.
    ///
    /// The queue and the latched overflow are taken in one step under a single lock. After
    /// the overflow error, or when a sealed stream's queue is emptied, the stream has ended.
    pub fn drain(&mut self) -> Vec<Result<E, BufferOverflowError>> {
        let ready = self.channel.drain_ready();
        let mut items =
            Vec::with_capacity(ready.events.len() + usize::from(ready.overflow.is_some()));
        items.extend(ready.events.into_iter().map(Ok));
        items.extend(ready.overflow.map(Err));
        items
    }

    /// Whether the stream has ended: the end was reached (queued events and a latched overflow
    /// delivered after the bus closed or the overflow) or [`close`](Self::close) was called.
    /// An ended stream never yields again.
    #[must_use]
    pub fn is_ended(&self) -> bool {
        self.channel.is_terminated()
    }
}

impl<E> Stream for StrictEventStream<E> {
    type Item = Result<E, BufferOverflowError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.channel.poll_recv(cx) {
            Poll::Ready(Next::Event(event)) => Poll::Ready(Some(Ok(event))),
            Poll::Ready(Next::Overflow(error)) => Poll::Ready(Some(Err(error))),
            Poll::Ready(Next::End) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<E> FusedStream for StrictEventStream<E> {
    fn is_terminated(&self) -> bool {
        self.channel.is_terminated()
    }
}

impl<E> fmt::Debug for StrictEventStream<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StrictEventStream")
            .field("len", &self.len())
            .finish()
    }
}
