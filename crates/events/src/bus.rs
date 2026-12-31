//! The event bus.

use std::any::Any;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use crate::channel::{Channel, Overflow};
use crate::error::{CloseError, HandlerError, HandlerFailure};
use crate::filter::EventFilter;
use crate::locks::lock;
use crate::stream::{DropPolicy, EventStream, StrictEventStream};
use crate::subscription::{Owner, Registration, Subscription};

type HandlerFn<E> = dyn Fn(&E) -> Result<(), HandlerError> + Send + Sync;
type FailureFn = dyn Fn(HandlerFailure) + Send + Sync;
type CloseFn = Box<dyn FnOnce() + Send>;

/// An in-process publish/subscribe event bus.
///
/// Events of one type `E` are published with [`publish`](Self::publish) and received either by
/// callbacks ([`subscribe`](Self::subscribe)) or by streams ([`stream`](Self::stream),
/// [`bounded_stream`](Self::bounded_stream), [`strict_stream`](Self::strict_stream)).
///
/// The bus is a cheap `Clone` handle: clones share one set of subscribers. Dropping the last
/// handle ends every stream (after delivering what is queued) and drops the callbacks and
/// pending `on_close` listeners without running the listeners; call [`close`](Self::close)
/// for an orderly shutdown.
///
/// # Delivery
///
/// * [`publish`](Self::publish) is synchronous. It snapshots the subscribers, so callbacks may
///   publish, subscribe, unsubscribe and close re-entrantly; no lock is held while user code runs.
/// * Callbacks run **inline on the publisher's thread**, in subscription order, before any
///   stream is fed. Keep them short; use a stream for asynchronous or slow consumers.
/// * A publish made from inside a callback on the same bus is queued and delivered after the
///   current event has reached every subscriber (publish order is preserved for all of them).
///   The queue is limited (see [`MAX_NESTED_EVENTS`](Self::MAX_NESTED_EVENTS) and
///   [`MAX_NESTED_DEPTH`](Self::MAX_NESTED_DEPTH)); a nested publish over a limit is dropped
///   and reported as [`HandlerFailure::NestedPublishRejected`].
/// * A callback or filter that captures an `EventBus` clone forms a reference cycle: dropping
///   the user's handles then does not end the streams or run `on_close`. Publish through a
///   channel or call [`close`](Self::close) explicitly.
/// * Every accepting stream but the last receives its own `E::clone` of the event (the last
///   one receives the event itself), so a publish to `n` streams costs `n - 1` clones. For
///   large payloads use `EventBus<Arc<T>>`, which makes each clone a reference-count bump.
/// * A subscriber added or removed while an event is being published sees that event only if it
///   was in the snapshot taken when `publish` started.
///
/// # Failures
///
/// A callback that returns an error or panics never prevents the other subscribers from
/// receiving the event. The failure goes to the subscription's `on_error` callback when it was
/// created with [`subscribe_with`](Self::subscribe_with); otherwise it is **silently dropped**.
/// A panic inside `on_error` is contained too.
///
/// * Containment relies on `catch_unwind` and therefore needs `panic = "unwind"` (the
///   default). Under `panic = "abort"` a panicking handler, filter, `on_error` or `on_close`
///   listener aborts the process and none of the isolation guarantees apply.
/// * A contained panic still runs the process's panic hook first (by default it prints the
///   message to stderr); the bus does not install or change the hook.
/// * [`HandlerFailure::Panic`], [`HandlerFailure::Error`] and
///   [`CloseError`](crate::CloseError) carry the raw panic and error text of user code,
///   unredacted. Redact it before logging when handlers may panic or fail with sensitive data.
/// * A stream filter that panics rejects the event for that stream only; the filter keeps
///   running for later events (each panic is caught and runs the panic hook again). Drop or
///   close a stream whose filter keeps panicking.
///
/// # Limits
///
/// * The bus keeps no cap on the number of subscriptions, streams or
///   [`on_close`](Self::on_close) listeners: each one registered stays until it is removed
///   (listeners until [`close`](Self::close)). Bound registrations in the caller when they
///   come from untrusted input.
/// * Every holder of a handle (a clone) may publish, subscribe and [`close`](Self::close) the
///   bus; there are no role-restricted handles. Hand out a narrower wrapper of your own to
///   code that must only publish or only subscribe.
/// * The nested-publish limits apply per bus. A callback on bus `A` that publishes to bus `B`,
///   whose callback publishes back to `A`, and so on, recurses synchronously on the
///   publisher's stack with no depth limit across buses. Break such cycles with a stream or a
///   channel.
///
/// # Examples
///
/// ```
/// use std::sync::{Arc, Mutex};
/// use pawells_events::EventBus;
///
/// let bus = EventBus::new();
/// let seen = Arc::new(Mutex::new(Vec::new()));
///
/// let sink = Arc::clone(&seen);
/// let _subscription = bus.subscribe(move |event: &u32| {
///     sink.lock().unwrap().push(*event);
///     Ok(())
/// });
///
/// bus.publish(1);
/// bus.publish(2);
/// assert_eq!(*seen.lock().unwrap(), [1, 2]);
/// ```
pub struct EventBus<E> {
    inner: Arc<Inner<E>>,
}

impl<E> Clone for EventBus<E> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

struct Inner<E> {
    /// Process-unique; keys the per-thread delivery queue (never reused, unlike an address).
    id: u64,
    /// Whether [`EventBus::close`] has run. Written only while `registry` is locked (so it is
    /// consistent with the entries under that lock) and read without the lock by `publish`
    /// and `is_closed`.
    closed: AtomicBool,
    registry: Mutex<Registry<E>>,
    /// Nested publishes rejected for exceeding [`MAX_NESTED_DEPTH`]; never reset.
    dropped_depth: AtomicU64,
    /// Nested publishes rejected for exceeding [`MAX_NESTED_EVENTS`]; never reset.
    dropped_queue: AtomicU64,
}

/// A snapshot of the nested publishes an [`EventBus`] has dropped, per reason.
///
/// Returned by [`EventBus::dropped_nested`]. The counters only grow (they are not reset by
/// [`EventBus::close`]) and count every rejected nested publish, whichever callback, stream
/// filter or other code made it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct NestedDrops {
    /// Publishes dropped because their chain was deeper than [`EventBus::MAX_NESTED_DEPTH`].
    /// A publish over both limits counts here.
    pub depth: u64,
    /// Publishes dropped because [`EventBus::MAX_NESTED_EVENTS`] events were already queued.
    pub queue: u64,
}

impl NestedDrops {
    /// All dropped nested publishes, both reasons together (saturating).
    #[must_use]
    pub const fn total(&self) -> u64 {
        self.depth.saturating_add(self.queue)
    }
}

static NEXT_BUS_ID: AtomicU64 = AtomicU64::new(0);

/// The capacity of [`EventBus::stream`], [`EventBus::filtered_stream`] and each side of
/// [`EventBus::partition`].
pub(crate) const DEFAULT_CAPACITY: usize = 1000;
/// See [`EventBus::MAX_NESTED_DEPTH`].
const MAX_NESTED_DEPTH: usize = 64;
/// See [`EventBus::MAX_NESTED_EVENTS`].
const MAX_NESTED_EVENTS: usize = 1024;

/// One bus this thread is delivering on.
struct Delivery {
    bus: u64,
    /// Nesting depth of the event being delivered: 0 for the outermost publish, `d + 1` for an
    /// event published while an event of depth `d` was being delivered.
    depth: usize,
    /// Nested publishes rejected by the limits so far.
    rejected: usize,
    /// A `VecDeque<(E, depth)>` (type-erased because `E` differs between buses), created on the
    /// first nested publish so that a publish without nesting allocates nothing here.
    queue: Option<Box<dyn Any>>,
}

thread_local! {
    /// The buses this thread is currently delivering on, innermost last.
    /// The `RefCell` is borrowed only for short, user-code-free sections.
    static DELIVERING: RefCell<Vec<Delivery>> = const { RefCell::new(Vec::new()) };
}

/// What [`enqueue_if_delivering`] did with an event.
enum Nested<E> {
    /// This thread is not delivering on the bus: deliver the event now.
    Deliver(E),
    /// Queued behind the event being delivered.
    Queued,
    /// Over a nesting limit: the event is handed back to be dropped outside the borrow;
    /// `true` when the depth limit was exceeded, `false` for the queue limit.
    Rejected(E, bool),
}

/// What the thread-local bookkeeping decided for a nested publish (the event stays outside).
enum Decision {
    Deliver,
    Queued,
    Rejected(bool),
}

/// Queues `event` when this thread is already delivering on bus `id`; otherwise hands it back.
///
/// Every access to [`DELIVERING`] uses `try_with`: during thread-local teardown (a publish
/// from another thread-local's destructor) the bookkeeping is gone and the event is delivered
/// directly, without nesting.
fn enqueue_if_delivering<E: 'static>(id: u64, event: E) -> Nested<E> {
    let mut slot = Some(event);
    let decision = DELIVERING.try_with(|active| {
        let mut active = active.borrow_mut();
        let Some(delivery) = active.iter_mut().find(|delivery| delivery.bus == id) else {
            return Decision::Deliver;
        };
        let depth = delivery.depth.saturating_add(1);
        let queue = delivery
            .queue
            .get_or_insert_with(|| Box::new(VecDeque::<(E, usize)>::new()));
        let Some(queue) = queue.downcast_mut::<VecDeque<(E, usize)>>() else {
            // Unreachable: a bus id belongs to one `EventBus<E>`.
            return Decision::Deliver;
        };
        let too_deep = depth > MAX_NESTED_DEPTH;
        if too_deep || queue.len() >= MAX_NESTED_EVENTS {
            delivery.rejected = delivery.rejected.saturating_add(1);
            return Decision::Rejected(too_deep);
        }
        if let Some(event) = slot.take() {
            queue.push_back((event, depth));
        }
        Decision::Queued
    });
    match (decision, slot) {
        (Ok(Decision::Rejected(too_deep)), Some(event)) => Nested::Rejected(event, too_deep),
        (_, Some(event)) => Nested::Deliver(event),
        (_, None) => Nested::Queued,
    }
}

/// How many nested publishes on bus `id` this thread has rejected during the current delivery.
fn rejected_nested(id: u64) -> usize {
    DELIVERING
        .try_with(|active| {
            active
                .borrow()
                .iter()
                .find(|delivery| delivery.bus == id)
                .map_or(0, |delivery| delivery.rejected)
        })
        .unwrap_or(0)
}

/// Marks this thread as delivering on a bus for its lifetime; removes the mark (and drops any
/// queued events) on drop, also when delivery unwinds. During thread-local teardown nothing is
/// marked and the guard is inert.
struct DeliveryGuard {
    id: u64,
}

impl DeliveryGuard {
    fn enter(id: u64) -> Self {
        let _ = DELIVERING.try_with(|active| {
            active.borrow_mut().push(Delivery {
                bus: id,
                depth: 0,
                rejected: 0,
                queue: None,
            });
        });
        Self { id }
    }

    /// The next queued nested event, if any. The borrow ends before the event is returned.
    fn pop<E: 'static>(&self) -> Option<E> {
        DELIVERING
            .try_with(|active| {
                let mut active = active.borrow_mut();
                let delivery = active.iter_mut().find(|delivery| delivery.bus == self.id)?;
                let (event, depth) = delivery
                    .queue
                    .as_mut()?
                    .downcast_mut::<VecDeque<(E, usize)>>()?
                    .pop_front()?;
                delivery.depth = depth;
                Some(event)
            })
            .ok()
            .flatten()
    }
}

impl Drop for DeliveryGuard {
    fn drop(&mut self) {
        let removed = DELIVERING
            .try_with(|active| {
                let mut active = active.borrow_mut();
                let index = active.iter().rposition(|delivery| delivery.bus == self.id);
                index.map(|index| active.remove(index))
            })
            .ok()
            .flatten();
        // Dropped after the borrow ended: dropping queued events runs user `Drop` code.
        drop(removed);
    }
}

fn push_stream<E>(entry: &Entry<E>, item: E, dead: &mut Vec<u64>) {
    if let Target::Stream { channel, .. } = &entry.target
        && !channel.push(item)
    {
        dead.push(entry.id);
    }
}

struct Registry<E> {
    next_id: u64,
    /// Copy-on-write: `publish` clones the `Arc` and iterates it without the lock. A change
    /// while a snapshot is live copies the whole vector (O(n)); that is accepted by design, as
    /// it keeps `publish` to one `Arc` clone under the lock.
    entries: Arc<Vec<Entry<E>>>,
    close_listeners: Vec<CloseFn>,
}

struct Entry<E> {
    id: u64,
    target: Target<E>,
}

enum Target<E> {
    Callback(Arc<Callback<E>>),
    Stream {
        channel: Arc<Channel<E>>,
        filter: Option<EventFilter<E>>,
    },
}

impl<E> Clone for Entry<E> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            target: match &self.target {
                Target::Callback(callback) => Target::Callback(Arc::clone(callback)),
                Target::Stream { channel, filter } => Target::Stream {
                    channel: Arc::clone(channel),
                    filter: filter.clone(),
                },
            },
        }
    }
}

/// A registered callback. The handler is stored inline and unsized (last field), so the
/// registry's `Arc<Callback<E>>` reaches it through one pointer and one vtable call, without a
/// separate `Box`.
struct Callback<E, H: ?Sized = HandlerFn<E>> {
    /// Runs inside the handler's `catch_unwind`, so a panicking filter is a handler panic.
    filter: Option<EventFilter<E>>,
    on_error: Option<Box<FailureFn>>,
    handler: H,
}

impl<E: 'static> Callback<E> {
    /// Runs the handler (on bus `bus`), containing errors and panics. Never panics.
    fn invoke(&self, bus: u64, event: &E) {
        let Some(on_error) = &self.on_error else {
            match catch_unwind(AssertUnwindSafe(|| self.run(event))) {
                Ok(result) => drop_contained(result),
                Err(payload) => discard_payload(payload),
            }
            return;
        };
        let rejected_before = rejected_nested(bus);
        let failure = match catch_unwind(AssertUnwindSafe(|| self.run(event))) {
            Ok(Ok(())) => None,
            Ok(Err(error)) => Some(HandlerFailure::Error(error)),
            Err(payload) => Some(HandlerFailure::Panic(panic_text(payload))),
        };
        let rejected = rejected_nested(bus).saturating_sub(rejected_before);
        let rejected =
            (rejected > 0).then_some(HandlerFailure::NestedPublishRejected { count: rejected });
        for failure in failure.into_iter().chain(rejected) {
            // A panicking error callback must not affect the other subscribers either.
            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| on_error(failure))) {
                discard_payload(payload);
            }
        }
    }

    fn run(&self, event: &E) -> Result<(), HandlerError> {
        match &self.filter {
            Some(filter) if !filter.matches(event) => Ok(()),
            _ => (self.handler)(event),
        }
    }
}

/// The message of a caught panic: the `&str` or `String` payload, or a fixed fallback. The
/// payload is dropped through [`discard_payload`].
pub(crate) fn panic_text(payload: Box<dyn Any + Send>) -> String {
    let text = if let Some(message) = payload.downcast_ref::<&'static str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "non-string panic payload".to_owned()
    };
    discard_payload(payload);
    text
}

/// Drops a caught panic payload without letting its `Drop` unwind into the caller: the drop
/// runs inside `catch_unwind`, and the payload of a panic raised by that drop is leaked
/// (`mem::forget`) instead of being dropped in turn.
pub(crate) fn discard_payload(payload: Box<dyn Any + Send>) {
    if let Err(nested) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
        std::mem::forget(nested);
    }
}

/// Drops a value returned by user code (a handler's `Err`) without letting its `Drop` unwind.
fn drop_contained<T>(value: T) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(value))) {
        discard_payload(payload);
    }
}

impl<E> Registry<E> {
    fn new() -> Self {
        Self {
            next_id: 0,
            entries: Arc::new(Vec::new()),
            close_listeners: Vec::new(),
        }
    }
}

impl<E> Drop for Inner<E> {
    fn drop(&mut self) {
        // The last handle is gone: let stream consumers observe the end.
        let registry = self
            .registry
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        for entry in registry.entries.iter() {
            if let Target::Stream { channel, .. } = &entry.target {
                channel.seal();
            }
        }
    }
}

impl<E> Registry<E> {
    /// Ids increase and entries are appended, so `entries` is sorted by id.
    fn position(&self, id: u64) -> Option<usize> {
        self.entries
            .binary_search_by_key(&id, |entry| entry.id)
            .ok()
    }
}

impl<E: Clone + Send + Sync + 'static> Inner<E> {
    /// Appends an entry. Amortised O(1), but O(n) when a publish snapshot is live (the vector
    /// is copied on write).
    fn register(&self, target: Target<E>) -> Option<u64> {
        let mut registry = lock(&self.registry);
        if self.closed.load(Ordering::Acquire) {
            return None;
        }
        let id = registry.next_id;
        // Ids are never reused: once the counter is exhausted (2^64 - 1 registrations, not
        // reachable in practice) registration is refused and the handle is inert.
        registry.next_id = id.checked_add(1)?;
        Arc::make_mut(&mut registry.entries).push(Entry { id, target });
        Some(id)
    }

    /// Removes an entry: O(log n) lookup plus an O(n) shift, and an O(n) copy when a publish
    /// snapshot is live.
    fn remove_entry(&self, id: u64) -> bool {
        let removed = {
            let mut registry = lock(&self.registry);
            let index = registry.position(id);
            index.map(|index| Arc::make_mut(&mut registry.entries).remove(index))
        };
        // Dropped here, outside the lock: dropping a user closure may run arbitrary code.
        removed.is_some()
    }

    /// Removes every entry whose id is in `ids` (sorted ascending) under one lock, with one
    /// pass over the registry (and at most one copy-on-write). Ids no longer registered are
    /// skipped. Returns how many entries were removed.
    fn remove_entries(&self, ids: &[u64]) -> usize {
        let removed: Vec<Entry<E>> = {
            let mut registry = lock(&self.registry);
            if ids.iter().all(|id| registry.position(*id).is_none()) {
                return 0;
            }
            Arc::make_mut(&mut registry.entries)
                .extract_if(.., |entry| ids.binary_search(&entry.id).is_ok())
                .collect()
        };
        // Dropped here, outside the lock: dropping a user closure may run arbitrary code.
        removed.len()
    }

    /// The subscribers to deliver to now, or `None` when the bus is closed or has none. The
    /// closed check takes no lock.
    fn snapshot(&self) -> Option<Arc<Vec<Entry<E>>>> {
        if self.closed.load(Ordering::Acquire) {
            return None;
        }
        let registry = lock(&self.registry);
        // `close` empties the entries under the lock, so a close racing with the check above
        // leaves nothing to deliver to here.
        (!registry.entries.is_empty()).then(|| Arc::clone(&registry.entries))
    }
}

impl<E: Clone + Send + Sync + 'static> Owner for Inner<E> {
    fn remove(&self, id: u64) -> bool {
        self.remove_entry(id)
    }

    fn contains(&self, id: u64) -> bool {
        lock(&self.registry).position(id).is_some()
    }
}

impl<E: Clone + Send + Sync + 'static> Default for EventBus<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E> fmt::Debug for EventBus<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let registry = lock(&self.inner.registry);
        f.debug_struct("EventBus")
            .field("closed", &self.inner.closed.load(Ordering::Acquire))
            .field("subscriptions", &registry.entries.len())
            .finish()
    }
}

impl<E> EventBus<E> {
    /// The capacity of [`stream`](Self::stream) and [`filtered_stream`](Self::filtered_stream)
    /// (and of each side of [`partition`](Self::partition)): they keep the newest 1000 events
    /// and discard the oldest.
    pub const DEFAULT_STREAM_CAPACITY: usize = DEFAULT_CAPACITY;

    /// How many nested publishes one thread may have queued on one bus at a time. A nested
    /// publish that finds the queue full is dropped.
    pub const MAX_NESTED_EVENTS: usize = MAX_NESTED_EVENTS;

    /// How deep nested publishes may chain. The outermost event has depth 0, an event published
    /// while delivering an event of depth `d` has depth `d + 1`; one deeper than this limit is
    /// dropped. Together with [`MAX_NESTED_EVENTS`](Self::MAX_NESTED_EVENTS) this bounds both
    /// the memory and the work of one outermost `publish`, even for a callback that republishes
    /// every event it receives.
    ///
    /// The worst case is concrete: the queue is FIFO, so all events of one depth are queued at
    /// the same time before the first of them is delivered, which caps each depth at
    /// `MAX_NESTED_EVENTS` events. One outermost `publish` therefore delivers at most
    /// `MAX_NESTED_DEPTH × MAX_NESTED_EVENTS` = 64 × 1024 = 65,536 nested events, each to every
    /// subscriber. Callbacks that fan out (publish several events per event received) reach
    /// that bound quickly; there is no smaller budget per outermost publish.
    pub const MAX_NESTED_DEPTH: usize = MAX_NESTED_DEPTH;

    /// The nested publishes this bus has dropped for exceeding a limit, per reason.
    ///
    /// Counts every rejection, including those from plain [`subscribe`](Self::subscribe)
    /// callbacks and stream filters, which have no `on_error` to report to. The counters are
    /// per bus (shared by its clones), monotonic and not reset by [`close`](Self::close); the
    /// snapshot reads the two counters separately, so a concurrent rejection may show in one
    /// but not yet the other.
    ///
    /// # Examples
    ///
    /// ```
    /// use pawells_events::EventBus;
    ///
    /// let bus = EventBus::<u32>::new();
    /// let echo = bus.clone();
    /// // Republishes every event: the chain stops at the depth limit.
    /// let _subscription = bus.subscribe(move |n| {
    ///     echo.publish(n + 1);
    ///     Ok(())
    /// });
    /// bus.publish(0);
    /// assert_eq!(bus.dropped_nested().depth, 1);
    /// assert_eq!(bus.dropped_nested().total(), 1);
    /// ```
    #[must_use]
    pub fn dropped_nested(&self) -> NestedDrops {
        NestedDrops {
            depth: self.inner.dropped_depth.load(Ordering::Relaxed),
            queue: self.inner.dropped_queue.load(Ordering::Relaxed),
        }
    }
}

impl<E: Clone + Send + Sync + 'static> EventBus<E> {
    /// Creates an empty, open bus.
    ///
    /// # Examples
    ///
    /// ```
    /// use pawells_events::EventBus;
    ///
    /// let bus = EventBus::<u32>::new();
    /// assert!(!bus.is_closed());
    /// assert_eq!(bus.subscription_count(), 0);
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                id: NEXT_BUS_ID.fetch_add(1, Ordering::Relaxed),
                closed: AtomicBool::new(false),
                registry: Mutex::new(Registry::new()),
                dropped_depth: AtomicU64::new(0),
                dropped_queue: AtomicU64::new(0),
            }),
        }
    }

    /// Delivers `event` to every subscriber. Does nothing once the bus is closed.
    ///
    /// The closed check takes no lock; taking the subscriber snapshot takes the registry lock
    /// briefly (one `Arc` clone), and a publish to a bus without subscribers returns after it.
    ///
    /// Callbacks run first, inline and in subscription order; then the event (or a clone of
    /// it) is enqueued on each accepting stream: every accepting stream but the last receives
    /// an `E::clone`, the last one receives the event itself. See the
    /// [type-level docs](EventBus) for the failure rules.
    ///
    /// Nested publishes made from a callback (or filter) on the same bus are queued and
    /// delivered after the current event has reached every subscriber, so all subscribers see
    /// events in publish order. The outermost `publish` on the thread returns once the queue
    /// is drained. A publish to a different bus is delivered synchronously.
    ///
    /// Nested publishes are limited per thread and bus: at most
    /// [`MAX_NESTED_EVENTS`](Self::MAX_NESTED_EVENTS) queued at once and a chain at most
    /// [`MAX_NESTED_DEPTH`](Self::MAX_NESTED_DEPTH) deep. A nested publish over a limit is
    /// dropped; when it was made by a callback that has an `on_error`, that callback receives
    /// [`HandlerFailure::NestedPublishRejected`] after the handler returns. A rejected publish
    /// from a stream filter is dropped silently. In the worst case (callbacks that fan out) one
    /// outermost `publish` delivers `MAX_NESTED_DEPTH × MAX_NESTED_EVENTS` = 65,536 nested
    /// events to every subscriber before it returns; see
    /// [`MAX_NESTED_DEPTH`](Self::MAX_NESTED_DEPTH).
    ///
    /// A panic from `E::clone` unwinds out of `publish`: streams later in the subscription
    /// order do not receive that event, queued nested events are discarded, and the bus stays
    /// consistent, so later publishes work. The same holds for a panic from `E::drop` while
    /// `publish` drops an event (a stream at capacity with [`DropPolicy::DropOldest`] or
    /// [`DropPolicy::DropNewest`] discarding one, a sealed stream refusing one, or a rejected
    /// nested publish): it unwinds out of `publish` and the streams not yet fed miss the event.
    ///
    /// # Examples
    ///
    /// ```
    /// use pawells_events::EventBus;
    /// use futures_util::{FutureExt, StreamExt};
    ///
    /// let bus = EventBus::new();
    /// let mut stream = bus.stream();
    /// bus.publish(7);
    /// assert_eq!(stream.next().now_or_never(), Some(Some(7)));
    /// ```
    pub fn publish(&self, event: E) {
        let id = self.inner.id;
        let event = match enqueue_if_delivering(id, event) {
            Nested::Deliver(event) => event,
            Nested::Queued => return,
            Nested::Rejected(event, too_deep) => {
                let counter = if too_deep {
                    &self.inner.dropped_depth
                } else {
                    &self.inner.dropped_queue
                };
                counter.fetch_add(1, Ordering::Relaxed);
                // Dropped here, after the thread-local borrow ended: `Drop` may be user code.
                drop(event);
                return;
            }
        };
        // Without subscribers (or once closed) there is nothing to deliver and no callback can
        // publish a nested event: skip the thread-local bookkeeping.
        let Some(snapshot) = self.inner.snapshot() else {
            return;
        };
        let guard = DeliveryGuard::enter(id);
        self.deliver(snapshot, event);
        while let Some(next) = guard.pop::<E>() {
            // Re-checked per queued event: a closed bus drops it.
            if let Some(snapshot) = self.inner.snapshot() {
                self.deliver(snapshot, next);
            }
        }
    }

    /// Delivers one event to a snapshot of subscribers.
    fn deliver(&self, snapshot: Arc<Vec<Entry<E>>>, event: E) {
        for entry in snapshot.iter() {
            if let Target::Callback(callback) = &entry.target {
                callback.invoke(self.inner.id, &event);
            }
        }

        // Each filter runs exactly once. The accepting stream seen last receives the event
        // itself; every earlier accepting stream receives a clone, pushed once the next
        // accepting stream is known.
        let mut dead = Vec::new();
        let mut held: Option<&Entry<E>> = None;
        for entry in snapshot.iter() {
            let Target::Stream { filter, .. } = &entry.target else {
                continue;
            };
            if let Some(filter) = filter
                && !matches_contained(filter, &event)
            {
                continue;
            }
            if let Some(previous) = held.replace(entry) {
                push_stream(previous, event.clone(), &mut dead);
            }
        }
        if let Some(last) = held {
            push_stream(last, event, &mut dead);
        }
        // Holding the last reference (the bus was closed or the entries were removed while
        // this event was delivered), this publish drops the subscribers: each one on its own
        // inside `catch_unwind`, like `close`, so a panicking `Drop` of user values neither
        // unwinds out of `publish` nor skips the other entries. The panic is discarded:
        // `close` has already returned and there is no caller to report it to.
        if let Some(entries) = Arc::into_inner(snapshot) {
            for entry in entries {
                drop_contained(entry);
            }
        }
        if !dead.is_empty() {
            // Ids come from the snapshot, which is sorted by id.
            self.inner.remove_entries(&dead);
        }
    }

    /// Subscribes a callback. Failures of the callback are dropped; see
    /// [`subscribe_with`](Self::subscribe_with) to observe them.
    ///
    /// The callback runs inline on the publisher's thread. On a closed bus nothing is
    /// registered and the returned subscription is inactive.
    ///
    /// # Examples
    ///
    /// ```
    /// use pawells_events::EventBus;
    ///
    /// let bus = EventBus::new();
    /// let subscription = bus.subscribe(|event: &String| {
    ///     let _length: usize = event.parse::<usize>()?; // `?` converts into `HandlerError`
    ///     Ok(())
    /// });
    /// bus.publish("not a number".to_owned()); // the error is dropped; nothing else happens
    /// subscription.unsubscribe();
    /// ```
    pub fn subscribe<H>(&self, handler: H) -> Subscription
    where
        H: Fn(&E) -> Result<(), HandlerError> + Send + Sync + 'static,
    {
        self.add_callback(handler, None, None)
    }

    /// Subscribes a callback together with an `on_error` callback that receives every
    /// [`HandlerFailure`] (returned errors and panics) of the handler.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::{Arc, Mutex};
    /// use pawells_events::EventBus;
    ///
    /// let bus = EventBus::new();
    /// let failures = Arc::new(Mutex::new(Vec::new()));
    /// let sink = Arc::clone(&failures);
    ///
    /// let _subscription = bus.subscribe_with(
    ///     |_: &u32| Err("rejected".into()),
    ///     move |failure| sink.lock().unwrap().push(failure.to_string()),
    /// );
    /// bus.publish(1);
    ///
    /// assert_eq!(failures.lock().unwrap().len(), 1);
    /// ```
    pub fn subscribe_with<H, F>(&self, handler: H, on_error: F) -> Subscription
    where
        H: Fn(&E) -> Result<(), HandlerError> + Send + Sync + 'static,
        F: Fn(HandlerFailure) + Send + Sync + 'static,
    {
        self.add_callback(handler, Some(Box::new(on_error)), None)
    }

    /// Like [`subscribe`](Self::subscribe), but the handler only sees events that pass
    /// `filter`. A panicking filter counts as a handler panic.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::atomic::{AtomicUsize, Ordering};
    /// use std::sync::Arc;
    /// use pawells_events::{EventBus, EventFilter};
    ///
    /// let bus = EventBus::new();
    /// let count = Arc::new(AtomicUsize::new(0));
    /// let counter = Arc::clone(&count);
    /// let _subscription = bus.subscribe_filtered(EventFilter::new(|n: &u32| *n > 1), move |_| {
    ///     counter.fetch_add(1, Ordering::SeqCst);
    ///     Ok(())
    /// });
    /// bus.publish(1);
    /// bus.publish(2);
    /// assert_eq!(count.load(Ordering::SeqCst), 1);
    /// ```
    pub fn subscribe_filtered<H>(&self, filter: EventFilter<E>, handler: H) -> Subscription
    where
        H: Fn(&E) -> Result<(), HandlerError> + Send + Sync + 'static,
    {
        self.add_callback(handler, None, Some(filter))
    }

    /// Like [`subscribe_with`](Self::subscribe_with), with a filter.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::atomic::{AtomicUsize, Ordering};
    /// use std::sync::Arc;
    /// use pawells_events::{EventBus, EventFilter};
    ///
    /// let bus = EventBus::new();
    /// let failures = Arc::new(AtomicUsize::new(0));
    /// let counter = Arc::clone(&failures);
    /// let _subscription = bus.subscribe_filtered_with(
    ///     EventFilter::new(|n: &u32| *n >= 10),
    ///     |_| Err("too big".into()),
    ///     move |_| {
    ///         counter.fetch_add(1, Ordering::SeqCst);
    ///     },
    /// );
    /// bus.publish(1); // filtered out: the handler does not run
    /// bus.publish(10);
    /// assert_eq!(failures.load(Ordering::SeqCst), 1);
    /// ```
    pub fn subscribe_filtered_with<H, F>(
        &self,
        filter: EventFilter<E>,
        handler: H,
        on_error: F,
    ) -> Subscription
    where
        H: Fn(&E) -> Result<(), HandlerError> + Send + Sync + 'static,
        F: Fn(HandlerFailure) + Send + Sync + 'static,
    {
        self.add_callback(handler, Some(Box::new(on_error)), Some(filter))
    }

    pub(crate) fn add_callback<H>(
        &self,
        handler: H,
        on_error: Option<Box<FailureFn>>,
        filter: Option<EventFilter<E>>,
    ) -> Subscription
    where
        H: Fn(&E) -> Result<(), HandlerError> + Send + Sync + 'static,
    {
        let callback: Arc<Callback<E>> = Arc::new(Callback {
            filter,
            on_error,
            handler,
        });
        match self.inner.register(Target::Callback(callback)) {
            Some(id) => Subscription::new(self.registration(id)),
            None => Subscription::new(Registration::inert()),
        }
    }

    fn registration(&self, id: u64) -> Registration {
        let owner: Weak<dyn Owner> = Arc::<Inner<E>>::downgrade(&self.inner);
        Registration::new(id, owner)
    }

    fn open_stream(
        &self,
        filter: Option<EventFilter<E>>,
        capacity: Option<usize>,
        overflow: Overflow,
    ) -> (Arc<Channel<E>>, Registration) {
        let channel = Arc::new(Channel::new(capacity, overflow));
        let target = Target::Stream {
            channel: Arc::clone(&channel),
            filter,
        };
        match self.inner.register(target) {
            Some(id) => (channel, self.registration(id)),
            None => {
                channel.seal();
                (channel, Registration::inert())
            }
        }
    }

    /// A stream of every event published from now on, bounded to
    /// [`DEFAULT_STREAM_CAPACITY`](Self::DEFAULT_STREAM_CAPACITY) events with
    /// [`DropPolicy::DropOldest`].
    ///
    /// Streams are eager: events queue up whether or not the stream is polled. A consumer that
    /// falls more than the capacity behind loses the oldest events, counted by
    /// [`EventStream::dropped`]. Use [`bounded_stream`](Self::bounded_stream) to choose the
    /// capacity and policy, [`strict_stream`](Self::strict_stream) to be told about a loss, or
    /// [`unbounded_stream`](Self::unbounded_stream) to never lose an event at the cost of
    /// unbounded memory. On a closed bus the stream is already ended.
    pub fn stream(&self) -> EventStream<E> {
        let (channel, registration) =
            self.open_stream(None, Some(DEFAULT_CAPACITY), Overflow::DropOldest);
        EventStream::new(channel, registration)
    }

    /// A stream of every event published from now on, with an **unbounded** queue.
    ///
    /// Nothing is ever dropped, so a consumer slower than the publishers grows the queue (and
    /// memory) without limit. Use it only when the consumer is known to keep up or the event
    /// count is bounded by other means; [`EventStream::len`] reports the backlog, so a caller
    /// can watch it and close the stream when it grows past a limit of its own.
    ///
    /// # Examples
    ///
    /// ```
    /// use pawells_events::EventBus;
    ///
    /// let bus = EventBus::new();
    /// let mut stream = bus.unbounded_stream();
    /// for n in 0..5_000 {
    ///     bus.publish(n);
    /// }
    /// assert_eq!(stream.len(), 5_000); // nothing dropped
    /// assert_eq!(stream.dropped(), 0);
    /// assert_eq!(stream.try_next(), Some(0));
    /// ```
    pub fn unbounded_stream(&self) -> EventStream<E> {
        let (channel, registration) = self.open_stream(None, None, Overflow::DropOldest);
        EventStream::new(channel, registration)
    }

    /// An unbounded stream of the events that pass `filter`; see
    /// [`unbounded_stream`](Self::unbounded_stream).
    ///
    /// # Examples
    ///
    /// ```
    /// use pawells_events::{EventBus, EventFilter};
    ///
    /// let bus = EventBus::new();
    /// let mut odd = bus.unbounded_filtered_stream(EventFilter::new(|n: &u32| n % 2 == 1));
    /// for n in 0..4 {
    ///     bus.publish(n);
    /// }
    /// assert_eq!(odd.drain(), [1, 3]);
    /// ```
    pub fn unbounded_filtered_stream(&self, filter: EventFilter<E>) -> EventStream<E> {
        let (channel, registration) = self.open_stream(Some(filter), None, Overflow::DropOldest);
        EventStream::new(channel, registration)
    }

    /// A stream of the events that pass `filter`, bounded like [`stream`](Self::stream).
    /// Events the filter rejects never occupy the queue.
    ///
    /// # Examples
    ///
    /// ```
    /// use pawells_events::{EventBus, EventFilter};
    /// use futures_util::{FutureExt, StreamExt};
    ///
    /// let bus = EventBus::new();
    /// let mut evens = bus.filtered_stream(EventFilter::new(|n: &u32| n.is_multiple_of(2)));
    /// for n in 1..=4 {
    ///     bus.publish(n);
    /// }
    /// assert_eq!(evens.next().now_or_never(), Some(Some(2)));
    /// assert_eq!(evens.next().now_or_never(), Some(Some(4)));
    /// ```
    pub fn filtered_stream(&self, filter: EventFilter<E>) -> EventStream<E> {
        let (channel, registration) =
            self.open_stream(Some(filter), Some(DEFAULT_CAPACITY), Overflow::DropOldest);
        EventStream::new(channel, registration)
    }

    /// A stream that holds at most `capacity` events; `policy` decides which event is
    /// discarded when it is full. [`EventStream::dropped`] counts the discarded events.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use pawells_events::{DropPolicy, EventBus};
    /// use futures_util::{FutureExt, StreamExt};
    ///
    /// let bus = EventBus::new();
    /// let capacity = NonZeroUsize::new(2).unwrap();
    /// let mut stream = bus.bounded_stream(capacity, DropPolicy::DropOldest);
    /// for n in 1..=3 {
    ///     bus.publish(n);
    /// }
    /// assert_eq!(stream.dropped(), 1);
    /// assert_eq!(stream.next().now_or_never(), Some(Some(2)));
    /// assert_eq!(stream.next().now_or_never(), Some(Some(3)));
    /// ```
    pub fn bounded_stream(&self, capacity: NonZeroUsize, policy: DropPolicy) -> EventStream<E> {
        let (channel, registration) =
            self.open_stream(None, Some(capacity.get()), policy.overflow());
        EventStream::new(channel, registration)
    }

    /// A bounded stream of the events that pass `filter`. Events the filter rejects never
    /// occupy the queue and are not counted as dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use pawells_events::{DropPolicy, EventBus, EventFilter};
    ///
    /// let bus = EventBus::new();
    /// let capacity = NonZeroUsize::new(2).unwrap();
    /// let mut big = bus.bounded_filtered_stream(
    ///     EventFilter::new(|n: &u32| *n >= 10),
    ///     capacity,
    ///     DropPolicy::DropNewest,
    /// );
    /// for n in [1, 10, 2, 20, 30] {
    ///     bus.publish(n);
    /// }
    /// assert_eq!(big.dropped(), 1); // 30 found the queue full; 1 and 2 were never queued
    /// assert_eq!(big.drain(), [10, 20]);
    /// ```
    pub fn bounded_filtered_stream(
        &self,
        filter: EventFilter<E>,
        capacity: NonZeroUsize,
        policy: DropPolicy,
    ) -> EventStream<E> {
        let (channel, registration) =
            self.open_stream(Some(filter), Some(capacity.get()), policy.overflow());
        EventStream::new(channel, registration)
    }

    /// A bounded stream that reports overflow: when it is full the incoming event is
    /// discarded, the stream delivers what was queued, then one
    /// [`BufferOverflowError`](crate::BufferOverflowError), then ends and unsubscribes.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use pawells_events::EventBus;
    ///
    /// let bus = EventBus::new();
    /// let mut strict = bus.strict_stream(NonZeroUsize::new(1).unwrap());
    /// bus.publish(1);
    /// bus.publish(2); // overflows: discarded, the stream unsubscribes
    /// assert_eq!(bus.subscription_count(), 0);
    ///
    /// assert_eq!(strict.try_next().and_then(Result::ok), Some(1));
    /// let overflow = strict.try_next().and_then(Result::err);
    /// assert_eq!(overflow.map(|error| error.capacity), Some(1));
    /// assert!(strict.is_ended());
    /// ```
    pub fn strict_stream(&self, capacity: NonZeroUsize) -> StrictEventStream<E> {
        let (channel, registration) = self.open_stream(None, Some(capacity.get()), Overflow::Fail);
        StrictEventStream::new(channel, registration)
    }

    /// Registers a listener that runs once when the bus closes, or immediately if it already
    /// has. Listeners run in registration order. A panic from a listener registered on an
    /// open bus is contained and reported by [`close`](Self::close); a listener that runs
    /// immediately panics into the caller of `on_close`; the bus is not affected by that
    /// panic (no lock is held while the listener runs).
    ///
    /// There is no limit on the number of listeners and no way to remove one: each listener
    /// is kept until [`close`](Self::close) runs it (or the last handle is dropped).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::atomic::{AtomicBool, Ordering};
    /// use std::sync::Arc;
    /// use pawells_events::EventBus;
    ///
    /// let bus = EventBus::<u32>::new();
    /// let closed = Arc::new(AtomicBool::new(false));
    /// let flag = Arc::clone(&closed);
    /// bus.on_close(move || flag.store(true, Ordering::SeqCst));
    ///
    /// bus.close().unwrap();
    /// assert!(closed.load(Ordering::SeqCst));
    /// ```
    pub fn on_close<F>(&self, listener: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let mut registry = lock(&self.inner.registry);
        if self.inner.closed.load(Ordering::Acquire) {
            drop(registry);
            listener();
        } else {
            registry.close_listeners.push(Box::new(listener));
        }
    }

    /// Closes the bus. Idempotent: the first call does the work, later calls return `Ok(())`
    /// and run nothing.
    ///
    /// Closing ends every stream (events already queued are still delivered first), clears
    /// all subscriptions, then runs each [`on_close`](Self::on_close) listener exactly once.
    /// Every listener runs even if an earlier one panics, and even if dropping a cleared
    /// subscriber (the `Drop` of a callback's captured values) panics: each subscriber is
    /// dropped inside `catch_unwind`. While a `publish` in flight still holds its subscriber
    /// snapshot, that publish drops the subscribers when it finishes instead, also each inside
    /// `catch_unwind`; a panic from such a `Drop` is then discarded (it is not in the
    /// [`CloseError`] and does not unwind out of that `publish`). After closing, a new
    /// `publish` does nothing and new subscriptions and streams are inert.
    ///
    /// A call that races with the first one returns `Ok(())` without waiting for it. Any
    /// holder of a handle may close the bus.
    ///
    /// `close` does not wait for publishes already in flight. A `publish` on another thread
    /// that took its subscriber snapshot before the bus was closed keeps delivering that event
    /// to the snapshot, so callbacks may still run after `close` returns (streams are sealed and
    /// ignore it). Its queued nested events are dropped. To be sure no callback runs any more,
    /// stop the publishers before closing.
    ///
    /// # Errors
    ///
    /// Returns a [`CloseError`] when dropping a cleared subscriber panicked or an `on_close`
    /// listener panicked; its `failures` hold one message per panic, the subscriber drops
    /// (prefixed `subscriber drop panicked: `) first, then the listeners in registration
    /// order. The bus is closed regardless, and every listener has run.
    ///
    /// # Examples
    ///
    /// ```
    /// use pawells_events::EventBus;
    /// use futures_util::{FutureExt, StreamExt};
    ///
    /// let bus = EventBus::new();
    /// let mut stream = bus.stream();
    /// bus.publish(1);
    ///
    /// bus.close().unwrap();
    /// bus.close().unwrap(); // idempotent
    ///
    /// assert_eq!(stream.next().now_or_never(), Some(Some(1))); // queued event survives
    /// assert_eq!(stream.next().now_or_never(), Some(None)); // then the end
    /// bus.publish(2); // no-op
    /// assert!(bus.is_closed());
    /// ```
    pub fn close(&self) -> Result<(), CloseError> {
        let (entries, listeners) = {
            let mut registry = lock(&self.inner.registry);
            if self.inner.closed.load(Ordering::Acquire) {
                return Ok(());
            }
            self.inner.closed.store(true, Ordering::Release);
            (
                std::mem::replace(&mut registry.entries, Arc::new(Vec::new())),
                std::mem::take(&mut registry.close_listeners),
            )
        };

        for entry in entries.iter() {
            if let Target::Stream { channel, .. } = &entry.target {
                channel.seal();
            }
        }

        let mut failures = Vec::new();
        // Each entry is dropped on its own so that a panicking `Drop` of user values can
        // neither skip the listeners nor the other entries. `Arc::into_inner` hands the
        // entries to exactly one of the racing droppers: either close gets them here and
        // drops each one under `catch_unwind`, or an in-flight publish holds the last
        // reference and drops them, each under `catch_unwind`, when it finishes, and close
        // runs no user code. (A failed `Arc::try_unwrap` would return an `Arc` whose drop could
        // become the last one if the publisher let go in between, dropping every entry here
        // unguarded.)
        if let Some(entries) = Arc::into_inner(entries) {
            for entry in entries {
                if let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(entry))) {
                    failures.push(format!("subscriber drop panicked: {}", panic_text(payload)));
                }
            }
        }

        for listener in listeners {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(listener)) {
                failures.push(panic_text(payload));
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(CloseError { failures })
        }
    }

    /// Whether [`close`](Self::close) has been called.
    ///
    /// # Examples
    ///
    /// ```
    /// use pawells_events::EventBus;
    ///
    /// let bus = EventBus::<u32>::new();
    /// let other = bus.clone();
    /// bus.close().unwrap();
    /// assert!(other.is_closed()); // clones share the state
    /// ```
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// The number of registered callbacks plus live streams.
    ///
    /// # Examples
    ///
    /// ```
    /// use pawells_events::EventBus;
    ///
    /// let bus = EventBus::<u32>::new();
    /// let subscription = bus.subscribe(|_| Ok(()));
    /// let stream = bus.stream();
    /// assert_eq!(bus.subscription_count(), 2);
    /// drop(stream);
    /// subscription.unsubscribe();
    /// assert_eq!(bus.subscription_count(), 0);
    /// ```
    #[must_use]
    pub fn subscription_count(&self) -> usize {
        lock(&self.inner.registry).entries.len()
    }
}

/// Stream filters run inside `publish`, outside any handler isolation: a panicking filter
/// rejects the event instead of unwinding into the publisher. `catch_unwind` costs nothing
/// on the non-panicking path beyond preventing some inlining.
fn matches_contained<E: 'static>(filter: &EventFilter<E>, event: &E) -> bool {
    match catch_unwind(AssertUnwindSafe(|| filter.matches(event))) {
        Ok(matches) => matches,
        Err(payload) => {
            discard_payload(payload);
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;
    use std::sync::atomic::AtomicUsize;

    type Log = Arc<Mutex<Vec<String>>>;

    fn log() -> Log {
        Arc::new(Mutex::new(Vec::new()))
    }

    fn recorder(
        log: &Log,
        name: &'static str,
    ) -> impl Fn(&u32) -> Result<(), HandlerError> + Send + Sync + use<> {
        let log = Arc::clone(log);
        move |event: &u32| {
            lock(&log).push(format!("{name}:{event}"));
            Ok(())
        }
    }

    fn entries(log: &Log) -> Vec<String> {
        lock(log).clone()
    }

    #[test]
    fn delivers_to_every_subscriber_in_subscription_order() {
        let bus = EventBus::new();
        let log = log();
        let _a = bus.subscribe(recorder(&log, "a"));
        let _b = bus.subscribe(recorder(&log, "b"));
        bus.publish(1);
        bus.publish(2);
        assert_eq!(entries(&log), ["a:1", "b:1", "a:2", "b:2"]);
    }

    #[test]
    fn publish_without_subscribers_is_a_no_op() {
        let bus = EventBus::<u32>::new();
        bus.publish(1);
        assert_eq!(bus.subscription_count(), 0);
    }

    #[test]
    fn unsubscribed_callbacks_stop_receiving() {
        let bus = EventBus::new();
        let log = log();
        let a = bus.subscribe(recorder(&log, "a"));
        let _b = bus.subscribe(recorder(&log, "b"));
        bus.publish(1);
        a.unsubscribe();
        bus.publish(2);
        assert_eq!(entries(&log), ["a:1", "b:1", "b:2"]);
        assert_eq!(bus.subscription_count(), 1);
    }

    #[test]
    fn dropping_a_subscription_unsubscribes_and_forget_keeps_it() {
        let bus = EventBus::new();
        let log = log();
        drop(bus.subscribe(recorder(&log, "dropped")));
        bus.subscribe(recorder(&log, "kept")).forget();
        bus.publish(1);
        assert_eq!(entries(&log), ["kept:1"]);
        assert_eq!(bus.subscription_count(), 1);
    }

    #[test]
    fn unsubscribing_twice_or_after_close_is_harmless() {
        let bus = EventBus::<u32>::new();
        let subscription = bus.subscribe(|_| Ok(()));
        assert!(subscription.is_active());
        // The first registration of a bus has id 0.
        assert!(bus.inner.remove_entry(0));
        assert!(!bus.inner.remove_entry(0));
        assert!(!subscription.is_active());
        subscription.unsubscribe();

        let late = bus.subscribe(|_| Ok(()));
        bus.close().unwrap();
        assert!(!late.is_active());
        late.unsubscribe();
        assert_eq!(bus.subscription_count(), 0);
    }

    #[test]
    fn subscription_does_not_keep_the_bus_alive() {
        let bus = EventBus::<u32>::new();
        let subscription = bus.subscribe(|_| Ok(()));
        drop(bus);
        assert!(!subscription.is_active());
    }

    #[test]
    fn one_failing_subscriber_does_not_block_the_others() {
        let bus = EventBus::new();
        let log = log();
        let _a = bus.subscribe(|_: &u32| Err("nope".into()));
        let _b = bus.subscribe(|_: &u32| -> Result<(), HandlerError> { panic!("kaboom") });
        let _c = bus.subscribe(recorder(&log, "c"));
        bus.publish(1);
        assert_eq!(entries(&log), ["c:1"]);
    }

    #[test]
    fn failures_are_routed_to_on_error() {
        let bus = EventBus::new();
        let failures = log();
        let sink = Arc::clone(&failures);
        let _s = bus.subscribe_with(
            |event: &u32| {
                if *event == 1 {
                    Err("bad".into())
                } else if *event == 2 {
                    panic!("worse")
                } else {
                    Ok(())
                }
            },
            move |failure| {
                let text = match &failure {
                    HandlerFailure::Error(error) => format!("error:{error}"),
                    HandlerFailure::Panic(message) => format!("panic:{message}"),
                    other => other.to_string(),
                };
                lock(&sink).push(text);
            },
        );
        bus.publish(1);
        bus.publish(2);
        bus.publish(3);
        assert_eq!(entries(&failures), ["error:bad", "panic:worse"]);
    }

    #[test]
    fn a_panicking_on_error_is_contained() {
        let bus = EventBus::new();
        let log = log();
        let _a = bus.subscribe_with(|_: &u32| Err("x".into()), |_| panic!("on_error exploded"));
        let _b = bus.subscribe(recorder(&log, "b"));
        bus.publish(1);
        bus.publish(2);
        assert_eq!(entries(&log), ["b:1", "b:2"]);
    }

    #[test]
    fn callbacks_may_reenter_the_bus() {
        let bus = EventBus::new();
        let log = log();
        let inner_bus = bus.clone();
        let inner_log = Arc::clone(&log);
        let _reentrant = bus.subscribe(move |event: &u32| {
            if *event == 0 {
                inner_bus.publish(1);
                inner_bus.subscribe(recorder(&inner_log, "late")).forget();
            }
            lock(&inner_log).push(format!("r:{event}"));
            Ok(())
        });
        bus.publish(0);
        bus.publish(2);
        assert_eq!(entries(&log), ["r:0", "r:1", "late:1", "r:2", "late:2"]);
    }

    fn drain(stream: &mut EventStream<u32>) -> Vec<u32> {
        let mut out = Vec::new();
        while let Some(Some(n)) = stream.next().now_or_never() {
            out.push(n);
        }
        out
    }

    #[test]
    fn nested_publish_is_delivered_after_the_current_event_to_everyone() {
        let bus = EventBus::new();
        let log = log();
        let nested = bus.clone();
        let _first = bus.subscribe(move |event: &u32| {
            if *event == 1 {
                nested.publish(2);
            }
            Ok(())
        });
        let _later = bus.subscribe(recorder(&log, "later"));
        let mut stream = bus.stream();
        bus.publish(1);
        assert_eq!(drain(&mut stream), [1, 2]);
        assert_eq!(entries(&log), ["later:1", "later:2"]);
    }

    #[test]
    fn nested_publishes_are_delivered_in_fifo_order() {
        let bus = EventBus::new();
        let nested = bus.clone();
        let _fan_out = bus.subscribe(move |event: &u32| {
            match *event {
                1 => {
                    nested.publish(2);
                    nested.publish(5);
                }
                2 => nested.publish(3),
                _ => {}
            }
            Ok(())
        });
        let log = log();
        let _later = bus.subscribe(recorder(&log, "n"));
        let mut stream = bus.stream();
        bus.publish(1);
        assert_eq!(drain(&mut stream), [1, 2, 5, 3]);
        assert_eq!(entries(&log), ["n:1", "n:2", "n:5", "n:3"]);
    }

    #[test]
    fn publishing_to_another_bus_is_synchronous() {
        let first = EventBus::<u32>::new();
        let second = EventBus::<u32>::new();
        let log = log();
        let _second_sink = second.subscribe(recorder(&log, "second"));
        let (target, sink) = (second.clone(), Arc::clone(&log));
        let _first_sink = first.subscribe(move |_: &u32| {
            lock(&sink).push("start".to_owned());
            target.publish(9);
            lock(&sink).push("end".to_owned());
            Ok(())
        });
        first.publish(1);
        assert_eq!(entries(&log), ["start", "second:9", "end"]);
    }

    #[test]
    fn concurrent_publishers_do_not_cross_contaminate() {
        let bus = EventBus::<u32>::new();
        let nested = bus.clone();
        let _pairing = bus.subscribe(move |event: &u32| {
            if event.is_multiple_of(1_000) {
                nested.publish(event + 1);
            }
            Ok(())
        });
        let mut stream = bus.stream();
        std::thread::scope(|scope| {
            for thread in 1..=2_u32 {
                let bus = bus.clone();
                scope.spawn(move || {
                    for _ in 0..200 {
                        bus.publish(thread * 1_000);
                    }
                });
            }
        });
        let seen = drain(&mut stream);
        assert_eq!(seen.len(), 800);
        for thread in 1..=2_u32 {
            let own: Vec<u32> = seen
                .iter()
                .copied()
                .filter(|event| event / 1_000 == thread)
                .collect();
            let expected: Vec<u32> = (0..200)
                .flat_map(|_| [thread * 1_000, thread * 1_000 + 1])
                .collect();
            assert_eq!(own, expected);
        }
    }

    #[test]
    fn a_clone_panic_unwinds_and_later_publishes_still_work() {
        struct Bomb(bool);
        impl Clone for Bomb {
            fn clone(&self) -> Self {
                assert!(!self.0, "clone exploded");
                Self(self.0)
            }
        }

        let bus = EventBus::new();
        let mut first = bus.stream();
        let second = bus.stream();
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| bus.publish(Bomb(true))));
        assert!(result.is_err());
        assert_eq!((first.len(), second.len()), (0, 0));

        bus.publish(Bomb(false));
        assert_eq!((first.len(), second.len()), (1, 1));
        assert!(first.next().now_or_never().is_some());
    }

    #[test]
    fn closing_inside_a_callback_drops_queued_nested_events() {
        let bus = EventBus::new();
        let handle = bus.clone();
        let _closer = bus.subscribe(move |event: &u32| {
            if *event == 1 {
                handle.publish(2);
                handle.close().map_err(Into::into)
            } else {
                Ok(())
            }
        });
        let log = log();
        let _later = bus.subscribe(recorder(&log, "later"));
        let mut stream = bus.stream();
        bus.publish(1);
        assert!(bus.is_closed());
        // The callback closed the bus before the stream was fed, and the queued `2` is dropped.
        assert_eq!(entries(&log), ["later:1"]);
        assert_eq!(stream.next().now_or_never(), Some(None));
    }

    #[test]
    fn on_error_still_runs_for_callbacks_that_publish_nested_events() {
        let bus = EventBus::new();
        let failures = log();
        let (sink, nested) = (Arc::clone(&failures), bus.clone());
        let _failing = bus.subscribe_with(
            move |event: &u32| {
                if *event == 1 {
                    nested.publish(2);
                    Err("bad".into())
                } else {
                    Ok(())
                }
            },
            move |failure| lock(&sink).push(failure.to_string()),
        );
        let mut stream = bus.stream();
        bus.publish(1);
        assert_eq!(entries(&failures), ["handler returned an error: bad"]);
        assert_eq!(drain(&mut stream), [1, 2]);
    }

    #[derive(Debug)]
    struct Counted(Arc<AtomicUsize>);

    impl Clone for Counted {
        fn clone(&self) -> Self {
            self.0.fetch_add(1, Ordering::SeqCst);
            Self(Arc::clone(&self.0))
        }
    }

    #[test]
    fn the_event_moves_into_the_last_accepting_stream() {
        let clones = Arc::new(AtomicUsize::new(0));
        let event = || Counted(Arc::clone(&clones));

        let bus = EventBus::new();
        let _accepting = bus.stream();
        let _rejecting = bus.filtered_stream(EventFilter::never());
        bus.publish(event());
        assert_eq!(clones.load(Ordering::SeqCst), 0);

        let bus = EventBus::new();
        let _a = bus.stream();
        let _rejecting = bus.filtered_stream(EventFilter::never());
        let _b = bus.stream();
        bus.publish(event());
        assert_eq!(clones.load(Ordering::SeqCst), 1);

        let bus = EventBus::new();
        let _only_rejecting = bus.filtered_stream(EventFilter::never());
        bus.publish(event());
        assert_eq!(clones.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn each_stream_filter_runs_once_per_publish() {
        let bus = EventBus::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let _a = bus.filtered_stream(EventFilter::new(move |_: &u32| {
            counter.fetch_add(1, Ordering::SeqCst);
            true
        }));
        let counter = Arc::clone(&calls);
        let _b = bus.filtered_stream(EventFilter::new(move |_: &u32| {
            counter.fetch_add(1, Ordering::SeqCst);
            true
        }));
        bus.publish(1);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn a_callback_may_unsubscribe_itself_and_close_the_bus() {
        let bus = EventBus::new();
        let count = Arc::new(AtomicUsize::new(0));
        let slot: Arc<Mutex<Option<Subscription>>> = Arc::new(Mutex::new(None));
        let (counter, own) = (Arc::clone(&count), Arc::clone(&slot));
        let subscription = bus.subscribe(move |_: &u32| {
            counter.fetch_add(1, Ordering::SeqCst);
            if let Some(me) = lock(&own).take() {
                me.unsubscribe();
            }
            Ok(())
        });
        *lock(&slot) = Some(subscription);
        bus.publish(1);
        bus.publish(2);
        assert_eq!(count.load(Ordering::SeqCst), 1);

        let closer = bus.clone();
        bus.subscribe(move |_| closer.close().map_err(Into::into))
            .forget();
        bus.publish(3);
        assert!(bus.is_closed());
    }

    #[test]
    fn filtered_callbacks_only_see_matching_events() {
        let bus = EventBus::new();
        let log = log();
        let _s = bus.subscribe_filtered(
            EventFilter::new(|n: &u32| n.is_multiple_of(2)),
            recorder(&log, "even"),
        );
        for n in 1..=4 {
            bus.publish(n);
        }
        assert_eq!(entries(&log), ["even:2", "even:4"]);
    }

    #[test]
    fn a_panicking_filter_is_contained() {
        let bus = EventBus::new();
        let seen = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&seen);
        let _s = bus.subscribe_filtered(
            EventFilter::new(|_: &u32| -> bool { panic!("filter") }),
            move |_| {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        );
        let mut stream =
            bus.filtered_stream(EventFilter::new(|_: &u32| -> bool { panic!("filter") }));
        bus.publish(1);
        assert_eq!(seen.load(Ordering::SeqCst), 0);
        assert!(stream.is_empty());
        stream.close();
    }

    #[test]
    fn close_is_idempotent_and_runs_listeners_once_in_order() {
        let bus = EventBus::<u32>::new();
        let log = log();
        for name in ["first", "second"] {
            let sink = Arc::clone(&log);
            bus.on_close(move || lock(&sink).push(name.to_owned()));
        }
        assert!(bus.close().is_ok());
        assert!(bus.close().is_ok());
        assert_eq!(entries(&log), ["first", "second"]);
        assert!(bus.is_closed());
    }

    #[test]
    fn on_close_after_close_runs_immediately() {
        let bus = EventBus::<u32>::new();
        bus.close().unwrap();
        let ran = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&ran);
        bus.on_close(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        });
        assert_eq!(ran.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn every_close_listener_runs_even_when_some_panic() {
        let bus = EventBus::<u32>::new();
        let ran = Arc::new(AtomicUsize::new(0));
        bus.on_close(|| panic!("first"));
        let counter = Arc::clone(&ran);
        bus.on_close(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        });
        bus.on_close(|| panic!("third"));

        let error = bus.close().unwrap_err();
        assert_eq!(error.failures, ["first", "third"]);
        assert_eq!(ran.load(Ordering::SeqCst), 1);
        assert!(bus.is_closed());
        assert!(bus.close().is_ok());
    }

    #[test]
    fn close_listener_may_call_close_again() {
        let bus = EventBus::<u32>::new();
        let again = bus.clone();
        let result = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&result);
        bus.on_close(move || *lock(&sink) = Some(again.close().is_ok()));
        bus.close().unwrap();
        assert_eq!(*lock(&result), Some(true));
    }

    #[test]
    fn closed_bus_ignores_publishes_and_registers_nothing() {
        let bus = EventBus::new();
        let log = log();
        let early = bus.subscribe(recorder(&log, "early"));
        bus.close().unwrap();
        bus.publish(1);
        let late = bus.subscribe(recorder(&log, "late"));
        assert!(!early.is_active() && !late.is_active());
        assert_eq!(bus.subscription_count(), 0);
        assert!(entries(&log).is_empty());
    }

    #[test]
    fn subscription_count_includes_callbacks_and_live_streams() {
        let bus = EventBus::<u32>::new();
        let callback = bus.subscribe(|_| Ok(()));
        let stream = bus.stream();
        assert_eq!(bus.subscription_count(), 2);
        drop(stream);
        assert_eq!(bus.subscription_count(), 1);
        drop(callback);
        assert_eq!(bus.subscription_count(), 0);
    }

    #[test]
    fn rapid_subscribe_unsubscribe_cycles_leave_no_residue() {
        let bus = EventBus::<u32>::new();
        for _ in 0..1_000 {
            bus.subscribe(|_| Ok(())).unsubscribe();
        }
        assert_eq!(bus.subscription_count(), 0);
        let handles: Vec<_> = (0..500).map(|_| bus.subscribe(|_| Ok(()))).collect();
        assert_eq!(bus.subscription_count(), 500);
        drop(handles);
        assert_eq!(bus.subscription_count(), 0);
    }

    type Failures = Arc<Mutex<Vec<usize>>>;

    fn rejected_counts(failures: &Failures) -> impl Fn(HandlerFailure) + Send + Sync + use<> {
        let sink = Arc::clone(failures);
        move |failure| {
            if let HandlerFailure::NestedPublishRejected { count } = failure {
                lock(&sink).push(count);
            }
        }
    }

    #[test]
    fn nested_publishes_over_the_queue_limit_are_dropped_and_reported() {
        let limit = EventBus::<u32>::MAX_NESTED_EVENTS;
        let bus = EventBus::new();
        let failures: Failures = Arc::new(Mutex::new(Vec::new()));
        let nested = bus.clone();
        let _fan_out = bus.subscribe_with(
            move |event: &u32| {
                if *event == 0 {
                    for n in 1..=u32::try_from(limit + 5).unwrap_or(u32::MAX) {
                        nested.publish(n);
                    }
                }
                Ok(())
            },
            rejected_counts(&failures),
        );
        let mut stream = bus.unbounded_stream();
        bus.publish(0);
        assert_eq!(*lock(&failures), [5]);
        let seen = drain(&mut stream);
        assert_eq!(seen.len(), limit + 1);
        assert_eq!(seen.last().copied(), u32::try_from(limit).ok());
    }

    #[test]
    fn a_callback_that_always_republishes_terminates_at_the_depth_limit() {
        let depth = EventBus::<u32>::MAX_NESTED_DEPTH;
        let bus = EventBus::new();
        let failures: Failures = Arc::new(Mutex::new(Vec::new()));
        let nested = bus.clone();
        let _echo = bus.subscribe_with(
            move |event: &u32| {
                nested.publish(event + 1);
                Ok(())
            },
            rejected_counts(&failures),
        );
        let mut stream = bus.unbounded_stream();
        bus.publish(0);
        // Depths 0..=MAX_NESTED_DEPTH are delivered; the publish one deeper is rejected.
        let expected: Vec<u32> = (0..=u32::try_from(depth).unwrap_or(u32::MAX)).collect();
        assert_eq!(drain(&mut stream), expected);
        assert_eq!(*lock(&failures), [1]);
        // The limits are per outermost publish: the bus keeps working.
        bus.publish(1_000);
        assert_eq!(drain(&mut stream).len(), depth + 1);
    }

    /// A publish over both limits counts as a depth rejection. Through the public API the two
    /// limits never meet (the event being delivered at `MAX_NESTED_DEPTH` was popped, so the
    /// queue holds at most `MAX_NESTED_EVENTS - 1`, and every publish it makes is too deep),
    /// so the thread-local state is set up by hand from inside a callback.
    #[test]
    fn a_publish_over_both_limits_counts_as_a_depth_rejection() {
        let bus = EventBus::<u32>::new();
        let nested = bus.clone();
        let id = bus.inner.id;
        let queued_after = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&queued_after);
        let _s = bus.subscribe(move |event| {
            if *event == 0 {
                DELIVERING.with(|active| {
                    let mut active = active.borrow_mut();
                    if let Some(delivery) = active.iter_mut().find(|d| d.bus == id) {
                        delivery.depth = MAX_NESTED_DEPTH;
                        let full: VecDeque<(u32, usize)> =
                            std::iter::repeat_n((7, MAX_NESTED_DEPTH), MAX_NESTED_EVENTS).collect();
                        delivery.queue = Some(Box::new(full));
                    }
                });
                nested.publish(1);
                let len = DELIVERING.with(|active| {
                    active
                        .borrow_mut()
                        .iter_mut()
                        .find(|d| d.bus == id)
                        .and_then(|d| d.queue.as_mut())
                        .and_then(|q| q.downcast_mut::<VecDeque<(u32, usize)>>())
                        .map(|q| q.len())
                });
                *lock(&sink) = len;
            }
            Ok(())
        });
        bus.publish(0);
        assert_eq!(*lock(&queued_after), Some(MAX_NESTED_EVENTS));
        let drops = bus.dropped_nested();
        assert_eq!((drops.depth, drops.queue), (1, 0));
    }

    #[test]
    fn a_publish_without_nesting_allocates_no_nested_queue() {
        let bus = EventBus::<u32>::new();
        let allocated = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&allocated);
        let _probe = bus.subscribe(move |_| {
            let any_queue =
                DELIVERING.with(|active| active.borrow().iter().any(|d| d.queue.is_some()));
            lock(&sink).push(any_queue);
            Ok(())
        });
        bus.publish(1);
        assert_eq!(*lock(&allocated), [false]);
    }

    #[test]
    fn default_creates_an_open_empty_bus() {
        let bus = EventBus::<u32>::default();
        assert!(!bus.is_closed());
        assert_eq!(bus.subscription_count(), 0);
        let mut stream = bus.stream();
        bus.publish(3);
        assert_eq!(stream.next().now_or_never(), Some(Some(3)));
    }

    #[test]
    fn subscription_ids_are_unique_and_never_reused() {
        let bus = EventBus::<u32>::new();
        let ids = |bus: &EventBus<u32>| -> Vec<u64> {
            lock(&bus.inner.registry)
                .entries
                .iter()
                .map(|entry| entry.id)
                .collect()
        };
        let first = bus.subscribe(|_| Ok(()));
        let stream = bus.stream();
        assert_eq!(ids(&bus), [0, 1]);
        first.unsubscribe();
        drop(stream);
        let _again = bus.subscribe(|_| Ok(()));
        let _stream = bus.stream();
        // Freed ids 0 and 1 are not handed out again.
        assert_eq!(ids(&bus), [2, 3]);
    }

    #[test]
    fn default_streams_are_bounded_and_unbounded_streams_are_not() {
        let bus = EventBus::<usize>::new();
        let capacity = EventBus::<usize>::DEFAULT_STREAM_CAPACITY;
        let bounded = bus.stream();
        let filtered = bus.filtered_stream(EventFilter::always());
        let unbounded = bus.unbounded_stream();
        let unbounded_filtered = bus.unbounded_filtered_stream(EventFilter::always());
        for n in 0..capacity + 10 {
            bus.publish(n);
        }
        assert_eq!((bounded.len(), bounded.dropped()), (capacity, 10));
        assert_eq!((filtered.len(), filtered.dropped()), (capacity, 10));
        assert_eq!((unbounded.len(), unbounded.dropped()), (capacity + 10, 0));
        assert_eq!(unbounded_filtered.len(), capacity + 10);
    }

    #[test]
    fn callbacks_of_an_in_flight_publish_may_run_after_close_returns() {
        use std::sync::mpsc;

        let bus = EventBus::<u32>::new();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let go_rx = Mutex::new(go_rx);
        let _blocker = bus.subscribe(move |_| {
            entered_tx.send(()).ok();
            lock(&go_rx).recv().ok();
            Ok(())
        });
        let log = log();
        let _late = bus.subscribe(recorder(&log, "late"));
        let publisher = {
            let bus = bus.clone();
            std::thread::spawn(move || bus.publish(1))
        };
        entered_rx.recv().unwrap();
        bus.close().unwrap();
        assert!(entries(&log).is_empty());
        go_tx.send(()).unwrap();
        publisher.join().unwrap();
        // The snapshot was taken before close: its second callback still ran afterwards.
        assert_eq!(entries(&log), ["late:1"]);
    }

    /// Records every failure an `on_error` receives as text, in order.
    fn failure_log(log: &Log) -> impl Fn(HandlerFailure) + Send + Sync + use<> {
        let sink = Arc::clone(log);
        move |failure| {
            let text = match &failure {
                HandlerFailure::Error(error) => format!("error:{error}"),
                HandlerFailure::Panic(message) => format!("panic:{message}"),
                HandlerFailure::NestedPublishRejected { count } => format!("rejected:{count}"),
            };
            lock(&sink).push(text);
        }
    }

    #[test]
    fn on_error_receives_a_returned_error() {
        let bus = EventBus::new();
        let failures = log();
        let _s = bus.subscribe_with(|_: &u32| Err("bad".into()), failure_log(&failures));
        bus.publish(1);
        assert_eq!(entries(&failures), ["error:bad"]);
    }

    #[test]
    fn on_error_receives_str_and_string_panic_messages() {
        let bus = EventBus::new();
        let failures = log();
        let _s = bus.subscribe_with(
            |event: &u32| -> Result<(), HandlerError> {
                if *event == 1 {
                    std::panic::panic_any("static text")
                } else {
                    std::panic::panic_any(format!("owned {event}"))
                }
            },
            failure_log(&failures),
        );
        bus.publish(1);
        bus.publish(2);
        assert_eq!(entries(&failures), ["panic:static text", "panic:owned 2"]);
    }

    #[test]
    fn a_non_string_panic_payload_falls_back_to_a_fixed_message() {
        let bus = EventBus::new();
        let failures = log();
        let _s = bus.subscribe_with(
            |_: &u32| -> Result<(), HandlerError> { std::panic::panic_any(42_i32) },
            failure_log(&failures),
        );
        bus.publish(1);
        assert_eq!(entries(&failures), ["panic:non-string panic payload"]);
    }

    #[test]
    fn rejected_nested_publishes_are_reported_with_their_count() {
        let bus = EventBus::new();
        let failures = log();
        let nested = bus.clone();
        let _s = bus.subscribe_with(
            move |event: &u32| {
                nested.publish(event + 1);
                Ok(())
            },
            failure_log(&failures),
        );
        bus.publish(0);
        assert_eq!(entries(&failures), ["rejected:1"]);
        assert_eq!(bus.dropped_nested().depth, 1);
    }

    #[test]
    fn an_error_and_a_rejected_nested_publish_are_both_reported_in_order() {
        let bus = EventBus::new();
        let failures = log();
        let nested = bus.clone();
        let _s = bus.subscribe_with(
            move |event: &u32| {
                nested.publish(event + 1);
                if *event == u32::try_from(EventBus::<u32>::MAX_NESTED_DEPTH).unwrap_or(0) {
                    Err("deepest".into())
                } else {
                    Ok(())
                }
            },
            failure_log(&failures),
        );
        bus.publish(0);
        // The deepest call's own publish is rejected: its error comes first, then the count.
        assert_eq!(entries(&failures), ["error:deepest", "rejected:1"]);
    }

    #[test]
    fn a_panic_and_a_rejected_nested_publish_are_both_reported_in_order() {
        let bus = EventBus::new();
        let failures = log();
        let nested = bus.clone();
        let _s = bus.subscribe_with(
            move |event: &u32| {
                if *event == 0 {
                    for n in 1..=u32::try_from(EventBus::<u32>::MAX_NESTED_EVENTS + 2)
                        .unwrap_or(u32::MAX)
                    {
                        nested.publish(n);
                    }
                    panic!("after publishing");
                }
                Ok(())
            },
            failure_log(&failures),
        );
        bus.publish(0);
        assert_eq!(entries(&failures), ["panic:after publishing", "rejected:2"]);
    }

    #[test]
    fn a_panicking_on_error_does_not_affect_other_subscribers_or_later_failures() {
        let bus = EventBus::new();
        let log = log();
        let failures = log_failures_after_panic(&bus);
        let _b = bus.subscribe(recorder(&log, "b"));
        let other_failures = self::log();
        let _c = bus.subscribe_with(|_: &u32| Err("c".into()), failure_log(&other_failures));
        bus.publish(1);
        bus.publish(2);
        assert_eq!(entries(&log), ["b:1", "b:2"]);
        assert_eq!(entries(&other_failures), ["error:c", "error:c"]);
        // The panicking on_error was called for both events.
        assert_eq!(failures.load(Ordering::SeqCst), 2);
    }

    fn log_failures_after_panic(bus: &EventBus<u32>) -> Arc<AtomicUsize> {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        bus.subscribe_with(
            |_: &u32| Err("a".into()),
            move |_| {
                counter.fetch_add(1, Ordering::SeqCst);
                panic!("on_error exploded");
            },
        )
        .forget();
        calls
    }

    #[test]
    fn without_on_error_a_panic_is_swallowed() {
        let bus = EventBus::new();
        let log = log();
        let _a = bus.subscribe(|_: &u32| -> Result<(), HandlerError> { panic!("swallowed") });
        let _b = bus.subscribe(recorder(&log, "b"));
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| bus.publish(1)));
        assert!(result.is_ok());
        assert_eq!(entries(&log), ["b:1"]);
    }

    /// A panic payload whose own `Drop` panics.
    struct DropBomb;

    impl Drop for DropBomb {
        fn drop(&mut self) {
            panic!("payload drop exploded");
        }
    }

    #[test]
    fn a_panic_payload_whose_drop_panics_is_contained() {
        let bus = EventBus::new();
        let log = log();
        let failures = self::log();
        let _a = bus
            .subscribe(|_: &u32| -> Result<(), HandlerError> { std::panic::panic_any(DropBomb) });
        let _b = bus.subscribe_with(
            |_: &u32| -> Result<(), HandlerError> { std::panic::panic_any(DropBomb) },
            failure_log(&failures),
        );
        let _c = bus.filtered_stream(EventFilter::new(|_: &u32| -> bool {
            std::panic::panic_any(DropBomb)
        }));
        let _d = bus.subscribe(recorder(&log, "d"));
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| bus.publish(1)));
        assert!(result.is_ok());
        assert_eq!(entries(&log), ["d:1"]);
        assert_eq!(entries(&failures), ["panic:non-string panic payload"]);

        bus.on_close(|| std::panic::panic_any(DropBomb));
        let error = bus.close().unwrap_err();
        assert_eq!(error.failures, ["non-string panic payload"]);
    }

    #[test]
    fn on_close_on_a_closed_bus_panics_into_the_caller_and_the_bus_stays_usable() {
        let bus = EventBus::<u32>::new();
        let mut stream = bus.stream();
        bus.close().unwrap();
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
            bus.on_close(|| panic!("late listener"));
        }));
        let payload = result.unwrap_err();
        assert_eq!(panic_text(payload), "late listener");
        // No lock is poisoned: every call still works.
        assert!(bus.is_closed());
        assert_eq!(bus.subscription_count(), 0);
        bus.publish(1);
        assert!(!bus.subscribe(|_| Ok(())).is_active());
        assert_eq!(stream.next().now_or_never(), Some(None));
        assert!(bus.close().is_ok());
        assert!(format!("{bus:?}").contains("closed: true"));
        let ran = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&ran);
        bus.on_close(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        });
        assert_eq!(ran.load(Ordering::SeqCst), 1);
    }

    /// Captured by a callback; panics when the callback is dropped.
    struct PanicOnDrop(&'static str);

    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            panic!("{}", self.0);
        }
    }

    #[test]
    fn a_subscriber_drop_panic_during_close_still_runs_the_listeners() {
        let bus = EventBus::<u32>::new();
        let first = PanicOnDrop("first drop");
        bus.subscribe(move |_| {
            let _keep = &first;
            Ok(())
        })
        .forget();
        let mut stream = bus.stream();
        let second = PanicOnDrop("second drop");
        bus.subscribe(move |_| {
            let _keep = &second;
            Ok(())
        })
        .forget();
        bus.publish(7);
        let log = log();
        let sink = Arc::clone(&log);
        bus.on_close(move || lock(&sink).push("listener".to_owned()));
        bus.on_close(|| panic!("listener panic"));

        let error = bus.close().unwrap_err();
        assert_eq!(
            error.failures,
            [
                "subscriber drop panicked: first drop",
                "subscriber drop panicked: second drop",
                "listener panic",
            ]
        );
        assert_eq!(entries(&log), ["listener"]);
        assert!(bus.is_closed());
        assert_eq!(stream.next().now_or_never(), Some(Some(7)));
        assert_eq!(stream.next().now_or_never(), Some(None));
    }

    struct CountOnDrop(Arc<AtomicUsize>);

    impl Drop for CountOnDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn close_during_an_in_flight_publish_leaves_the_subscriber_drop_to_the_publisher() {
        let bus = EventBus::<u32>::new();
        let held = PanicOnDrop("held drop");
        let closer = bus.clone();
        let result = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&result);
        bus.subscribe(move |_| {
            let _keep = &held;
            // The publish holds the snapshot: close must not drop the entries itself.
            *lock(&sink) = Some(closer.close());
            Ok(())
        })
        .forget();
        let log = log();
        let listener_log = Arc::clone(&log);
        bus.on_close(move || lock(&listener_log).push("listener".to_owned()));

        let dropped = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&dropped);
        let other = CountOnDrop(counter);
        bus.subscribe(move |_| {
            let _keep = &other;
            Ok(())
        })
        .forget();

        // The publisher holds the last reference and drops the entries on its way out, each
        // inside `catch_unwind`: the panicking drop is contained and the later entry is still
        // dropped.
        bus.publish(1);
        // Close ran every listener and reported no drop failure: it never dropped the entries.
        assert_eq!(lock(&result).take(), Some(Ok(())));
        assert_eq!(entries(&log), ["listener"]);
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert!(bus.is_closed());
    }

    #[test]
    fn registration_is_refused_once_the_id_counter_is_exhausted() {
        let bus = EventBus::<u32>::new();
        lock(&bus.inner.registry).next_id = u64::MAX - 1;
        let last = bus.subscribe(|_| Ok(()));
        assert!(last.is_active());
        let refused = bus.subscribe(|_| Ok(()));
        assert!(!refused.is_active());
        let stream = bus.stream();
        assert!(stream.is_ended());
        assert_eq!(bus.subscription_count(), 1);
    }

    #[test]
    fn publishing_from_a_thread_local_destructor_delivers_directly() {
        struct PublishOnDrop(EventBus<u32>);
        impl Drop for PublishOnDrop {
            fn drop(&mut self) {
                self.0.publish(9);
            }
        }
        thread_local! {
            static LATE: RefCell<Option<PublishOnDrop>> = const { RefCell::new(None) };
        }

        let bus = EventBus::<u32>::new();
        let seen = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&seen);
        bus.subscribe(move |event| {
            if *event == 9 {
                counter.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        })
        .forget();
        let handle = bus.clone();
        std::thread::spawn(move || {
            // Registered before `DELIVERING`, so on platforms that destroy thread-locals in
            // reverse order the publish runs after `DELIVERING` is gone.
            LATE.with(|late| *late.borrow_mut() = Some(PublishOnDrop(handle.clone())));
            handle.publish(1);
        })
        .join()
        .unwrap();
        assert_eq!(seen.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn debug_output_reports_state() {
        let bus = EventBus::<u32>::new();
        let text = format!("{bus:?}");
        assert!(text.contains("closed") && text.contains("subscriptions"));
    }

    #[test]
    fn streams_overflowing_in_one_publish_are_removed_together() {
        let bus = EventBus::<u32>::new();
        let one = NonZeroUsize::new(1).unwrap();
        let mut strict: Vec<_> = (0..3).map(|_| bus.strict_stream(one)).collect();
        let mut plain = bus.unbounded_stream();
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let _subscription = bus.subscribe(move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        assert_eq!(bus.subscription_count(), 5);
        bus.publish(1);
        bus.publish(2); // overflows all three strict streams at once
        assert_eq!(bus.subscription_count(), 2);
        for stream in &mut strict {
            let items = stream.drain();
            assert_eq!(items.len(), 2);
            assert_eq!(items.first().and_then(|item| item.as_ref().ok()), Some(&1));
            assert!(items.get(1).is_some_and(Result::is_err));
            assert!(stream.is_ended());
        }
        bus.publish(3);
        assert_eq!(plain.drain(), [1, 2, 3]);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn remove_entries_takes_the_listed_ids_and_skips_unknown_ones() {
        let bus = EventBus::<u32>::new();
        let subscriptions: Vec<_> = (0..5).map(|_| bus.subscribe(|_| Ok(()))).collect();
        assert_eq!(bus.inner.remove_entries(&[1, 3, 99]), 2);
        assert_eq!(bus.subscription_count(), 3);
        let active: Vec<bool> = subscriptions.iter().map(Subscription::is_active).collect();
        assert_eq!(active, [true, false, true, false, true]);
        assert_eq!(bus.inner.remove_entries(&[1, 3]), 0);
        assert_eq!(bus.inner.remove_entries(&[]), 0);
        assert_eq!(bus.subscription_count(), 3);
    }

    /// Records how many buses this thread is delivering on when it is dropped.
    struct DepthProbe(Arc<Mutex<Option<usize>>>);

    impl Clone for DepthProbe {
        fn clone(&self) -> Self {
            Self(Arc::clone(&self.0))
        }
    }

    impl Drop for DepthProbe {
        fn drop(&mut self) {
            let depth = DELIVERING.with(|active| active.borrow().len());
            *self.0.lock().unwrap() = Some(depth);
        }
    }

    #[test]
    fn a_publish_without_subscribers_skips_the_delivery_bookkeeping() {
        let seen = Arc::new(Mutex::new(None));
        let bus = EventBus::new();
        bus.publish(DepthProbe(Arc::clone(&seen)));
        assert_eq!(*seen.lock().unwrap(), Some(0));

        // With a subscriber the event is still dropped inside the delivery.
        let _subscription = bus.subscribe(|_: &DepthProbe| Ok(()));
        bus.publish(DepthProbe(Arc::clone(&seen)));
        assert_eq!(*seen.lock().unwrap(), Some(1));

        bus.close().unwrap();
        bus.publish(DepthProbe(Arc::clone(&seen)));
        assert_eq!(*seen.lock().unwrap(), Some(0));
    }
}
