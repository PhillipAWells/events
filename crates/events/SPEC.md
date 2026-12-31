# pawells-events Specification

Public-API specification and invariants for `pawells-events`. See `README.md` for usage examples. The cases in `testdata/vectors` of the repository are part of this contract.

## Purpose

`pawells-events` is an in-process publish/subscribe bus for events of one type `E`. Subscribers are callbacks (run inline on the publishing thread) or `futures_core::Stream`s with a chosen backpressure policy. The crate performs no I/O and spawns nothing. The core depends on no async runtime; the optional `time` feature adds time-based stream operators on tokio's timer.

## Public API

All items are exported from the crate root.

```rust
pub struct EventBus<E>;                         // E: Clone + Send + Sync + 'static; Clone (shared state), Default, Debug
impl<E> EventBus<E> {
    pub const DEFAULT_STREAM_CAPACITY: usize;   // 1000
    pub const MAX_NESTED_EVENTS: usize;         // 1024
    pub const MAX_NESTED_DEPTH: usize;          // 64
}
pub struct NestedDrops { pub depth: u64, pub queue: u64 }   // #[non_exhaustive]; Debug, Clone, Copy, PartialEq, Eq, Default
impl NestedDrops { pub const fn total(&self) -> u64; }
impl EventBus<E> {
    pub fn new() -> Self;
    pub fn publish(&self, event: E);
    pub fn dropped_nested(&self) -> NestedDrops;
    pub fn subscribe<H>(&self, handler: H) -> Subscription;
    pub fn subscribe_with<H, F>(&self, handler: H, on_error: F) -> Subscription;
    pub fn subscribe_filtered<H>(&self, filter: EventFilter<E>, handler: H) -> Subscription;
    pub fn subscribe_filtered_with<H, F>(&self, filter: EventFilter<E>, handler: H, on_error: F) -> Subscription;
    pub fn stream(&self) -> EventStream<E>;
    pub fn filtered_stream(&self, filter: EventFilter<E>) -> EventStream<E>;
    pub fn unbounded_stream(&self) -> EventStream<E>;
    pub fn unbounded_filtered_stream(&self, filter: EventFilter<E>) -> EventStream<E>;
    pub fn bounded_stream(&self, capacity: NonZeroUsize, policy: DropPolicy) -> EventStream<E>;
    pub fn bounded_filtered_stream(&self, filter: EventFilter<E>, capacity: NonZeroUsize, policy: DropPolicy) -> EventStream<E>;
    pub fn strict_stream(&self, capacity: NonZeroUsize) -> StrictEventStream<E>;
    pub fn on_close<F: FnOnce() + Send + 'static>(&self, listener: F);
    pub fn close(&self) -> Result<(), CloseError>;
    pub fn is_closed(&self) -> bool;
    pub fn subscription_count(&self) -> usize;
}
// H: Fn(&E) -> Result<(), HandlerError> + Send + Sync + 'static
// F: Fn(HandlerFailure) + Send + Sync + 'static

#[must_use] pub struct Subscription;            // is_active(&self), unsubscribe(self), forget(self); Drop unsubscribes
#[must_use] pub struct EventStream<E>;          // Stream<Item = E> + FusedStream + Send; len, is_empty, dropped, predicate_panicked, close(&mut self), next, try_next, drain, is_ended
#[must_use] pub struct StrictEventStream<E>;    // Stream<Item = Result<E, BufferOverflowError>> + FusedStream + Send; len, is_empty, close(&mut self), next, try_next, drain, is_ended
pub struct EventFilter<E>;                      // Clone, Send + Sync; new, always, never, matches, and, or, not (and `!`)
#[non_exhaustive] pub enum DropPolicy { DropOldest, DropNewest }
pub type HandlerError = Box<dyn std::error::Error + Send + Sync>;
#[non_exhaustive] pub enum HandlerFailure { Error(HandlerError), Panic(String), NestedPublishRejected { count: usize } }
#[non_exhaustive] pub struct BufferOverflowError { pub capacity: usize }
#[non_exhaustive] pub struct CloseError { pub failures: Vec<String> }
```

`EventStream` and `StrictEventStream` are `Unpin` and `#[must_use]` (dropping a stream unsubscribes it). `EventBus<E>`, `Subscription` and `EventFilter<E>` are `Send + Sync` (asserted at compile time in `tests/streams.rs`).

Operators (see [Operators](#operators) and [Partition](#partition)):

```rust
impl<E> EventBus<E> {                           // E: Clone + Send + Sync + 'static
    pub fn partition<P>(&self, predicate: P) -> (EventStream<E>, EventStream<E>);
    pub fn partition_with<P>(&self, predicate: P, capacity: NonZeroUsize, policy: DropPolicy) -> (EventStream<E>, EventStream<E>);
}                                               // P: Fn(&E) -> bool + Send + Sync + 'static

pub trait EventStreamExt: Stream {              // blanket impl for every Stream (also ?Sized)
    fn group_by_key<K, F>(self, key_fn: F, flush_size: NonZeroUsize) -> GroupByKey<Self, K, F>; // F: FnMut(&Item) -> K, K: Hash + Eq + Clone
    #[cfg(feature = "time")] fn debounce(self, quiet: Duration) -> Debounce<Self>;
    #[cfg(feature = "time")] fn throttle(self, interval: Duration) -> Throttle<Self>;
}
pub struct GroupByKey<S, K, F>;                 // Stream<Item = (K, Vec<S::Item>)> + FusedStream; pending_groups(), max_groups(self, NonZeroUsize) -> Self, const DEFAULT_MAX_GROUPS: usize = 1024
#[cfg(feature = "time")] pub struct Debounce<S>; // Stream<Item = S::Item> + FusedStream; has_pending()
#[cfg(feature = "time")] pub struct Throttle<S>; // Stream<Item = S::Item> + FusedStream; has_pending()
```

Feature `time` (off by default) enables `debounce`, `throttle` and their types, and adds the `tokio` dependency (timer only).

## Delivery

1. `publish` (outermost on its thread, see 8) takes a snapshot of the registered subscribers under a short lock and releases the lock before calling any user code. Callbacks may therefore publish, subscribe, unsubscribe and close re-entrantly.
2. Callbacks are invoked first, inline on the publisher's thread, in subscription order. Then the event (or a clone, see 10) is enqueued on each accepting stream (no filter, or a filter that accepts it), in subscription order, and the stream's waker is woken outside the lock.
3. The snapshot is fixed when `publish` starts: a subscriber added during delivery does not see the event; a subscriber removed during delivery may still see it. After `unsubscribe` returns, later publishes do not reach the callback.
4. Concurrent publishes from different threads are delivered to each stream in some interleaving; the order of events from a single thread is preserved per subscriber.
5. `publish` returns nothing and does nothing once the bus is closed. The closed flag is an atomic read without a lock; taking the snapshot locks the registry briefly (one `Arc` clone). A publish to a bus without subscribers (or a closed one) returns right after that, without touching the nested-publish bookkeeping of 8.
6. Each accepting stream except the last receives its own `E::clone` (see 10), so a publish to `n` accepting streams costs `n - 1` clones. For large payloads use `EventBus<Arc<T>>`, which turns each clone into a reference-count increment.
7. A stream filter that panics rejects the event for that stream; a callback filter that panics counts as a handler panic. Neither is removed: a filter that panics on every event keeps being called (and keeps running the panic hook) until its stream or subscription is dropped.
8. **Nested publishes are queued.** When `publish` is called on a thread that is already delivering an event on the same bus (from a callback or a filter), the event is appended to a per-thread, per-bus FIFO queue and `publish` returns at once. The outermost `publish` drains the queue after the current event has reached every subscriber, so every subscriber sees the events in publish order. Each queued event is delivered against a fresh snapshot. A publish from a callback to a different bus is delivered synchronously. The bus is identified by a process-unique id, and a different thread delivering on the same bus has its own queue. The queue is created on the first nested publish.
9. Events queued by a nested publish are dropped, not delivered, once the bus is closed (checked when each is dequeued). If delivery unwinds (see 11), the queue is discarded and the thread is no longer marked as delivering.
10. Each filter of a stream subscription is evaluated exactly once per event. The event itself (no clone) goes to the last stream whose filter accepted it; every earlier accepting stream gets a clone, so a rejecting stream never costs a clone.
11. A panic from `E::clone` unwinds out of `publish`; streams after that point in subscription order do not receive that event, and the bus state stays consistent for later publishes. The same holds for a panic from `E::drop` while `publish` drops an event: a full bounded stream discarding one (`DropOldest` or `DropNewest`), a sealed or overflowed stream refusing one, or a rejected nested publish.
12. A callback or filter that captures an `EventBus` clone forms a reference cycle: dropping the user's handles does not seal the streams or drop pending `on_close` listeners. Publish from a callback through a channel or a weak handle, or call `close()` explicitly.
13. **Nested publishes are limited.** The outermost event has depth 0; an event published while an event of depth `d` is delivered has depth `d + 1`. A nested publish is dropped when the queue already holds `MAX_NESTED_EVENTS` (1024) events or its depth would exceed `MAX_NESTED_DEPTH` (64). One outermost `publish` therefore delivers at most `MAX_NESTED_DEPTH × MAX_NESTED_EVENTS` = 64 × 1024 = 65,536 nested events, each to every subscriber, so a callback that republishes every event terminates. The bound holds because the queue is FIFO: all events of one depth are queued together before the first of them is delivered, so each depth holds at most `MAX_NESTED_EVENTS`. Callbacks that fan out (several publishes per event received) reach it; there is no smaller cumulative budget per outermost publish. A callback subscribed with an `on_error` that made rejected publishes receives one `HandlerFailure::NestedPublishRejected { count }` after its handler returns (after its own `Error`/`Panic`, if any). Rejections from stream filters, or from callbacks without `on_error`, are not reported to a callback, but every rejection is counted at bus level: `EventBus::dropped_nested()` returns a `NestedDrops { depth, queue }` snapshot (`total()` is the sum). `depth` counts publishes over `MAX_NESTED_DEPTH`, `queue` those over `MAX_NESTED_EVENTS` (a publish over both counts as `depth`; the event delivered at `MAX_NESTED_DEPTH` was taken off the queue, so through the public API both limits are never exceeded at once). The counters are atomics on the bus's shared state: per bus (clones share them), thread-safe, monotonic and not reset by `close`; the two are read separately, so a snapshot taken during a concurrent rejection may show one counter ahead. Counting does not change delivery or locking. There is no `on_overflow` callback: user code on the publish path would add re-entrancy hazards, so polling `dropped_nested()` is the supported way to observe drops.
14. The nesting limits are per bus. A callback that publishes to another bus is delivered synchronously (see 8), so callbacks that publish back and forth across buses (A to B to A ...) recurse on the publisher's stack with no limit. Break such cycles with a stream or a channel.
15. Nesting bookkeeping lives in a thread-local. A `publish` during thread-local teardown (from another thread-local's destructor) after that thread-local is gone delivers the event directly, without the nested-publish queue or its limits.

## Callback failures

- A handler error (`Err`) or panic is converted to a `HandlerFailure` and passed to the subscription's `on_error` callback. Without `on_error` (`subscribe`, `subscribe_filtered`) the failure is dropped silently.
- A failure never prevents later subscribers from receiving the same event.
- A panic inside `on_error` is contained and ignored.
- Panic messages are taken from `&str` / `String` payloads; other payloads yield `"non-string panic payload"`. A caught payload is dropped inside a second `catch_unwind`; if its `Drop` panics, that second payload is leaked (`mem::forget`), so a payload can never unwind into `publish` or `close`.
- Containment uses `catch_unwind` and needs `panic = "unwind"` (the default). Under `panic = "abort"` any panic in a handler, filter, `on_error`, predicate or `on_close` listener aborts the process, and none of these isolation guarantees hold.
- A contained panic still runs the process's panic hook first (by default it prints the message to stderr). The bus neither installs nor changes the hook.
- `HandlerFailure::Error`, `HandlerFailure::Panic` and `CloseError::failures` carry the raw error and panic text of user code, unredacted. Callers redact it before logging when handlers can fail or panic with sensitive data.

## Subscriptions

- `Subscription` is a guard. Dropping it or calling `unsubscribe` removes the callback; `forget` leaves the callback registered until the bus closes or the last bus handle is dropped.
- Removal is idempotent. Unsubscribing after close is a no-op. A subscription holds a weak link: it does not keep the bus alive, and `is_active` is `false` once the bus is gone.
- On a closed bus `subscribe*` registers nothing and returns an inactive subscription.
- Ids are unique, increasing `u64`s internal to the bus and never reused. Once `u64::MAX - 1` registrations have been made (not reachable in practice) further `subscribe*` calls and streams are refused like on a closed bus (inactive subscription, already-ended stream). Subscribers are held in insertion (and therefore id) order; lookup by id is a binary search.
- Cost: subscribing appends (amortised O(1)); unsubscribing is O(n) for the shift. While a publish holds a snapshot, either operation copies the whole subscriber vector (copy-on-write), so unsubscribing many subscribers during constant publishing is O(n²) overall. This is accepted by design: it keeps a publish to one `Arc` clone under the lock. Streams that overflow (strict) in one publish are removed together, under one lock with one pass and at most one copy.
- There is no limit on the number of subscriptions, streams or `on_close` listeners, and a listener cannot be removed before `close` runs it. Callers that register on behalf of untrusted input bound it themselves.
- `subscription_count` is the number of registered callbacks plus live streams. A stream leaves the count when it is dropped, closed, closed by the bus, or latches an overflow.

## Streams

A stream is **eager**: it receives every event published after it was created, whether or not it is polled. It does not see earlier events.

| Constructor | Queue | `Item` | When full |
|---|---|---|---|
| `stream`, `filtered_stream` | `DEFAULT_STREAM_CAPACITY` (1000) | `E` | `DropOldest` (as below) |
| `unbounded_stream`, `unbounded_filtered_stream` | unbounded | `E` | never; a slow consumer grows memory without limit (watch `len()` and close the stream past a limit of your own) |
| `bounded_stream`, `bounded_filtered_stream` | `capacity >= 1` | `E` | `DropOldest`: discard the head, enqueue the new event. `DropNewest`: discard the new event. Either way `dropped()` increases by one. |
| `strict_stream` | `capacity >= 1` | `Result<E, BufferOverflowError>` | discard the new event, latch `BufferOverflowError { capacity }`, unsubscribe |

- Capacity is a `NonZeroUsize`; the zero-capacity case cannot be expressed. With capacity 1, `DropOldest` keeps the latest event and `DropNewest` keeps the first; a consumed slot accepts again.
- Filters apply before the queue: events rejected by a filter are neither queued nor counted as dropped.
- **Strict overflow ordering**: the events queued before the overflow are delivered first, in order; then exactly one `Err(BufferOverflowError)`; then `None`. Events published after the overflow are not queued (the stream has unsubscribed). The latched error is delivered once.
- `poll_next` stores the task's waker under the same lock that `publish` uses to enqueue, so a publish racing with a poll always either leaves an event for the poll to find or wakes the stored waker. One waker is kept per stream (the latest polled). Executor code never runs under that lock: a new waker is cloned with the lock released and the queue is re-checked before it is stored; a replaced waker is dropped after the lock is released; `will_wake` only compares pointers.
- **Reading without `futures`**: both stream types have inherent methods that share the receive path of `poll_next` (same order, overflow placement, end and waker registration). With `Item` being `E` or `Result<E, BufferOverflowError>`: `async fn next(&mut self) -> Option<Item>` waits and is `None` only at the end; `try_next(&mut self) -> Option<Item>` returns an item that is ready now, including the latched overflow `Err`, and is `None` when nothing is ready (whether or not the stream has ended); `drain(&mut self) -> Vec<Item>` takes everything ready now, in order, with a latched overflow error last; `is_ended(&self) -> bool` is `true` once the end was reached or after `close`, and equals `FusedStream::is_terminated`. `try_next` and `drain` register no waker and leave the stored one in place, so a task pending on the stream is still woken after either. `drain` takes the whole queue (and a latched overflow) under one lock, not one lock per item; ending the stream works as with item-by-item polling (after the overflow error, or once a sealed stream's queue is emptied). The inherent `next` takes precedence over `StreamExt::next` on these types.
- Queue memory follows the backlog: when a queue runs empty after a burst grew its capacity above 256 slots, the capacity is shrunk to 64. A queue emptied by `drain` gives its allocation to the returned `Vec`.
- `len()` is the queued event count (a latched overflow is not counted). `dropped()` (on `EventStream`) is the number of discarded events (0 for an unbounded stream). `StrictEventStream` has no `dropped()`: it discards only the one event that overflowed, reported as the latched error.
- `FusedStream::is_terminated` is `true` once the stream returned `None`, or when it is sealed with nothing left to deliver.
- `close(&mut self)` unsubscribes, discards queued events and any latched overflow, and ends the stream: every later poll is `None`.
- Dropping a stream unsubscribes it and discards its queue.
- Streams created on a closed bus are already ended.

## Operators

`EventStreamExt` works on any `Stream`. The adapters are plain structs polled through `Pin<&mut Self>` without `unsafe`; they implement `Stream` and `FusedStream` when the source, its items and (for `GroupByKey`) the key and key function are `Unpin`. Other sources are wrapped with `Box::pin` first. Each poll consumes a bounded number of source items (1024 for `throttle`, 128 for the others), so a source that is always ready cannot starve the executor.

The operators spawn nothing: they read their source only when polled, and a backlog waits in the source (a bus stream keeps its own capacity and drop policy).

Not provided, because `futures_util::StreamExt` has them: `map`, `filter`, `then`, `chunks` (full batches, a final partial batch at the end, never an empty batch) and `ready_chunks`.

**`group_by_key(key_fn, flush_size)`**

- `key_fn` is called once per item, in arrival order. Each key has its own group.
- A group is yielded as `(key, items)` the moment it holds `flush_size` items and is then removed; the next item with that key starts a new group. `flush_size == 1` yields every item as its own group.
- When the source ends, every non-empty group is yielded, ordered by the arrival of the group's first item (a key that was flushed earlier ranks by its newest group), then the stream ends. Items keep arrival order within a group.
- An empty source yields nothing.
- Memory is bounded: a group holds fewer than `flush_size` items, and at most `max_groups` groups (default `DEFAULT_MAX_GROUPS`, 1024) are pending. An item with a new key that finds `max_groups` groups pending evicts the oldest pending group (lowest first-item arrival), which is yielded at once as a partial batch; the new item then starts its group. Finding the oldest group is O(1) amortized: an arrival-order index holds `(rank, key clone)` per created group (hence `K: Clone`); entries of flushed or evicted groups are skipped when met and compacted once they outnumber the pending groups, so the index holds at most about `2 × max(pending groups, 8)` entries. The end-of-stream flush walks the same index (no sort, never the map's iteration order).
- A new group reserves `min(flush_size, 16)` slots up front.

**`debounce(quiet)`** (feature `time`)

- Each item replaces the pending item and restarts a timer of `quiet`; when the timer elapses the pending item is yielded. Items arriving after an emission start a new burst.
- There is no maximum wait: while items keep arriving less than `quiet` apart nothing is yielded (until the source pauses or ends). Use `throttle` when a steady source must still yield.
- When the source ends, a pending item is emitted at once and the stream then ends.
- A zero `quiet` yields every item immediately.
- The timer is registered with the task's waker together with the source; dropping the adapter drops the timer. It is restarted at most once per poll, after the items ready in that poll have been read, so a burst costs one timer reset and the quiet period runs from the end of the burst.
- A slow consumer gets the latest item: a poll reads the backlog, keeps its last item and waits for a full quiet period from then.

**`throttle(interval)`** (feature `time`)

- The first item, or any item arriving at least `interval` after the previous emission, is yielded immediately and opens a window.
- After the first item, a poll reads everything the source has ready before it yields, so a slow consumer gets the latest item and skips older ones. A poll that reads 1024 items with the window over yields the last one read.
- Items arriving inside the window replace one another. When the window ends, the latest is yielded and a new window opens from that moment. A newer item that finds the window already over is yielded at once and discards the older pending one.
- At most one item is yielded per `interval`, except that when the source ends a pending trailing item is emitted at once (ahead of its interval) and the stream then ends.
- A zero `interval` yields every item immediately.
- A pending item superseded by a newer one (the window was already over) disarms its timer, so a stale timer never wakes the task.

Both adapters wake their own task to continue reading an always-ready source only when the poll returns `Pending`, never alongside a returned item.

Both timers use `tokio::time`, so they need a tokio runtime with the time driver and honour `tokio::time::pause`. A deadline that would overflow is clamped to about thirty years ahead (or to now if even that overflows); computing it never panics.

## Partition

`EventBus::partition(predicate)` registers **one** subscription and returns `(accepted, rejected)`, two `EventStream`s. Each event is routed to exactly one of them (clone of the published event) by `predicate`, which runs inline on the publisher's thread. Each routed event is cloned once, for its side; a side that is closed (`close()` or dropped) is skipped without a clone.

- Both sides are bounded: `partition` uses capacity 1000 with `DropPolicy::DropOldest`; `partition_with` takes a capacity and a policy. A side that is never read therefore cannot grow without bound; `dropped()` counts its discards. Consuming only one side is allowed.
- The subscription is released when both streams have been dropped or closed (`EventStream::close` or dropping one side leaves the other working; dropping a side closes it, so its queue is freed at once and events for it are discarded without a clone). `subscription_count` counts the pair as one.
- `close()` of the bus, or dropping the last bus handle, seals both sides: queued events are delivered, then both end. On a closed bus both streams are already ended.
- A panicking predicate is contained: the event goes to neither side, both streams are closed at once (queued events are discarded, later polls yield `None`) and the subscription is released. This holds also when the predicate panics on another thread before `partition` has stored the subscription: `partition` releases it right after storing it.
- `EventStream::predicate_panicked()` is `true` on both sides once the predicate has panicked, which tells that end apart from a closed bus. It is `false` for a stream that is not a partition side, and after the stream's own `close()`.

## Close

`close()`:

1. If the bus is already closed, returns `Ok(())` and runs nothing. A call racing with the first returns `Ok(())` without waiting for it.
2. Marks the bus closed, takes the subscriptions and the `on_close` listeners.
3. Seals every stream: events already queued are still delivered, then the stream yields `None`.
4. Drops the subscriptions (outside any lock), each inside its own `catch_unwind`, so a panicking `Drop` of a callback's captured values skips neither the other subscriptions nor the listeners. While an in-flight publish still holds the snapshot, that publish drops them instead when it finishes (exactly one of the two drops them), also each inside its own `catch_unwind`; a panicking `Drop` there is discarded: it is not part of the `CloseError` and does not unwind out of that `publish`.
5. Runs each `on_close` listener exactly once, in registration order, containing panics. Every listener runs even if an earlier one panics.
6. Returns `Err(CloseError { failures })` with one message per panic, the subscriber drops first (prefixed `subscriber drop panicked: `), then the listeners; or `Ok(())`. The bus is closed either way.

Any holder of a bus handle may call `close`; there are no role-restricted (publish-only or subscribe-only) handles. Wrap the bus in a type of your own to hand out narrower capabilities.

`close` does not wait for publishes in flight. A `publish` on another thread that took its snapshot before the bus closed keeps delivering that event to the snapshot: its callbacks may still run after `close` returns, while sealed streams ignore the event. Its queued nested events are dropped (see Delivery 9). Stop the publishers first to be sure no callback runs after close.

`on_close` on a closed bus runs the listener immediately; a panic then unwinds into the caller. No lock is held while it runs, so the bus stays fully usable afterwards. Dropping the last `EventBus` handle without closing seals the streams (queued events still delivered) and drops callbacks and pending listeners without running the listeners.

## Filters

`EventFilter<E>` wraps `Fn(&E) -> bool + Send + Sync` in an `Arc`. `and` and `or` short-circuit; `not` (also `!`) negates. There is no declarative criteria language: matching on event fields is ordinary Rust inside the closure.

## Errors

- `HandlerFailure` derives `thiserror::Error`: `Error(e)` displays `handler returned an error: {e}` and has `e` as its `source`; `Panic(m)` displays `handler panicked: {m}`; `NestedPublishRejected { count }` displays `{count} nested publish(es) dropped: nesting limit reached`.
- `BufferOverflowError` `Display` names the capacity. `CloseError` `Display` lists the count and the messages: `{n} panic(s) while closing the bus: {failures joined by "; "}`. No error carries a code string.

## Invariants

- No lock is held while user code runs (handlers, `on_error`, filters, `on_close` listeners, and the `Drop` of user closures and events).
- All internal locks recover from poisoning.
- `publish` takes its subscriber snapshot by cloning an `Arc` (copy-on-write registry). Its own allocations are the event clones for streams, stream queue growth, the nested-event queue (only when a nested publish happens), a list of dead strict streams (only when one overflows) and the growth of the per-thread delivery stack (once per nesting level per thread; the capacity is kept).
- The thread-local nesting queues are borrowed only for short sections that run no user code.
- No `unsafe` (`#![forbid(unsafe_code)]`).
- The core depends on wakers and `futures_core::Stream` only; tokio is pulled in solely by the `time` feature.
