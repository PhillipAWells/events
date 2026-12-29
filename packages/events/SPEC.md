# @pawells/events specification

An in-process publish/subscribe bus for events of one type `E`. It performs no I/O and has no runtime dependencies. The cases in `testdata/vectors` of the repository are part of this contract.

## Public API

```ts
class EventBus<E> {
  static readonly DefaultStreamCapacity = 1000;
  static readonly MaxNestedEvents = 1024;
  static readonly MaxNestedDepth = 64;
  Publish(event: E): void;
  Subscribe(handler: (event: E) => void | PromiseLike<void>, options?: ISubscribeOptions<E>): ISubscription;
  Stream(options?: IStreamOptions<E>): EventStream<E>;
  Partition(predicate: (event: E) => boolean, options?: Omit<IStreamOptions<E>, 'filter'>): [EventStream<E>, EventStream<E>];
  OnClose(listener: () => void): ISubscription;
  Close(): void; // throws CloseError
  get IsClosed(): boolean;
  get SubscriptionCount(): number;
  get DroppedNested(): { depth: number; queue: number };
}

interface ISubscribeOptions<E> {
  filter?: (event: E) => boolean;
  onError?: (failure: THandlerFailure) => void;
}
interface IStreamOptions<E> {
  filter?: (event: E) => boolean;
  capacity?: number; // integer >= 1, or Infinity; default 1000
  overflow?: 'drop-oldest' | 'drop-newest' | 'error'; // default 'drop-oldest'
}
interface ISubscription {
  Unsubscribe(): void;
  readonly IsActive: boolean;
  [Symbol.dispose](): void;
}
type THandlerFailure = { kind: 'error'; error: unknown } | { kind: 'nested-publish-rejected'; count: number };

// Created by a bus. A type export only.
class EventStream<E> implements AsyncIterableIterator<E>, AsyncDisposable {
  next(): Promise<IteratorResult<E, undefined>>;
  return(): Promise<IteratorResult<E, undefined>>;
  Close(): void;
  Drain(): E[];
  get Length(): number;
  get Dropped(): number;
  get IsEnded(): boolean;
  get PredicateFailed(): boolean;
}

class BufferOverflowError extends Error {
  readonly capacity: number;
}
class CloseError extends AggregateError {}

function DebounceEvents<T>(source: AsyncIterable<T>, quietMs: number): AsyncIterableIterator<T>;
function ThrottleEvents<T>(source: AsyncIterable<T>, intervalMs: number): AsyncIterableIterator<T>;
function ChunkEvents<T>(source: AsyncIterable<T>, size: number): AsyncIterableIterator<T[]>;
function GroupEventsByKey<T, K>(
  source: AsyncIterable<T>,
  keyFn: (item: T) => K,
  flushSize: number,
  options?: { maxGroups?: number },
): AsyncIterableIterator<[K, T[]]>;
```

## Delivery

- `Publish` takes a snapshot of the subscribers, then calls the callbacks in subscription order and then offers the event to the streams in subscription order. A subscriber added during delivery does not see the event; one removed during delivery may still see it.
- `Publish` does nothing on a closed bus. It never awaits and never throws for subscriber code.
- **Nested publishes are queued.** A `Publish` on a bus that is delivering is appended to a first-in, first-out queue and returns at once. The outermost `Publish` delivers the queue, each event against a new snapshot, so every subscriber sees publish order. A publish to another bus is delivered at once.
- **Nested publishes are limited.** The outermost event has depth 0; an event published while an event of depth `d` is delivered has depth `d + 1`. A nested publish is dropped when the queue holds 1024 events or its depth would exceed 64. `DroppedNested` counts the drops per reason (`depth` when both apply). The counts are never reset.
- A callback with `onError` receives `nested-publish-rejected` with the number dropped while it ran synchronously, after any `error` for a synchronous throw.
- A publish made after an `await` in an async handler is not nested and has no limit.
- The limits are per bus. Callbacks that publish back and forth between buses recurse without limit.

## Callback failures

- A synchronous throw, a rejected returned promise and a throwing filter reach `onError` as `{ kind: 'error' }`. Without `onError` they are dropped.
- A throwing or rejecting `onError` is swallowed.
- A failure never stops later subscribers from receiving the event.
- A returned promise is not awaited.

## Subscriptions

- `Unsubscribe` removes that registration only. Calling it again does nothing.
- On a closed bus `Subscribe` registers nothing and returns an inactive subscription.
- Dropping the returned object does not unsubscribe.
- `SubscriptionCount` is the callbacks plus the live streams. A stream leaves it when it is closed, when the bus closes, or when it overflows with `overflow: 'error'`. A partition counts once, until both sides have left.

## Streams

- A stream is eager: it receives every event published after it was created.
- `capacity` counts unread events only, and read events are not retained. An event published while a `next()` is pending goes to that call without being queued.
- When full, `drop-oldest` discards the oldest unread event and `drop-newest` the new one; `Dropped` counts them. `error` discards the new event, unsubscribes, and after the queued events makes one `next()` reject with `BufferOverflowError`; later calls are done.
- A stream filter runs once per event. One that throws rejects the event for that stream. Filtered events are not counted as dropped.
- Pending `next()` calls resolve in call order.
- `return()`, `Close()` and `await using` unsubscribe, discard the queue and any pending overflow error, and resolve every pending `next()` with done.
- `Drain()` returns the unread events without waiting. A pending overflow error stays for `next()`.
- `IsEnded` is `true` once nothing more can be read.
- A stream created on a closed bus has ended.

## Partition

- One subscription and two streams, `[accepted, rejected]`. The predicate runs once per event, during delivery.
- Each side has its own queue with the given `capacity` and `overflow`. Closing or overflowing one side leaves the other working.
- A predicate that throws closes both sides, discarding their queues; `PredicateFailed` is then `true` on both until `Close` is called on that side.

## Close

- The first `Close` marks the bus closed, removes all subscriptions, ends every stream after its unread events, and runs each `OnClose` listener once in registration order. Later calls do nothing.
- A `Close` during delivery lets the remaining callbacks of the current snapshot run. Streams do not receive that event, and queued nested events are discarded.
- Every listener runs even if one throws; `Close` then throws `CloseError`, whose `errors` are the thrown values. A rejected promise from a listener is ignored.
- `OnClose` on a closed bus runs the listener at once, and a throw reaches the caller. `Unsubscribe` removes a listener that has not run.

## Operators

The operators are iterators over any `AsyncIterable`, with at most one source `next()` outstanding. They read nothing before the first `next()`. `ChunkEvents`, `GroupEventsByKey` and the timed operators with a zero delay then read only while a `next()` is pending.

- `DebounceEvents` and `ThrottleEvents` with a delay above 0 keep reading the source, whether or not a `next()` is pending, until the source ends or `return()` is called. Call `return()` (or leave the `for await` loop) when done.
- They hold at most one undelivered output: a newer one, including the one flushed when the source ends or fails, replaces it. A slow consumer gets the latest output and skips older ones.
- After 1024 reads with no `next()` pending they give the event loop a turn, so a source that is always ready cannot starve timers or I/O.

- `return()` clears timers, resolves pending `next()` calls with done and calls the source's `return()`. It does not wait for a source whose `next()` is still pending.
- When the source ends, pending items are yielded and the operator is then done. When it fails, pending items are yielded and one `next()` then rejects with the source's error.
- `DebounceEvents` yields the latest item once the source has been quiet for `quietMs`. There is no maximum wait. A zero delay yields every item.
- `ThrottleEvents` yields the first item, and any item arriving `intervalMs` or more after the previous output, at once. Items inside the interval replace one another, and the latest is yielded when it ends. The clock is read for each item, so a source that is always ready cannot hold back the output. A zero interval yields every item.
- `ChunkEvents` yields arrays of `size`, and a shorter last one at the end. Never an empty array.
- `GroupEventsByKey` compares keys as a `Map` does. A group is yielded when it holds `flushSize` items. At the end the pending groups follow in the order of their first item. At most `maxGroups` (default 1024) groups are pending; a further key first yields the oldest group. A `keyFn` that throws is treated as a source failure, and the source is closed.
- `RangeError` is thrown for a `size`, `flushSize` or `maxGroups` that is not an integer of at least 1, and for a delay outside 0 to 2147483647.
