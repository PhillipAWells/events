# pawells-events

`pawells-events` is an in-process publish/subscribe event bus. One `EventBus<E>` fans each published event out to callback subscribers and to `futures_core::Stream` subscribers, with explicit backpressure on the streams: a bounded queue that drops events when full (the default, 1000 events), a bounded queue that reports overflow as an error, or an explicitly requested unbounded queue. See [`SPEC.md`](./SPEC.md) for the contract.

- **Callbacks run inline** on the publisher's thread, in subscription order. Keep them short; use a stream for asynchronous or slow consumers. An error or panic in one callback never prevents the others from receiving the event.
- **Nested publishes are queued**: a callback that publishes on its own bus does not reorder delivery. The nested event is delivered after the current event has reached every subscriber, so all subscribers see publish order. A publish to a different bus is synchronous. The queue is limited (`EventBus::MAX_NESTED_EVENTS` queued, `MAX_NESTED_DEPTH` levels deep): a nested publish over a limit is dropped and reported to the callback's `on_error` as `HandlerFailure::NestedPublishRejected`, so a callback that republishes every event cannot loop forever. Every dropped nested publish, including those from plain `subscribe` callbacks and stream filters, is also counted on the bus: `bus.dropped_nested()` returns `NestedDrops { depth, queue }` (monotonic, `total()` for the sum).
- **Bus handles in callbacks form a cycle**: a callback or filter that captures an `EventBus` clone keeps the bus alive, so dropping your handles does not end the streams or run `on_close`. Publish through a channel or call `close()` explicitly.
- A panic from `E::clone` unwinds out of `publish`; streams later in the subscription order miss that event and the bus keeps working.
- **Streams are eager**: a stream receives every event published after it was created, polled or not. `stream()` keeps at most 1000 events and drops the oldest (`dropped()` counts them); `unbounded_stream()` never drops but lets a slow consumer grow memory without limit.
- **One clone per extra stream**: every accepting stream but the last gets its own `E::clone`, so use `EventBus<Arc<T>>` for large payloads.
- **Closing** ends the streams (queued events are still delivered first), clears the subscriptions and runs the `on_close` listeners. It does not wait for a `publish` already running on another thread: that publish's callbacks may still run after `close()` returns. Any holder of a bus handle may close it; there are no publish-only or subscribe-only handles.
- **Panic containment needs `panic = "unwind"`** (the default). Under `panic = "abort"` a panicking callback, filter or listener aborts the process. A contained panic still runs the panic hook (by default a message on stderr).
- **Failure text is unredacted**: `HandlerFailure::Error`, `HandlerFailure::Panic` and `CloseError::failures` carry the raw error and panic text of your code. Redact it before logging if handlers can fail or panic with sensitive data.
- **No registration limits**: subscriptions, streams and `on_close` listeners are not capped (a listener stays until `close`), and an unbounded stream grows with a slow consumer; watch `len()` and close a stream whose backlog passes your own limit. Nested publishes are limited per bus, but callbacks that publish across buses (A to B to A ...) recurse without a limit.
- The core depends on no async runtime; any executor can drive the streams. The optional `time` feature adds `debounce` and `throttle` and depends on tokio's timer.
- Filters are plain closures wrapped in `EventFilter`, which composes with `and`, `or` and `not`. There is no declarative field-criteria language: match on fields in Rust.

## Installation

The crate is in the `pawells` Cargo registry. Add that to `.cargo/config.toml`:

```toml
[registries.pawells]
index = "sparse+https://cargo-registry.pragma-once.net/"
```

Then depend on the crate:

```toml
[dependencies]
pawells-events = { version = "4.0.0-dev.1", registry = "pawells" }
# Used by the examples below:
futures-util = "0.3"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Add `features = ["time"]` for `debounce` and `throttle`.

## Scope

Use `pawells-events` for in-process fan-out inside one component: one process, one event type, no wire format. Anything that crosses a process boundary needs a transport and a wire format, which this crate does not provide.

## Usage

Callbacks, with the failures of a handler observed through `subscribe_with`:

```rust
use std::sync::{Arc, Mutex};
use pawells_events::EventBus;

#[derive(Clone)]
enum UserEvent {
    Registered { id: u64 },
    Deleted { id: u64 },
}

let bus = EventBus::new();
let failures = Arc::new(Mutex::new(Vec::new()));
let sink = Arc::clone(&failures);

let subscription = bus.subscribe_with(
    |event: &UserEvent| match event {
        UserEvent::Registered { id } if *id == 0 => Err("invalid id".into()),
        _ => Ok(()),
    },
    move |failure| sink.lock().unwrap().push(failure.to_string()),
);

bus.publish(UserEvent::Registered { id: 0 });
bus.publish(UserEvent::Deleted { id: 1 });
assert_eq!(failures.lock().unwrap().len(), 1);

// Dropping the guard also unsubscribes; `forget()` keeps the callback registered.
subscription.unsubscribe();
```

Streams, with the backpressure choices:

```rust
use std::num::NonZeroUsize;
use pawells_events::{DropPolicy, EventBus};

#[tokio::main]
async fn main() {
    let bus = EventBus::new();
    let capacity = NonZeroUsize::new(64).unwrap();

    let mut all = bus.unbounded_stream();                                  // never drops
    let mut recent = bus.stream();                                         // newest 1000
    let mut latest = bus.bounded_stream(capacity, DropPolicy::DropOldest); // lossy
    let mut strict = bus.strict_stream(capacity);                          // reports overflow

    bus.publish("started");
    bus.close().unwrap();

    assert_eq!(all.next().await, Some("started"));
    assert_eq!(recent.next().await, Some("started"));
    assert_eq!(latest.next().await, Some("started"));
    assert_eq!(strict.next().await.unwrap().unwrap(), "started");
    assert!(all.next().await.is_none()); // ended by close
    assert_eq!(latest.dropped(), 0);
}
```

Both stream types read items without importing `futures`: `next().await` waits (`None` only at the end), `try_next()` returns an item that is ready now (`None` means nothing is ready, so check `is_ended()` to tell "not yet" from "finished"), and `drain()` takes everything ready now. A `StrictEventStream` yields `Result<E, BufferOverflowError>`, and its latched overflow error is the last item of `drain()`.

```rust
use pawells_events::EventBus;

let bus = EventBus::new();
let mut stream = bus.stream();
bus.publish(1);
bus.publish(2);
assert_eq!(stream.try_next(), Some(1));
assert_eq!(stream.drain(), [2]);
assert_eq!(stream.try_next(), None);
assert!(!stream.is_ended());
bus.close().unwrap();
assert!(stream.is_ended());
```

Filters and shutdown:

```rust
use pawells_events::{EventBus, EventFilter};

let bus = EventBus::new();
let big = EventFilter::new(|n: &u32| *n >= 100);
let mut stream = bus.filtered_stream(big.clone().or(EventFilter::new(|n| *n == 0)));

bus.on_close(|| println!("bus closed"));
bus.publish(5);   // filtered out
bus.publish(500); // queued
bus.close().unwrap(); // Err(CloseError) if a subscriber drop or an on_close listener panicked
```

## Operators

`EventStreamExt` adds operators to every `Stream` (`EventStream`, the items of a `StrictEventStream`, or any other stream); `EventBus::partition` splits a bus. Everything else comes from `futures_util::StreamExt`: `map`, `filter` and `then` transform events, and `chunks` batches them into `Vec`s (full batches, then one final partial batch when the stream ends, never an empty batch).

The adapters need the source (and its items) to be `Unpin`, which holds for all streams of this crate; wrap other sources in `Box::pin(...)` first.

Batching per key and splitting the bus (no timers, always available):

```rust
use std::num::NonZeroUsize;
use pawells_events::{EventBus, EventStreamExt};
use futures_util::StreamExt;

#[tokio::main]
async fn main() {
    let bus = EventBus::new();

    // One subscription, two streams: each event goes to exactly one of them.
    let (errors, others) = bus.partition(|line: &(u8, &'static str)| line.0 >= 3);

    // Per-key batches: a key is yielded as soon as it holds 2 events; at the end of the
    // stream the remaining groups follow in the order their first event arrived. At most
    // 1024 keys are pending (`.max_groups(n)` changes it); a new key beyond that yields the
    // oldest pending group early.
    let by_level = others.group_by_key(|line| line.0, NonZeroUsize::new(2).unwrap());

    for line in [(1, "boot"), (3, "disk full"), (1, "ready"), (2, "slow query")] {
        bus.publish(line);
    }
    bus.close().unwrap();

    let batches: Vec<_> = by_level.collect().await;
    assert_eq!(batches[0], (1, vec![(1, "boot"), (1, "ready")]));
    assert_eq!(batches[1], (2, vec![(2, "slow query")]));
    assert_eq!(errors.collect::<Vec<_>>().await, [(3, "disk full")]);
}
```

`partition` bounds each side to 1000 events and drops the oldest, so reading only one side is safe; `partition_with` sets the capacity and `DropPolicy`. The single subscription is released when both streams are dropped or closed; a side that is dropped or closed earlier is skipped without cloning events for it. A panicking predicate is contained and ends both streams; `predicate_panicked()` on either side then returns `true`.

Time-based operators (cargo feature `time`, needs a tokio runtime with the time driver). The block is marked `ignore` because the README doctests also build without `time`; `tests/readme_examples.rs` compiles and runs the same code (under paused time) when the feature is on:

```rust,ignore
use std::time::Duration;
use pawells_events::{EventBus, EventStreamExt};
use futures_util::StreamExt;

#[tokio::main]
async fn main() {
    let bus = EventBus::new();

    // The latest event once the bus has been quiet for 300 ms.
    let mut settled = bus.stream().debounce(Duration::from_millis(300));
    // At most one event per 100 ms: the first at once, then the latest of each window.
    let mut smoothed = bus.stream().throttle(Duration::from_millis(100));

    for n in 1..=3 {
        bus.publish(n);
    }
    assert_eq!(smoothed.next().await, Some(1));
    assert_eq!(smoothed.next().await, Some(3));
    assert_eq!(settled.next().await, Some(3));
}
```

When the source ends, a pending debounced or throttled item is emitted first and the stream then ends, so the last event is not lost. Both read their source only when polled, and a slow consumer gets the latest item, not an older one from the backlog. `debounce` has no maximum wait: a source that keeps producing items faster than the quiet period never lets it elapse, so nothing is emitted until the source pauses or ends; use `throttle` when a steady stream must still yield. Tests of timing code use `tokio::time::pause()` / `advance()` (tokio's `test-util` feature) instead of sleeping.

## API

| Item | Description |
|---|---|
| `EventStreamExt::group_by_key(key_fn, flush_size)` | `GroupByKey`: `Stream<Item = (K, Vec<Item>)>`; a key flushes at `flush_size`, leftovers flush at the end in first-seen order; `max_groups(n)` (default 1024) caps pending keys by evicting the oldest group early (O(1) amortized; `K: Hash + Eq + Clone`). |
| `EventStreamExt::debounce(quiet)` / `throttle(interval)` | Feature `time`. `Debounce` / `Throttle` adapters. |
| `EventBus::partition(predicate)`, `partition_with(predicate, capacity, policy)` | Two `EventStream`s (accepted, rejected) from one subscription; bounded, drop-oldest by default. |
| `EventBus<E>` | Cheap-clone bus handle; `E: Clone + Send + Sync + 'static`. |
| `EventBus::publish(event)` | Synchronous delivery to callbacks, then streams; nested publishes on the same bus are queued (bounded by `MAX_NESTED_EVENTS` / `MAX_NESTED_DEPTH`); no-op after close. |
| `EventBus::dropped_nested()` | `NestedDrops { depth, queue }` snapshot of nested publishes dropped over `MAX_NESTED_DEPTH` / `MAX_NESTED_EVENTS`, whoever published them; monotonic, not reset by `close`; `total()`. |
| `subscribe`, `subscribe_with`, `subscribe_filtered`, `subscribe_filtered_with` | Register a callback `Fn(&E) -> Result<(), HandlerError>`; optional `on_error` receives `HandlerFailure`. |
| `Subscription` | RAII guard: drop or `unsubscribe()` removes the callback, `forget()` keeps it, `is_active()`. |
| `stream`, `filtered_stream` | `EventStream<E>` (`Item = E`) holding `DEFAULT_STREAM_CAPACITY` (1000) events, dropping the oldest. |
| `unbounded_stream`, `unbounded_filtered_stream` | `EventStream<E>` with an unbounded queue: nothing is dropped, memory grows with a slow consumer. |
| `bounded_stream`, `bounded_filtered_stream` | `EventStream<E>` with a capacity and a `DropPolicy`; `dropped()` counts discarded events. |
| `strict_stream(capacity)` | `StrictEventStream<E>` (`Item = Result<E, BufferOverflowError>`). |
| `EventStream`, `StrictEventStream` | `Stream` + `FusedStream`; inherent `next().await`, `try_next()`, `drain()`, `is_ended()` (no `futures` import needed); `len()`, `is_empty()`, `close()`; dropping unsubscribes (`#[must_use]`). `EventStream::predicate_panicked()` tells a partition side ended by a panicking predicate. |
| `close()`, `on_close(f)`, `is_closed()`, `subscription_count()` | Lifecycle and introspection. |
| `EventFilter<E>` | `new`, `always`, `never`, `matches`, `and`, `or`, `not`. |
| `DropPolicy` | `DropOldest`, `DropNewest`. |
| `HandlerError`, `HandlerFailure` | A handler's error type; why a handler failed (`Error`, `Panic`, or `NestedPublishRejected`). |
| `BufferOverflowError`, `CloseError` | Strict-stream overflow (`capacity`); aggregated panics while closing, from subscriber drops and `on_close` listeners (`failures`). |

## Development

In a checkout of the repository:

```bash
cargo test -p pawells-events --all-features --locked
cargo test -p pawells-events --no-default-features --locked
cargo clippy -p pawells-events --all-targets --all-features --locked
cargo test -p pawells-events --all-features --release --test perf_guards -- --ignored --nocapture   # timing guards
```

Without `--all-features` the debounce and throttle tests are skipped (default features: none). `sh scripts/check.sh` runs every check of the repository.

## License

MIT; see [LICENSE](./LICENSE).
