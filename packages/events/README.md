# @pawells/events

In-process publish/subscribe for TypeScript: callbacks, bounded async-iterator streams, debounce, throttle and grouping.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)
[![Sponsor](https://img.shields.io/github/sponsors/PhillipAWells)](https://github.com/sponsors/PhillipAWells)

There is no stable release of 4.0.0 yet, only dev builds. It replaces `@pawells/rxjs-events` 3.x with a different API and no runtime dependencies.

## Installation

Install the dev build. Without `@dev` you get an empty placeholder until the first release.

```bash
yarn add @pawells/events@dev
```

The package is ESM-only and supports Node.js 22 and later. Its types use `Symbol.dispose`, so a TypeScript project needs `ESNext.Disposable` (or `ESNext`) in `lib`.

## Usage

```ts
import { EventBus } from '@pawells/events';

type TUserEvent = { kind: 'registered'; id: number } | { kind: 'deleted'; id: number };

const bus = new EventBus<TUserEvent>();

const subscription = bus.Subscribe(
	async (event) => {
		if (event.kind === 'registered') {
			await sendWelcome(event.id);
		}
	},
	{ onError: (failure) => console.error(failure) },
);

const deleted = bus.Stream({ filter: (event) => event.kind === 'deleted' });

bus.Publish({ kind: 'registered', id: 1 });
bus.Publish({ kind: 'deleted', id: 1 });
subscription.Unsubscribe();
bus.Close();

for await (const event of deleted) {
	console.log(event.id); // queued events are still delivered after Close
}
```

- Callbacks run synchronously inside `Publish`, in subscription order. A publish made from a callback is delivered after the current event has reached everyone.
- A stream receives every event published after it was created, read or not. It holds 1000 unread events and then drops the oldest; see `capacity` and `overflow`.
- A stream stays subscribed until it is closed. Leaving a `for await` loop with `break` closes it, as does `await using` (which TypeScript compiles for Node 22).

### Operators

The operators read any `AsyncIterable`, a stream of the bus included.

```ts
import { ChunkEvents, DebounceEvents, GroupEventsByKey, ThrottleEvents } from '@pawells/events';

DebounceEvents(bus.Stream(), 300); // the latest event once the bus has been quiet for 300 ms
ThrottleEvents(bus.Stream(), 100); // at most one event per 100 ms
ChunkEvents(bus.Stream(), 10); // arrays of 10
GroupEventsByKey(bus.Stream(), (event) => event.kind, 5); // [kind, events] pairs

const [registered, others] = bus.Partition((event) => event.kind === 'registered');
```

With a delay above 0, `DebounceEvents` and `ThrottleEvents` keep reading the source even while you are not waiting on them: a slow consumer gets the latest output and skips older ones. Leave the loop or call `return()` when done.

### RxJS

The package does not depend on RxJS. To wrap a bus in an `Observable`:

```ts
const events$ = new Observable<E>((subscriber) => {
	const event = bus.Subscribe((value) => subscriber.next(value));
	const close = bus.OnClose(() => subscriber.complete());
	return () => {
		event.Unsubscribe();
		close.Unsubscribe();
	};
});
```

Do not use `from(bus.Stream())`: it may notice an unsubscribe only when the next event arrives.

## Things to know

- **Failure text is unredacted.** `onError` and `CloseError.errors` receive what your code threw. Redact it before logging if it can hold sensitive data.
- **Failures without `onError` are dropped.**
- **No registration limits.** Callbacks, streams and close listeners are not capped, and a stream with `capacity: Infinity` grows with a slow consumer.
- **Recursion across buses is not limited.** Nested publishes are limited per bus, but callbacks that publish back and forth between two buses recurse until the stack overflows.
- **A publish after an `await` is not nested**, so an async handler that republishes every event is not stopped by the limits.
- **Any holder of the bus can close it.** Wrap the bus to hand out a narrower interface.
- **Events are shared, not copied.** A subscriber that changes an event changes it for the others.

See [SPEC.md](https://github.com/PhillipAWells/events/blob/main/packages/events/SPEC.md) for the full contract.

## License

[MIT](./LICENSE)
