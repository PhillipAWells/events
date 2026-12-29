# Behaviour vectors

Language-neutral test cases. Every implementation in this repository runs every case and fails on a field, action or operator it does not know. A change here is a change of behaviour: update the implementations in the same change. A runner that disagrees with a case reports it instead of weakening the case.

Events are non-negative integers. Each file is a JSON array of cases, and each case has a unique `name`.

## delivery.json

Callbacks, nested publishes, subscription changes during delivery, close and failures.

| Field | Meaning |
| --- | --- |
| `subscribers` | Registered in this order, before the first step. |
| `subscribers[].id` | Name used in `expect`. |
| `subscribers[].type` | `callback` or `stream`. A callback has an error callback that records failures. A stream has the default capacity and is not read before the end. |
| `subscribers[].on` | Callbacks only. When the callback receives an event, the actions of every entry that matches run in order. |
| `on[].value` | The entry matches this event only; without it, every event. |
| `on[].do` | Actions, below. |
| `steps` | Run in order. `{ "publish": n }` publishes `n` from outside any callback. |
| `expect` | Checked after the last step. |

A callback records the event before it runs its actions.

| Action | Effect inside the callback |
| --- | --- |
| `{ "publish": n }` | Publish `n` on the same bus. |
| `{ "publishNext": true }` | Publish the received value + 1. |
| `{ "fanOut": n }` | Publish 1, 2, ... `n`. |
| `{ "subscribe": { "id", "type" } }` | Register a new subscriber without actions. |
| `{ "unsubscribe": id }` | Unsubscribe that callback. |
| `{ "close": true }` | Close the bus. |
| `{ "fail": true }` | Fail the callback (return an error or throw). Always the last action. |

| `expect` field | Meaning |
| --- | --- |
| `callbacks` | Every callback invocation in order, as `[id, value]`. |
| `summary` | Used instead of `callbacks` for long runs: `{ id: { "count", "first", "last" } }` per callback. |
| `streams` | `{ id: values }`: what each stream holds after the last step. Absent when the case has no stream. |
| `failures` | Error callback invocations in order, as `[id, kind, count]`. Kind `error` is a failed callback (count 1); kind `rejected` is the nested publishes rejected while that callback ran. Absent means none. |
| `droppedNested` | The bus counters `{ "depth", "queue" }`. Absent means both are 0. |

## streams.json

One stream on one bus.

| Field | Meaning |
| --- | --- |
| `stream.capacity` | Unread events the stream holds; `null` is unbounded. |
| `stream.overflow` | `drop-oldest`, `drop-newest` or `error`. |
| `steps` | `{ "publish": n }`, `{ "take": n }` (read `n` events that are already queued), `{ "closeBus": true }`, `{ "closeStream": true }`. |
| `expect.items` | The events taken, then those still queued after the last step, in order. |
| `expect.overflowed` | Whether reading past the queued events reports an overflow error. |
| `expect.dropped` | Events the stream discarded. Absent for `overflow: error`, which has no drop count. |
| `expect.ended` | Whether the stream has ended after everything, the error included, was read. |

## operators.json

Operators over a source on a virtual clock.

| Field | Meaning |
| --- | --- |
| `operator` | `debounce`, `throttle` or `groupByKey`. |
| `options` | `debounce`: `quietMs`. `throttle`: `intervalMs`. `groupByKey`: `flushSize`, optional `maxGroups`, and `modulus`; the key of a value is `value mod modulus`. |
| `source` | `{ "atMs", "value" }`: when the source yields each value. |
| `endAtMs` | When the source ends. |
| `expect` | Outputs in order as `{ "atMs", "value" }`. `atMs` is absent for `groupByKey`, whose values are `[key, items]`. |

No source value or end falls on the same millisecond as a timer deadline.
