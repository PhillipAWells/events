# events

In-process publish/subscribe: callbacks, bounded streams, debounce, throttle and grouping.

[![Dev checks](https://github.com/PhillipAWells/events/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/PhillipAWells/events/actions/workflows/ci.yml?query=branch%3Adev)
[![Release](https://github.com/PhillipAWells/events/actions/workflows/release.yml/badge.svg?event=push)](https://github.com/PhillipAWells/events/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![GitHub Sponsors](https://img.shields.io/github/sponsors/PhillipAWells)](https://github.com/sponsors/PhillipAWells)

There is no stable release of 4.0.0 yet, only dev builds.

| Package | Description |
| --- | --- |
| [`@pawells/events`](packages/events/README.md) | TypeScript event bus, streams and operators |
| [`pawells-events`](crates/events/README.md) | Rust event bus, streams and operators |

Behaviour shared between implementations is described by the [vectors](testdata/vectors/README.md).

## Installation

Install the dev build. Without `@dev` you get an empty placeholder until the first release.

```bash
yarn add @pawells/events@dev
```

The Rust crate comes from the `pawells` registry. Add the registry to `.cargo/config.toml`:

```toml
[registries.pawells]
index = "sparse+https://cargo-registry.pragma-once.net/"
```

Then depend on the crate:

```toml
[dependencies]
pawells-events = { version = "4.0.0", registry = "pawells" }
```

## Usage

TypeScript:

```ts
import { EventBus } from '@pawells/events';

const bus = new EventBus<string>();
bus.Subscribe((event) => console.log(event));
bus.Publish('started');
bus.Close();
```

Rust:

```rust
use pawells_events::EventBus;

let bus = EventBus::new();
bus.subscribe(|event: &&str| {
    println!("{event}");
    Ok(())
})
.forget();
bus.publish("started");
bus.close()?;
```

See the [package README](packages/events/README.md) and the [crate README](crates/events/README.md) for streams and operators.

## License

[MIT](LICENSE)
