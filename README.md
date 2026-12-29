# events

In-process publish/subscribe: callbacks, bounded streams, debounce, throttle and grouping.

[![Dev checks](https://github.com/PhillipAWells/events/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/PhillipAWells/events/actions/workflows/ci.yml?query=branch%3Adev)
[![Release](https://github.com/PhillipAWells/events/actions/workflows/release.yml/badge.svg?event=push)](https://github.com/PhillipAWells/events/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![GitHub Sponsors](https://img.shields.io/github/sponsors/PhillipAWells)](https://github.com/sponsors/PhillipAWells)

Not released yet.

| Package | Description |
| --- | --- |
| [`@pawells/events`](packages/events/README.md) | TypeScript event bus, streams and operators |

Behaviour shared between implementations is described by the [vectors](testdata/vectors/README.md).

## Installation

Once released:

```bash
yarn add @pawells/events
```

## Usage

```ts
import { EventBus } from '@pawells/events';

const bus = new EventBus<string>();
bus.Subscribe((event) => console.log(event));
bus.Publish('started');
bus.Close();
```

See the [package README](packages/events/README.md) for streams and operators.

## License

[MIT](LICENSE)
