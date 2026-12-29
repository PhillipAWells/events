import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { ChunkEvents, DebounceEvents, EventBus, GroupEventsByKey, ThrottleEvents } from '../src/index.js';

const done = { done: true, value: undefined };
const item = <T>(value: T): IteratorResult<T> => ({ done: false, value });

async function Collect<T>(source: AsyncIterable<T>): Promise<T[]> {
	const items: T[] = [];
	for await (const value of source) {
		items.push(value);
	}
	return items;
}

/** A source that yields `values` and then fails. */
async function* Failing(values: number[]): AsyncGenerator<number> {
	yield* values;
	throw new Error('source failed');
}

type TOperator = (source: AsyncIterable<number>) => AsyncIterableIterator<unknown>;

const operators: [string, TOperator, unknown[]][] = [
	['DebounceEvents', (source) => DebounceEvents(source, 100), [2]],
	['ThrottleEvents', (source) => ThrottleEvents(source, 100), [1, 2]],
	['ChunkEvents', (source) => ChunkEvents(source, 5), [[1, 2]]],
	['GroupEventsByKey', (source) => GroupEventsByKey(source, () => 'all', 5), [['all', [1, 2]]]],
];

beforeEach(() => {
	vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
});

afterEach(() => {
	vi.useRealTimers();
});

describe.each(operators)('%s', (_name, operator, expected) => {
	it('emits what is pending and then rejects when the source fails', async () => {
		const output = operator(Failing([1, 2]));
		for (const value of expected) {
			await expect(output.next()).resolves.toEqual(item(value));
		}
		await expect(output.next()).rejects.toThrow('source failed');
		await expect(output.next()).resolves.toEqual(done);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('return() resolves a pending next(), closes the source and leaves no timer', async () => {
		const bus = new EventBus<number>();
		const output = operator(bus.Stream());
		const reads = [output.next(), output.next()];
		await output.return!();
		await expect(Promise.all(reads)).resolves.toEqual([done, done]);
		await expect(output.next()).resolves.toEqual(done);
		expect(bus.SubscriptionCount).toBe(0);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('return() does not wait for a generator that is still waiting', async () => {
		// eslint-disable-next-line require-yield
		async function* Stuck(): AsyncGenerator<number> {
			await new Promise(() => {});
		}
		const output = operator(Stuck());
		const read = output.next();
		await expect(output.return!()).resolves.toEqual(done);
		await expect(read).resolves.toEqual(done);
	});

	it('closes the source when a for await loop breaks', async () => {
		const bus = new EventBus<number>();
		const output = operator(bus.Stream());
		expect(output[Symbol.asyncIterator]()).toBe(output);
		bus.Publish(1);
		bus.Publish(2);
		bus.Publish(3);
		bus.Publish(4);
		bus.Publish(5);
		const loop = (async () => {
			for await (const _value of output) {
				break;
			}
		})();
		await vi.advanceTimersByTimeAsync(100);
		await loop;
		expect(bus.SubscriptionCount).toBe(0);
		expect(vi.getTimerCount()).toBe(0);
	});
});

describe.each<[string, TOperator, number[]]>([
	['DebounceEvents', (source) => DebounceEvents(source, 100), [1]],
	['ThrottleEvents', (source) => ThrottleEvents(source, 100), [1, 2]],
])('%s with an armed timer', (_name, operator, published) => {
	it('return() clears the timer and resolves the pending next()', async () => {
		const bus = new EventBus<number>();
		const output = operator(bus.Stream());
		let read = output.next();
		for (const value of published) {
			bus.Publish(value);
		}
		await vi.advanceTimersByTimeAsync(0);
		// Throttle yields the first item at once; the next one is what waits for the timer.
		if (published.length > 1) {
			await expect(read).resolves.toEqual(item(1));
			read = output.next();
			await vi.advanceTimersByTimeAsync(0);
		}
		expect(vi.getTimerCount()).toBe(1);
		await output.return!();
		expect(vi.getTimerCount()).toBe(0);
		await expect(read).resolves.toEqual(done);
	});
});

describe('timed operators with a slow consumer', () => {
	/** Publishes each value 30 ms after the one before, with no next() pending. */
	async function PublishBurst(bus: EventBus<number>, values: number[]): Promise<void> {
		for (const value of values) {
			bus.Publish(value);
			await vi.advanceTimersByTimeAsync(30);
		}
	}

	it('debounce yields the last value of a burst, not one from the middle', async () => {
		const bus = new EventBus<number>();
		const output = DebounceEvents(bus.Stream(), 100);
		const first = output.next();
		bus.Publish(1);
		await vi.advanceTimersByTimeAsync(100);
		await expect(first).resolves.toEqual(item(1));
		await PublishBurst(bus, [2, 3, 4]);
		await vi.advanceTimersByTimeAsync(500);
		await expect(output.next()).resolves.toEqual(item(4));
		await output.return!();
	});

	it('throttle yields the latest value of the window', async () => {
		const bus = new EventBus<number>();
		const output = ThrottleEvents(bus.Stream(), 100);
		bus.Publish(1);
		await expect(output.next()).resolves.toEqual(item(1));
		await PublishBurst(bus, [2, 3, 4]);
		await vi.advanceTimersByTimeAsync(500);
		await expect(output.next()).resolves.toEqual(item(4));
		await output.return!();
	});

	it.each<[string, TOperator]>([
		['debounce', (source) => DebounceEvents(source, 100)],
		['throttle', (source) => ThrottleEvents(source, 100)],
	])('%s holds only the latest undelivered output', async (_name, operator) => {
		const bus = new EventBus<number>();
		const output = operator(bus.Stream());
		const first = output.next();
		bus.Publish(1);
		await vi.advanceTimersByTimeAsync(100);
		await expect(first).resolves.toEqual(item(1));
		for (const value of [2, 3]) {
			bus.Publish(value);
			await vi.advanceTimersByTimeAsync(500);
		}
		bus.Close();
		await expect(Collect(output)).resolves.toEqual([3]);
	});

	it('gives the event loop a turn while reading ahead of an always ready source', async () => {
		let produced = 0;
		async function* Ready(): AsyncGenerator<number> {
			while (produced < 5000) {
				yield produced++;
			}
		}
		const output = ThrottleEvents(Ready(), 100);
		await expect(output.next()).resolves.toEqual(item(0));
		await new Promise((resolve) => setImmediate(resolve));
		expect(produced).toBeLessThan(5000);
		// It carries on afterwards.
		while (produced < 5000) {
			await new Promise((resolve) => setImmediate(resolve));
		}
		await expect(output.next()).resolves.toEqual(item(4999));
	});
});

describe('operator details', () => {
	it('chunks into full batches and one last partial batch', async () => {
		const bus = new EventBus<number>();
		const chunks = ChunkEvents(bus.Stream(), 2);
		for (const value of [1, 2, 3]) {
			bus.Publish(value);
		}
		bus.Close();
		await expect(Collect(chunks)).resolves.toEqual([[1, 2], [3]]);
	});

	it('yields every item as its own group with flushSize 1', async () => {
		const bus = new EventBus<number>();
		const groups = GroupEventsByKey(bus.Stream(), (value) => value, 1, { maxGroups: 1 });
		bus.Publish(1);
		bus.Publish(2);
		bus.Close();
		await expect(Collect(groups)).resolves.toEqual([
			[1, [1]],
			[2, [2]],
		]);
	});

	it('holds at most 1024 groups by default', async () => {
		const bus = new EventBus<number>();
		const groups = GroupEventsByKey(bus.Stream({ capacity: Infinity }), (value) => value, 2);
		const read = groups.next();
		for (let i = 0; i <= 1024; i++) {
			bus.Publish(i);
		}
		await expect(read).resolves.toEqual(item([0, [0]]));
		await groups.return!();
	});

	it('closes the source and rejects when the key function throws', async () => {
		const bus = new EventBus<number>();
		const groups = GroupEventsByKey(
			bus.Stream(),
			(value) => {
				if (value === 2) {
					throw new Error('key');
				}
				return 0;
			},
			5,
		);
		bus.Publish(1);
		bus.Publish(2);
		await expect(groups.next()).resolves.toEqual(item([0, [1]]));
		await expect(groups.next()).rejects.toThrow('key');
		expect(bus.SubscriptionCount).toBe(0);
	});

	it('does not let an always ready source starve throttle', async () => {
		async function* Endless(): AsyncGenerator<number> {
			for (let i = 0; ; i++) {
				clock += 10;
				yield i;
			}
		}
		let clock = 0;
		const now = vi.spyOn(performance, 'now').mockImplementation(() => clock);
		const output = ThrottleEvents(Endless(), 100);
		await expect(output.next()).resolves.toEqual(item(0));
		await expect(output.next()).resolves.toEqual(item(10));
		await output.return!();
		now.mockRestore();
	});

	it.each([
		['quietMs', () => DebounceEvents(Failing([]), -1)],
		['quietMs', () => DebounceEvents(Failing([]), 2_147_483_648)],
		['intervalMs', () => ThrottleEvents(Failing([]), NaN)],
		['intervalMs', () => ThrottleEvents(Failing([]), Infinity)],
		['size', () => ChunkEvents(Failing([]), 0)],
		['flushSize', () => GroupEventsByKey(Failing([]), String, 1.5)],
		['maxGroups', () => GroupEventsByKey(Failing([]), String, 1, { maxGroups: 0 })],
	])('throws RangeError for an invalid %s', (name, create) => {
		expect(create).toThrow(RangeError);
		expect(create).toThrow(name);
	});
});
