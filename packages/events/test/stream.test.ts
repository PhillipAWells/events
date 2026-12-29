import { describe, expect, it } from 'vitest';

import { BufferOverflowError, EventBus, type IStreamOptions } from '../src/index.js';
import { Tick } from './helpers.js';

const done = { done: true, value: undefined };
const item = <T>(value: T): IteratorResult<T> => ({ done: false, value });

describe('EventStream', () => {
	it('receives events published before the first read', async () => {
		const bus = new EventBus<number>();
		const stream = bus.Stream();
		bus.Publish(1);
		await expect(stream.next()).resolves.toEqual(item(1));
	});

	it('resolves pending reads in call order and holds nothing for them', async () => {
		const bus = new EventBus<number>();
		const stream = bus.Stream({ capacity: 1 });
		const reads = [stream.next(), stream.next()];
		bus.Publish(1);
		bus.Publish(2);
		await expect(Promise.all(reads)).resolves.toEqual([item(1), item(2)]);
		expect(stream.Length).toBe(0);
		expect(stream.Dropped).toBe(0);
	});

	it('counts only unread events against the capacity', async () => {
		const bus = new EventBus<number>();
		const stream = bus.Stream({ capacity: 3 });
		const read: number[] = [];
		for (let i = 0; i < 1000; i++) {
			bus.Publish(i);
			if (i % 2 === 1) {
				read.push((await stream.next()).value as number);
				read.push((await stream.next()).value as number);
			}
		}
		expect(read).toHaveLength(1000);
		expect(stream.Length).toBe(0);
		expect(stream.Dropped).toBe(0);
	});

	it('keeps 1000 events by default and everything when unbounded', () => {
		const bus = new EventBus<number>();
		const bounded = bus.Stream();
		const unbounded = bus.Stream({ capacity: Infinity });
		for (let i = 0; i < 1500; i++) {
			bus.Publish(i);
		}
		expect(bounded.Length).toBe(1000);
		expect(bounded.Dropped).toBe(500);
		expect(unbounded.Length).toBe(1500);
		expect(bounded.Drain()[0]).toBe(500);
		expect(bounded.Length).toBe(0);
	});

	it('gives the overflow error to the consumer once, after the queued events', async () => {
		const bus = new EventBus<number>();
		const stream = bus.Stream({ capacity: 1, overflow: 'error' });
		bus.Publish(1);
		expect(() => bus.Publish(2)).not.toThrow();
		expect(bus.SubscriptionCount).toBe(0);
		expect(stream.Drain()).toEqual([1]);
		expect(stream.IsEnded).toBe(false);
		const error = await stream.next().catch((reason: unknown) => reason);
		expect(error).toBeInstanceOf(BufferOverflowError);
		expect((error as BufferOverflowError).capacity).toBe(1);
		await expect(stream.next()).resolves.toEqual(done);
		expect(stream.IsEnded).toBe(true);
	});

	it('runs a filter once per event and treats a throw as a rejection', () => {
		const bus = new EventBus<number>();
		let calls = 0;
		const stream = bus.Stream({
			filter: (value) => {
				calls += 1;
				if (value === 2) {
					throw new Error('filter');
				}
				return value !== 3;
			},
		});
		for (const value of [1, 2, 3, 4]) {
			bus.Publish(value);
		}
		expect(calls).toBe(4);
		expect(stream.Drain()).toEqual([1, 4]);
	});

	it.each(['return', 'Close'] as const)('%s unsubscribes, discards the queue and ends pending reads', async (method) => {
		const bus = new EventBus<number>();
		const idle = bus.Stream();
		const reads = [idle.next(), idle.next()];
		const queued = bus.Stream();
		bus.Publish(1);
		bus.Publish(2);
		reads.push(idle.next());
		await idle[method]();
		await queued[method]();
		await expect(Promise.all(reads)).resolves.toEqual([item(1), item(2), done]);
		await expect(queued.next()).resolves.toEqual(done);
		await expect(idle.next()).resolves.toEqual(done);
		expect(bus.SubscriptionCount).toBe(0);
	});

	it('ends pending reads when the bus closes', async () => {
		const bus = new EventBus<number>();
		const stream = bus.Stream();
		const read = stream.next();
		bus.Close();
		await expect(read).resolves.toEqual(done);
		await expect(bus.Stream().next()).resolves.toEqual(done);
	});

	it('unsubscribes when a for await loop breaks', async () => {
		const bus = new EventBus<number>();
		const stream = bus.Stream();
		bus.Publish(1);
		for await (const value of stream) {
			expect(value).toBe(1);
			break;
		}
		expect(bus.SubscriptionCount).toBe(0);
		expect(stream.IsEnded).toBe(true);
	});

	// Called directly: Node 22 cannot parse `await using`.
	it('unsubscribes when disposed', async () => {
		const bus = new EventBus<number>();
		const stream: AsyncDisposable = bus.Stream();
		expect(bus.SubscriptionCount).toBe(1);
		await stream[Symbol.asyncDispose]();
		expect(bus.SubscriptionCount).toBe(0);
	});

	it.each<IStreamOptions<number>>([
		{ capacity: 0 },
		{ capacity: 1.5 },
		{ capacity: -Infinity },
		{ capacity: NaN },
		{ overflow: 'block' as 'error' },
	])('rejects %o', (options) => {
		const bus = new EventBus<number>();
		expect(() => bus.Stream(options)).toThrow(RangeError);
		expect(() => bus.Partition(() => true, options)).toThrow(RangeError);
		expect(bus.SubscriptionCount).toBe(0);
	});

	it('does not count an abandoned read against later events', async () => {
		const bus = new EventBus<number>();
		const stream = bus.Stream();
		const read = stream.next();
		await Tick();
		bus.Publish(1);
		bus.Publish(2);
		await expect(read).resolves.toEqual(item(1));
		expect(stream.Drain()).toEqual([2]);
	});
});
