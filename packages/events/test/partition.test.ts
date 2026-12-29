import { describe, expect, it } from 'vitest';

import { BufferOverflowError, EventBus } from '../src/index.js';

const done = { done: true, value: undefined };
const isEven = (value: number): boolean => value % 2 === 0;

describe('Partition', () => {
	it('routes each event to one side with one subscription', () => {
		const bus = new EventBus<number>();
		const [even, odd] = bus.Partition(isEven);
		for (const value of [1, 2, 3, 4]) {
			bus.Publish(value);
		}
		expect(bus.SubscriptionCount).toBe(1);
		expect(even.Drain()).toEqual([2, 4]);
		expect(odd.Drain()).toEqual([1, 3]);
	});

	it('keeps the other side when one is closed twice and releases when both are', async () => {
		const bus = new EventBus<number>();
		const [even, odd] = bus.Partition(isEven);
		await even.return();
		await even.return();
		bus.Publish(1);
		bus.Publish(2);
		expect(bus.SubscriptionCount).toBe(1);
		expect(even.Drain()).toEqual([]);
		expect(odd.Drain()).toEqual([1]);
		odd.Close();
		expect(bus.SubscriptionCount).toBe(0);
	});

	it('ends both readers when the bus closes, after the queued events', async () => {
		const bus = new EventBus<number>();
		const [even, odd] = bus.Partition(isEven);
		const read = even.next();
		bus.Publish(1);
		bus.Close();
		await expect(read).resolves.toEqual(done);
		await expect(odd.next()).resolves.toEqual({ done: false, value: 1 });
		await expect(odd.next()).resolves.toEqual(done);
		const [left, right] = bus.Partition(isEven);
		expect(left.IsEnded && right.IsEnded).toBe(true);
	});

	it('ends both sides when the predicate throws', async () => {
		const bus = new EventBus<number>();
		const [yes, no] = bus.Partition((value) => {
			if (value === 2) {
				throw new Error('predicate');
			}
			return true;
		});
		const read = no.next();
		bus.Publish(1);
		bus.Publish(2);
		await expect(read).resolves.toEqual(done);
		await expect(yes.next()).resolves.toEqual(done);
		expect([yes.PredicateFailed, no.PredicateFailed]).toEqual([true, true]);
		expect(bus.SubscriptionCount).toBe(0);
		yes.Close();
		expect(yes.PredicateFailed).toBe(false);
	});

	it('bounds each side on its own', async () => {
		const bus = new EventBus<number>();
		const [even, odd] = bus.Partition(isEven, { capacity: 1, overflow: 'error' });
		bus.Publish(2);
		bus.Publish(4);
		bus.Publish(1);
		expect(bus.SubscriptionCount).toBe(1);
		expect(odd.Drain()).toEqual([1]);
		expect(even.Drain()).toEqual([2]);
		await expect(even.next()).rejects.toBeInstanceOf(BufferOverflowError);
		odd.Close();
		expect(bus.SubscriptionCount).toBe(0);
	});
});
