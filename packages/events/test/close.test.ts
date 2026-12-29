import { describe, expect, it, vi } from 'vitest';

import { CloseError, EventBus } from '../src/index.js';

describe('EventBus close', () => {
	it('removes subscriptions, ignores later publishes and runs listeners once in order', () => {
		const bus = new EventBus<number>();
		const handler = vi.fn();
		const order: number[] = [];
		const subscription = bus.Subscribe(handler);
		bus.OnClose(() => order.push(1));
		bus.OnClose(() => order.push(2));
		bus.Close();
		bus.Close();
		bus.Publish(1);
		expect(order).toEqual([1, 2]);
		expect(bus.IsClosed).toBe(true);
		expect(bus.SubscriptionCount).toBe(0);
		expect(subscription.IsActive).toBe(false);
		expect(bus.Subscribe(handler).IsActive).toBe(false);
		expect(handler).not.toHaveBeenCalled();
	});

	it('runs every listener and then throws CloseError', async () => {
		const bus = new EventBus<number>();
		const failure = new Error('listener');
		const last = vi.fn();
		bus.OnClose(() => {
			throw failure;
		});
		bus.OnClose(async () => {
			throw new Error('ignored');
		});
		bus.OnClose(last);
		let thrown: unknown;
		try {
			bus.Close();
		} catch (error) {
			thrown = error;
		}
		expect(thrown).toBeInstanceOf(CloseError);
		expect((thrown as CloseError).errors).toEqual([failure]);
		expect(last).toHaveBeenCalledOnce();
		expect(bus.IsClosed).toBe(true);
	});

	it('does not run a removed listener', () => {
		const bus = new EventBus<number>();
		const listener = vi.fn();
		const registration = bus.OnClose(listener);
		expect(registration.IsActive).toBe(true);
		registration.Unsubscribe();
		bus.Close();
		expect(registration.IsActive).toBe(false);
		expect(listener).not.toHaveBeenCalled();
	});

	it('runs a listener added after close at once and lets its error through', () => {
		const bus = new EventBus<number>();
		bus.Close();
		const listener = vi.fn();
		expect(bus.OnClose(listener).IsActive).toBe(false);
		expect(listener).toHaveBeenCalledOnce();
		expect(() =>
			bus.OnClose(() => {
				throw new Error('late');
			}),
		).toThrow('late');
	});
});
