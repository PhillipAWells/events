import { describe, expect, it, vi } from 'vitest';

import { EventBus, type THandlerFailure } from '../src/index.js';
import { Tick } from './helpers.js';

describe('EventBus callbacks', () => {
	it('passes the published reference to handlers that accept it', () => {
		const bus = new EventBus<{ id: number }>();
		const seen: { id: number }[] = [];
		bus.Subscribe((event) => void seen.push(event), { filter: (event) => event.id > 1 });
		const event = { id: 2 };
		bus.Publish({ id: 1 });
		bus.Publish(event);
		expect(seen).toHaveLength(1);
		expect(seen[0]).toBe(event);
	});

	it('reports a throw, a rejection and a throwing filter to onError', async () => {
		const bus = new EventBus<number>();
		const failures: THandlerFailure[] = [];
		const onError = (failure: THandlerFailure): void => void failures.push(failure);
		const thrown = new Error('thrown');
		const rejected = new Error('rejected');
		const filtered = new Error('filter');
		bus.Subscribe(
			() => {
				throw thrown;
			},
			{ onError },
		);
		bus.Subscribe(() => Promise.reject(rejected), { onError });
		bus.Subscribe(() => {}, {
			onError,
			filter: () => {
				throw filtered;
			},
		});
		expect(() => bus.Publish(1)).not.toThrow();
		await Tick();
		expect(failures).toEqual([
			{ kind: 'error', error: thrown },
			{ kind: 'error', error: filtered },
			{ kind: 'error', error: rejected },
		]);
	});

	it('leaves no unhandled rejection without onError or with a failing onError', async () => {
		const unhandled = vi.fn();
		process.on('unhandledRejection', unhandled);
		try {
			const bus = new EventBus<number>();
			const after = vi.fn();
			bus.Subscribe(async () => {
				throw new Error('async');
			});
			bus.Subscribe(
				() => {
					throw new Error('sync');
				},
				{
					onError: () => {
						throw new Error('onError throws');
					},
				},
			);
			bus.Subscribe(() => Promise.reject(new Error('again')), {
				onError: async () => {
					throw new Error('onError rejects');
				},
			});
			bus.Subscribe(after);
			expect(() => bus.Publish(1)).not.toThrow();
			await Tick();
			await Tick();
			expect(after).toHaveBeenCalledWith(1);
			expect(unhandled).not.toHaveBeenCalled();
		} finally {
			process.off('unhandledRejection', unhandled);
		}
	});

	it('does not wait for an async handler', () => {
		const bus = new EventBus<number>();
		const next = vi.fn();
		bus.Subscribe(() => new Promise<void>(() => {}));
		bus.Subscribe(next);
		bus.Publish(1);
		expect(next).toHaveBeenCalledOnce();
	});

	it('does not limit a publish made after an await', async () => {
		const bus = new EventBus<number>();
		let last = 0;
		bus.Subscribe(async (value) => {
			last = value;
			await null;
			if (value < 200) {
				bus.Publish(value + 1);
			}
		});
		bus.Publish(0);
		await Tick();
		expect(last).toBe(200);
		expect(bus.DroppedNested).toEqual({ depth: 0, queue: 0 });
	});

	it('limits the depth and the queue of nested publishes', () => {
		const bus = new EventBus<number>();
		const failures: THandlerFailure[] = [];
		bus.Subscribe(
			(value) => {
				if (value === 0) {
					for (let i = 1; i <= EventBus.MaxNestedEvents + 3; i++) {
						bus.Publish(i);
					}
				}
			},
			{ onError: (failure) => failures.push(failure) },
		);
		bus.Publish(0);
		expect(failures).toEqual([{ kind: 'nested-publish-rejected', count: 3 }]);
		expect(bus.DroppedNested).toEqual({ depth: 0, queue: 3 });

		const echo = new EventBus<number>();
		echo.Subscribe((value) => echo.Publish(value + 1));
		echo.Publish(0);
		expect(echo.DroppedNested).toEqual({ depth: 1, queue: 0 });
	});

	it('delivers a publish to another bus at once', () => {
		const first = new EventBus<number>();
		const second = new EventBus<number>();
		const order: string[] = [];
		second.Subscribe(() => void order.push('second'));
		first.Subscribe((value) => {
			second.Publish(value);
			order.push('first');
		});
		first.Publish(1);
		expect(order).toEqual(['second', 'first']);
	});

	it('removes only its own registration, however often it is called', () => {
		const bus = new EventBus<number>();
		const first = vi.fn();
		const second = vi.fn();
		const subscription = bus.Subscribe(first);
		expect(subscription.IsActive).toBe(true);
		subscription.Unsubscribe();
		const other = bus.Subscribe(second);
		subscription.Unsubscribe();
		subscription[Symbol.dispose]();
		bus.Publish(1);
		expect(subscription.IsActive).toBe(false);
		expect(other.IsActive).toBe(true);
		expect(first).not.toHaveBeenCalled();
		expect(second).toHaveBeenCalledOnce();
		expect(bus.SubscriptionCount).toBe(1);
	});

	it('keeps separate subscriptions for the same function', () => {
		const bus = new EventBus<number>();
		const handler = vi.fn();
		const first = bus.Subscribe(handler);
		bus.Subscribe(handler);
		first.Unsubscribe();
		bus.Publish(1);
		expect(handler).toHaveBeenCalledOnce();
	});
});
