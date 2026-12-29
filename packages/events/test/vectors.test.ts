import { readFileSync } from 'node:fs';

import { describe, expect, it } from 'vitest';

import { BufferOverflowError, EventBus, type EventStream, type ISubscription, type IStreamOptions } from '../src/index.js';
import { Tick } from './helpers.js';

interface ISubscriber {
	id: string;
	type: string;
	on?: { value?: number; do: Record<string, unknown>[] }[];
}

interface IDeliveryCase {
	name: string;
	subscribers: ISubscriber[];
	steps: Record<string, unknown>[];
	expect: Record<string, unknown>;
}

interface IStreamCase {
	name: string;
	stream: { capacity: number | null; overflow: NonNullable<IStreamOptions<number>['overflow']> };
	steps: Record<string, unknown>[];
	expect: Record<string, unknown>;
}

const Load = <T>(file: string): T[] =>
	JSON.parse(readFileSync(new URL(`../../../testdata/vectors/${file}`, import.meta.url), 'utf8')) as T[];

/** Fails on a key the runner does not know. */
function Known(value: object, keys: string[]): void {
	expect(Object.keys(value).filter((key) => !keys.includes(key))).toEqual([]);
}

/** The single key and value of a step or action. */
function Single(value: Record<string, unknown>): [string, unknown] {
	const entries = Object.entries(value);
	expect(entries).toHaveLength(1);
	return entries[0];
}

function RunDelivery(testCase: IDeliveryCase): Record<string, unknown> {
	const bus = new EventBus<number>();
	const callbacks: [string, number][] = [];
	const failures: [string, string, number][] = [];
	const subscriptions = new Map<string, ISubscription>();
	const streams = new Map<string, EventStream<number>>();

	function Add(subscriber: ISubscriber): void {
		Known(subscriber, ['id', 'type', 'on']);
		const { id, type, on = [] } = subscriber;
		if (type === 'stream') {
			expect(on).toEqual([]);
			streams.set(id, bus.Stream());
			return;
		}
		expect(type).toBe('callback');
		on.forEach((entry) => Known(entry, ['value', 'do']));
		const handler = (value: number): void => {
			callbacks.push([id, value]);
			for (const entry of on) {
				if (entry.value === undefined || entry.value === value) {
					entry.do.forEach((action) => Act(action, value));
				}
			}
		};
		subscriptions.set(
			id,
			bus.Subscribe(handler, {
				onError: (failure) => failures.push(failure.kind === 'error' ? [id, 'error', 1] : [id, 'rejected', failure.count]),
			}),
		);
	}

	function Act(action: Record<string, unknown>, received: number): void {
		const [name, argument] = Single(action);
		switch (name) {
			case 'publish':
				bus.Publish(argument as number);
				break;
			case 'publishNext':
				bus.Publish(received + 1);
				break;
			case 'fanOut':
				for (let i = 1; i <= (argument as number); i++) {
					bus.Publish(i);
				}
				break;
			case 'subscribe':
				Add(argument as ISubscriber);
				break;
			case 'unsubscribe':
				subscriptions.get(argument as string)!.Unsubscribe();
				break;
			case 'close':
				bus.Close();
				break;
			case 'fail':
				throw new Error('fail');
			default:
				throw new Error(`unknown action: ${name}`);
		}
	}

	testCase.subscribers.forEach(Add);
	for (const step of testCase.steps) {
		const [name, argument] = Single(step);
		expect(name).toBe('publish');
		bus.Publish(argument as number);
	}

	const actual: Record<string, unknown> = {};
	if ('summary' in testCase.expect) {
		actual.summary = Object.fromEntries(
			[...subscriptions.keys()].map((id) => {
				const values = callbacks.filter(([called]) => called === id).map(([, value]) => value);
				return [id, { count: values.length, first: values[0], last: values.at(-1) }];
			}),
		);
	} else {
		actual.callbacks = callbacks;
	}
	if (streams.size > 0) {
		actual.streams = Object.fromEntries([...streams].map(([id, stream]) => [id, stream.Drain()]));
	}
	if (failures.length > 0) {
		actual.failures = failures;
	}
	const dropped = bus.DroppedNested;
	if (dropped.depth > 0 || dropped.queue > 0) {
		actual.droppedNested = dropped;
	}
	return actual;
}

async function RunStream(testCase: IStreamCase): Promise<Record<string, unknown>> {
	Known(testCase.stream, ['capacity', 'overflow']);
	const bus = new EventBus<number>();
	const { capacity, overflow } = testCase.stream;
	const stream = bus.Stream({ capacity: capacity ?? Infinity, overflow });
	const items: number[] = [];
	for (const step of testCase.steps) {
		const [name, argument] = Single(step);
		switch (name) {
			case 'publish':
				bus.Publish(argument as number);
				break;
			case 'take':
				for (let i = 0; i < (argument as number); i++) {
					expect(stream.Length).toBeGreaterThan(0);
					items.push((await stream.next()).value as number);
				}
				break;
			case 'closeBus':
				bus.Close();
				break;
			case 'closeStream':
				stream.Close();
				break;
			default:
				throw new Error(`unknown step: ${name}`);
		}
	}
	items.push(...stream.Drain());

	// Reads past the queue; an open stream leaves this pending.
	let overflowed = false;
	void stream.next().catch((error: unknown) => {
		overflowed = error instanceof BufferOverflowError;
	});
	await Tick();
	const actual: Record<string, unknown> = { items, overflowed, ended: stream.IsEnded };
	if (overflow !== 'error') {
		actual.dropped = stream.Dropped;
	}
	stream.Close();
	return actual;
}

describe('delivery vectors', () => {
	it.each(Load<IDeliveryCase>('delivery.json'))('$name', (testCase) => {
		Known(testCase, ['name', 'subscribers', 'steps', 'expect']);
		Known(testCase.expect, ['callbacks', 'summary', 'streams', 'failures', 'droppedNested']);
		expect(RunDelivery(testCase)).toEqual(testCase.expect);
	});
});

describe('stream vectors', () => {
	it.each(Load<IStreamCase>('streams.json'))('$name', async (testCase) => {
		Known(testCase, ['name', 'stream', 'steps', 'expect']);
		Known(testCase.expect, ['items', 'overflowed', 'dropped', 'ended']);
		await expect(RunStream(testCase)).resolves.toEqual(testCase.expect);
	});
});
