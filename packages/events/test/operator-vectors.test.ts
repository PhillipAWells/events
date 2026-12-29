import { readFileSync } from 'node:fs';

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { DebounceEvents, GroupEventsByKey, ThrottleEvents } from '../src/index.js';

interface IOperatorCase {
	name: string;
	operator: string;
	options: Record<string, number>;
	source: { atMs: number; value: number }[];
	endAtMs: number;
	expect: { atMs?: number; value: unknown }[];
}

const cases = JSON.parse(readFileSync(new URL('../../../testdata/vectors/operators.json', import.meta.url), 'utf8')) as IOperatorCase[];

/** Fails on a key the runner does not know. */
function Known(value: object, keys: string[]): void {
	expect(Object.keys(value).filter((key) => !keys.includes(key))).toEqual([]);
}

async function* Source(testCase: IOperatorCase): AsyncGenerator<number> {
	const Until = (atMs: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, atMs - performance.now()));
	for (const { atMs, value } of testCase.source) {
		await Until(atMs);
		yield value;
	}
	await Until(testCase.endAtMs);
}

function Build(testCase: IOperatorCase): AsyncIterable<unknown> {
	const { operator, options } = testCase;
	const source = Source(testCase);
	switch (operator) {
		case 'debounce':
			Known(options, ['quietMs']);
			return DebounceEvents(source, options.quietMs);
		case 'throttle':
			Known(options, ['intervalMs']);
			return ThrottleEvents(source, options.intervalMs);
		case 'groupByKey':
			Known(options, ['flushSize', 'maxGroups', 'modulus']);
			return GroupEventsByKey(source, (value) => value % options.modulus, options.flushSize, { maxGroups: options.maxGroups });
		default:
			throw new Error(`unknown operator: ${operator}`);
	}
}

beforeEach(() => {
	vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
});

afterEach(() => {
	vi.useRealTimers();
});

describe('operator vectors', () => {
	it.each(cases)('$name', async (testCase) => {
		Known(testCase, ['name', 'operator', 'options', 'source', 'endAtMs', 'expect']);
		const timed = testCase.operator !== 'groupByKey';
		const start = performance.now();
		expect(start).toBe(0);
		const actual: IOperatorCase['expect'] = [];
		const read = (async () => {
			for await (const value of Build(testCase)) {
				actual.push(timed ? { atMs: performance.now(), value } : { value });
			}
		})();
		await vi.advanceTimersByTimeAsync(testCase.endAtMs);
		await read;
		expect(actual).toEqual(testCase.expect);
		expect(vi.getTimerCount()).toBe(0);
	});
});
