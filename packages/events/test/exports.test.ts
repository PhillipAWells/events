import { describe, expect, it } from 'vitest';

import * as events from '../src/index.js';

describe('public API', () => {
	it('exports exactly these names', () => {
		expect(Object.keys(events).sort()).toEqual([
			'BufferOverflowError',
			'ChunkEvents',
			'CloseError',
			'DebounceEvents',
			'EventBus',
			'GroupEventsByKey',
			'ThrottleEvents',
		]);
	});

	it('exposes the limits', () => {
		expect(events.EventBus.DefaultStreamCapacity).toBe(1000);
		expect(events.EventBus.MaxNestedEvents).toBe(1024);
		expect(events.EventBus.MaxNestedDepth).toBe(64);
	});
});
