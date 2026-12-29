import { Queue } from './queue.js';

/** The longest delay Node timers support; a longer one fires at once. */
const MAX_DELAY_MS = 2_147_483_647;
const DEFAULT_MAX_GROUPS = 1024;
/** Source reads made with no `next()` pending before the event loop gets a turn. */
const MAX_READ_AHEAD = 1024;

interface IWaiter<Out> {
	resolve: (result: IteratorResult<Out, undefined>) => void;
	reject: (error: unknown) => void;
}

const Ignore = (): void => {};
const Done = (): IteratorResult<never, undefined> => ({ done: true, value: undefined });

/**
 * Shared plumbing of the operators. It reads the source only while a `next()` is pending, unless
 * `ReadsAhead` is set, with at most one source `next()` outstanding. Not an async generator:
 * `return()` on a generator waits for the source.
 */
abstract class Operator<T, Out> implements AsyncIterableIterator<Out, undefined> {
	private readonly source: AsyncIterator<T>;
	private readonly ready = new Queue<Out>();
	private readonly waiters = new Queue<IWaiter<Out>>();
	private reading = false;
	private finished = false;
	private failure: { error: unknown } | undefined;
	private readAhead = 0;
	private yielding = false;

	constructor(source: AsyncIterable<T>) {
		this.source = source[Symbol.asyncIterator]();
	}

	next(): Promise<IteratorResult<Out, undefined>> {
		const result = new Promise<IteratorResult<Out, undefined>>((resolve, reject) => this.waiters.Push({ resolve, reject }));
		this.Settle();
		this.Read();
		return result;
	}

	async return(): Promise<IteratorResult<Out, undefined>> {
		const wasFinished = this.finished;
		this.finished = true;
		this.failure = undefined;
		this.Cancel();
		this.ready.Clear();
		this.Settle();
		if (!wasFinished) {
			const closed = this.source.return?.();
			// A generator source finishes `return()` only after its pending `next()`: do not wait for that.
			if (this.reading) {
				closed?.then(Ignore, Ignore);
			} else {
				await closed;
			}
		}
		return Done();
	}

	[Symbol.asyncIterator](): this {
		return this;
	}

	/**
	 * Keep reading after the first `next()`, whether or not one is pending, and hold only the
	 * latest undelivered output.
	 */
	protected get ReadsAhead(): boolean {
		return false;
	}

	/** Takes one source item. */
	protected abstract Accept(item: T): void;
	/** The source ended: emit what is pending. */
	protected abstract Flush(): void;
	/** Clears timers and pending state. */
	protected abstract Cancel(): void;

	protected Emit(value: Out): void {
		if (this.ReadsAhead) {
			this.ready.Clear();
		}
		this.ready.Push(value);
		this.Settle();
	}

	private Settle(): void {
		while (this.waiters.Length > 0) {
			if (this.ready.Length > 0) {
				this.waiters.Shift().resolve({ done: false, value: this.ready.Shift() });
			} else if (!this.finished) {
				return;
			} else if (this.failure !== undefined) {
				const { error } = this.failure;
				this.failure = undefined;
				this.waiters.Shift().reject(error);
			} else {
				this.waiters.Shift().resolve(Done());
			}
		}
	}

	private Read(): void {
		if (this.reading || this.finished) {
			return;
		}
		if (this.waiters.Length > 0) {
			this.readAhead = 0;
		} else if (!this.ReadsAhead) {
			return;
		} else if (this.readAhead < MAX_READ_AHEAD) {
			this.readAhead += 1;
		} else {
			// An always ready source would otherwise starve timers and I/O.
			if (!this.yielding) {
				this.yielding = true;
				setImmediate(() => {
					this.yielding = false;
					this.readAhead = 0;
					this.Read();
				});
			}
			return;
		}
		this.reading = true;
		new Promise<IteratorResult<T>>((resolve) => resolve(this.source.next())).then(
			(result) => {
				this.reading = false;
				if (this.finished) {
					return;
				}
				if (result.done) {
					this.Finish();
					return;
				}
				try {
					this.Accept(result.value);
				} catch (error) {
					// Thrown by the caller's key function: the source is still live, so close it.
					this.source.return?.().then(Ignore, Ignore);
					this.Finish({ error });
					return;
				}
				this.Read();
			},
			(error: unknown) => {
				this.reading = false;
				if (!this.finished) {
					this.Finish({ error });
				}
			},
		);
	}

	private Finish(failure?: { error: unknown }): void {
		this.Flush();
		this.Cancel();
		this.finished = true;
		this.failure = failure;
		this.Settle();
	}
}

/**
 * An operator that holds back the latest item until a timer fires. With a delay above 0 it reads
 * ahead, so that a slow consumer gets the latest output and not one left waiting in the source.
 */
abstract class TimedOperator<T> extends Operator<T, T> {
	protected pending: { item: T } | undefined;
	private timer: ReturnType<typeof setTimeout> | undefined;

	constructor(
		source: AsyncIterable<T>,
		protected readonly delayMs: number,
	) {
		super(source);
	}

	protected override get ReadsAhead(): boolean {
		// A zero delay yields every item, so it must not replace any.
		return this.delayMs > 0;
	}

	protected get IsArmed(): boolean {
		return this.timer !== undefined;
	}

	protected Arm(delayMs: number): void {
		this.Disarm();
		this.timer = setTimeout(() => {
			this.timer = undefined;
			this.Flush();
		}, delayMs);
	}

	protected Disarm(): void {
		clearTimeout(this.timer);
		this.timer = undefined;
	}

	protected Flush(): void {
		const pending = this.pending;
		if (pending !== undefined) {
			this.pending = undefined;
			this.Emit(pending.item);
		}
	}

	protected Cancel(): void {
		this.Disarm();
		this.pending = undefined;
	}
}

class Debounce<T> extends TimedOperator<T> {
	protected Accept(item: T): void {
		if (this.delayMs === 0) {
			this.Emit(item);
			return;
		}
		this.pending = { item };
		this.Arm(this.delayMs);
	}
}

class Throttle<T> extends TimedOperator<T> {
	private emittedAt = -Infinity;

	protected Accept(item: T): void {
		// The clock is read here too: a source that is always ready starves the timer.
		const remaining = this.emittedAt + this.delayMs - performance.now();
		if (remaining <= 0) {
			this.Cancel();
			this.emittedAt = performance.now();
			this.Emit(item);
			return;
		}
		this.pending = { item };
		if (!this.IsArmed) {
			this.Arm(Math.ceil(remaining));
		}
	}

	protected override Flush(): void {
		if (this.pending !== undefined) {
			this.emittedAt = performance.now();
		}
		super.Flush();
	}
}

class Chunk<T> extends Operator<T, T[]> {
	private items: T[] = [];

	constructor(
		source: AsyncIterable<T>,
		private readonly size: number,
	) {
		super(source);
	}

	protected Accept(item: T): void {
		this.items.push(item);
		if (this.items.length === this.size) {
			this.Flush();
		}
	}

	protected Flush(): void {
		if (this.items.length > 0) {
			const items = this.items;
			this.items = [];
			this.Emit(items);
		}
	}

	protected Cancel(): void {
		this.items = [];
	}
}

class GroupByKey<T, K> extends Operator<T, [K, T[]]> {
	// In order of creation, which is the order of each group's first item.
	private readonly groups = new Map<K, T[]>();

	constructor(
		source: AsyncIterable<T>,
		private readonly keyFn: (item: T) => K,
		private readonly flushSize: number,
		private readonly maxGroups: number,
	) {
		super(source);
	}

	protected Accept(item: T): void {
		const key = this.keyFn(item);
		let group = this.groups.get(key);
		if (group === undefined) {
			group = [];
			if (this.flushSize > 1) {
				if (this.groups.size >= this.maxGroups) {
					const [oldest] = this.groups;
					this.Yield(oldest[0], oldest[1]);
				}
				this.groups.set(key, group);
			}
		}
		group.push(item);
		if (group.length >= this.flushSize) {
			this.Yield(key, group);
		}
	}

	protected Flush(): void {
		for (const [key, group] of this.groups) {
			this.Yield(key, group);
		}
	}

	protected Cancel(): void {
		this.groups.clear();
	}

	private Yield(key: K, group: T[]): void {
		this.groups.delete(key);
		this.Emit([key, group]);
	}
}

function RequireCount(name: string, value: number): void {
	if (!(Number.isInteger(value) && value >= 1)) {
		throw new RangeError(`${name} must be an integer of at least 1: ${value}`);
	}
}

function RequireDelay(name: string, value: number): void {
	if (!(value >= 0 && value <= MAX_DELAY_MS)) {
		throw new RangeError(`${name} must be from 0 to ${MAX_DELAY_MS}: ${value}`);
	}
}

/**
 * Yields an item once the source has been quiet for `quietMs` after it; a newer item replaces it.
 * A source that is never quiet yields nothing until it ends. With `quietMs` above 0, the source is
 * read without waiting for the consumer, and a newer output replaces an undelivered one.
 */
export function DebounceEvents<T>(source: AsyncIterable<T>, quietMs: number): AsyncIterableIterator<T> {
	RequireDelay('quietMs', quietMs);
	return new Debounce(source, quietMs);
}

/**
 * Yields the first item at once, then at most one per `intervalMs`: the latest of each window.
 * A pending item is yielded at once when the source ends. With `intervalMs` above 0, the source is
 * read without waiting for the consumer, and a newer output replaces an undelivered one.
 */
export function ThrottleEvents<T>(source: AsyncIterable<T>, intervalMs: number): AsyncIterableIterator<T> {
	RequireDelay('intervalMs', intervalMs);
	return new Throttle(source, intervalMs);
}

/** Yields arrays of `size` items, and a shorter last one when the source ends. */
export function ChunkEvents<T>(source: AsyncIterable<T>, size: number): AsyncIterableIterator<T[]> {
	RequireCount('size', size);
	return new Chunk(source, size);
}

/**
 * Collects items per key and yields `[key, items]` when a group holds `flushSize` items. At most
 * `maxGroups` (default 1024) groups are pending: a further key yields the oldest group early. When
 * the source ends, the pending groups follow in the order of their first item.
 */
export function GroupEventsByKey<T, K>(
	source: AsyncIterable<T>,
	keyFn: (item: T) => K,
	flushSize: number,
	options: { maxGroups?: number } = {},
): AsyncIterableIterator<[K, T[]]> {
	const { maxGroups = DEFAULT_MAX_GROUPS } = options;
	RequireCount('flushSize', flushSize);
	RequireCount('maxGroups', maxGroups);
	return new GroupByKey(source, keyFn, flushSize, maxGroups);
}
