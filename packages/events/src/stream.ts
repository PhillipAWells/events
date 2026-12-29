import { BufferOverflowError } from './errors.js';
import { Queue } from './queue.js';
import type { IStreamOptions } from './types.js';

export const DEFAULT_STREAM_CAPACITY = 1000;

type TOverflow = NonNullable<IStreamOptions<unknown>['overflow']>;

const OVERFLOW_MODES: readonly TOverflow[] = ['drop-oldest', 'drop-newest', 'error'];

export interface IStreamLimits {
	capacity: number;
	overflow: TOverflow;
}

/** Applies the defaults and rejects values outside the documented range. */
export function ResolveLimits(options: Pick<IStreamOptions<unknown>, 'capacity' | 'overflow'>): IStreamLimits {
	const { capacity = DEFAULT_STREAM_CAPACITY, overflow = 'drop-oldest' } = options;
	if (capacity !== Infinity && !(Number.isInteger(capacity) && capacity >= 1)) {
		throw new RangeError(`capacity must be an integer of at least 1, or Infinity: ${capacity}`);
	}
	if (!OVERFLOW_MODES.includes(overflow)) {
		throw new RangeError(`unknown overflow mode: ${String(overflow)}`);
	}
	return { capacity, overflow };
}

interface IWaiter<E> {
	resolve: (result: IteratorResult<E, undefined>) => void;
}

const Done = (): IteratorResult<never, undefined> => ({ done: true, value: undefined });

/**
 * The queue of one stream subscriber, read as an async iterator. It receives every event published
 * after it was created, whether or not it is read. A bus creates it; `Close` it (or leave a
 * `for await` loop over it) to unsubscribe.
 */
export class EventStream<E> implements AsyncIterableIterator<E, undefined>, AsyncDisposable {
	private readonly limits: IStreamLimits;
	private readonly queue = new Queue<E>();
	// Non-empty only while `queue` is empty and the stream is open.
	private readonly waiters = new Queue<IWaiter<E>>();
	private release: (() => void) | undefined;
	private sealed = false;
	private overflowError: BufferOverflowError | undefined;
	private dropped = 0;
	private predicateFailed = false;

	/** @internal `release` removes the subscription from the bus. */
	constructor(limits: IStreamLimits, release: () => void) {
		this.limits = limits;
		this.release = release;
	}

	/** The number of unread events. A pending overflow error is not counted. */
	get Length(): number {
		return this.queue.Length;
	}

	/** Events discarded because the stream was full, by `drop-oldest` or `drop-newest`. */
	get Dropped(): number {
		return this.dropped;
	}

	/** `true` once nothing more can be read. */
	get IsEnded(): boolean {
		return this.sealed && this.queue.Length === 0 && this.overflowError === undefined;
	}

	/** `true` on both sides of a partition whose predicate threw. */
	get PredicateFailed(): boolean {
		return this.predicateFailed;
	}

	/**
	 * The next event, waiting for one if needed. Pending calls resolve in call order. With
	 * `overflow: 'error'` it rejects once with `BufferOverflowError`, after the queued events.
	 */
	next(): Promise<IteratorResult<E, undefined>> {
		if (this.queue.Length > 0) {
			return Promise.resolve({ done: false, value: this.queue.Shift() });
		}
		if (this.overflowError !== undefined) {
			const error = this.overflowError;
			this.overflowError = undefined;
			return Promise.reject(error);
		}
		if (this.sealed) {
			return Promise.resolve(Done());
		}
		return new Promise((resolve) => this.waiters.Push({ resolve }));
	}

	/** Same as `Close`; `for await` calls it on `break`, `return` and `throw`. */
	return(): Promise<IteratorResult<E, undefined>> {
		this.Close();
		return Promise.resolve(Done());
	}

	/** Unsubscribes, discards unread events and resolves every pending `next()` with done. */
	Close(): void {
		this.predicateFailed = false;
		this.Discard();
	}

	/** Removes and returns the unread events without waiting. A pending overflow error stays for `next()`. */
	Drain(): E[] {
		return this.queue.TakeAll();
	}

	[Symbol.asyncIterator](): this {
		return this;
	}

	[Symbol.asyncDispose](): Promise<void> {
		this.Close();
		return Promise.resolve();
	}

	/** @internal Offers an event to the stream. */
	Push(event: E): void {
		if (this.sealed) {
			return;
		}
		if (this.waiters.Length > 0) {
			this.waiters.Shift().resolve({ done: false, value: event });
			return;
		}
		if (this.queue.Length < this.limits.capacity) {
			this.queue.Push(event);
			return;
		}
		switch (this.limits.overflow) {
			case 'drop-oldest':
				this.queue.Shift();
				this.queue.Push(event);
				this.dropped += 1;
				break;
			case 'drop-newest':
				this.dropped += 1;
				break;
			case 'error':
				this.overflowError = new BufferOverflowError(this.limits.capacity);
				this.sealed = true;
				this.Release();
				break;
		}
	}

	/** @internal The bus closed: unread events stay readable, then the stream ends. */
	Seal(): void {
		this.sealed = true;
		this.release = undefined;
		while (this.waiters.Length > 0) {
			this.waiters.Shift().resolve(Done());
		}
	}

	/** @internal Ends a partition side whose predicate threw. */
	FailPredicate(): void {
		this.predicateFailed = true;
		this.Discard();
	}

	private Discard(): void {
		this.Release();
		this.queue.Clear();
		this.overflowError = undefined;
		this.Seal();
	}

	private Release(): void {
		const release = this.release;
		this.release = undefined;
		release?.();
	}
}
