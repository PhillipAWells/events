import { CloseError } from './errors.js';
import { Queue } from './queue.js';
import { DEFAULT_STREAM_CAPACITY, EventStream, ResolveLimits } from './stream.js';
import type { ISubscribeOptions, ISubscription, IStreamOptions, THandlerFailure } from './types.js';

const MAX_NESTED_EVENTS = 1024;
const MAX_NESTED_DEPTH = 64;

/** A callback or a stream registration, as delivery sees it. */
interface ITarget<E> {
	Deliver(event: E): void;
	/** The bus closed. */
	Seal(): void;
}

/** Registrations in order, with a copy that stays fixed while an event is delivered. */
class Registry<T> {
	private readonly entries = new Set<T>();
	private snapshot: readonly T[] | undefined;

	get Size(): number {
		return this.entries.size;
	}

	Add(entry: T): void {
		this.entries.add(entry);
		this.snapshot = undefined;
	}

	Remove(entry: T): void {
		if (this.entries.delete(entry)) {
			this.snapshot = undefined;
		}
	}

	Has(entry: T): boolean {
		return this.entries.has(entry);
	}

	Snapshot(): readonly T[] {
		return (this.snapshot ??= [...this.entries]);
	}

	TakeAll(): readonly T[] {
		const all = this.Snapshot();
		this.entries.clear();
		this.snapshot = undefined;
		return all;
	}
}

/** The state of one outermost `Publish`. */
interface IDelivery<E> {
	/** Nesting depth of the event being delivered. */
	depth: number;
	/** Nested publishes rejected so far. */
	rejected: number;
	queue: Queue<{ event: E; depth: number }>;
}

const Ignore = (): void => {};

/** Keeps a rejection of a returned promise from going unhandled. */
function Observe(result: unknown, onRejected: (error: unknown) => void): void {
	if (result !== undefined && result !== null) {
		Promise.resolve(result).then(undefined, onRejected);
	}
}

function CreateSubscription(isActive: () => boolean, remove: () => void): ISubscription {
	return {
		get IsActive() {
			return isActive();
		},
		Unsubscribe: remove,
		[Symbol.dispose]: remove,
	};
}

/**
 * An in-process publish/subscribe bus for events of one type. Callbacks run synchronously inside
 * `Publish`; streams queue events for an async consumer.
 */
export class EventBus<E> {
	/** The default capacity of `Stream` and of each side of `Partition`. */
	static readonly DefaultStreamCapacity = DEFAULT_STREAM_CAPACITY;
	/** Nested publishes that can be queued at once. */
	static readonly MaxNestedEvents = MAX_NESTED_EVENTS;
	/** How deep nested publishes can chain. */
	static readonly MaxNestedDepth = MAX_NESTED_DEPTH;

	private readonly callbacks = new Registry<ITarget<E>>();
	private readonly streams = new Registry<ITarget<E>>();
	private readonly closeListeners = new Set<{ listener: () => void }>();
	private readonly droppedNested = { depth: 0, queue: 0 };
	private delivery: IDelivery<E> | undefined;
	private closed = false;

	/** `true` once `Close` has been called. */
	get IsClosed(): boolean {
		return this.closed;
	}

	/** Registered callbacks plus live streams; a partition counts once. */
	get SubscriptionCount(): number {
		return this.callbacks.Size + this.streams.Size;
	}

	/** Nested publishes dropped over `MaxNestedDepth` (`depth`) or `MaxNestedEvents` (`queue`). */
	get DroppedNested(): { depth: number; queue: number } {
		return { ...this.droppedNested };
	}

	/**
	 * Delivers `event` to the callbacks in subscription order, then to the streams. A publish made
	 * while this bus is delivering is queued until the current event has reached everyone. Does
	 * nothing once the bus is closed, and never throws for subscriber code.
	 */
	Publish(event: E): void {
		if (this.delivery !== undefined) {
			this.Enqueue(this.delivery, event);
			return;
		}
		if (this.closed || this.SubscriptionCount === 0) {
			return;
		}
		const delivery: IDelivery<E> = { depth: 0, rejected: 0, queue: new Queue() };
		this.delivery = delivery;
		try {
			this.Deliver(event);
			while (delivery.queue.Length > 0) {
				const next = delivery.queue.Shift();
				delivery.depth = next.depth;
				if (!this.closed) {
					this.Deliver(next.event);
				}
			}
		} finally {
			this.delivery = undefined;
		}
	}

	/**
	 * Calls `handler` for each event. A throw or a rejected promise goes to `options.onError`; the
	 * returned promise is not awaited. On a closed bus the subscription is inactive.
	 */
	Subscribe(handler: (event: E) => void | PromiseLike<void>, options: ISubscribeOptions<E> = {}): ISubscription {
		const { filter, onError } = options;
		const Report = (failure: THandlerFailure): void => {
			if (onError === undefined) {
				return;
			}
			try {
				Observe(onError(failure), Ignore);
			} catch {
				// A failing error callback must not affect the other subscribers.
			}
		};
		const ReportError = (error: unknown): void => Report({ kind: 'error', error });
		const target: ITarget<E> = {
			Deliver: (event) => {
				const rejectedBefore = this.delivery?.rejected ?? 0;
				try {
					if (filter === undefined || filter(event)) {
						Observe(handler(event), ReportError);
					}
				} catch (error) {
					ReportError(error);
				}
				const count = (this.delivery?.rejected ?? 0) - rejectedBefore;
				if (count > 0) {
					Report({ kind: 'nested-publish-rejected', count });
				}
			},
			Seal: Ignore,
		};
		if (!this.closed) {
			this.callbacks.Add(target);
		}
		return CreateSubscription(
			() => this.callbacks.Has(target),
			() => this.callbacks.Remove(target),
		);
	}

	/**
	 * A new stream of the events published from now on. On a closed bus it has already ended.
	 * Throws `RangeError` for an invalid `capacity` or `overflow`.
	 */
	Stream(options: IStreamOptions<E> = {}): EventStream<E> {
		const limits = ResolveLimits(options);
		const { filter } = options;
		const stream: EventStream<E> = new EventStream<E>(limits, () => this.streams.Remove(target));
		const target: ITarget<E> = {
			Deliver: (event) => {
				let accepted: boolean;
				try {
					accepted = filter === undefined || filter(event);
				} catch {
					return;
				}
				if (accepted) {
					stream.Push(event);
				}
			},
			Seal: () => stream.Seal(),
		};
		this.Register(target);
		return stream;
	}

	/**
	 * Splits the bus into the events `predicate` accepts and the rest, with one subscription. Each
	 * side has its own queue of the given capacity. A predicate that throws ends both sides.
	 */
	Partition(predicate: (event: E) => boolean, options: Omit<IStreamOptions<E>, 'filter'> = {}): [EventStream<E>, EventStream<E>] {
		const limits = ResolveLimits(options);
		let open = 2;
		const Release = (): void => {
			open -= 1;
			if (open === 0) {
				this.streams.Remove(target);
			}
		};
		const accepted = new EventStream<E>(limits, Release);
		const rejected = new EventStream<E>(limits, Release);
		const target: ITarget<E> = {
			Deliver: (event) => {
				let side: EventStream<E>;
				try {
					side = predicate(event) ? accepted : rejected;
				} catch {
					accepted.FailPredicate();
					rejected.FailPredicate();
					this.streams.Remove(target);
					return;
				}
				side.Push(event);
			},
			Seal: () => {
				accepted.Seal();
				rejected.Seal();
			},
		};
		this.Register(target);
		return [accepted, rejected];
	}

	/**
	 * Runs `listener` when the bus closes, or at once if it is closed (a throw then reaches the
	 * caller). `Unsubscribe` removes a listener that has not run.
	 */
	OnClose(listener: () => void): ISubscription {
		const entry = { listener };
		if (this.closed) {
			Observe(listener(), Ignore);
		} else {
			this.closeListeners.add(entry);
		}
		const Remove = (): void => {
			this.closeListeners.delete(entry);
		};
		return CreateSubscription(() => this.closeListeners.has(entry), Remove);
	}

	/**
	 * Closes the bus: streams end after their unread events, subscriptions are removed and the
	 * `OnClose` listeners run once, in registration order. Later calls do nothing. Throws
	 * `CloseError` when listeners threw; the bus is closed either way.
	 */
	Close(): void {
		if (this.closed) {
			return;
		}
		this.closed = true;
		this.callbacks.TakeAll();
		for (const stream of this.streams.TakeAll()) {
			stream.Seal();
		}
		const listeners = [...this.closeListeners];
		this.closeListeners.clear();
		const errors: unknown[] = [];
		for (const { listener } of listeners) {
			try {
				Observe(listener(), Ignore);
			} catch (error) {
				errors.push(error);
			}
		}
		if (errors.length > 0) {
			throw new CloseError(errors);
		}
	}

	private Register(target: ITarget<E>): void {
		if (this.closed) {
			target.Seal();
		} else {
			this.streams.Add(target);
		}
	}

	private Enqueue(delivery: IDelivery<E>, event: E): void {
		const depth = delivery.depth + 1;
		if (depth > MAX_NESTED_DEPTH) {
			this.droppedNested.depth += 1;
		} else if (delivery.queue.Length >= MAX_NESTED_EVENTS) {
			this.droppedNested.queue += 1;
		} else {
			delivery.queue.Push({ event, depth });
			return;
		}
		delivery.rejected += 1;
	}

	private Deliver(event: E): void {
		// Both copies are taken first, so changes made by a callback do not affect this event.
		const callbacks = this.callbacks.Snapshot();
		const streams = this.streams.Snapshot();
		for (const target of callbacks) {
			target.Deliver(event);
		}
		for (const target of streams) {
			target.Deliver(event);
		}
	}
}
