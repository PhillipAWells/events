/** Why a handler failed, as passed to `onError`. */
export type THandlerFailure =
	/** The handler or its filter threw, or the promise it returned rejected. */
	| { kind: 'error'; error: unknown }
	/** This many publishes made while the handler ran were dropped over a nesting limit. */
	| { kind: 'nested-publish-rejected'; count: number };

/** Options of `EventBus.Subscribe`. */
export interface ISubscribeOptions<E> {
	/** The handler receives only the events this accepts. */
	filter?: (event: E) => boolean;
	/** Receives the failures of the handler. Without it they are dropped. */
	onError?: (failure: THandlerFailure) => void;
}

/** Options of `EventBus.Stream`. */
export interface IStreamOptions<E> {
	/** The stream queues only the events this accepts. */
	filter?: (event: E) => boolean;
	/** Unread events held: an integer of at least 1, or `Infinity`. Default 1000. */
	capacity?: number;
	/** What happens to an event that finds the stream full. Default `drop-oldest`. */
	overflow?: 'drop-oldest' | 'drop-newest' | 'error';
}

/** A registered callback or close listener. */
export interface ISubscription {
	/** Removes the registration. Calling it again does nothing. */
	Unsubscribe(): void;
	/** `false` after `Unsubscribe` or once the bus is closed. */
	readonly IsActive: boolean;
	[Symbol.dispose](): void;
}
