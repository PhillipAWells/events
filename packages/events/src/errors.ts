/** A stream with `overflow: 'error'` received an event while it was full. */
export class BufferOverflowError extends Error {
	public readonly capacity: number;

	constructor(capacity: number) {
		super(`event stream overflowed its capacity of ${capacity}`);
		this.name = 'BufferOverflowError';
		this.capacity = capacity;
	}
}

/** Close listeners threw. The bus is closed. `errors` holds what they threw, unredacted. */
export class CloseError extends AggregateError {
	constructor(errors: unknown[]) {
		super(errors, `${errors.length} error(s) while closing the bus`);
		this.name = 'CloseError';
	}
}
