/** Consumed slots kept before the array is compacted. */
const COMPACT_AFTER = 64;

/** A FIFO queue with amortised O(1) `Push` and `Shift` that does not retain consumed items. */
export class Queue<T> {
	private items: (T | undefined)[] = [];
	private head = 0;

	get Length(): number {
		return this.items.length - this.head;
	}

	Push(item: T): void {
		this.items.push(item);
	}

	/** The oldest item. Call only when `Length` is above 0. */
	Shift(): T {
		const item = this.items[this.head] as T;
		this.items[this.head] = undefined;
		this.head += 1;
		if (this.head === this.items.length) {
			this.Clear();
		} else if (this.head > COMPACT_AFTER && this.head * 2 > this.items.length) {
			this.items = this.items.slice(this.head);
			this.head = 0;
		}
		return item;
	}

	/** Removes and returns everything, oldest first. */
	TakeAll(): T[] {
		const all = this.items.slice(this.head) as T[];
		this.Clear();
		return all;
	}

	Clear(): void {
		this.items = [];
		this.head = 0;
	}
}
