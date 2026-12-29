/** Lets pending promise reactions run. */
export const Tick = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));
