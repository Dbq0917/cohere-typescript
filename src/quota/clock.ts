/** Clock and sleeping helpers. */

import { QuotaAbortedError } from "./errors";
import type { Clock } from "./types";

/** Mutable clock for deterministic window/lease tests. */
export class ManualClock implements Clock {
    private current: number;

    constructor(start: number = Date.now()) {
        this.current = start;
    }

    now(): number {
        return this.current;
    }

    /** Advance the clock by `ms` and return the new time. */
    advance(ms: number): number {
        this.current += ms;
        return this.current;
    }

    /** Set the clock to an absolute epoch ms value. */
    set(value: number): void {
        this.current = value;
    }
}

/** Promise-based sleep using real timers; the timer is unref'd. */
export function sleepReal(ms: number): Promise<void> {
    return new Promise((resolve) => {
        // Ref'd on purpose: callers await this sleep inside lock polling and
        // retry backoff; an unref'd timer could let a standalone CLI process
        // exit silently while waiting for the lock/backoff.
        setTimeout(resolve, Math.max(0, ms));
    });
}

/** Sleep that rejects early when `signal` aborts. */
export function sleepInterruptible(ms: number, signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) {
        return Promise.reject(new QuotaAbortedError());
    }
    return new Promise((resolve, reject) => {
        const delay = Math.max(0, ms);
        const onAbort = (): void => {
            clearTimeout(handle);
            reject(new QuotaAbortedError());
        };
        const handle = setTimeout(() => {
            signal?.removeEventListener("abort", onAbort);
            resolve();
        }, delay);
        signal?.addEventListener("abort", onAbort, { once: true });
    });
}
