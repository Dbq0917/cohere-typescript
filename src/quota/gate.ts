/**
 * Process-local traffic gate for one entry point (web server process or batch
 * script process).
 *
 * - `maxConcurrent` bounds in-flight calls;
 * - `maxQueue` bounds waiters so a backed-up process fails fast instead of
 *   growing an unbounded queue;
 * - `pause(ms)` is the "backoff signal" reaction: after a gateway rejection
 *   every local caller stops being admitted until the pause expires, then
 *   the FIFO queue drains.
 *
 * Cross-process coordination of the same signal lives in the shared quota
 * file's backoff record; this gate only governs the current process.
 */

import { GateQueueFullError, GateWaitTimeoutError, QuotaAbortedError } from "./errors";

export interface GateOptions {
    /** Maximum concurrently admitted calls. Defaults to 8. */
    maxConcurrent?: number;
    /** Maximum queued waiters before new acquires fail fast. Defaults to 64. */
    maxQueue?: number;
    /** Default queue wait timeout in ms; 0 disables. Defaults to 0. */
    queueTimeoutMs?: number;
    /** Clock seam (defaults to Date.now). */
    now?: () => number;
}

export interface GateAcquireOptions {
    signal?: AbortSignal;
    /** Per-call queue timeout override in ms; falls back to `queueTimeoutMs`. */
    timeoutMs?: number;
}

export interface GateSlot {
    readonly released: boolean;
    release(): void;
}

export interface GateState {
    active: number;
    waiting: number;
    maxConcurrent: number;
    maxQueue: number;
    paused: boolean;
    pausedUntil: number;
    pauseReason?: string;
}

interface Waiter {
    resolve: (slot: GateSlot) => void;
    reject: (error: Error) => void;
    enqueuedAt: number;
    timeoutHandle: ReturnType<typeof setTimeout> | null;
    signal: AbortSignal | undefined;
    onAbort: (() => void) | null;
}

class GateSlotImpl implements GateSlot {
    released = false;

    constructor(private readonly onRelease: (slot: GateSlotImpl) => void) {}

    release(): void {
        if (this.released) {
            return;
        }
        this.released = true;
        this.onRelease(this);
    }
}

export class ProcessGate {
    private readonly maxConcurrentValue: number;
    private readonly maxQueueValue: number;
    private readonly queueTimeoutMsValue: number;
    private readonly now: () => number;
    private activeCount = 0;
    private readonly waiters: Waiter[] = [];
    private pausedUntil = 0;
    private pauseReason: string | undefined;
    private pauseTimer: ReturnType<typeof setTimeout> | null = null;
    private disposed = false;

    constructor(options: GateOptions = {}) {
        this.maxConcurrentValue = options.maxConcurrent ?? 8;
        this.maxQueueValue = options.maxQueue ?? 64;
        this.queueTimeoutMsValue = options.queueTimeoutMs ?? 0;
        this.now = options.now ?? ((): number => Date.now());
        if (!Number.isInteger(this.maxConcurrentValue) || this.maxConcurrentValue <= 0) {
            throw new Error("ProcessGate maxConcurrent must be a positive integer");
        }
        if (!Number.isInteger(this.maxQueueValue) || this.maxQueueValue < 0) {
            throw new Error("ProcessGate maxQueue must be a non-negative integer");
        }
    }

    get maxConcurrent(): number {
        return this.maxConcurrentValue;
    }

    get maxQueue(): number {
        return this.maxQueueValue;
    }

    getState(): GateState {
        return {
            active: this.activeCount,
            waiting: this.waiters.length,
            maxConcurrent: this.maxConcurrentValue,
            maxQueue: this.maxQueueValue,
            paused: this.now() < this.pausedUntil,
            pausedUntil: this.pausedUntil,
            pauseReason: this.pauseReason,
        };
    }

    /** Pause admissions for `durationMs` (extends an existing pause). */
    pause(durationMs: number, reason?: string): void {
        if (!Number.isFinite(durationMs) || durationMs < 0) {
            throw new Error(`pause duration must be a non-negative number, got ${String(durationMs)}`);
        }
        this.pausedUntil = Math.max(this.pausedUntil, this.now() + durationMs);
        if (reason !== undefined) {
            this.pauseReason = reason;
        }
        if (this.pauseTimer !== null) {
            clearTimeout(this.pauseTimer);
            this.pauseTimer = null;
        }
        if (durationMs > 0) {
            this.pauseTimer = setTimeout(() => {
                this.pauseTimer = null;
                if (this.now() >= this.pausedUntil) {
                    this.pauseReason = undefined;
                }
                this.pump();
            }, durationMs);
        } else {
            this.pausedUntil = 0;
            this.pauseReason = undefined;
            this.pump();
        }
    }

    /** End any pause immediately and drain the queue. */
    resume(): void {
        if (this.pauseTimer !== null) {
            clearTimeout(this.pauseTimer);
            this.pauseTimer = null;
        }
        this.pausedUntil = 0;
        this.pauseReason = undefined;
        this.pump();
    }

    /**
     * Acquire a slot, queueing FIFO when at capacity. Rejects fast with
     * `GateQueueFullError` when the queue cap is reached, and supports
     * abort/timeout while waiting.
     */
    async acquire(options: GateAcquireOptions = {}): Promise<GateSlot> {
        if (this.disposed) {
            throw new QuotaAbortedError("ProcessGate has been disposed");
        }
        if (options.signal?.aborted) {
            throw new QuotaAbortedError();
        }
        if (this.activeCount >= this.maxConcurrentValue && this.waiters.length >= this.maxQueueValue) {
            throw new GateQueueFullError(
                `Gate queue is full: ${this.waiters.length}/${this.maxQueueValue} waiters with ${this.activeCount} active`,
            );
        }

        const timeoutMs = options.timeoutMs ?? this.queueTimeoutMsValue;
        return new Promise<GateSlot>((resolve, reject) => {
            const waiter: Waiter = {
                resolve,
                reject,
                enqueuedAt: this.now(),
                timeoutHandle: null,
                signal: options.signal,
                onAbort: null,
            };
            if (timeoutMs > 0) {
                waiter.timeoutHandle = setTimeout(() => {
                    this.removeWaiter(waiter);
                    reject(new GateWaitTimeoutError(timeoutMs));
                }, timeoutMs);
            }
            if (options.signal) {
                waiter.onAbort = (): void => {
                    this.removeWaiter(waiter);
                    reject(new QuotaAbortedError());
                };
                options.signal.addEventListener("abort", waiter.onAbort, { once: true });
            }
            this.waiters.push(waiter);
            this.pump();
        });
    }

    /** Run `task` while holding a gate slot. */
    async run<T>(task: () => Promise<T> | T, options?: GateAcquireOptions): Promise<T> {
        const slot = await this.acquire(options);
        try {
            return await task();
        } finally {
            slot.release();
        }
    }

    /** Reject all waiters and stop timers; the gate cannot be reused. */
    dispose(): void {
        this.disposed = true;
        if (this.pauseTimer !== null) {
            clearTimeout(this.pauseTimer);
            this.pauseTimer = null;
        }
        const pending = this.waiters.splice(0, this.waiters.length);
        for (const waiter of pending) {
            this.clearWaiterTimers(waiter);
            waiter.reject(new QuotaAbortedError("ProcessGate disposed"));
        }
    }

    private removeWaiter(waiter: Waiter): void {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) {
            this.waiters.splice(index, 1);
        }
        this.clearWaiterTimers(waiter);
        if (waiter.signal !== undefined && waiter.onAbort !== null) {
            waiter.signal.removeEventListener("abort", waiter.onAbort);
        }
    }

    private clearWaiterTimers(waiter: Waiter): void {
        if (waiter.timeoutHandle !== null) {
            clearTimeout(waiter.timeoutHandle);
            waiter.timeoutHandle = null;
        }
    }

    private pump(): void {
        if (this.disposed) {
            return;
        }
        if (this.now() < this.pausedUntil) {
            return;
        }
        while (this.activeCount < this.maxConcurrentValue && this.waiters.length > 0) {
            const waiter = this.waiters.shift();
            if (waiter === undefined) {
                break;
            }
            this.clearWaiterTimers(waiter);
            if (waiter.signal?.aborted) {
                continue;
            }
            if (waiter.signal !== undefined && waiter.onAbort !== null) {
                waiter.signal.removeEventListener("abort", waiter.onAbort);
            }
            this.activeCount += 1;
            const slot = new GateSlotImpl((releasedSlot) => this.handleSlotRelease(releasedSlot));
            waiter.resolve(slot);
        }
    }

    private handleSlotRelease(slot: GateSlotImpl): void {
        void slot;
        this.activeCount = Math.max(0, this.activeCount - 1);
        this.pump();
    }
}
