/**
 * QuotaCoordinator — the shared-account quota authority used by both entry
 * points.
 *
 * Usage (same `stateFile` + `accountId` from the web entry and the batch
 * script):
 *
 * ```ts
 * const quota = new QuotaCoordinator({
 *     stateFile: "/var/lib/bot/quota.json",
 *     accountId: "acct_42", // same API key / account on both entries
 *     quotaLimit: 10_000,
 *     ownerLabel: "web", // or "batch"
 * });
 *
 * await quota.run({
 *     callId: `msg-${messageId}`, // stable logical call id
 *     execute: (ctx) => callUpstream(ctx.signal),
 * });
 * ```
 *
 * The low-level `acquire` / `commit` / `rejectGateway` / `release` methods
 * are also available when an entry owns its own HTTP client.
 */

import { sleepInterruptible } from "./clock";
import { GatewayQuotaRejectedError, LeaseExpiredError, QuotaAbortedError, QuotaExceededError, toError } from "./errors";
import type { ProcessGate } from "./gate";
import {
    ensureCurrentWindow,
    maintainState,
    reapStaleLeases,
    reconcileReservedCounters,
    resolveQuotaOptions,
} from "./ledger";
import { backoffDelayMs, type Classification, classifyOutcome } from "./retry";
import { QuotaFileStore } from "./store";
import type {
    AcquireOptions,
    AttemptInfo,
    BackoffState,
    CleanupReport,
    CommitReceipt,
    JitterStrategy,
    Lease,
    QuotaEntry,
    QuotaOptions,
    QuotaSnapshot,
    ReclaimReport,
    RejectionDecision,
    WindowSnapshot,
} from "./types";

export interface AttemptContext {
    attempt: number;
    callId: string;
    lease: Lease;
    signal?: AbortSignal;
}

export interface RunOptions<T> {
    /** Stable identity of the logical call; retries/duplicates share it. */
    callId: string;
    /** Perform the actual upstream call. Resolve with the response or throw. */
    execute: (context: AttemptContext) => Promise<T> | T;
    /** Quota units consumed by this call. Defaults to 1. */
    units?: number;
    /** Entry-point label stamped on the lease. */
    label?: string;
    /** Total attempts including the first. Defaults to 4. */
    maxAttempts?: number;
    /** Base exponential backoff in ms. Defaults to 200. */
    baseDelayMs?: number;
    /** Backoff cap in ms. Defaults to 8_000. */
    maxDelayMs?: number;
    /** Jitter strategy. Defaults to `"full"` so entries stagger. */
    jitter?: JitterStrategy;
    /** Cancellation signal. */
    signal?: AbortSignal;
    /** Optional in-process gate bounding concurrency/queue and pausing on rejection. */
    gate?: ProcessGate;
    /** Queue wait timeout for the gate, if the gate has no default. */
    gateTimeoutMs?: number;
    /** Override outcome classification. */
    classify?: (result: T | undefined, error: unknown) => Classification;
    /** Decide whether a classification should be retried. */
    shouldRetry?: (classification: Classification, attempt: number) => boolean;
    /** Sleep seam (defaults to interruptible real timers). */
    sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
    /** Observability callback for each attempt phase. */
    onAttempt?: (info: AttemptInfo) => void;
    /** Lease TTL for the reservations created by this run. */
    leaseTtlMs?: number;
}

export class QuotaCoordinator {
    private readonly config: ReturnType<typeof resolveQuotaOptions>;
    private readonly store: QuotaFileStore;
    /** Leases currently held by this process instance, for graceful release. */
    private readonly activeLeases = new Map<string, Lease>();
    /** Same-process deduplication of concurrent identical logical calls. */
    private readonly inflight = new Map<string, Promise<unknown>>();
    private shutdownDisposers: Array<() => void> = [];
    private disposed = false;

    constructor(options: QuotaOptions) {
        this.config = resolveQuotaOptions(options);
        this.store = new QuotaFileStore(this.config);
    }

    get options(): Readonly<ReturnType<typeof resolveQuotaOptions>> {
        return this.config;
    }

    get stateFile(): string {
        return this.config.stateFile;
    }

    /**
     * Claim quota for one logical call. Reclaims stale leases first, so a
     * restarted script immediately gets back quota held by a killed owner.
     * Throws `QuotaExceededError` when the combined window quota is full.
     */
    async acquire(options: AcquireOptions): Promise<Lease> {
        if (this.disposed) {
            throw new QuotaAbortedError("QuotaCoordinator has been disposed");
        }
        const cfg = this.config;
        return this.store.transaction((state, now) => {
            reapStaleLeases(state, now);
            const units = options.units ?? 1;
            if (!Number.isInteger(units) || units <= 0) {
                throw new Error(`units must be a positive integer, got ${String(units)}`);
            }
            const ttlMs = options.ttlMs ?? cfg.leaseTtlMs;
            const window = ensureCurrentWindow(state, now, cfg.windowMs, cfg.quotaLimit);
            const used = window.committedUnits + window.reservedUnits;
            if (used + units > cfg.quotaLimit) {
                throw new QuotaExceededError({
                    limit: cfg.quotaLimit,
                    committedUnits: window.committedUnits,
                    reservedUnits: window.reservedUnits,
                    requestedUnits: units,
                    windowStart: window.start,
                    resetsAt: window.end,
                    accountId: cfg.accountId,
                });
            }
            const entryId = cfg.idFactory();
            const expiresAt = now + ttlMs;
            const entry: QuotaEntry = {
                id: entryId,
                callId: options.callId,
                accountId: cfg.accountId,
                windowStart: window.start,
                units,
                status: "reserved",
                ownerPid: cfg.ownerPid,
                ownerToken: cfg.ownerToken,
                ownerLabel: options.label ?? cfg.ownerLabel,
                leaseExpiresAt: expiresAt,
                attempts: options.attempts ?? 0,
                createdAt: now,
                updatedAt: now,
            };
            state.entries[entryId] = entry;
            window.reservedUnits += units;
            const lease: Lease = {
                entryId,
                callId: options.callId,
                windowKey: window.key,
                windowStart: window.start,
                units,
                expiresAt,
                ownerToken: cfg.ownerToken,
            };
            this.activeLeases.set(entryId, lease);
            return lease;
        });
    }

    /**
     * Settle a lease after the upstream accepted the call. This is the only
     * operation that adds to committed usage. It is idempotent per lease and
     * guarantees at most one charge per `callId` even across processes: a
     * duplicate commit for an already-charged logical call refunds its own
     * reservation and reports `duplicate: true`.
     */
    async commit(lease: Lease): Promise<CommitReceipt> {
        return this.store.transaction((state, now) => {
            const entry = state.entries[lease.entryId];
            if (entry === undefined || entry.ownerToken !== lease.ownerToken) {
                this.activeLeases.delete(lease.entryId);
                throw new LeaseExpiredError(lease.entryId);
            }
            const window = state.windows[String(entry.windowStart)];
            if (window === undefined) {
                throw new LeaseExpiredError(lease.entryId);
            }
            if (entry.status === "committed") {
                this.activeLeases.delete(lease.entryId);
                return {
                    entryId: entry.id,
                    callId: entry.callId,
                    windowKey: window.key,
                    charged: false,
                    duplicate: true,
                    committedUnits: window.committedUnits,
                    committedCalls: window.committedCalls,
                };
            }
            if (entry.status !== "reserved") {
                this.activeLeases.delete(lease.entryId);
                throw new LeaseExpiredError(entry.id);
            }

            const alreadyCharged = Object.values(state.entries).find(
                (candidate) =>
                    candidate.callId === entry.callId && candidate.status === "committed" && candidate.id !== entry.id,
            );
            if (alreadyCharged !== undefined) {
                window.reservedUnits = Math.max(0, window.reservedUnits - entry.units);
                entry.status = "released";
                entry.settledAt = now;
                entry.updatedAt = now;
                entry.reason = "duplicate_commit";
                this.activeLeases.delete(entry.id);
                const chargedWindow = state.windows[String(alreadyCharged.windowStart)];
                return {
                    entryId: entry.id,
                    callId: entry.callId,
                    windowKey: window.key,
                    charged: false,
                    duplicate: true,
                    committedUnits: chargedWindow?.committedUnits ?? 0,
                    committedCalls: chargedWindow?.committedCalls ?? 0,
                };
            }

            window.reservedUnits = Math.max(0, window.reservedUnits - entry.units);
            window.committedUnits += entry.units;
            window.committedCalls += 1;
            window.updatedAt = now;
            entry.status = "committed";
            entry.settledAt = now;
            entry.updatedAt = now;
            entry.reason = "accepted";
            state.backoff = null;
            this.activeLeases.delete(entry.id);
            return {
                entryId: entry.id,
                callId: entry.callId,
                windowKey: window.key,
                charged: true,
                duplicate: false,
                committedUnits: window.committedUnits,
                committedCalls: window.committedCalls,
            };
        });
    }

    /**
     * Settle a lease after an explicit gateway quota/rate rejection: the held
     * units are returned (the rejected attempt is never counted) and a shared
     * backoff deadline is recorded so every entry pauses before retrying.
     */
    async rejectGateway(
        lease: Lease,
        info: {
            attempt?: number;
            retryAfterMs?: number;
            reason?: string;
            baseDelayMs?: number;
            maxDelayMs?: number;
        } = {},
    ): Promise<RejectionDecision> {
        const cfg = this.config;
        return this.store.transaction((state, now) => {
            const entry = state.entries[lease.entryId];
            let attempt = info.attempt ?? 0;
            if (entry !== undefined && entry.ownerToken === lease.ownerToken && entry.status === "reserved") {
                const window = state.windows[String(entry.windowStart)];
                if (window !== undefined) {
                    window.reservedUnits = Math.max(0, window.reservedUnits - entry.units);
                }
                entry.status = "rejected";
                entry.settledAt = now;
                entry.updatedAt = now;
                entry.reason = info.reason ?? "gateway_quota_rejected";
                attempt = info.attempt ?? entry.attempts;
            }
            const baseDelayMs = info.baseDelayMs ?? 200;
            const maxDelayMs = info.maxDelayMs ?? 8_000;
            const floor =
                info.retryAfterMs !== undefined
                    ? Math.max(0, info.retryAfterMs)
                    : Math.min(maxDelayMs, baseDelayMs * 2 ** Math.max(0, attempt));
            const until = now + floor;
            state.backoff = {
                accountId: cfg.accountId,
                until,
                attempt,
                baseDelayMs,
                maxDelayMs,
                updatedAt: now,
                reason: info.reason ?? "gateway_quota_rejected",
            };
            this.activeLeases.delete(lease.entryId);
            return {
                entryId: lease.entryId,
                callId: lease.callId,
                sharedUntil: until,
                sharedRemainingMs: Math.max(0, until - now),
                attempt,
            };
        });
    }

    /** Return a lease without charging (local failure, abort, shutdown). */
    async release(lease: Lease, reason: string = "released"): Promise<void> {
        await this.store.transaction((state, now) => {
            const entry = state.entries[lease.entryId];
            if (entry === undefined || entry.ownerToken !== lease.ownerToken) {
                this.activeLeases.delete(lease.entryId);
                return;
            }
            if (entry.status === "reserved") {
                const window = state.windows[String(entry.windowStart)];
                if (window !== undefined) {
                    window.reservedUnits = Math.max(0, window.reservedUnits - entry.units);
                    window.updatedAt = now;
                }
                entry.status = "released";
                entry.settledAt = now;
                entry.updatedAt = now;
                entry.reason = reason;
            }
            this.activeLeases.delete(lease.entryId);
        });
    }

    /** Extend a lease for a long-running call. */
    async heartbeat(lease: Lease, ttlMs?: number): Promise<Lease> {
        const cfg = this.config;
        return this.store.transaction((state, now) => {
            const entry = state.entries[lease.entryId];
            if (entry === undefined || entry.ownerToken !== lease.ownerToken || entry.status !== "reserved") {
                throw new LeaseExpiredError(lease.entryId);
            }
            const expiresAt = now + (ttlMs ?? cfg.leaseTtlMs);
            entry.leaseExpiresAt = expiresAt;
            entry.updatedAt = now;
            const updated: Lease = { ...lease, expiresAt };
            this.activeLeases.set(lease.entryId, updated);
            return updated;
        });
    }

    /** Reclaim leases whose TTL expired or whose owner process was killed. */
    async reclaimStaleLeases(): Promise<ReclaimReport> {
        return this.store.transaction((state, now) => reapStaleLeases(state, now));
    }

    /** Run retention trimming and the entry/window caps immediately. */
    async cleanup(): Promise<CleanupReport> {
        const cfg = this.config;
        return this.store.transaction((state, now) => maintainState(state, now, cfg));
    }

    /** Current combined view of the shared account quota. */
    async snapshot(now?: number): Promise<QuotaSnapshot> {
        const cfg = this.config;
        return this.store.read((state, readNow) => {
            const currentTime = now ?? readNow;
            reconcileReservedCounters(state, currentTime);
            const currentStart = Math.floor(currentTime / cfg.windowMs) * cfg.windowMs;
            const windows: WindowSnapshot[] = Object.values(state.windows)
                .sort((a, b) => a.start - b.start)
                .map((window) => ({
                    key: window.key,
                    start: window.start,
                    end: window.end,
                    limit: window.limit,
                    committedUnits: window.committedUnits,
                    reservedUnits: window.reservedUnits,
                    committedCalls: window.committedCalls,
                    available: Math.max(0, window.limit - window.committedUnits - window.reservedUnits),
                }));
            const current = windows.find((window) => window.start === currentStart) ?? {
                key: String(currentStart),
                start: currentStart,
                end: currentStart + cfg.windowMs,
                limit: cfg.quotaLimit,
                committedUnits: 0,
                reservedUnits: 0,
                committedCalls: 0,
                available: cfg.quotaLimit,
            };
            const activeLeaseCount = Object.values(state.entries).filter((entry) => entry.status === "reserved").length;
            const committedTotal = windows.reduce((sum, window) => sum + window.committedUnits, 0);
            return {
                accountId: cfg.accountId,
                now: currentTime,
                windowMs: cfg.windowMs,
                current,
                windows,
                entryCount: Object.keys(state.entries).length,
                activeLeaseCount,
                committedTotal,
                backoff: state.backoff,
            };
        });
    }

    /** The shared backoff record, if any. */
    async getBackoff(): Promise<BackoffState | null> {
        return this.store.read((state) => state.backoff);
    }

    /** Wait until the shared backoff deadline passes (interruptible). */
    async waitForSharedBackoff(
        signal?: AbortSignal,
        sleep?: (ms: number, signal?: AbortSignal) => Promise<void>,
    ): Promise<number> {
        const backoff = await this.getBackoff();
        if (backoff === null) {
            return 0;
        }
        const remaining = Math.max(0, backoff.until - this.config.clock.now());
        if (remaining > 0) {
            const sleepFn = sleep ?? sleepInterruptible;
            await sleepFn(remaining, signal);
        }
        return remaining;
    }

    /**
     * Run one logical call through the full quota lifecycle with coordinated
     * retries:
     *
     * 1. wait for the shared rejection cooldown;
     * 2. acquire a local gate slot (bounded queue / pause);
     * 3. claim a time-limited lease from the shared file;
     * 4. execute the upstream call;
     * 5. commit only on accepted outcome; refund on gateway rejection or
     *    failure, recording shared backoff and pausing the local gate;
     * 6. retry with full jitter and the same `callId`.
     *
     * Concurrent calls with the same `callId` in this process share one
     * execution; across processes the commit path guarantees one charge.
     */
    async run<T>(options: RunOptions<T>): Promise<T> {
        const existing = this.inflight.get(options.callId) as Promise<T> | undefined;
        if (existing !== undefined) {
            return existing;
        }
        const promise = this.executeRun(options);
        this.inflight.set(options.callId, promise as Promise<unknown>);
        promise
            .finally(() => {
                if (this.inflight.get(options.callId) === promise) {
                    this.inflight.delete(options.callId);
                }
            })
            .catch(() => undefined);
        return promise;
    }

    private async executeRun<T>(options: RunOptions<T>): Promise<T> {
        const cfg = this.config;
        const maxAttempts = Math.max(1, options.maxAttempts ?? 4);
        const baseDelayMs = options.baseDelayMs ?? 200;
        const maxDelayMs = options.maxDelayMs ?? 8_000;
        const jitter: JitterStrategy = options.jitter ?? "full";
        const sleepFn = options.sleep ?? sleepInterruptible;
        const classify: (result: T | undefined, error: unknown) => Classification =
            options.classify ?? ((result, error) => classifyOutcome(result, error));
        const shouldRetry =
            options.shouldRetry ?? ((classification: Classification): boolean => classification.retryable);

        let lastError: unknown;
        for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
            if (options.signal?.aborted) {
                throw new QuotaAbortedError();
            }
            options.onAttempt?.({ attempt, callId: options.callId, phase: "attempt" });

            await this.waitForSharedBackoff(options.signal, sleepFn);

            const slot =
                options.gate !== undefined
                    ? await options.gate.acquire({ signal: options.signal, timeoutMs: options.gateTimeoutMs })
                    : null;
            let lease: Lease | null = null;
            let heartbeatStop: (() => void) | null = null;
            try {
                lease = await this.acquire({
                    callId: options.callId,
                    units: options.units,
                    label: options.label,
                    attempts: attempt,
                    ttlMs: options.leaseTtlMs,
                });
                heartbeatStop = this.startHeartbeat(lease, options.leaseTtlMs ?? cfg.leaseTtlMs);

                let result: T | undefined;
                let thrown: unknown;
                try {
                    result = await options.execute({ attempt, callId: options.callId, lease, signal: options.signal });
                } catch (error) {
                    thrown = error;
                } finally {
                    heartbeatStop?.();
                    heartbeatStop = null;
                }

                const classification = classify(result, thrown);

                if (classification.kind === "accepted") {
                    await this.commit(lease);
                    options.onAttempt?.({ attempt, callId: options.callId, phase: "accepted" });
                    return result as T;
                }

                if (classification.kind === "gateway_rejected") {
                    const decision = await this.rejectGateway(lease, {
                        attempt,
                        retryAfterMs: classification.retryAfterMs,
                        baseDelayMs,
                        maxDelayMs,
                    });
                    lease = null;
                    const ownDelay = backoffDelayMs(attempt, { baseDelayMs, maxDelayMs, jitter, random: cfg.random });
                    const delayMs = Math.max(ownDelay, decision.sharedRemainingMs);
                    options.gate?.pause(delayMs, `gateway quota rejection for ${options.callId}`);
                    options.onAttempt?.({
                        attempt,
                        callId: options.callId,
                        phase: "gateway_rejected",
                        delayMs,
                        error: classification.error,
                    });
                    lastError = classification.error ?? new GatewayQuotaRejectedError("Gateway quota rejection");
                    if (attempt >= maxAttempts - 1 || !shouldRetry(classification, attempt)) {
                        throw lastError;
                    }
                    options.onAttempt?.({ attempt, callId: options.callId, phase: "retry_wait", delayMs });
                    await sleepFn(delayMs, options.signal);
                    continue;
                }

                await this.release(lease, "call_failed");
                lease = null;
                options.onAttempt?.({ attempt, callId: options.callId, phase: "failed", error: classification.error });
                lastError = classification.error ?? toError(thrown);
                if (attempt >= maxAttempts - 1 || !shouldRetry(classification, attempt)) {
                    throw lastError;
                }
                const delayMs = backoffDelayMs(attempt, { baseDelayMs, maxDelayMs, jitter, random: cfg.random });
                options.gate?.pause(delayMs, `upstream failure for ${options.callId}`);
                options.onAttempt?.({ attempt, callId: options.callId, phase: "retry_wait", delayMs });
                await sleepFn(delayMs, options.signal);
            } finally {
                heartbeatStop?.();
                slot?.release();
                if (lease !== null) {
                    await this.release(lease, "abandoned").catch(() => undefined);
                }
            }
        }
        throw toError(lastError);
    }

    private startHeartbeat(lease: Lease, ttlMs: number): () => void {
        const intervalMs = Math.max(100, Math.floor(ttlMs / 3));
        const handle = setInterval(() => {
            this.heartbeat(lease, ttlMs).catch(() => undefined);
        }, intervalMs);
        const unrefable = handle as { unref?: () => void };
        if (typeof unrefable.unref === "function") {
            unrefable.unref();
        }
        return () => clearInterval(handle);
    }

    /**
     * Register SIGTERM/SIGINT handlers that return all leases this process
     * holds before exiting. Returns a disposer that removes the handlers.
     * Hard kills (`SIGKILL`) are handled by stale-lease reclamation instead.
     */
    installShutdownHandlers(options: { exitAfter?: boolean; signals?: NodeJS.Signals[] } = {}): () => void {
        const signals = options.signals ?? (["SIGTERM", "SIGINT"] as NodeJS.Signals[]);
        const exitAfter = options.exitAfter ?? true;
        const handler = (): void => {
            void this.dispose()
                .catch(() => undefined)
                .finally(() => {
                    if (exitAfter) {
                        process.exit(0);
                    }
                });
        };
        for (const signalName of signals) {
            process.on(signalName, handler);
        }
        const disposer = (): void => {
            for (const signalName of signals) {
                process.removeListener(signalName, handler);
            }
        };
        this.shutdownDisposers.push(disposer);
        return disposer;
    }

    /** Release every lease owned by this instance and mark it disposed. */
    async dispose(): Promise<void> {
        this.disposed = true;
        for (const disposer of this.shutdownDisposers) {
            disposer();
        }
        this.shutdownDisposers = [];
        const leases = [...this.activeLeases.values()];
        await Promise.all(leases.map((lease) => this.release(lease, "process_shutdown").catch(() => undefined)));
        this.activeLeases.clear();
    }
}
