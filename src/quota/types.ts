/**
 * Shared account-quota coordination for the customer-service bot's two
 * entry points (the web entry and the batch script).
 *
 * Both entry points use the same API key / account id and therefore share
 * one durable quota file. The file keeps per-window counters and lease
 * records so that:
 *
 * - usage from both entries is counted together;
 * - one logical call is charged at most once;
 * - an explicit gateway rejection refunds the held quota;
 * - leases left by killed processes are reclaimed;
 * - rolling into a new window never drops the previous window's tail;
 * - the number of stored entries is bounded and the file survives corruption.
 *
 * The in-process `ProcessGate` additionally bounds local concurrency and
 * queues and pauses every caller after a backoff/rejection signal.
 */

export type QuotaEntryStatus = "reserved" | "committed" | "rejected" | "released";

export type JitterStrategy = "full" | "equal" | "none";

/** Minimal clock seam so window and lease timing is deterministic in tests. */
export interface Clock {
    now(): number;
}

export const SYSTEM_CLOCK: Clock = {
    now(): number {
        return Date.now();
    },
};

/** Logger seam for recoverable storage problems (corrupt file, stale lock). */
export interface QuotaLogger {
    warn(message: string, details?: unknown): void;
}

export const CONSOLE_QUOTA_LOGGER: QuotaLogger = {
    warn(message: string, details?: unknown): void {
        if (details === undefined) {
            console.warn(`[quota] ${message}`);
        } else {
            console.warn(`[quota] ${message}`, details);
        }
    },
};

/** Options for constructing a `QuotaCoordinator` / `QuotaGuard`. */
export interface QuotaOptions {
    /** Absolute path of the shared quota state file (one file per account/key). */
    stateFile: string;
    /** Logical account / API-key identity shared by both entry points. */
    accountId: string;
    /** Maximum chargeable units accepted in one window. */
    quotaLimit: number;
    /** Window length in milliseconds. Defaults to one hour (3_600_000). */
    windowMs?: number;
    /** Lease lifetime without a heartbeat. Defaults to 30_000 ms. */
    leaseTtlMs?: number;
    /** Maximum time to wait for the cross-process file lock. Defaults to 10_000 ms. */
    lockWaitMs?: number;
    /** Age after which a lock held by a dead/slow process may be stolen. Defaults to 10_000 ms. */
    lockTtlMs?: number;
    /** Hard-ish cap on detail entries kept in the file. Defaults to 5_000. */
    maxEntries?: number;
    /** Maximum number of per-window summaries retained. Defaults to 2_000. */
    maxWindows?: number;
    /** Settled entries older than this are removed by maintenance. Defaults to 7 days. */
    entryRetentionMs?: number;
    /** Label of this entry point, e.g. `"web"` or `"batch"`. */
    ownerLabel?: string;
    /** Unique id of this process instance. Generated when omitted. */
    ownerToken?: string;
    /** Owner pid stamped on leases; defaults to `process.pid`. */
    ownerPid?: number;
    /** Clock used for window/lease decisions. Defaults to the system clock. */
    clock?: Clock;
    /** Random source returning a value in `[0, 1)`. Defaults to `Math.random`. */
    random?: () => number;
    /** Id factory for entries/locks. Defaults to `crypto.randomUUID`. */
    idFactory?: () => string;
    /** Logger for recoverable problems. Defaults to console warning. */
    logger?: QuotaLogger;
    /** Keep a previous-good `.bak` copy next to the state file. Defaults to true. */
    keepBackup?: boolean;
    /** Move unreadable state files aside instead of deleting them. Defaults to true. */
    quarantineCorrupt?: boolean;
}

/** Fully resolved options with every default filled in. */
export interface ResolvedQuotaOptions {
    stateFile: string;
    accountId: string;
    quotaLimit: number;
    windowMs: number;
    leaseTtlMs: number;
    lockWaitMs: number;
    lockTtlMs: number;
    maxEntries: number;
    maxWindows: number;
    entryRetentionMs: number;
    ownerLabel: string;
    ownerToken: string;
    ownerPid: number;
    clock: Clock;
    random: () => number;
    idFactory: () => string;
    logger: QuotaLogger;
    keepBackup: boolean;
    quarantineCorrupt: boolean;
}

/** Per-window counters. These summaries survive detail-entry eviction. */
export interface WindowCounters {
    /** Stringified `windowStart`. */
    key: string;
    start: number;
    end: number;
    /** Limit in effect for this window (mirrors the latest config). */
    limit: number;
    /** Units already committed by accepted calls (the billed tail). */
    committedUnits: number;
    /** Units currently held by open leases. */
    reservedUnits: number;
    /** Number of committed calls. */
    committedCalls: number;
    createdAt: number;
    updatedAt: number;
}

/** One lease/attempt record stored as a shared-file entry. */
export interface QuotaEntry {
    id: string;
    /** Logical call identity; retries and duplicate deliveries share it. */
    callId: string;
    accountId: string;
    /** Window the charge belongs to (fixed at acquire time). */
    windowStart: number;
    units: number;
    status: QuotaEntryStatus;
    ownerPid: number;
    ownerToken: string;
    ownerLabel: string;
    /** Epoch ms after which the lease is considered stale. */
    leaseExpiresAt: number;
    /** Attempt number for this reservation (0-based). */
    attempts: number;
    createdAt: number;
    updatedAt: number;
    settledAt?: number;
    /** Why the entry was settled (rejected/refunded/reclaimed/duplicate). */
    reason?: string;
}

/** Shared backoff cooldown recorded after an explicit gateway rejection. */
export interface BackoffState {
    accountId: string;
    /** Epoch ms before which callers should not send. */
    until: number;
    attempt: number;
    baseDelayMs: number;
    maxDelayMs: number;
    updatedAt: number;
    reason?: string;
}

/** Durable shape of the shared quota file. */
export interface QuotaState {
    format: "cohere-quota-state";
    version: 1;
    accountId: string;
    windowMs: number;
    quotaLimit: number;
    createdAt: number;
    updatedAt: number;
    windows: Record<string, WindowCounters>;
    entries: Record<string, QuotaEntry>;
    backoff: BackoffState | null;
}

/** An active lease handed to a caller. */
export interface Lease {
    entryId: string;
    callId: string;
    windowKey: string;
    windowStart: number;
    units: number;
    expiresAt: number;
    ownerToken: string;
}

export interface AcquireOptions {
    /** Logical call idempotency key (required). */
    callId: string;
    /** Quota units to hold. Defaults to 1. */
    units?: number;
    /** Lease lifetime override in ms. */
    ttlMs?: number;
    /** Entry-point label override. */
    label?: string;
    /** Attempt number stamped on the entry. Defaults to 0. */
    attempts?: number;
}

export interface CommitReceipt {
    entryId: string;
    callId: string;
    windowKey: string;
    /** True when this commit added the charge; false when the call was already charged elsewhere. */
    charged: boolean;
    /** True when another entry for the same callId had already committed. */
    duplicate: boolean;
    committedUnits: number;
    committedCalls: number;
}

export interface ReclaimReport {
    reclaimed: number;
    entryIds: string[];
}

export interface CleanupReport {
    reclaimed: number;
    removedExpiredEntries: number;
    evictedEntries: number;
    removedWindows: number;
    remainingEntries: number;
}

export interface WindowSnapshot {
    key: string;
    start: number;
    end: number;
    limit: number;
    committedUnits: number;
    reservedUnits: number;
    committedCalls: number;
    available: number;
}

export interface QuotaSnapshot {
    accountId: string;
    now: number;
    windowMs: number;
    current: WindowSnapshot;
    windows: WindowSnapshot[];
    entryCount: number;
    activeLeaseCount: number;
    committedTotal: number;
    backoff: BackoffState | null;
}

export interface RejectionDecision {
    entryId: string;
    callId: string;
    /** Shared cooldown deadline recorded in the file. */
    sharedUntil: number;
    /** Remaining shared cooldown in ms at decision time. */
    sharedRemainingMs: number;
    attempt: number;
}

export interface AttemptInfo {
    attempt: number;
    callId: string;
    phase: "attempt" | "accepted" | "gateway_rejected" | "failed" | "retry_wait" | "exhausted";
    delayMs?: number;
    error?: unknown;
}
