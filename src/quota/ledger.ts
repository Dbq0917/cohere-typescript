/**
 * Pure ledger maintenance over the shared quota state.
 *
 * These functions run inside the cross-process lock on every transaction and
 * implement the survival rules: stale leases are returned, old settled entries
 * are trimmed to the entry cap, and old window summaries are pruned without
 * ever touching the current window or windows with open leases.
 */

import { randomUUID } from "node:crypto";
import { isProcessAlive } from "./lock";
import type {
    CleanupReport,
    QuotaEntry,
    QuotaOptions,
    QuotaState,
    ReclaimReport,
    ResolvedQuotaOptions,
    WindowCounters,
} from "./types";
import { CONSOLE_QUOTA_LOGGER } from "./types";
import { windowStartFor } from "./window";

export const DEFAULT_WINDOW_MS: number = 60 * 60 * 1000;
export const DEFAULT_LEASE_TTL_MS: number = 30 * 1000;
export const DEFAULT_LOCK_WAIT_MS: number = 10_000;
export const DEFAULT_LOCK_TTL_MS: number = 10_000;
export const DEFAULT_MAX_ENTRIES: number = 5_000;
export const DEFAULT_MAX_WINDOWS: number = 2_000;
export const DEFAULT_ENTRY_RETENTION_MS: number = 7 * 24 * 60 * 60 * 1000;

/** Fill defaults and validate the options. */
export function resolveQuotaOptions(options: QuotaOptions): ResolvedQuotaOptions {
    if (!options.stateFile || typeof options.stateFile !== "string") {
        throw new Error("QuotaOptions.stateFile is required");
    }
    if (!options.accountId || typeof options.accountId !== "string") {
        throw new Error("QuotaOptions.accountId is required");
    }
    if (!Number.isFinite(options.quotaLimit) || options.quotaLimit <= 0) {
        throw new Error("QuotaOptions.quotaLimit must be a positive number");
    }
    const random = options.random ?? Math.random;
    return {
        stateFile: options.stateFile,
        accountId: options.accountId,
        quotaLimit: options.quotaLimit,
        windowMs: options.windowMs ?? DEFAULT_WINDOW_MS,
        leaseTtlMs: options.leaseTtlMs ?? DEFAULT_LEASE_TTL_MS,
        lockWaitMs: options.lockWaitMs ?? DEFAULT_LOCK_WAIT_MS,
        lockTtlMs: options.lockTtlMs ?? DEFAULT_LOCK_TTL_MS,
        maxEntries: options.maxEntries ?? DEFAULT_MAX_ENTRIES,
        maxWindows: options.maxWindows ?? DEFAULT_MAX_WINDOWS,
        entryRetentionMs: options.entryRetentionMs ?? DEFAULT_ENTRY_RETENTION_MS,
        ownerLabel: options.ownerLabel ?? "entry",
        ownerToken: options.ownerToken ?? randomUUID(),
        ownerPid: options.ownerPid ?? process.pid,
        clock: options.clock ?? { now: () => Date.now() },
        random,
        idFactory: options.idFactory ?? ((): string => randomUUID()),
        logger: options.logger ?? CONSOLE_QUOTA_LOGGER,
        keepBackup: options.keepBackup ?? true,
        quarantineCorrupt: options.quarantineCorrupt ?? true,
    };
}

/** Get or create the counter record for the window containing `now`. */
export function ensureCurrentWindow(state: QuotaState, now: number, windowMs: number, limit: number): WindowCounters {
    const start = windowStartFor(now, windowMs);
    const key = String(start);
    let window = state.windows[key];
    if (window === undefined) {
        window = {
            key,
            start,
            end: start + windowMs,
            limit,
            committedUnits: 0,
            reservedUnits: 0,
            committedCalls: 0,
            createdAt: now,
            updatedAt: now,
        };
        state.windows[key] = window;
    }
    window.limit = limit;
    window.updatedAt = now;
    return window;
}

/**
 * Return quota held by leases that expired or whose owner process is dead.
 * Mutates entries and window counters in place.
 */
export function reapStaleLeases(state: QuotaState, now: number): ReclaimReport {
    const report: ReclaimReport = { reclaimed: 0, entryIds: [] };
    for (const entry of Object.values(state.entries)) {
        if (entry.status !== "reserved") {
            continue;
        }
        const expired = now >= entry.leaseExpiresAt;
        const ownerDead = !isProcessAlive(entry.ownerPid);
        if (!expired && !ownerDead) {
            continue;
        }
        const window = state.windows[String(entry.windowStart)];
        if (window !== undefined) {
            window.reservedUnits = Math.max(0, window.reservedUnits - entry.units);
            window.updatedAt = now;
        }
        entry.status = "released";
        entry.settledAt = now;
        entry.updatedAt = now;
        entry.reason = ownerDead ? "owner_process_exited" : "lease_expired";
        report.reclaimed += 1;
        report.entryIds.push(entry.id);
    }
    return report;
}

function settledAge(entry: QuotaEntry, now: number): number {
    return now - (entry.settledAt ?? entry.updatedAt ?? entry.createdAt);
}

/** Remove settled entries beyond the retention horizon. */
export function removeExpiredEntries(state: QuotaState, now: number, retentionMs: number): number {
    let removed = 0;
    for (const [id, entry] of Object.entries(state.entries)) {
        if (entry.status === "reserved") {
            continue;
        }
        if (settledAge(entry, now) >= retentionMs) {
            delete state.entries[id];
            removed += 1;
        }
    }
    return removed;
}

/**
 * Enforce the entry cap by evicting the oldest settled records first.
 * Open leases are never evicted because their quota is still outstanding.
 */
export function evictEntriesToCap(state: QuotaState, maxEntries: number): number {
    const entries = Object.values(state.entries);
    if (entries.length <= maxEntries) {
        return 0;
    }
    const settled = entries
        .filter((entry) => entry.status !== "reserved")
        .sort((a, b) => (a.settledAt ?? a.createdAt) - (b.settledAt ?? b.createdAt));
    let evicted = 0;
    for (const entry of settled) {
        if (Object.keys(state.entries).length <= maxEntries) {
            break;
        }
        delete state.entries[entry.id];
        evicted += 1;
    }
    // If only open leases remain above the cap, keep them: correctness beats
    // the cap, and stale reaping bounds their lifetime.
    return evicted;
}

/** Windows that still have open leases must not be pruned. */
function windowHasOpenLeases(state: QuotaState, windowStart: number): boolean {
    return Object.values(state.entries).some(
        (entry) => entry.status === "reserved" && entry.windowStart === windowStart,
    );
}

/**
 * Prune old per-window summaries beyond `maxWindows`. The current window and
 * any window with open leases are always retained, so a boundary tail is
 * never swallowed by cleanup.
 */
export function pruneWindows(state: QuotaState, now: number, windowMs: number, maxWindows: number): number {
    const currentStart = windowStartFor(now, windowMs);
    const windows = Object.values(state.windows)
        .filter((window) => window.start !== currentStart && !windowHasOpenLeases(state, window.start))
        .sort((a, b) => a.start - b.start);
    const total = Object.keys(state.windows).length;
    const excess = Math.max(0, total - maxWindows);
    let removed = 0;
    for (const window of windows) {
        if (removed >= excess) {
            break;
        }
        delete state.windows[window.key];
        removed += 1;
    }
    return removed;
}

/** Run all maintenance passes and return a combined report. */
export function maintainState(state: QuotaState, now: number, options: ResolvedQuotaOptions): CleanupReport {
    const reclaimed = reapStaleLeases(state, now);
    const removedExpiredEntries = removeExpiredEntries(state, now, options.entryRetentionMs);
    const evictedEntries = evictEntriesToCap(state, options.maxEntries);
    const removedWindows = pruneWindows(state, now, options.windowMs, options.maxWindows);
    return {
        reclaimed: reclaimed.reclaimed,
        removedExpiredEntries,
        evictedEntries,
        removedWindows,
        remainingEntries: Object.keys(state.entries).length,
    };
}

/** Recompute `reservedUnits` from live lease rows (drift self-healing). */
export function reconcileReservedCounters(state: QuotaState, now: number): void {
    const totals = new Map<number, number>();
    for (const entry of Object.values(state.entries)) {
        if (entry.status !== "reserved") {
            continue;
        }
        if (now >= entry.leaseExpiresAt || !isProcessAlive(entry.ownerPid)) {
            continue;
        }
        totals.set(entry.windowStart, (totals.get(entry.windowStart) ?? 0) + entry.units);
    }
    for (const window of Object.values(state.windows)) {
        window.reservedUnits = totals.get(window.start) ?? 0;
    }
}
