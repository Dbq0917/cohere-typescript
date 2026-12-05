/**
 * Shared account-quota coordination for the two bot entry points.
 *
 * Primary exports:
 * - `QuotaGuard`: one-stop facade (shared quota file + in-process gate);
 * - `QuotaCoordinator`: the shared per-window quota file authority;
 * - `ProcessGate`: the bounded local concurrency/queue gate with pause;
 * - error types and classification/backoff helpers for custom transports.
 */

export { ManualClock, sleepInterruptible, sleepReal } from "./clock";
export type { AttemptContext, RunOptions } from "./coordinator";
export { QuotaCoordinator } from "./coordinator";
export type { QuotaExceededDetails } from "./errors";
export {
    GateQueueFullError,
    GateWaitTimeoutError,
    GatewayQuotaRejectedError,
    LeaseExpiredError,
    QuotaAbortedError,
    QuotaAccountMismatchError,
    QuotaError,
    QuotaExceededError,
    toError,
} from "./errors";
export type { GateAcquireOptions, GateOptions, GateSlot, GateState } from "./gate";
export { ProcessGate } from "./gate";
export type { QuotaGuardOptions } from "./guard";
export { QuotaGuard } from "./guard";
export {
    DEFAULT_ENTRY_RETENTION_MS,
    DEFAULT_LEASE_TTL_MS,
    DEFAULT_MAX_ENTRIES,
    DEFAULT_MAX_WINDOWS,
    DEFAULT_WINDOW_MS,
    ensureCurrentWindow,
    evictEntriesToCap,
    maintainState,
    pruneWindows,
    reapStaleLeases,
    reconcileReservedCounters,
    resolveQuotaOptions,
} from "./ledger";
export { acquireFileLock, isProcessAlive, withFileLock } from "./lock";
export { createFreshState, loadStateFile, parseState, STATE_FORMAT, STATE_VERSION, saveStateFile } from "./persistence";
export type { BackoffDelayOptions, Classification, ClassificationKind } from "./retry";
export { backoffDelayMs, classifyOutcome, isRetryableError, retryAfterMsFromHeaders } from "./retry";
export { QuotaFileStore } from "./store";
export type {
    AcquireOptions,
    AttemptInfo,
    BackoffState,
    CleanupReport,
    Clock,
    CommitReceipt,
    JitterStrategy,
    Lease,
    QuotaEntry,
    QuotaEntryStatus,
    QuotaLogger,
    QuotaOptions,
    QuotaSnapshot,
    QuotaState,
    ReclaimReport,
    RejectionDecision,
    ResolvedQuotaOptions,
    WindowCounters,
    WindowSnapshot,
} from "./types";
export { CONSOLE_QUOTA_LOGGER, SYSTEM_CLOCK } from "./types";
export { isSameWindow, windowKeyFor, windowStartFor } from "./window";
