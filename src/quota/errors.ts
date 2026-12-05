/** Errors raised by the quota coordination layer. */

export class QuotaError extends Error {
    constructor(message: string) {
        super(message);
        this.name = "QuotaError";
    }
}

export interface QuotaExceededDetails {
    limit: number;
    committedUnits: number;
    reservedUnits: number;
    requestedUnits: number;
    windowStart: number;
    resetsAt: number;
    accountId: string;
}

/** Thrown when the combined current-window quota cannot cover a request. */
export class QuotaExceededError extends QuotaError {
    readonly code = "QUOTA_EXCEEDED";
    readonly details: QuotaExceededDetails;

    constructor(details: QuotaExceededDetails) {
        const used = details.committedUnits + details.reservedUnits;
        super(
            `Quota exceeded for account ${details.accountId}: ${used}/${details.limit} units used ` +
                `(requested ${details.requestedUnits}); window resets at ${new Date(details.resetsAt).toISOString()}`,
        );
        this.name = "QuotaExceededError";
        this.details = details;
    }
}

/** Thrown when a lease can no longer be committed (it was reaped as stale). */
export class LeaseExpiredError extends QuotaError {
    readonly code = "LEASE_EXPIRED";
    readonly entryId: string;

    constructor(entryId: string) {
        super(`Quota lease ${entryId} is no longer active; it was reclaimed as stale`);
        this.name = "LeaseExpiredError";
        this.entryId = entryId;
    }
}

/** Thrown when a shared file belongs to a different account/key. */
export class QuotaAccountMismatchError extends QuotaError {
    readonly code = "QUOTA_ACCOUNT_MISMATCH";

    constructor(expected: string, actual: string) {
        super(`Quota state file belongs to account "${actual}" but this entry uses "${expected}"`);
        this.name = "QuotaAccountMismatchError";
    }
}

/** Thrown by the in-process gate when the bounded queue is full. */
export class GateQueueFullError extends Error {
    readonly code = "GATE_QUEUE_FULL";

    constructor(message: string) {
        super(message);
        this.name = "GateQueueFullError";
    }
}

/** Thrown by the in-process gate when a queued caller waits too long. */
export class GateWaitTimeoutError extends Error {
    readonly code = "GATE_WAIT_TIMEOUT";

    constructor(timeoutMs: number) {
        super(`Timed out after ${timeoutMs} ms waiting for a gate slot`);
        this.name = "GateWaitTimeoutError";
    }
}

/**
 * Signals an explicit gateway rejection of the quota/rate-limit kind
 * (HTTP 429 or a provider quota code). Such an attempt must never be charged.
 */
export class GatewayQuotaRejectedError extends Error {
    readonly code = "GATEWAY_QUOTA_REJECTED";
    readonly quotaRejected = true;
    readonly status?: number;
    readonly retryAfterMs?: number;

    constructor(message: string, options?: { status?: number; retryAfterMs?: number }) {
        super(message);
        this.name = "GatewayQuotaRejectedError";
        this.status = options?.status;
        this.retryAfterMs = options?.retryAfterMs;
    }
}

/** Abort error used when a caller cancels while waiting. */
export class QuotaAbortedError extends Error {
    readonly code = "QUOTA_ABORTED";

    constructor(message: string = "Quota operation was aborted") {
        super(message);
        this.name = "QuotaAbortedError";
    }
}

/** Normalize an unknown thrown value into an Error. */
export function toError(value: unknown): Error {
    if (value instanceof Error) {
        return value;
    }
    return new Error(typeof value === "string" ? value : "Unknown error");
}
