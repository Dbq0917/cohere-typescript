/** Retry/backoff math and outcome classification helpers. */

import { GatewayQuotaRejectedError, toError } from "./errors";
import type { JitterStrategy } from "./types";

export interface BackoffDelayOptions {
    baseDelayMs: number;
    maxDelayMs: number;
    jitter: JitterStrategy;
    random?: () => number;
}

/**
 * Exponential backoff with optional jitter. `attempt` is 0-based, so the
 * first retry waits roughly `baseDelayMs`. Full jitter spreads independent
 * entry points (web vs batch) so they do not retry in lockstep.
 */
export function backoffDelayMs(attempt: number, options: BackoffDelayOptions): number {
    const random = options.random ?? Math.random;
    const exponential = Math.min(options.maxDelayMs, options.baseDelayMs * 2 ** Math.max(0, attempt));
    switch (options.jitter) {
        case "none":
            return exponential;
        case "equal":
            return exponential / 2 + random() * (exponential / 2);
        default:
            return random() * exponential;
    }
}

/** Extract a Retry-After hint (seconds or HTTP date) from header-like input. */
export function retryAfterMsFromHeaders(
    headers: Headers | Record<string, string | number | undefined> | undefined,
): number | undefined {
    if (headers === undefined || headers === null) {
        return undefined;
    }
    let value: string | undefined;
    if (typeof (headers as Headers).get === "function") {
        value = (headers as Headers).get("retry-after") ?? undefined;
    } else {
        const record = headers as Record<string, string | number | undefined>;
        const key = Object.keys(record).find((candidate) => candidate.toLowerCase() === "retry-after");
        value = key !== undefined ? String(record[key]) : undefined;
    }
    if (value === undefined) {
        return undefined;
    }
    const asSeconds = Number(value);
    if (Number.isFinite(asSeconds)) {
        return Math.max(0, asSeconds * 1000);
    }
    const dateMs = Date.parse(value);
    return Number.isFinite(dateMs) ? Math.max(0, dateMs - Date.now()) : undefined;
}

interface StatusCarrier {
    status?: number;
    statusCode?: number;
    headers?: Headers | Record<string, string | number | undefined>;
}

function statusOf(value: unknown): number | undefined {
    if (typeof value !== "object" || value === null) {
        return undefined;
    }
    const carrier = value as StatusCarrier;
    return typeof carrier.status === "number" ? carrier.status : carrier.statusCode;
}

function retryAfterOf(value: unknown): number | undefined {
    if (typeof value !== "object" || value === null) {
        return undefined;
    }
    return retryAfterMsFromHeaders((value as StatusCarrier).headers);
}

export type ClassificationKind = "accepted" | "gateway_rejected" | "failed";

export interface Classification {
    kind: ClassificationKind;
    /** For gateway_rejected/failed, the error to surface or retry. */
    error?: Error;
    /** Whether a generic failure is worth retrying (5xx / network / timeout). */
    retryable: boolean;
    retryAfterMs?: number;
    status?: number;
}

const ACCEPTED_STATUSES = new Set([200, 201, 202, 204]);

/**
 * Default classifier for `QuotaCoordinator.run`.
 *
 * - explicit quota/rate rejection (429 or `GatewayQuotaRejectedError`) is a
 *   `gateway_rejected` settlement: the lease is refunded and a shared
 *   backoff is recorded;
 * - 5xx / 408 / network-style errors are `failed` but retryable;
 * - any 2xx-like result is `accepted` and committed.
 */
export function classifyOutcome(result: unknown, error: unknown): Classification {
    if (error !== undefined && error !== null) {
        if (error instanceof GatewayQuotaRejectedError) {
            return {
                kind: "gateway_rejected",
                error,
                retryable: true,
                retryAfterMs: error.retryAfterMs,
                status: error.status,
            };
        }
        const status = statusOf(error);
        const retryAfterMs = retryAfterOf(error);
        if (status === 429 || (error as { quotaRejected?: boolean }).quotaRejected === true) {
            const rejected = new GatewayQuotaRejectedError(
                `Gateway rejected the call due to quota/rate limit${status !== undefined ? ` (status ${status})` : ""}`,
                { status, retryAfterMs },
            );
            return { kind: "gateway_rejected", error: rejected, retryable: true, retryAfterMs, status };
        }
        const retryable = isRetryableError(error, status);
        return { kind: "failed", error: toError(error), retryable, status };
    }

    const status = statusOf(result);
    if (status !== undefined) {
        if (status === 429 || (result as { quotaRejected?: boolean }).quotaRejected === true) {
            const retryAfterMs = retryAfterOf(result);
            const rejected = new GatewayQuotaRejectedError(
                `Gateway rejected the call due to quota/rate limit (status ${status})`,
                { status, retryAfterMs },
            );
            return { kind: "gateway_rejected", error: rejected, retryable: true, retryAfterMs, status };
        }
        if (ACCEPTED_STATUSES.has(status) || (status >= 200 && status < 300)) {
            return { kind: "accepted", retryable: false, status };
        }
        const retryable = status === 408 || status === 425 || status === 429 || status >= 500;
        return {
            kind: "failed",
            error: new Error(`Upstream returned non-success status ${status}`),
            retryable,
            status,
        };
    }

    if (result !== undefined && result !== null && (result as { ok?: boolean }).ok === false) {
        return { kind: "failed", error: new Error("Upstream reported ok:false"), retryable: false };
    }
    // A resolved value without status is treated as success: the caller's
    // execute function already got a usable response.
    return { kind: "accepted", retryable: false };
}

/** Network/timeout/5xx style errors are retryable; everything else is not. */
export function isRetryableError(error: unknown, status?: number): boolean {
    if (status !== undefined) {
        return status === 408 || status === 425 || status === 429 || status >= 500;
    }
    if (error instanceof GatewayQuotaRejectedError) {
        return true;
    }
    if (typeof error === "object" && error !== null) {
        const code = (error as { code?: string }).code;
        if (
            code === "ETIMEDOUT" ||
            code === "ECONNRESET" ||
            code === "ECONNREFUSED" ||
            code === "ENOTFOUND" ||
            code === "EAI_AGAIN"
        ) {
            return true;
        }
        const name = (error as { name?: string }).name;
        if (name === "TimeoutError" || name === "AbortError") {
            return true;
        }
    }
    return false;
}
