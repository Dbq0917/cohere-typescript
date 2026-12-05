/** Fixed-window math shared by the store and coordinator. */

/** Epoch ms at which the fixed window containing `now` starts. */
export function windowStartFor(now: number, windowMs: number): number {
    if (!Number.isFinite(windowMs) || windowMs <= 0) {
        throw new Error(`windowMs must be a positive number, got ${String(windowMs)}`);
    }
    return Math.floor(now / windowMs) * windowMs;
}

/** String key used for `QuotaState.windows` records. */
export function windowKeyFor(now: number, windowMs: number): string {
    return String(windowStartFor(now, windowMs));
}

/** True when `candidate` and `reference` fall in the same fixed window. */
export function isSameWindow(candidate: number, reference: number, windowMs: number): boolean {
    return windowStartFor(candidate, windowMs) === windowStartFor(reference, windowMs);
}
