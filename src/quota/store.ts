/**
 * Locked read-modify-write transactions over the shared quota file.
 *
 * Every mutation runs inside the cross-process lock and persists one atomic
 * JSON document. The callback receives the live state draft and returns a
 * value; the store runs maintenance (stale-lease reclamation, trimming)
 * before the callback and persists afterwards.
 */

import { maintainState } from "./ledger";
import { withFileLock } from "./lock";
import { createFreshState, loadStateFile, saveStateFile } from "./persistence";
import type { QuotaState, ResolvedQuotaOptions } from "./types";

export class QuotaFileStore {
    private readonly options: ResolvedQuotaOptions;

    constructor(options: ResolvedQuotaOptions) {
        this.options = options;
    }

    get stateFile(): string {
        return this.options.stateFile;
    }

    get lockFile(): string {
        return `${this.options.stateFile}.lock`;
    }

    private lockOptions(): { waitMs: number; staleMs: number } {
        return { waitMs: this.options.lockWaitMs, staleMs: this.options.lockTtlMs };
    }

    /**
     * Run a mutating transaction. The callback must only mutate `state`
     * synchronously and return the result; the state is persisted once.
     */
    async transaction<T>(mutate: (state: QuotaState, now: number) => T): Promise<T> {
        return withFileLock(this.lockFile, this.lockOptions(), () => {
            const now = this.options.clock.now();
            const loaded = loadStateFile(this.options.stateFile, this.options.accountId, {
                quarantineCorrupt: this.options.quarantineCorrupt,
                logger: this.options.logger,
            });
            const state =
                loaded.state ??
                createFreshState(this.options.accountId, this.options.windowMs, this.options.quotaLimit, now);
            if (state.accountId !== this.options.accountId) {
                // parseState already rejects mismatched files; this guards the
                // fresh/backup paths defensively.
                throw new Error(
                    `Quota state account mismatch: file has "${state.accountId}", configured "${this.options.accountId}"`,
                );
            }
            state.windowMs = this.options.windowMs;
            state.quotaLimit = this.options.quotaLimit;
            const result = mutate(state, now);
            maintainState(state, this.options.clock.now(), this.options);
            state.updatedAt = this.options.clock.now();
            saveStateFile(this.options.stateFile, state, { keepBackup: this.options.keepBackup });
            return result;
        });
    }

    /** Run a locked read without persisting. Returns a deep-ish snapshot draft. */
    async read<T>(read: (state: QuotaState, now: number) => T): Promise<T> {
        return withFileLock(this.lockFile, this.lockOptions(), () => {
            const now = this.options.clock.now();
            const loaded = loadStateFile(this.options.stateFile, this.options.accountId, {
                quarantineCorrupt: this.options.quarantineCorrupt,
                logger: this.options.logger,
            });
            const state =
                loaded.state ??
                createFreshState(this.options.accountId, this.options.windowMs, this.options.quotaLimit, now);
            return read(state, now);
        });
    }

    /**
     * Explicit recovery pass: reap stale leases and trim the file, persisting
     * even when nothing else ran. Safe to call on process startup.
     */
    async maintain(): Promise<ReturnType<typeof maintainState>> {
        return this.transaction((state, now) => maintainState(state, now, this.options));
    }
}
