/**
 * Durable storage for the shared quota state file.
 *
 * Writes are atomic (temp file + fsync + rename) so a killed process can
 * never leave a half-written JSON document. Reads are fault tolerant: an
 * unreadable main file is quarantined, the previous-good `.bak` is tried,
 * and if neither works the store starts from a fresh state instead of
 * wedging every later request.
 */

import { randomUUID } from "node:crypto";
import {
    closeSync,
    copyFileSync,
    fsyncSync,
    mkdirSync,
    openSync,
    readdirSync,
    readFileSync,
    renameSync,
    statSync,
    unlinkSync,
    writeFileSync,
} from "node:fs";
import { basename, dirname } from "node:path";
import type { QuotaLogger, QuotaState } from "./types";

export const STATE_FORMAT = "cohere-quota-state";
export const STATE_VERSION = 1;

export interface LoadStateResult {
    state: QuotaState | null;
    /** True when state was recovered from the `.bak` backup. */
    recoveredFromBackup: boolean;
    /** True when the main file was present but unreadable. */
    corrupt: boolean;
}

export function createFreshState(accountId: string, windowMs: number, quotaLimit: number, now: number): QuotaState {
    return {
        format: STATE_FORMAT,
        version: STATE_VERSION,
        accountId,
        windowMs,
        quotaLimit,
        createdAt: now,
        updatedAt: now,
        windows: {},
        entries: {},
        backoff: null,
    };
}

/** Validate the loose on-disk shape; returns null for anything unusable. */
export function parseState(raw: string, expectedAccountId: string): QuotaState | null {
    let parsed: unknown;
    try {
        parsed = JSON.parse(raw);
    } catch {
        return null;
    }
    if (typeof parsed !== "object" || parsed === null) {
        return null;
    }
    const candidate = parsed as Partial<QuotaState>;
    if (candidate.format !== STATE_FORMAT || candidate.version !== STATE_VERSION) {
        return null;
    }
    if (typeof candidate.accountId !== "string" || candidate.accountId !== expectedAccountId) {
        return null;
    }
    if (typeof candidate.windowMs !== "number" || typeof candidate.quotaLimit !== "number") {
        return null;
    }
    if (typeof candidate.windows !== "object" || candidate.windows === null || Array.isArray(candidate.windows)) {
        return null;
    }
    if (typeof candidate.entries !== "object" || candidate.entries === null || Array.isArray(candidate.entries)) {
        return null;
    }
    return {
        format: STATE_FORMAT,
        version: STATE_VERSION,
        accountId: candidate.accountId,
        windowMs: candidate.windowMs,
        quotaLimit: candidate.quotaLimit,
        createdAt: typeof candidate.createdAt === "number" ? candidate.createdAt : Date.now(),
        updatedAt: typeof candidate.updatedAt === "number" ? candidate.updatedAt : Date.now(),
        windows: candidate.windows as Record<string, QuotaState["windows"][string]>,
        entries: candidate.entries as Record<string, QuotaState["entries"][string]>,
        backoff: candidate.backoff ?? null,
    };
}

function quarantineFile(path: string, logger: QuotaLogger, quarantineCorrupt: boolean): string | null {
    if (!quarantineCorrupt) {
        try {
            unlinkSync(path);
        } catch {
            // ignore
        }
        return null;
    }
    const destination = `${path}.corrupt-${Date.now()}-${randomUUID().slice(0, 8)}`;
    try {
        renameSync(path, destination);
        logger.warn(`Quota state file is corrupt; moved aside to ${destination}`);
    } catch (error) {
        logger.warn(`Failed to quarantine corrupt quota state file ${path}`, error);
        return null;
    }
    pruneQuarantine(path, logger);
    return destination;
}

/** Keep at most five quarantined copies per state file. */
function pruneQuarantine(stateFile: string, logger: QuotaLogger): void {
    const directory = dirname(stateFile);
    const prefix = `${basename(stateFile)}.corrupt-`;
    let names: string[];
    try {
        names = readdirSync(directory);
    } catch {
        return;
    }
    const copies = names
        .filter((name) => name.startsWith(prefix))
        .map((name) => {
            const full = `${directory}/${name}`;
            let mtime = 0;
            try {
                mtime = statSync(full).mtimeMs;
            } catch {
                mtime = 0;
            }
            return { name, full, mtime };
        })
        .sort((a, b) => b.mtime - a.mtime);
    for (const stale of copies.slice(5)) {
        try {
            unlinkSync(stale.full);
        } catch (error) {
            logger.warn(`Failed to remove old quarantine file ${stale.full}`, error);
        }
    }
}

/** Remove temp files left by a process killed mid-write (always under lock). */
export function cleanupTempFiles(stateFile: string): void {
    const directory = dirname(stateFile);
    const prefix = `${basename(stateFile)}.tmp-`;
    let names: string[];
    try {
        names = readdirSync(directory);
    } catch {
        return;
    }
    for (const name of names) {
        if (name.startsWith(prefix)) {
            try {
                unlinkSync(`${directory}/${name}`);
            } catch {
                // A live writer owns it; the lock makes that unlikely.
            }
        }
    }
}

/**
 * Load the shared state. Never throws for corrupt content: returns `null`
 * state after quarantine/backup recovery so callers can start fresh.
 */
export function loadStateFile(
    stateFile: string,
    accountId: string,
    options: { quarantineCorrupt?: boolean; logger?: QuotaLogger } = {},
): LoadStateResult {
    const logger = options.logger ?? { warn: () => undefined };
    const quarantineCorrupt = options.quarantineCorrupt ?? true;

    let mainRaw: string | null = null;
    try {
        mainRaw = readFileSync(stateFile, "utf8");
    } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
            logger.warn(`Could not read quota state file ${stateFile}`, error);
        }
    }

    if (mainRaw !== null) {
        const parsed = parseState(mainRaw, accountId);
        if (parsed !== null) {
            return { state: parsed, recoveredFromBackup: false, corrupt: false };
        }
        logger.warn(`Quota state file ${stateFile} is unreadable or from another account; attempting recovery`);
        quarantineFile(stateFile, logger, quarantineCorrupt);
    }

    const backupFile = `${stateFile}.bak`;
    try {
        const backupRaw = readFileSync(backupFile, "utf8");
        const backupState = parseState(backupRaw, accountId);
        if (backupState !== null) {
            try {
                writeFileSync(stateFile, JSON.stringify(backupState, null, 2), "utf8");
            } catch (error) {
                logger.warn(`Could not restore quota state from backup ${backupFile}`, error);
            }
            logger.warn(`Recovered quota state from previous-good backup ${backupFile}`);
            return { state: backupState, recoveredFromBackup: true, corrupt: true };
        }
        if (backupRaw.length > 0) {
            quarantineFile(backupFile, logger, quarantineCorrupt);
        }
    } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
            logger.warn(`Could not read quota backup ${backupFile}`, error);
        }
    }

    return { state: null, recoveredFromBackup: false, corrupt: mainRaw !== null };
}

function fsyncDirectory(directory: string): void {
    try {
        const fd = openSync(directory, "r");
        try {
            fsyncSync(fd);
        } finally {
            closeSync(fd);
        }
    } catch {
        // Best effort; rename atomicity is the primary guarantee.
    }
}

/** Atomically persist the state and refresh the previous-good backup. */
export function saveStateFile(stateFile: string, state: QuotaState, options: { keepBackup?: boolean } = {}): void {
    const keepBackup = options.keepBackup ?? true;
    const directory = dirname(stateFile);
    mkdirSync(directory, { recursive: true });
    cleanupTempFiles(stateFile);

    const temporaryFile = `${stateFile}.tmp-${process.pid}-${randomUUID()}`;
    const payload = JSON.stringify(state, null, 2);
    const fd = openSync(temporaryFile, "w", 0o644);
    try {
        writeFileSync(fd, payload, "utf8");
        fsyncSync(fd);
    } finally {
        closeSync(fd);
    }
    renameSync(temporaryFile, stateFile);
    fsyncDirectory(directory);

    if (keepBackup) {
        try {
            copyFileSync(stateFile, `${stateFile}.bak`);
        } catch {
            // Backup is a best-effort safety net; the main file is durable.
        }
    }
}
