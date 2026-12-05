/**
 * Cross-process exclusive lock implemented with an `O_EXCL` lock file.
 *
 * The lock is only held for a short read-modify-write critical section.
 * A lock whose owner process is gone or whose age exceeds `staleMs` may be
 * stolen, so a killed process can never leave the shared file locked forever.
 */

import { randomUUID } from "node:crypto";
import { closeSync, openSync, readFileSync, unlinkSync, writeSync } from "node:fs";
import { sleepReal } from "./clock";

export interface LockOwner {
    pid: number;
    token: string;
    /** Wall-clock ms when the lock was created. */
    at: number;
}

export interface AcquiredLock {
    readonly token: string;
    release(): void;
}

export interface FileLockOptions {
    /** Max time to wait for the lock, in ms. Default 10_000. */
    waitMs?: number;
    /** Age after which a lock is considered stale, in ms. Default 10_000. */
    staleMs?: number;
    /** Poll interval while waiting, in ms. Default 12. */
    pollMs?: number;
    /** Wall-clock source (tests rarely need to override this). */
    now?: () => number;
    /** Sleep seam for tests. */
    sleep?: (ms: number) => Promise<void>;
}

/** Whether a process with the given pid is alive (EPERM counts as alive). */
export function isProcessAlive(pid: number): boolean {
    if (!Number.isInteger(pid) || pid <= 0) {
        return false;
    }
    try {
        process.kill(pid, 0);
        return true;
    } catch (error) {
        const code = (error as NodeJS.ErrnoException).code;
        return code === "EPERM";
    }
}

function readLockOwner(lockPath: string): LockOwner | null {
    try {
        const raw = readFileSync(lockPath, "utf8");
        const parsed = JSON.parse(raw) as Partial<LockOwner>;
        if (typeof parsed.pid === "number" && typeof parsed.token === "string" && typeof parsed.at === "number") {
            return { pid: parsed.pid, token: parsed.token, at: parsed.at };
        }
        return null;
    } catch {
        return null;
    }
}

interface LockInspection {
    exists: boolean;
    owner: LockOwner | null;
}

/**
 * Inspect the lock file. An unparseable payload while the creator is still
 * writing it must not be treated as a stale lock: callers wait and retry.
 */
function inspectLock(lockPath: string): LockInspection {
    let raw: string;
    try {
        raw = readFileSync(lockPath, "utf8");
    } catch (error) {
        const code = (error as NodeJS.ErrnoException).code;
        return { exists: code !== "ENOENT", owner: null };
    }
    try {
        const parsed = JSON.parse(raw) as Partial<LockOwner>;
        if (typeof parsed.pid === "number" && typeof parsed.token === "string" && typeof parsed.at === "number") {
            return { exists: true, owner: { pid: parsed.pid, token: parsed.token, at: parsed.at } };
        }
    } catch {
        // Partial/torn write from the lock creator: retry shortly.
    }
    return { exists: true, owner: null };
}

function removeLockFile(lockPath: string): void {
    try {
        unlinkSync(lockPath);
    } catch {
        // Already removed by the lock owner or a competing takeover.
    }
}

/**
 * Acquire the exclusive lock. Resolves with a release handle; throws if the
 * lock cannot be acquired within `waitMs`.
 */
export async function acquireFileLock(lockPath: string, options: FileLockOptions = {}): Promise<AcquiredLock> {
    const waitMs = options.waitMs ?? 10_000;
    const staleMs = options.staleMs ?? 10_000;
    const pollMs = options.pollMs ?? 12;
    const now = options.now ?? ((): number => Date.now());
    const sleep = options.sleep ?? sleepReal;
    const token = randomUUID();
    const startedAt = now();

    for (;;) {
        let fd: number | null = null;
        try {
            fd = openSync(lockPath, "wx", 0o644);
            const owner: LockOwner = { pid: process.pid, token, at: now() };
            writeSync(fd, Buffer.from(JSON.stringify(owner), "utf8"));
            closeSync(fd);
            fd = null;
            let released = false;
            return {
                token,
                release(): void {
                    if (released) {
                        return;
                    }
                    released = true;
                    const current = readLockOwner(lockPath);
                    if (current !== null && current.token === token) {
                        removeLockFile(lockPath);
                    }
                },
            };
        } catch (error) {
            if (fd !== null) {
                try {
                    closeSync(fd);
                } catch {
                    // ignore close failure
                }
            }
            const code = (error as NodeJS.ErrnoException).code;
            if (code !== "EEXIST" && code !== "EACCES" && code !== "ENOENT") {
                throw error;
            }
        }

        const inspection = inspectLock(lockPath);
        if (!inspection.exists) {
            // The holder released the lock between our failed create and read.
            continue;
        }
        const owner = inspection.owner;
        if (owner !== null) {
            const age = now() - owner.at;
            const staleByAge = age > staleMs;
            const staleByDeath = !isProcessAlive(owner.pid);
            if (staleByAge || staleByDeath) {
                // Steal a provably stale lock. The O_EXCL create arbitrates races.
                removeLockFile(lockPath);
                continue;
            }
        }
        // Healthy owner, or payload still being written: wait and retry.

        if (now() - startedAt >= waitMs) {
            throw new Error(`Timed out after ${waitMs} ms waiting for quota file lock ${lockPath}`);
        }
        await sleep(pollMs);
    }
}

/** Run `fn` while holding the cross-process lock. `fn` runs synchronously. */
export async function withFileLock<T>(lockPath: string, options: FileLockOptions, fn: () => T): Promise<T> {
    const lock = await acquireFileLock(lockPath, options);
    try {
        return fn();
    } finally {
        lock.release();
    }
}
