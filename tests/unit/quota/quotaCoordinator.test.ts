import { spawn } from "node:child_process";
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
    backoffDelayMs,
    classifyOutcome,
    GateQueueFullError,
    GatewayQuotaRejectedError,
    ManualClock,
    ProcessGate,
    QuotaCoordinator,
    QuotaExceededError,
    QuotaGuard,
} from "../../../src/quota/index";

// The harness runs vitest from the repository root, where `pnpm build` emits dist/.
const distEntry = path.resolve(process.cwd(), "dist/quota/index.js");

function tempDir(): string {
    return mkdtempSync(path.join(tmpdir(), "quota-coord-"));
}

function stateFileIn(dir: string, name = "quota.json"): string {
    return path.join(dir, name);
}

describe("shared quota file: two entries count as one account", () => {
    let dir: string;

    beforeEach(() => {
        dir = tempDir();
    });

    afterEach(() => {
        rmSync(dir, { recursive: true, force: true });
    });

    it("aggregates usage from the web entry and the batch script in one file", async () => {
        const file = stateFileIn(dir);
        const web = new QuotaCoordinator({
            stateFile: file,
            accountId: "acct-key",
            quotaLimit: 100,
            ownerLabel: "web",
        });
        const batch = new QuotaCoordinator({
            stateFile: file,
            accountId: "acct-key",
            quotaLimit: 100,
            ownerLabel: "batch",
        });

        for (let i = 0; i < 3; i += 1) {
            const lease = await web.acquire({ callId: `web-${i}` });
            await web.commit(lease);
        }
        for (let i = 0; i < 2; i += 1) {
            const lease = await batch.acquire({ callId: `batch-${i}` });
            await batch.commit(lease);
        }

        const reader = new QuotaCoordinator({
            stateFile: file,
            accountId: "acct-key",
            quotaLimit: 100,
            ownerLabel: "reader",
        });
        const snapshot = await reader.snapshot();
        expect(snapshot.current.committedUnits).toBe(5);
        expect(snapshot.current.committedCalls).toBe(5);
        expect(snapshot.current.available).toBe(95);
        expect(snapshot.entryCount).toBe(5);

        await web.dispose();
        await batch.dispose();
        await reader.dispose();
    });

    it("enforces the quota at the exact boundary and rejects the next unit", async () => {
        const quota = new QuotaCoordinator({ stateFile: stateFileIn(dir), accountId: "acct", quotaLimit: 3 });

        const first = await quota.acquire({ callId: "a", units: 2 });
        await quota.commit(first);
        const atBoundary = await quota.acquire({ callId: "b", units: 1 });
        expect(atBoundary).toBeDefined();
        await quota.commit(atBoundary);

        await expect(quota.acquire({ callId: "c", units: 1 })).rejects.toMatchObject({
            name: "QuotaExceededError",
            code: "QUOTA_EXCEEDED",
        });
        try {
            await quota.acquire({ callId: "c2" });
            throw new Error("expected QuotaExceededError");
        } catch (error) {
            expect(error).toBeInstanceOf(QuotaExceededError);
            expect((error as QuotaExceededError).details.limit).toBe(3);
            expect((error as QuotaExceededError).details.committedUnits).toBe(3);
        }
        await quota.dispose();
    });
});

describe("exactly-once charge per logical call", () => {
    let dir: string;

    beforeEach(() => {
        dir = tempDir();
    });

    afterEach(() => {
        rmSync(dir, { recursive: true, force: true });
    });

    it("charges a repeated commit of the same callId only once", async () => {
        const quota = new QuotaCoordinator({ stateFile: stateFileIn(dir), accountId: "acct", quotaLimit: 10 });

        const firstLease = await quota.acquire({ callId: "logical-call-1" });
        const firstReceipt = await quota.commit(firstLease);
        expect(firstReceipt.charged).toBe(true);

        // A duplicate delivery / retry from the other entry re-claims and commits
        // the same logical call id.
        const duplicateLease = await quota.acquire({ callId: "logical-call-1" });
        const duplicateReceipt = await quota.commit(duplicateLease);
        expect(duplicateReceipt.charged).toBe(false);
        expect(duplicateReceipt.duplicate).toBe(true);

        const snapshot = await quota.snapshot();
        expect(snapshot.current.committedUnits).toBe(1);
        expect(snapshot.current.committedCalls).toBe(1);
        expect(snapshot.current.reservedUnits).toBe(0);
        await quota.dispose();
    });

    it("shares one execution for concurrent same-callId runs in one process", async () => {
        const guard = new QuotaGuard({ stateFile: stateFileIn(dir), accountId: "acct", quotaLimit: 10 });
        let executions = 0;
        const execute = async (): Promise<string> => {
            executions += 1;
            await new Promise((resolve) => setTimeout(resolve, 30));
            return "done";
        };

        const [first, second] = await Promise.all([
            guard.call({ callId: "concurrent-logical", execute }),
            guard.call({ callId: "concurrent-logical", execute }),
        ]);
        expect(first).toBe("done");
        expect(second).toBe("done");
        expect(executions).toBe(1);
        const snapshot = await guard.snapshot();
        expect(snapshot.current.committedCalls).toBe(1);
        await guard.dispose();
    });

    it("retries a gateway rejection with the same callId but charges once", async () => {
        const clock = new ManualClock(2_000_000);
        const delays: number[] = [];
        const guard = new QuotaGuard({
            stateFile: stateFileIn(dir),
            accountId: "acct",
            quotaLimit: 10,
            clock,
            random: () => 0,
        });
        let attempts = 0;

        const value = await guard.call({
            callId: "rejected-then-ok",
            maxAttempts: 4,
            baseDelayMs: 100,
            maxDelayMs: 1_000,
            jitter: "none",
            sleep: async (ms) => {
                delays.push(ms);
                clock.advance(ms);
            },
            execute: async () => {
                attempts += 1;
                if (attempts === 1) {
                    throw new GatewayQuotaRejectedError("429 quota exceeded", { status: 429, retryAfterMs: 100 });
                }
                return { accepted: true };
            },
        });

        expect(value).toEqual({ accepted: true });
        expect(attempts).toBe(2);
        expect(delays[0]).toBe(100);
        const snapshot = await guard.snapshot();
        expect(snapshot.current.committedUnits).toBe(1);
        expect(snapshot.current.committedCalls).toBe(1);
        expect(snapshot.backoff).toBeNull();
        await guard.dispose();
    });
});

describe("gateway explicit rejection refunds and coordinates backoff", () => {
    let dir: string;

    beforeEach(() => {
        dir = tempDir();
    });

    afterEach(() => {
        rmSync(dir, { recursive: true, force: true });
    });

    it("does not count the rejected attempt and records a shared cooldown", async () => {
        const clock = new ManualClock(3_000_000);
        const web = new QuotaCoordinator({
            stateFile: stateFileIn(dir),
            accountId: "acct",
            quotaLimit: 2,
            clock,
            ownerLabel: "web",
        });
        const batch = new QuotaCoordinator({
            stateFile: stateFileIn(dir),
            accountId: "acct",
            quotaLimit: 2,
            clock,
            ownerLabel: "batch",
        });

        const lease = await web.acquire({ callId: "rejected-call" });
        const decision = await web.rejectGateway(lease, { attempt: 1, baseDelayMs: 200, maxDelayMs: 8_000 });
        expect(decision.attempt).toBe(1);
        // attempt 1 exponential floor = 400ms (no jitter on the shared floor).
        expect(decision.sharedRemainingMs).toBe(400);

        const afterReject = await web.snapshot();
        expect(afterReject.current.committedUnits).toBe(0);
        expect(afterReject.current.reservedUnits).toBe(0);
        expect(afterReject.current.available).toBe(2);
        expect(afterReject.backoff?.until).toBe(3_000_400);

        // The other entry observes the same cooldown and waits (injected sleep).
        const waited: number[] = [];
        const remaining = await batch.waitForSharedBackoff(undefined, async (ms) => {
            waited.push(ms);
            clock.advance(ms);
        });
        expect(remaining).toBe(400);
        expect(waited).toEqual([400]);

        // After the cooldown the quota is fully usable again.
        const retryLease = await batch.acquire({ callId: "rejected-call-retry" });
        await batch.commit(retryLease);
        const finalSnapshot = await batch.snapshot();
        expect(finalSnapshot.current.committedUnits).toBe(1);
        await web.dispose();
        await batch.dispose();
    });

    it("stops after exhausting attempts without charging any rejected call", async () => {
        const clock = new ManualClock(4_000_000);
        const quota = new QuotaCoordinator({ stateFile: stateFileIn(dir), accountId: "acct", quotaLimit: 10, clock });
        const delays: number[] = [];

        await expect(
            quota.run({
                callId: "always-rejected",
                maxAttempts: 3,
                baseDelayMs: 50,
                jitter: "none",
                sleep: async (ms) => {
                    delays.push(ms);
                    clock.advance(ms);
                },
                execute: async () => {
                    throw new GatewayQuotaRejectedError("nope", { status: 429 });
                },
            }),
        ).rejects.toBeInstanceOf(GatewayQuotaRejectedError);

        expect(delays).toEqual([50, 100]);
        const snapshot = await quota.snapshot();
        expect(snapshot.current.committedUnits).toBe(0);
        expect(snapshot.current.reservedUnits).toBe(0);
        expect(snapshot.backoff).not.toBeNull();
        await quota.dispose();
    });

    it("refunds the lease when execution fails with a non-gateway error", async () => {
        const quota = new QuotaCoordinator({ stateFile: stateFileIn(dir), accountId: "acct", quotaLimit: 10 });
        await expect(
            quota.run({
                callId: "boom",
                maxAttempts: 1,
                sleep: async () => undefined,
                execute: async () => {
                    throw new Error("connection reset");
                },
            }),
        ).rejects.toThrow("connection reset");
        const snapshot = await quota.snapshot();
        expect(snapshot.current.committedUnits).toBe(0);
        expect(snapshot.current.reservedUnits).toBe(0);
        await quota.dispose();
    });

    it("classifies 429 response-like results as gateway rejection", () => {
        const rejected = classifyOutcome({ status: 429, headers: { "retry-after": "30" } }, undefined);
        expect(rejected.kind).toBe("gateway_rejected");
        expect(rejected.retryAfterMs).toBe(30_000);
        const accepted = classifyOutcome({ status: 200, body: "ok" }, undefined);
        expect(accepted.kind).toBe("accepted");
        const serverError = classifyOutcome({ status: 503 }, undefined);
        expect(serverError.kind).toBe("failed");
        expect(serverError.retryable).toBe(true);
        expect(classifyOutcome("plain value", undefined).kind).toBe("accepted");
    });
});

describe("killed processes return their claimed quota", () => {
    let dir: string;

    beforeEach(() => {
        dir = tempDir();
    });

    afterEach(() => {
        rmSync(dir, { recursive: true, force: true });
    });

    it("reclaims a lease whose owner pid is dead when the script restarts", async () => {
        const file = stateFileIn(dir);
        const original = new QuotaCoordinator({
            stateFile: file,
            accountId: "acct",
            quotaLimit: 4,
            ownerLabel: "batch",
        });
        const lease = await original.acquire({ callId: "claimed-then-killed", units: 2 });
        expect(lease.units).toBe(2);

        // Simulate the batch process being killed (SIGKILL): its pid is gone.
        const statePath = file;
        const onDisk = JSON.parse(readFileSync(statePath, "utf8")) as {
            entries: Record<string, { ownerPid: number; leaseExpiresAt: number }>;
        };
        const entry = onDisk.entries[lease.entryId];
        entry.ownerPid = 987_654;
        entry.leaseExpiresAt = Number.MAX_SAFE_INTEGER;
        writeFileSync(statePath, JSON.stringify(onDisk, null, 2));

        const restarted = new QuotaCoordinator({
            stateFile: file,
            accountId: "acct",
            quotaLimit: 4,
            ownerLabel: "batch-restart",
        });
        const report = await restarted.reclaimStaleLeases();
        expect(report.reclaimed).toBe(1);
        expect(report.entryIds).toContain(lease.entryId);

        const snapshot = await restarted.snapshot();
        expect(snapshot.current.reservedUnits).toBe(0);
        expect(snapshot.current.available).toBe(4);

        // The returned quota is usable immediately by the restarted script.
        const newLease = await restarted.acquire({ callId: "after-restart", units: 3 });
        await restarted.commit(newLease);
        const after = await restarted.snapshot();
        expect(after.current.committedUnits).toBe(3);
        expect(after.current.available).toBe(1);

        await original.dispose().catch(() => undefined);
        await restarted.dispose();
    });

    it("reclaims leases past their time limit even while the pid is reused/alive", async () => {
        const clock = new ManualClock(10_000);
        const file = stateFileIn(dir);
        const first = new QuotaCoordinator({
            stateFile: file,
            accountId: "acct",
            quotaLimit: 10,
            clock,
            leaseTtlMs: 1_000,
        });
        const lease = await first.acquire({ callId: "ttl-lease" });
        expect(lease.expiresAt).toBe(11_000);

        clock.advance(2_000);
        const second = new QuotaCoordinator({
            stateFile: file,
            accountId: "acct",
            quotaLimit: 10,
            clock,
            leaseTtlMs: 1_000,
        });
        const report = await second.reclaimStaleLeases();
        expect(report.reclaimed).toBe(1);
        const snapshot = await second.snapshot();
        expect(snapshot.current.reservedUnits).toBe(0);
        await first.dispose().catch(() => undefined);
        await second.dispose();
    });

    it("releases held leases on graceful dispose", async () => {
        const guard = new QuotaGuard({ stateFile: stateFileIn(dir), accountId: "acct", quotaLimit: 5 });
        await guard.acquire({ callId: "graceful" });
        const before = await guard.snapshot();
        expect(before.current.reservedUnits).toBe(1);
        await guard.dispose();
        const again = new QuotaCoordinator({ stateFile: stateFileIn(dir), accountId: "acct", quotaLimit: 5 });
        const snapshot = await again.snapshot();
        expect(snapshot.current.reservedUnits).toBe(0);
        await again.dispose();
    });

    it.skipIf(!existsSync(distEntry))(
        "cross-process: SIGKILLed child lease is returned and two processes count together",
        async () => {
            const file = stateFileIn(dir);
            const worker = path.join(dir, "worker.cjs");
            const children: import("node:child_process").ChildProcess[] = [];
            const captureStderr = (child: import("node:child_process").ChildProcess): string[] => {
                const chunks: string[] = [];
                child.stdout?.on("data", () => undefined);
                child.stderr?.on("data", (chunk: Buffer) => chunks.push(chunk.toString()));
                return chunks;
            };
            // Attach the exit listener synchronously at spawn time so a fast
            // child cannot emit "exit" before the test awaits it.
            const waitForExit = (
                child: import("node:child_process").ChildProcess,
            ): Promise<{ code: number | null; signal: string | null }> =>
                new Promise((resolve) => {
                    child.once("exit", (code, signal) => resolve({ code, signal: signal ?? null }));
                });
            writeFileSync(
                worker,
                `const { QuotaCoordinator } = require(process.env.QUOTA_DIST);
const fs = require("node:fs");
(async () => {
  const mode = process.argv[2];
  const stateFile = process.argv[3];
  const q = new QuotaCoordinator({ stateFile, accountId: "acct-e2e", quotaLimit: 100, windowMs: 60000, ownerLabel: mode });
  if (mode === "lease") {
    const lease = await q.acquire({ callId: "held-by-killed-child" });
    fs.writeFileSync(process.argv[4], JSON.stringify({ entryId: lease.entryId, pid: process.pid }));
    setInterval(() => {}, 1_000);
  } else {
    const n = Number(process.argv[4] || "1");
    for (let i = 0; i < n; i += 1) {
      const lease = await q.acquire({ callId: mode + "-" + process.pid + "-" + i });
      await q.commit(lease);
    }
    await q.dispose();
  }
})().catch((error) => { console.error(error); process.exit(1); });
`,
            );

            // 1) Real SIGKILL of a child holding a lease.
            const readyFile = path.join(dir, "ready.json");
            const killed = spawn(process.execPath, [worker, "lease", file, readyFile], {
                env: { ...process.env, QUOTA_DIST: distEntry },
                stdio: ["ignore", "pipe", "pipe"],
            });
            children.push(killed);
            const killedStderr = captureStderr(killed);
            const killedExit = waitForExit(killed);
            await waitForFile(readyFile, 5_000);
            const ready = JSON.parse(readFileSync(readyFile, "utf8")) as { entryId: string; pid: number };
            killed.kill("SIGKILL");
            const exitInfo = await Promise.race([
                killedExit,
                new Promise<{ code: number | null; signal: string | null }>((_resolve, reject) => {
                    setTimeout(() => reject(new Error("lease child did not exit after SIGKILL")), 5_000);
                }),
            ]);
            expect(exitInfo.signal, `lease child stderr: ${killedStderr.join("")}`).toBe("SIGKILL");

            const restarted = new QuotaCoordinator({
                stateFile: file,
                accountId: "acct-e2e",
                quotaLimit: 100,
                windowMs: 60_000,
            });
            const report = await restarted.reclaimStaleLeases();
            expect(report.entryIds).toContain(ready.entryId);
            const snapshot = await restarted.snapshot();
            expect(snapshot.current.reservedUnits).toBe(0);
            expect(snapshot.current.available).toBe(100);
            await restarted.dispose();

            // 2) Two real processes (web + batch) committing concurrently share the count.
            const web = spawn(process.execPath, [worker, "count-web", file, "3"], {
                env: { ...process.env, QUOTA_DIST: distEntry },
                stdio: ["ignore", "pipe", "pipe"],
            });
            const batch = spawn(process.execPath, [worker, "count-batch", file, "2"], {
                env: { ...process.env, QUOTA_DIST: distEntry },
                stdio: ["ignore", "pipe", "pipe"],
            });
            children.push(web, batch);
            const webStderr = captureStderr(web);
            const batchStderr = captureStderr(batch);
            const webExit = waitForExit(web);
            const batchExit = waitForExit(batch);
            const [webResult, batchResult] = await Promise.all([webExit, batchExit]);
            expect(webResult.code, `web worker exited ${webResult.code}: ${webStderr.join("")}`).toBe(0);
            expect(batchResult.code, `batch worker exited ${batchResult.code}: ${batchStderr.join("")}`).toBe(0);

            const reader = new QuotaCoordinator({
                stateFile: file,
                accountId: "acct-e2e",
                quotaLimit: 100,
                windowMs: 60_000,
            });
            const finalSnapshot = await reader.snapshot();
            // 1 reclaimed lease never charged + 3 web + 2 batch commits = 5.
            expect(finalSnapshot.current.committedUnits).toBe(5);
            expect(finalSnapshot.current.committedCalls).toBe(5);
            await reader.dispose();
            for (const child of children) {
                if (!child.killed) {
                    child.kill("SIGKILL");
                }
            }
        },
        30_000,
    );
});

describe("window rollover keeps the previous window tail", () => {
    let dir: string;

    beforeEach(() => {
        dir = tempDir();
    });

    afterEach(() => {
        rmSync(dir, { recursive: true, force: true });
    });

    it("attributes a boundary-crossing lease to the window where it was claimed", async () => {
        const windowMs = 10_000;
        const windowStart = Math.floor(1_000_000 / windowMs) * windowMs;
        const clock = new ManualClock(windowStart + 9_000);
        const file = stateFileIn(dir);
        const quota = new QuotaCoordinator({
            stateFile: file,
            accountId: "acct",
            quotaLimit: 10,
            windowMs,
            clock,
            leaseTtlMs: 60_000,
        });

        const tailLease = await quota.acquire({ callId: "tail-of-old-window" });
        expect(tailLease.windowStart).toBe(windowStart);

        // Cross the boundary into the next window before settling.
        clock.advance(2_000);
        const newWindowStart = windowStart + windowMs;
        expect(clock.now()).toBe(newWindowStart + 1_000);

        const receipt = await quota.commit(tailLease);
        expect(receipt.windowKey).toBe(String(windowStart));

        const snapshot = await quota.snapshot();
        const oldWindow = snapshot.windows.find((window) => window.start === windowStart);
        expect(oldWindow).toBeDefined();
        expect(oldWindow?.committedUnits).toBe(1);
        expect(oldWindow?.committedCalls).toBe(1);
        expect(snapshot.current.start).toBe(newWindowStart);
        expect(snapshot.current.committedUnits).toBe(0);
        expect(snapshot.current.available).toBe(10);

        // A call in the new window is counted against the new window only.
        const nextLease = await quota.acquire({ callId: "head-of-new-window" });
        expect(nextLease.windowStart).toBe(newWindowStart);
        await quota.commit(nextLease);
        const after = await quota.snapshot();
        const oldAfter = after.windows.find((window) => window.start === windowStart);
        const newAfter = after.windows.find((window) => window.start === newWindowStart);
        expect(oldAfter?.committedUnits).toBe(1);
        expect(newAfter?.committedUnits).toBe(1);
        expect(after.committedTotal).toBe(2);
        await quota.dispose();
    });
});

describe("entry cap, cleanup and corruption recovery", () => {
    let dir: string;

    beforeEach(() => {
        dir = tempDir();
    });

    afterEach(() => {
        rmSync(dir, { recursive: true, force: true });
    });

    it("bounds stored entries while preserving window totals", async () => {
        const quota = new QuotaCoordinator({
            stateFile: stateFileIn(dir),
            accountId: "acct",
            quotaLimit: 100,
            maxEntries: 5,
        });
        for (let i = 0; i < 12; i += 1) {
            const lease = await quota.acquire({ callId: `cap-call-${i}` });
            await quota.commit(lease);
        }
        const snapshot = await quota.snapshot();
        expect(snapshot.entryCount).toBeLessThanOrEqual(5);
        expect(snapshot.current.committedUnits).toBe(12);
        expect(snapshot.current.committedCalls).toBe(12);
        await quota.dispose();
    });

    it("never evicts open leases even above the entry cap", async () => {
        const quota = new QuotaCoordinator({
            stateFile: stateFileIn(dir),
            accountId: "acct",
            quotaLimit: 100,
            maxEntries: 2,
            leaseTtlMs: 60_000,
        });
        const leases = [];
        for (let i = 0; i < 5; i += 1) {
            leases.push(await quota.acquire({ callId: `open-${i}` }));
        }
        const snapshot = await quota.snapshot();
        expect(snapshot.entryCount).toBe(5);
        expect(snapshot.activeLeaseCount).toBe(5);
        await quota.dispose();
    });

    it("removes settled entries past the retention horizon", async () => {
        const clock = new ManualClock(100_000);
        const quota = new QuotaCoordinator({
            stateFile: stateFileIn(dir),
            accountId: "acct",
            quotaLimit: 10,
            clock,
            entryRetentionMs: 1_000,
        });
        const lease = await quota.acquire({ callId: "old-entry" });
        await quota.commit(lease);
        expect((await quota.snapshot()).entryCount).toBe(1);

        clock.advance(5_000);
        const report = await quota.cleanup();
        expect(report.removedExpiredEntries).toBe(1);
        expect((await quota.snapshot()).entryCount).toBe(0);
        // Window summary still carries the billed total.
        expect((await quota.snapshot()).committedTotal).toBe(1);
        await quota.dispose();
    });

    it("recovers from a corrupt main file using the backup and keeps serving", async () => {
        const file = stateFileIn(dir);
        const warnings: unknown[] = [];
        const first = new QuotaCoordinator({
            stateFile: file,
            accountId: "acct",
            quotaLimit: 10,
            logger: { warn: (message, details) => warnings.push({ message, details }) },
        });
        const lease = await first.acquire({ callId: "before-corruption" });
        await first.commit(lease);
        await first.dispose();

        // The shared file was written坏 once (torn/garbage content).
        writeFileSync(file, "{this is not valid json,,,");

        const recovered = new QuotaCoordinator({
            stateFile: file,
            accountId: "acct",
            quotaLimit: 10,
            logger: { warn: (message, details) => warnings.push({ message, details }) },
        });
        const snapshot = await recovered.snapshot();
        // The previous-good backup carries the committed call.
        expect(snapshot.current.committedUnits).toBe(1);

        const next = await recovered.acquire({ callId: "after-corruption" });
        await recovered.commit(next);
        const after = await recovered.snapshot();
        expect(after.current.committedUnits).toBe(2);

        const quarantined = readdirSync(dir).filter((name) => name.includes(".corrupt-"));
        expect(quarantined.length).toBeGreaterThan(0);
        expect(warnings.some((w) => String((w as { message: string }).message).includes("corrupt"))).toBe(true);
        await recovered.dispose();
    });

    it("starts fresh after total state loss instead of wedging", async () => {
        const file = stateFileIn(dir);
        writeFileSync(file, "@@garbage@@");
        const quota = new QuotaCoordinator({ stateFile: file, accountId: "acct", quotaLimit: 3 });
        const lease = await quota.acquire({ callId: "fresh-start" });
        await quota.commit(lease);
        const snapshot = await quota.snapshot();
        expect(snapshot.current.committedUnits).toBe(1);
        expect(snapshot.current.available).toBe(2);
        expect(readdirSync(dir).some((name) => name.includes(".corrupt-"))).toBe(true);
        await quota.dispose();
    });
});

describe("ProcessGate", () => {
    it("bounds concurrency and the waiting queue", async () => {
        const gate = new ProcessGate({ maxConcurrent: 2, maxQueue: 3 });
        const slotA = await gate.acquire();
        const slotB = await gate.acquire();

        const queued: Promise<void>[] = [];
        const slots: Array<{ release(): void }> = [];
        for (let i = 0; i < 3; i += 1) {
            queued.push(
                gate.acquire().then((slot) => {
                    slots.push(slot);
                }),
            );
        }
        await waitFor(() => gate.getState().waiting === 3, 1_000);

        await expect(gate.acquire()).rejects.toBeInstanceOf(GateQueueFullError);
        expect(gate.getState().active).toBe(2);

        slotA.release();
        await waitFor(() => slots.length === 1, 1_000);
        expect(gate.getState().active).toBe(2);

        slotB.release();
        await waitFor(() => slots.length === 2, 1_000);
        expect(gate.getState().active).toBe(2);

        // Release the two granted slots so the third waiter can be admitted.
        slots[0]?.release();
        slots[1]?.release();
        await Promise.all(queued);
        expect(slots.length).toBe(3);
        for (const slot of slots) {
            slot.release();
        }
        gate.dispose();
    });

    it("pauses admissions after a backoff signal and resumes", async () => {
        const gate = new ProcessGate({ maxConcurrent: 4 });
        gate.pause(80, "gateway rejection");
        expect(gate.getState().paused).toBe(true);
        await expect(gate.acquire({ timeoutMs: 20 })).rejects.toThrow();

        gate.resume();
        const slot = await gate.acquire();
        expect(gate.getState().paused).toBe(false);
        slot.release();
        gate.dispose();
    });

    it("runs tasks with a slot and rejects aborted waits", async () => {
        const gate = new ProcessGate({ maxConcurrent: 1 });
        const slot = await gate.acquire();
        const controller = new AbortController();
        const waiting = gate.acquire({ signal: controller.signal });
        controller.abort();
        await expect(waiting).rejects.toThrow("aborted");
        slot.release();

        const result = await gate.run(async () => 42);
        expect(result).toBe(42);
        gate.dispose();
    });
});

describe("backoff math", () => {
    it("grows exponentially, caps and applies jitter", () => {
        expect(backoffDelayMs(0, { baseDelayMs: 100, maxDelayMs: 1_000, jitter: "none" })).toBe(100);
        expect(backoffDelayMs(1, { baseDelayMs: 100, maxDelayMs: 1_000, jitter: "none" })).toBe(200);
        expect(backoffDelayMs(10, { baseDelayMs: 100, maxDelayMs: 1_000, jitter: "none" })).toBe(1_000);
        expect(backoffDelayMs(2, { baseDelayMs: 100, maxDelayMs: 1_000, jitter: "full", random: () => 0 })).toBe(0);
        expect(backoffDelayMs(2, { baseDelayMs: 100, maxDelayMs: 1_000, jitter: "full", random: () => 0.5 })).toBe(200);
        const equal = backoffDelayMs(1, { baseDelayMs: 100, maxDelayMs: 1_000, jitter: "equal", random: () => 0 });
        expect(equal).toBe(100);
    });
});

async function waitForFile(file: string, timeoutMs: number): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
        if (existsSync(file)) {
            return;
        }
        await new Promise((resolve) => setTimeout(resolve, 20));
    }
    throw new Error(`timed out waiting for file ${file}`);
}

async function waitFor(condition: () => boolean, timeoutMs: number): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
        if (condition()) {
            return;
        }
        await new Promise((resolve) => setTimeout(resolve, 10));
    }
    throw new Error("condition was not met before timeout");
}
