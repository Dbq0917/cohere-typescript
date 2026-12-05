/**
 * This is a custom test file, if you wish to add more tests
 * to your SDK.
 * Be sure to mark this file in `.fernignore`.
 *
 * If you include example requests/responses in your fern definition,
 * you will have tests automatically generated for you.
 */
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { ManualClock, QuotaCoordinator } from "../src/quota/index";

describe("test", () => {
    it("default", () => {
        expect(true).toBe(true);
    });

    it("covers the window-rollover and killed-lease boundaries for the shared quota file", async () => {
        const dir = mkdtempSync(path.join(tmpdir(), "cohere-quota-boundary-"));
        const stateFile = path.join(dir, "quota.json");
        const windowMs = 60_000;
        const windowStart = Math.floor(6_059_000 / windowMs) * windowMs;
        const clock = new ManualClock(windowStart + 59_000);

        try {
            // The web entry claims the tail call just before the window boundary.
            const web = new QuotaCoordinator({
                stateFile,
                accountId: "acct-shared-key",
                quotaLimit: 10,
                windowMs,
                clock,
                ownerLabel: "web",
                leaseTtlMs: 60_000,
            });
            const tailLease = await web.acquire({ callId: "tail-across-window" });
            await web.commit(tailLease);

            // Cross into the next window: the previous window's tail must remain billed.
            clock.advance(2_000);
            const nextWindowStart = windowStart + windowMs;
            expect(clock.now()).toBe(nextWindowStart + 1_000);

            // The batch script claimed quota in the new window and was killed (SIGKILL):
            // its lease row still carries a dead owner pid.
            const batch = new QuotaCoordinator({
                stateFile,
                accountId: "acct-shared-key",
                quotaLimit: 10,
                windowMs,
                clock,
                ownerLabel: "batch",
            });
            const killedLease = await batch.acquire({ callId: "batch-lease-after-rollover" });
            const onDisk = JSON.parse(readFileSync(stateFile, "utf8")) as {
                entries: Record<string, { ownerPid: number; leaseExpiresAt: number }>;
            };
            onDisk.entries[killedLease.entryId].ownerPid = 987_654;
            onDisk.entries[killedLease.entryId].leaseExpiresAt = Number.MAX_SAFE_INTEGER;
            writeFileSync(stateFile, JSON.stringify(onDisk, null, 2));

            // The restarted batch entry reclaims the killed lease and keeps serving.
            const restarted = new QuotaCoordinator({
                stateFile,
                accountId: "acct-shared-key",
                quotaLimit: 10,
                windowMs,
                clock,
                ownerLabel: "batch-restart",
            });
            const reclaimed = await restarted.reclaimStaleLeases();
            expect(reclaimed.reclaimed).toBe(1);

            const snapshot = await restarted.snapshot();
            const oldWindow = snapshot.windows.find((item) => item.start === windowStart);
            const newWindow = snapshot.windows.find((item) => item.start === nextWindowStart);

            // Boundary 1: the old window tail is preserved, not reset away.
            expect(oldWindow?.committedUnits).toBe(1);
            expect(oldWindow?.committedCalls).toBe(1);
            expect(newWindow).toBeDefined();
            expect(newWindow?.committedUnits).toBe(0);

            // Boundary 2: the killed process's claimed quota is returned and usable.
            expect(snapshot.current.reservedUnits).toBe(0);
            expect(snapshot.current.available).toBe(10);
            const freshLease = await restarted.acquire({ callId: "after-recovery" });
            await restarted.commit(freshLease);

            const finalSnapshot = await restarted.snapshot();
            expect(finalSnapshot.committedTotal).toBe(2);
            await web.dispose();
            await batch.dispose().catch(() => undefined);
            await restarted.dispose();
        } finally {
            rmSync(dir, { recursive: true, force: true });
        }
    });
});
