#!/usr/bin/env node
/**
 * End-to-end demo for the shared account-quota coordination layer.
 *
 * Run after building:
 *   pnpm build
 *   node examples/quota-coordinator.cjs
 *
 * It simulates the web entry and the batch script using the same state file
 * and account id, a gateway that rejects the first attempt with 429, and a
 * process that "dies" holding a lease (dead owner pid) to show reclamation.
 */

const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");

const {
    QuotaCoordinator,
    GatewayQuotaRejectedError,
} = require("../dist/quota/index.js");

async function main() {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "quota-demo-"));
    const stateFile = path.join(dir, "quota.json");
    const accountId = "acct_demo_same_key_for_both_entries";

    const web = new QuotaCoordinator({
        stateFile,
        accountId,
        quotaLimit: 10,
        windowMs: 60_000,
        ownerLabel: "web",
    });
    const batch = new QuotaCoordinator({
        stateFile,
        accountId,
        quotaLimit: 10,
        windowMs: 60_000,
        ownerLabel: "batch",
    });

    // The web entry sends three accepted logical calls.
    for (let i = 1; i <= 3; i += 1) {
        await web.run({
            callId: `web-message-${i}`,
            maxAttempts: 1,
            sleep: async () => undefined,
            execute: async () => ({ ok: true, source: "web", i }),
        });
    }

    // The batch entry's first call is explicitly rejected by the gateway; the
    // rejected attempt is refunded and the retry succeeds once.
    let batchAttempts = 0;
    await batch.run({
        callId: "batch-job-001",
        maxAttempts: 3,
        baseDelayMs: 1,
        jitter: "none",
        sleep: async () => undefined,
        execute: async () => {
            batchAttempts += 1;
            if (batchAttempts === 1) {
                throw new GatewayQuotaRejectedError("429 quota exceeded", { status: 429 });
            }
            return { ok: true, source: "batch", batchAttempts };
        },
    });

    // Simulate the batch script being killed (SIGKILL) while holding a lease:
    // stamp a dead owner pid on its open record, then restart a coordinator.
    const killed = await batch.acquire({ callId: "batch-killed-mid-call" });
    const onDisk = JSON.parse(fs.readFileSync(stateFile, "utf8"));
    onDisk.entries[killed.entryId].ownerPid = 987_654;
    onDisk.entries[killed.entryId].leaseExpiresAt = Number.MAX_SAFE_INTEGER;
    fs.writeFileSync(stateFile, JSON.stringify(onDisk, null, 2));

    const restartedBatch = new QuotaCoordinator({
        stateFile,
        accountId,
        quotaLimit: 10,
        windowMs: 60_000,
        ownerLabel: "batch-restart",
    });
    const reclaimed = await restartedBatch.reclaimStaleLeases();

    const snapshot = await restartedBatch.snapshot();
    console.log("shared state file:", stateFile);
    console.log("combined committed units:", snapshot.current.committedUnits, "(web 3 + batch 1; rejected attempt not counted)");
    console.log("combined committed calls:", snapshot.current.committedCalls);
    console.log("killed-lease reclaimed:", reclaimed.reclaimed);
    console.log("available in current window:", snapshot.current.available);

    await web.dispose();
    await batch.dispose();
    await restartedBatch.dispose();
    fs.rmSync(dir, { recursive: true, force: true });
    console.log("quota demo completed");
}

main().catch((error) => {
    console.error("quota demo failed:", error);
    process.exit(1);
});
