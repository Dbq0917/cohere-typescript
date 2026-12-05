# Shared account quota coordination

The customer-service bot has two entry points — the web service and the
batch script — that call the upstream model gateway with the same API key /
account. They previously kept separate counters, retried immediately after a
rejection, leaked quota claimed by killed script processes, lost the tail of a
window when the counter reset, and grew/corrupted a shared file until every
later request failed.

This module provides the two pieces described by the fix:

1. `QuotaCoordinator` — **one shared, per-window quota file**. Both entries
   construct it with the same `stateFile` and `accountId`. Claims are
   time-limited leases; only an accepted call is committed (charged); an
   explicit gateway quota rejection or any failure refunds the claim.
2. `ProcessGate` — **one in-process traffic gate per entry process**. It bounds
   concurrency and the waiting queue (fail fast when the queue cap is reached)
   and pauses admissions for a cooldown after a backoff/rejection signal.

`QuotaGuard` is a facade that composes both; `QuotaCoordinator.run` wires the
full lifecycle (shared backoff wait → gate slot → lease → execute →
commit/refund → jittered retry).

## Guarantees

- **Combined accounting.** Every mutation is a locked read-modify-write of one
  atomic JSON file (O_EXCL lock with stale-owner takeover, temp file + fsync +
  rename). The web and batch entries count against the same per-window total.
- **One logical call, one charge.** `run` deduplicates concurrent identical
  `callId`s inside the process; `commit` enforces at most one committed charge
  per `callId` across processes — a duplicate commit refunds its own lease and
  reports `duplicate: true`.
- **Explicit gateway rejection is not counted.** A `429` /
  `GatewayQuotaRejectedError` settles the lease as `rejected` and returns the
  units immediately; it also records a shared backoff deadline in the file so
  every entry pauses before retrying.
- **Killed processes return claimed quota.** Each lease carries `ownerPid` and
  `leaseExpiresAt`. Every transaction reclaims leases whose owner process is
  dead (`process.kill(pid, 0)` → `ESRCH`) or whose TTL expired. Graceful
  shutdown (`dispose()` / `installShutdownHandlers()`) releases live leases;
  `SIGKILL` is handled by the next process's reclamation.
- **Window tails are preserved.** Charges are attributed to the fixed window
  in which the lease was claimed and stored in per-window summaries. Rolling
  into a new window never deletes the previous window's totals; cleanup never
  prunes the current window or windows with open leases.
- **Bounded entries and corruption recovery.** Detail entries are trimmed to
  `maxEntries` (oldest settled first; open leases are never evicted) and
  expired records are removed by retention. Writes are atomic, a previous-good
  `.bak` is kept, and an unreadable main file is quarantined
  (`*.corrupt-<ts>`) with backup recovery or a fresh start — the process keeps
  serving instead of wedging.

## Usage

```ts
import { QuotaGuard, GatewayQuotaRejectedError } from "./quota";

// Same path + accountId on the web process and the batch script.
const guard = new QuotaGuard({
    stateFile: process.env.QUOTA_STATE_FILE ?? "/var/lib/bot/quota.json",
    accountId: process.env.CO_API_KEY ?? "default-account",
    quotaLimit: 10_000, // calls per window (default windowMs = 1h)
    ownerLabel: "web", // "batch" for the script
    maxConcurrent: 8,
    maxQueue: 64,
});

const answer = await guard.call({
    callId: `message-${messageId}`, // stable logical-call id
    maxAttempts: 4,
    baseDelayMs: 200,
    maxDelayMs: 8_000,
    jitter: "full",
    execute: async ({ signal }) => {
        const res = await fetch("https://api.cohere.com/v2/chat", {
            method: "POST",
            headers: { authorization: `Bearer ${process.env.CO_API_KEY}`, "content-type": "application/json" },
            body: JSON.stringify({ model: "command-a-03-2025", messages }),
            signal,
        });
        if (res.status === 429) {
            const retryAfter = Number(res.headers.get("retry-after") ?? "");
            throw new GatewayQuotaRejectedError("rate limited", {
                status: 429,
                retryAfterMs: Number.isFinite(retryAfter) ? retryAfter * 1000 : undefined,
            });
        }
        if (!res.ok) throw new Error(`upstream ${res.status}`);
        return res.json();
    },
});
```

For an entry that owns its HTTP client and wants manual control, use the
low-level `acquire` / `commit` / `rejectGateway` / `release` methods on
`QuotaCoordinator` directly.

The batch script should call `await coordinator.reclaimStaleLeases()` (or just
perform its first `acquire`) on startup and register
`installShutdownHandlers()` for graceful release on `SIGTERM`.

## Tests

- `tests/unit/quota/quotaCoordinator.test.ts` — full coverage of combined
  accounting, exactly-once charging, rejection refund/backoff, kill/TTL lease
  reclamation (including a real `SIGKILL` cross-process test against the built
  `dist`), window rollover tails, entry caps, retention and corruption
  recovery, plus `ProcessGate` queue/pause semantics and backoff math.
- `tests/custom.test.ts` — the repository's custom unit test file carries one
  end-to-end case covering the two boundaries: window rollover preserving the
  previous tail and reclamation of a killed owner's lease.

Run:

```sh
pnpm build
pnpm exec vitest run tests/unit/quota/quotaCoordinator.test.ts tests/custom.test.ts --project unit
```

The cross-process case runs `node` workers against `dist/quota/index.js` and is
skipped when `dist` has not been built.
