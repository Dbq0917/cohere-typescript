/**
 * QuotaGuard — the single object each bot entry point constructs.
 *
 * It composes the two required pieces:
 * 1. a `QuotaCoordinator` backed by one shared per-window quota file
 *    (combined accounting across the web entry and the batch script);
 * 2. a `ProcessGate` that bounds local concurrency and the waiting queue and
 *    pauses the process after a gateway backoff/rejection signal.
 */

import { QuotaCoordinator, type RunOptions } from "./coordinator";
import { type GateOptions, ProcessGate } from "./gate";
import type {
    CleanupReport,
    CommitReceipt,
    Lease,
    QuotaOptions,
    QuotaSnapshot,
    ReclaimReport,
    RejectionDecision,
} from "./types";

export interface QuotaGuardOptions extends QuotaOptions, GateOptions {}

export class QuotaGuard {
    readonly coordinator: QuotaCoordinator;
    readonly gate: ProcessGate;

    constructor(options: QuotaGuardOptions) {
        this.coordinator = new QuotaCoordinator(options);
        this.gate = new ProcessGate({
            maxConcurrent: options.maxConcurrent,
            maxQueue: options.maxQueue,
            queueTimeoutMs: options.queueTimeoutMs,
            now: options.clock === undefined ? undefined : (): number => options.clock?.now() ?? Date.now(),
        });
    }

    /** Run a logical call through the shared quota and the local gate. */
    call<T>(options: Omit<RunOptions<T>, "gate">): Promise<T> {
        return this.coordinator.run<T>({ ...options, gate: this.gate });
    }

    acquire(options: Parameters<QuotaCoordinator["acquire"]>[0]): Promise<Lease> {
        return this.coordinator.acquire(options);
    }

    commit(lease: Lease): Promise<CommitReceipt> {
        return this.coordinator.commit(lease);
    }

    rejectGateway(lease: Lease, info?: Parameters<QuotaCoordinator["rejectGateway"]>[1]): Promise<RejectionDecision> {
        return this.coordinator.rejectGateway(lease, info);
    }

    release(lease: Lease, reason?: string): Promise<void> {
        return this.coordinator.release(lease, reason);
    }

    snapshot(now?: number): Promise<QuotaSnapshot> {
        return this.coordinator.snapshot(now);
    }

    reclaimStaleLeases(): Promise<ReclaimReport> {
        return this.coordinator.reclaimStaleLeases();
    }

    cleanup(): Promise<CleanupReport> {
        return this.coordinator.cleanup();
    }

    /** Release held leases and stop the gate. */
    async dispose(): Promise<void> {
        this.gate.dispose();
        await this.coordinator.dispose();
    }
}
