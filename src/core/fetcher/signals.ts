const TIMEOUT = "timeout";

export function getTimeoutSignal(timeoutMs: number): { signal: AbortSignal; abortId: ReturnType<typeof setTimeout> } {
    const controller = new AbortController();
    const abortId = setTimeout(() => controller.abort(TIMEOUT), timeoutMs);
    return { signal: controller.signal, abortId };
}

export function anySignal(...args: AbortSignal[] | [AbortSignal[]]): AbortSignal {
    return anySignalWithCleanup(...args).signal;
}

/**
 * Combines multiple abort signals into one, returning a cleanup function that
 * unsubscribes every listener this attaches to the source signals. Callers must
 * invoke `cleanup` once the combined signal is no longer needed, otherwise the
 * subscriptions accumulate on long-lived source signals.
 */
export function anySignalWithCleanup(...args: AbortSignal[] | [AbortSignal[]]): {
    signal: AbortSignal;
    cleanup: () => void;
} {
    const signals = (args.length === 1 && Array.isArray(args[0]) ? args[0] : args) as AbortSignal[];

    const controller = new AbortController();
    const subscriptions: Array<{ signal: AbortSignal; listener: () => void }> = [];

    const cleanup = (): void => {
        let subscription = subscriptions.pop();
        while (subscription != null) {
            subscription.signal.removeEventListener("abort", subscription.listener);
            subscription = subscriptions.pop();
        }
    };

    for (const signal of signals) {
        if (signal.aborted) {
            controller.abort((signal as any)?.reason);
            break;
        }

        const listener = () => controller.abort((signal as any)?.reason);
        signal.addEventListener("abort", listener, { signal: controller.signal });
        subscriptions.push({ signal, listener });
    }

    return { signal: controller.signal, cleanup };
}
