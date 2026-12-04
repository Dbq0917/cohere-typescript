import { fromJson } from "../json";
import { RUNTIME } from "../runtime";

export declare namespace Stream {
    interface Args {
        /**
         * The HTTP response stream to read from.
         */

        stream: ReadableStream;

        /**
         * The event shape to use for parsing the stream data.
         */
        eventShape: JsonEvent | SseEvent;
        /**
         * An abort signal to stop the stream.
         */
        signal?: AbortSignal;
    }

    interface JsonEvent {
        type: "json";
        messageTerminator: string;
    }

    interface SseEvent {
        type: "sse";
        streamTerminator?: string;
        eventDiscriminator?: string;
    }
}

const DATA_PREFIX = "data:";
const EVENT_PREFIX = "event:";

export class Stream<T> implements AsyncIterable<T> {
    private stream: ReadableStream;

    private parse: (val: unknown) => Promise<T>;
    /**
     * The prefix to use for each message. For example,
     * for SSE, the prefix is "data: ".
     */
    private prefix: string | undefined;
    private messageTerminator: string;
    private streamTerminator: string | undefined;
    private eventDiscriminator: string | undefined;
    private controller: AbortController = new AbortController();
    private signal: AbortSignal | undefined;
    private abortListener: (() => void) | undefined;
    private decoder: TextDecoder | undefined;

    constructor({ stream, parse, eventShape, signal }: Stream.Args & { parse: (val: unknown) => Promise<T> }) {
        this.stream = stream;
        this.parse = parse;
        this.signal = signal;
        if (eventShape.type === "sse") {
            this.prefix = DATA_PREFIX;
            this.messageTerminator = "\n";
            this.streamTerminator = eventShape.streamTerminator;
            this.eventDiscriminator = eventShape.eventDiscriminator;
        } else {
            this.messageTerminator = eventShape.messageTerminator;
        }

        // Initialize shared TextDecoder
        if (typeof TextDecoder !== "undefined") {
            this.decoder = new TextDecoder("utf-8");
        }
    }

    private async *iterMessages(): AsyncGenerator<T, void> {
        this.subscribeToAbortSignal();
        try {
            if (this.eventDiscriminator != null) {
                yield* this.iterSseEvents();
            } else {
                yield* this.iterDataMessages();
            }
        } finally {
            this.teardown();
        }
    }

    private subscribeToAbortSignal(): void {
        if (this.signal == null) {
            return;
        }
        if (this.signal.aborted) {
            this.controller.abort();
            return;
        }
        this.abortListener = () => this.controller.abort();
        this.signal.addEventListener("abort", this.abortListener);
    }

    /**
     * Unsubscribes from the abort signal and cancels the underlying read.
     * Runs exactly once per iteration, whether the stream completed,
     * was aborted, or the consumer stopped early.
     */
    private teardown(): void {
        if (this.abortListener != null) {
            this.signal?.removeEventListener("abort", this.abortListener);
            this.abortListener = undefined;
        }
        if (!this.controller.signal.aborted) {
            this.controller.abort();
        }
    }

    private async *iterDataMessages(): AsyncGenerator<T, void> {
        const stream = readableStreamAsyncIterable<any>(this.stream, this.controller.signal);
        let buf = "";
        let prefixSeen = false;
        for await (const chunk of stream) {
            if (this.controller.signal.aborted) {
                return;
            }
            buf += this.decodeChunk(chunk);

            let terminatorIndex: number;
            while ((terminatorIndex = buf.indexOf(this.messageTerminator)) >= 0) {
                if (this.controller.signal.aborted) {
                    return;
                }
                let line = buf.slice(0, terminatorIndex);
                buf = buf.slice(terminatorIndex + this.messageTerminator.length);

                if (!line.trim()) {
                    continue;
                }

                if (!prefixSeen && this.prefix != null) {
                    const prefixIndex = line.indexOf(this.prefix);
                    if (prefixIndex === -1) {
                        continue;
                    }
                    prefixSeen = true;
                    line = line.slice(prefixIndex + this.prefix.length);
                }

                if (this.streamTerminator != null && line.includes(this.streamTerminator)) {
                    return;
                }
                const message = await this.parse(fromJson(line));
                yield message;
                prefixSeen = false;
            }
        }
    }

    private async *iterSseEvents(): AsyncGenerator<T, void> {
        const stream = readableStreamAsyncIterable<any>(this.stream, this.controller.signal);
        let buf = "";
        let eventType: string | undefined;
        let dataValue: string | undefined;

        for await (const chunk of stream) {
            if (this.controller.signal.aborted) {
                return;
            }
            buf += this.decodeChunk(chunk);

            let terminatorIndex: number;
            while ((terminatorIndex = buf.indexOf("\n")) >= 0) {
                if (this.controller.signal.aborted) {
                    return;
                }
                const line = buf.slice(0, terminatorIndex).replace(/\r$/, "");
                buf = buf.slice(terminatorIndex + 1);

                if (!line.trim()) {
                    if (dataValue != null) {
                        const message = await this.dispatchSseEvent(dataValue, eventType);
                        if (message == null) {
                            return;
                        }
                        yield message;
                    }
                    eventType = undefined;
                    dataValue = undefined;
                    continue;
                }

                if (line.startsWith(EVENT_PREFIX)) {
                    eventType = line.slice(EVENT_PREFIX.length).trim();
                } else if (line.startsWith(DATA_PREFIX)) {
                    const val = line.slice(DATA_PREFIX.length).trim();
                    dataValue = dataValue != null ? `${dataValue}\n${val}` : val;
                }
            }
        }

        if (dataValue != null && !this.controller.signal.aborted) {
            const message = await this.dispatchSseEvent(dataValue, eventType);
            if (message != null) {
                yield message;
            }
        }
    }

    /**
     * Parses and returns a single SSE event, or returns null if the event is a stream terminator.
     */
    private async dispatchSseEvent(dataValue: string, eventType: string | undefined): Promise<T | null> {
        if (this.streamTerminator != null && dataValue.includes(this.streamTerminator)) {
            return null;
        }
        return this.parse(this.injectDiscriminator(fromJson(dataValue), eventType));
    }

    private injectDiscriminator(parsed: unknown, eventType: string | undefined): unknown {
        if (this.eventDiscriminator == null || eventType == null) {
            return parsed;
        }
        if (parsed == null || typeof parsed !== "object" || Array.isArray(parsed)) {
            return parsed;
        }
        const obj = parsed as Record<string, unknown>;
        if (this.eventDiscriminator in obj) {
            return parsed;
        }
        return { [this.eventDiscriminator]: eventType, ...obj };
    }

    async *[Symbol.asyncIterator](): AsyncIterator<T, void, unknown> {
        for await (const message of this.iterMessages()) {
            yield message;
        }
    }

    private decodeChunk(chunk: any): string {
        let decoded = "";
        // If TextDecoder is available, use the streaming decoder instance
        if (this.decoder != null) {
            decoded += this.decoder.decode(chunk, { stream: true });
        }
        // Buffer is present in Node.js environment
        else if (RUNTIME.type === "node" && typeof chunk !== "undefined") {
            decoded += Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        }
        return decoded;
    }
}

/**
 * Browser polyfill for ReadableStream
 */
// biome-ignore lint/suspicious/noExplicitAny: allow explicit any
export function readableStreamAsyncIterable<T>(stream: any, signal?: AbortSignal): AsyncIterableIterator<T> {
    if (stream[Symbol.asyncIterator]) {
        if (signal != null) {
            const iterator: AsyncIterator<T> = stream[Symbol.asyncIterator]();
            return {
                async next() {
                    if (signal.aborted) {
                        await iterator.return?.();
                        return { done: true, value: undefined };
                    }
                    return iterator.next();
                },
                async return() {
                    await iterator.return?.();
                    return { done: true, value: undefined };
                },
                [Symbol.asyncIterator]() {
                    return this;
                },
            };
        }
        return stream;
    }

    const reader = stream.getReader();
    let closed = false;

    const cancelReader = (): void => {
        if (closed) {
            return;
        }
        closed = true;
        reader.cancel().catch(() => {});
        try {
            reader.releaseLock();
        } catch {
            // A read may still be pending on older runtimes; the cancel above
            // settles it and the lock is released once it resolves.
        }
    };

    const removeAbortListener = (): void => {
        signal?.removeEventListener("abort", cancelReader);
    };

    if (signal != null) {
        if (signal.aborted) {
            cancelReader();
        } else {
            signal.addEventListener("abort", cancelReader);
        }
    }

    return {
        async next() {
            if (closed) {
                return { done: true, value: undefined };
            }
            let result: IteratorResult<T>;
            try {
                result = await reader.read();
            } catch (e) {
                if (!closed) {
                    closed = true;
                    removeAbortListener();
                    reader.releaseLock(); // release lock when stream becomes errored
                }
                throw e;
            }
            if (closed) {
                // Aborted while the read was pending; cancelReader already
                // released the lock and buffered nothing further.
                return { done: true, value: undefined };
            }
            if (result?.done) {
                closed = true;
                removeAbortListener();
                reader.releaseLock();
            } // release lock when stream becomes closed
            return result;
        },
        async return() {
            removeAbortListener();
            if (!closed) {
                closed = true;
                const cancelPromise = reader.cancel();
                reader.releaseLock();
                await cancelPromise;
            }
            return { done: true, value: undefined };
        },
        [Symbol.asyncIterator]() {
            return this;
        },
    };
}
