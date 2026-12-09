export const MAX_BODY_PREVIEW_CHARS = 20_000;

const DECODE_CHUNK_BYTES = 16 * 1024;
const SNIFF_PREFIX_CHARS = 64 * 1024;
const SIGNAL_OVERLAP_CHARS = 512;
const DIAGNOSTIC_MAX_LENGTH = 500;

export const BOUNDED_ERROR_BODY_BRAND = "cohere-bounded-error-body" as const;

export type ResponseBodyKind = "json" | "html" | "text" | "unknown";

export interface ResponseBodyDiagnostic {
    title?: string;
    statusHint?: number;
    message?: string;
    line?: string;
}

export interface BoundedResponseBodyMetadata {
    kind: ResponseBodyKind;
    truncated: boolean;
    previewChars: number;
    maxPreviewChars: number;
    bytesRead: number;
    charsRead: number;
    bom: boolean;
    contentType?: string;
    contentLength?: number;
    url?: string;
    diagnostic?: ResponseBodyDiagnostic;
}

export interface BoundedResponseBodyInfo extends BoundedResponseBodyMetadata {
    preview: string;
}

export interface BoundedErrorBody {
    readonly kind: typeof BOUNDED_ERROR_BODY_BRAND;
    readonly preview: string;
    readonly metadata: BoundedResponseBodyMetadata;
}

export interface JsonResponseBodyStream {
    mode: "json";
    text: string;
    bom: boolean;
    bytesRead: number;
    charsRead: number;
    contentLength?: number;
    diagnostic?: ResponseBodyDiagnostic;
}

export interface NonJsonResponseBodyStream {
    mode: "non-json";
    preview: string;
    metadata: BoundedResponseBodyMetadata;
}

export interface EmptyResponseBodyStream {
    mode: "empty";
    bytesRead: number;
    charsRead: number;
    contentLength?: number;
}

export type JsonLikeResponseBodyStream = JsonResponseBodyStream | NonJsonResponseBodyStream | EmptyResponseBodyStream;

interface StreamStats {
    bytesRead: number;
    charsRead: number;
    bom: boolean;
}

interface DiagnosticCandidate {
    score: number;
    diagnostic: ResponseBodyDiagnostic;
}

export function normalizeContentType(contentType: string | null | undefined): string | undefined {
    if (contentType == null) {
        return undefined;
    }
    const withoutParameters = contentType.split(";")[0]?.trim().toLowerCase();
    return withoutParameters.length > 0 ? withoutParameters : undefined;
}

export function isJsonContentType(contentType: string | undefined): boolean {
    if (contentType == null) {
        return false;
    }
    if (
        contentType === "application/json" ||
        contentType === "application/hal+json" ||
        contentType === "application/ld+json" ||
        contentType === "application/problem+json" ||
        contentType === "application/vnd.api+json" ||
        contentType === "text/json"
    ) {
        return true;
    }
    return contentType.startsWith("application/vnd.") && contentType.endsWith("+json");
}

export function stripUtf8Bom(text: string): string {
    return text.charCodeAt(0) === 0xfeff ? text.slice(1) : text;
}

export function parseContentLength(response: Response): number | undefined {
    const contentLength = response.headers.get("content-length");
    if (contentLength == null) {
        return undefined;
    }
    const value = Number(contentLength);
    return Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

export function classifyResponseBodyPrefix(prefix: string): ResponseBodyKind {
    const text = stripUtf8Bom(prefix).trimStart();
    if (text.length === 0) {
        return "unknown";
    }

    const firstCharacter = text[0];
    if (firstCharacter === "<") {
        return "html";
    }
    if (
        firstCharacter === "{" ||
        firstCharacter === "[" ||
        firstCharacter === '"' ||
        firstCharacter === "-" ||
        (firstCharacter >= "0" && firstCharacter <= "9") ||
        firstCharacter === "t" ||
        firstCharacter === "f" ||
        firstCharacter === "n"
    ) {
        return "json";
    }
    return "text";
}

export function isBoundedErrorBody(value: unknown): value is BoundedErrorBody {
    return (
        typeof value === "object" &&
        value !== null &&
        (value as { kind?: unknown }).kind === BOUNDED_ERROR_BODY_BRAND &&
        typeof (value as { preview?: unknown }).preview === "string"
    );
}

export function createBoundedErrorBody(
    info: BoundedResponseBodyInfo,
    response: Response,
    contentType?: string,
): BoundedErrorBody {
    const { preview, ...metadata } = info;
    return {
        kind: BOUNDED_ERROR_BODY_BRAND,
        preview,
        metadata: {
            ...metadata,
            contentType: normalizeContentType(contentType) ?? metadata.contentType,
            contentLength: metadata.contentLength ?? parseContentLength(response),
            url: metadata.url ?? response.url,
        },
    };
}

function normalizeDiagnosticText(value: string): string {
    return value
        .replace(/<[^>]*>/g, " ")
        .replace(/\s+/g, " ")
        .trim()
        .slice(0, DIAGNOSTIC_MAX_LENGTH);
}

function findStatusDiagnostic(text: string): ResponseBodyDiagnostic | undefined {
    const statusPatterns: RegExp[] = [
        /(?:HTTP\/\d(?:\.\d)?\s+)?([45]\d{2})(?:[\s\S]{0,160}?(?:Bad Request|Unauthorized|Forbidden|Not Found|Method Not Allowed|Conflict|Unprocessable Entity|Too Many Requests|Internal Server Error|Not Implemented|Bad Gateway|Service Unavailable|Gateway Timeout))/i,
        /(?:Bad Request|Unauthorized|Forbidden|Not Found|Method Not Allowed|Conflict|Unprocessable Entity|Too Many Requests|Internal Server Error|Not Implemented|Bad Gateway|Service Unavailable|Gateway Timeout)[\s\S]{0,160}?([45]\d{2})/i,
        /<(?:h[1-6]|title|span|div|p|pre)[^>]*>[\s\S]{0,240}?([45]\d{2})[\s\S]{0,240}?<\/(?:h[1-6]|title|span|div|p|pre)>/i,
    ];

    for (const pattern of statusPatterns) {
        const match = text.match(pattern);
        if (match != null && match[1] != null) {
            const statusHint = Number.parseInt(match[1], 10);
            const matchStart = match.index ?? 0;
            const contextWindowStart = Math.max(0, matchStart - 500);
            const beforeMatch = text.slice(contextWindowStart, matchStart);
            const boundary = Math.max(
                beforeMatch.lastIndexOf(">"),
                beforeMatch.lastIndexOf("\n"),
                beforeMatch.lastIndexOf("\r"),
            );
            const contextStart = boundary >= 0 ? contextWindowStart + boundary + 1 : Math.max(0, matchStart - 80);
            const contextEnd = Math.min(text.length, matchStart + match[0].length + 220);
            return {
                statusHint: Number.isInteger(statusHint) ? statusHint : undefined,
                line: normalizeDiagnosticText(text.slice(contextStart, contextEnd)),
            };
        }
    }
    return undefined;
}

function extractDiagnosticCandidates(text: string): DiagnosticCandidate[] {
    const candidates: DiagnosticCandidate[] = [];
    const titleMatch = text.match(/<title[^>]*>([\s\S]{1,500}?)<\/title>/i);
    if (titleMatch?.[1] != null) {
        candidates.push({
            score: 2,
            diagnostic: { title: normalizeDiagnosticText(titleMatch[1]) },
        });
    }

    const statusDiagnostic = findStatusDiagnostic(text);
    if (statusDiagnostic != null) {
        candidates.push({ score: 3, diagnostic: statusDiagnostic });
    }

    const messageMatch = text.match(
        /["']?(?:error_message|errorMessage|message|error|reason|detail)["']?\s*[:=]\s*["']?([^\r\n"<>]{1,300})/i,
    );
    if (messageMatch?.[1] != null) {
        candidates.push({
            score: 1,
            diagnostic: { message: normalizeDiagnosticText(messageMatch[1]) },
        });
    }

    return candidates;
}

class DiagnosticScanner {
    private overlap = "";
    private bestScore = 0;
    public diagnostic: ResponseBodyDiagnostic | undefined;

    public scan(piece: string): void {
        const combined = this.overlap + piece;
        this.overlap =
            combined.length > SIGNAL_OVERLAP_CHARS ? combined.slice(combined.length - SIGNAL_OVERLAP_CHARS) : combined;

        for (const candidate of extractDiagnosticCandidates(combined)) {
            if (candidate.score <= this.bestScore) {
                continue;
            }
            this.bestScore = candidate.score;
            this.diagnostic = candidate.diagnostic;
        }

        if (this.diagnostic != null) {
            const merged: ResponseBodyDiagnostic = { ...this.diagnostic };
            const candidates = extractDiagnosticCandidates(combined);
            for (const candidate of candidates) {
                if (candidate.diagnostic.title != null) {
                    merged.title ??= candidate.diagnostic.title;
                }
                if (candidate.diagnostic.statusHint != null) {
                    merged.statusHint ??= candidate.diagnostic.statusHint;
                }
                if (candidate.diagnostic.message != null) {
                    merged.message ??= candidate.diagnostic.message;
                }
                if (candidate.diagnostic.line != null) {
                    merged.line ??= candidate.diagnostic.line;
                }
            }
            this.diagnostic = merged;
        }
    }
}

async function streamDecodedText(response: Response, onPiece: (piece: string) => void): Promise<StreamStats> {
    const body = response.body;
    if (body == null) {
        const text = await response.text();
        onPiece(text);
        return {
            bytesRead: new TextEncoder().encode(text).byteLength,
            charsRead: text.length,
            bom: text.charCodeAt(0) === 0xfeff,
        };
    }

    const reader = body.getReader();
    const decoder = new TextDecoder("utf-8");
    const stats: StreamStats = { bytesRead: 0, charsRead: 0, bom: false };
    let firstChunk = true;

    try {
        while (true) {
            const { done, value } = await reader.read();
            if (done) {
                break;
            }

            if (firstChunk) {
                stats.bom = value.byteLength >= 3 && value[0] === 0xef && value[1] === 0xbb && value[2] === 0xbf;
                firstChunk = false;
            }

            stats.bytesRead += value.byteLength;
            for (let offset = 0; offset < value.byteLength; offset += DECODE_CHUNK_BYTES) {
                const end = Math.min(offset + DECODE_CHUNK_BYTES, value.byteLength);
                const piece = decoder.decode(value.subarray(offset, end), { stream: true });
                if (piece.length > 0) {
                    stats.charsRead += piece.length;
                    onPiece(piece);
                }
            }
        }

        const finalPiece = decoder.decode();
        if (finalPiece.length > 0) {
            stats.charsRead += finalPiece.length;
            onPiece(finalPiece);
        }
    } catch (error) {
        await reader.cancel().catch(() => undefined);
        throw error;
    } finally {
        try {
            reader.releaseLock();
        } catch {
            // The reader may already be released after cancellation.
        }
    }

    return stats;
}

function appendPreview(
    preview: string,
    piece: string,
    maxPreviewChars: number,
): {
    preview: string;
    truncated: boolean;
} {
    if (preview.length >= maxPreviewChars) {
        return { preview, truncated: true };
    }

    const remaining = maxPreviewChars - preview.length;
    if (piece.length <= remaining) {
        return { preview: preview + piece, truncated: false };
    }
    return { preview: preview + piece.slice(0, remaining), truncated: true };
}

function buildMetadata(info: {
    kind: ResponseBodyKind;
    truncated: boolean;
    previewChars: number;
    maxPreviewChars: number;
    stats: StreamStats;
    response: Response;
    contentType?: string;
    diagnostic?: ResponseBodyDiagnostic;
}): BoundedResponseBodyMetadata {
    return {
        kind: info.kind,
        truncated: info.truncated,
        previewChars: info.previewChars,
        maxPreviewChars: info.maxPreviewChars,
        bytesRead: info.stats.bytesRead,
        charsRead: info.stats.charsRead,
        bom: info.stats.bom,
        contentType: normalizeContentType(info.contentType ?? info.response.headers.get("content-type")),
        contentLength: parseContentLength(info.response),
        url: info.response.url,
        diagnostic: info.diagnostic,
    };
}

export async function readBoundedResponseBody(
    response: Response,
    options: { maxPreviewChars?: number; signalScan?: boolean; contentType?: string } = {},
): Promise<BoundedResponseBodyInfo> {
    const maxPreviewChars = options.maxPreviewChars ?? MAX_BODY_PREVIEW_CHARS;
    const scanner = new DiagnosticScanner();
    let preview = "";
    let truncated = false;

    const stats = await streamDecodedText(response, (piece) => {
        if (options.signalScan !== false) {
            scanner.scan(piece);
        }
        const result = appendPreview(preview, piece, maxPreviewChars);
        preview = result.preview;
        truncated ||= result.truncated;
    });

    preview = stripUtf8Bom(preview);
    const kind = classifyResponseBodyPrefix(preview);
    const metadata = buildMetadata({
        kind,
        truncated,
        previewChars: preview.length,
        maxPreviewChars,
        stats,
        response,
        contentType: options.contentType,
        diagnostic: scanner.diagnostic,
    });

    return { ...metadata, preview };
}

export async function readJsonLikeResponseBody(
    response: Response,
    options: { maxPreviewChars?: number } = {},
): Promise<JsonLikeResponseBodyStream> {
    const maxPreviewChars = options.maxPreviewChars ?? MAX_BODY_PREVIEW_CHARS;
    const scanner = new DiagnosticScanner();
    let phase: "pending" | "json" | "non-json" = "pending";
    const fullParts: string[] = [];
    let fullLength = 0;
    const pendingParts: string[] = [];
    let pendingLength = 0;
    let preview = "";
    let truncated = false;
    const getPhase = (): "pending" | "json" | "non-json" => phase;

    const stats = await streamDecodedText(response, (piece) => {
        if (phase === "json") {
            fullParts.push(piece);
            fullLength += piece.length;
            return;
        }

        scanner.scan(piece);

        if (phase === "non-json") {
            const result = appendPreview(preview, piece, maxPreviewChars);
            preview = result.preview;
            truncated ||= result.truncated;
            return;
        }

        pendingParts.push(piece);
        pendingLength += piece.length;
        const pendingText = pendingParts.join("");
        const kind = classifyResponseBodyPrefix(pendingText);

        if (kind === "json") {
            phase = "json";
            fullParts.push(...pendingParts);
            fullLength = pendingLength;
            pendingParts.length = 0;
            pendingLength = 0;
            return;
        }

        if (kind === "html" || kind === "text" || pendingLength >= SNIFF_PREFIX_CHARS) {
            phase = "non-json";
            const result = appendPreview(preview, pendingText, maxPreviewChars);
            preview = result.preview;
            truncated ||= result.truncated;
            pendingParts.length = 0;
            pendingLength = 0;
        }
    });

    const finalPhase = getPhase();

    if (finalPhase === "json") {
        return {
            mode: "json",
            text: stripUtf8Bom(fullParts.join("")),
            bom: stats.bom,
            bytesRead: stats.bytesRead,
            charsRead: fullLength || stats.charsRead,
            contentLength: parseContentLength(response),
            diagnostic: scanner.diagnostic,
        };
    }

    if (finalPhase === "pending" && pendingLength > 0) {
        const pendingText = pendingParts.join("");
        const result = appendPreview(preview, pendingText, maxPreviewChars);
        preview = stripUtf8Bom(result.preview);
        truncated ||= result.truncated;
    } else {
        preview = stripUtf8Bom(preview);
    }

    if (stats.bytesRead === 0 && preview.length === 0) {
        return {
            mode: "empty",
            bytesRead: stats.bytesRead,
            charsRead: stats.charsRead,
            contentLength: parseContentLength(response),
        };
    }

    const kind = classifyResponseBodyPrefix(preview);
    const metadata = buildMetadata({
        kind,
        truncated,
        previewChars: preview.length,
        maxPreviewChars,
        stats,
        response,
        diagnostic: scanner.diagnostic,
    });

    return {
        mode: "non-json",
        preview,
        metadata,
    };
}
