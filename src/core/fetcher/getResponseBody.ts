import { fromJson } from "../json";
import { getBinaryResponse } from "./BinaryResponse";
import type { Fetcher } from "./Fetcher";
import {
    type BoundedResponseBodyMetadata,
    MAX_BODY_PREVIEW_CHARS,
    parseContentLength,
    readJsonLikeResponseBody,
} from "./safeResponseBody";

export type NonJsonResponseBodyEnvelope = {
    ok: false;
    error: Fetcher.NonJsonError;
};

export function isNonJsonResponseBodyEnvelope(value: unknown): value is NonJsonResponseBodyEnvelope {
    if (typeof value !== "object" || value === null) {
        return false;
    }
    const envelope = value as { ok?: unknown; error?: unknown };
    if (envelope.ok !== false || typeof envelope.error !== "object" || envelope.error === null) {
        return false;
    }
    const error = envelope.error as {
        reason?: unknown;
        statusCode?: unknown;
        rawBody?: unknown;
    };
    return error.reason === "non-json" && typeof error.statusCode === "number" && typeof error.rawBody === "string";
}

function createJsonParseMetadata(
    result: Extract<Awaited<ReturnType<typeof readJsonLikeResponseBody>>, { mode: "json" }>,
    response: Response,
    previewChars: number,
): BoundedResponseBodyMetadata {
    return {
        kind: "json",
        truncated: true,
        previewChars,
        maxPreviewChars: MAX_BODY_PREVIEW_CHARS,
        bytesRead: result.bytesRead,
        charsRead: result.charsRead,
        bom: result.bom,
        contentType: response.headers.get("content-type") ?? undefined,
        contentLength: parseContentLength(response),
        url: response.url,
        diagnostic: result.diagnostic,
    };
}

export async function getResponseBody(response: Response, responseType?: string): Promise<unknown> {
    switch (responseType) {
        case "binary-response":
            return getBinaryResponse(response);
        case "blob":
            return await response.blob();
        case "arrayBuffer":
            return await response.arrayBuffer();
        case "sse":
            if (response.body == null) {
                return {
                    ok: false,
                    error: {
                        reason: "body-is-null",
                        statusCode: response.status,
                    },
                };
            }
            return response.body;
        case "streaming":
            if (response.body == null) {
                return {
                    ok: false,
                    error: {
                        reason: "body-is-null",
                        statusCode: response.status,
                    },
                };
            }

            return response.body;

        case "text":
            return await response.text();
    }

    // if responseType is "json" or not specified, try to parse as JSON
    const streamResult = await readJsonLikeResponseBody(response, {
        maxPreviewChars: MAX_BODY_PREVIEW_CHARS,
    });

    if (streamResult.mode === "empty") {
        return undefined;
    }

    if (streamResult.mode === "json") {
        try {
            return fromJson(streamResult.text);
        } catch (_err) {
            const rawBody = streamResult.text.slice(0, MAX_BODY_PREVIEW_CHARS);
            const error: Fetcher.NonJsonError = {
                reason: "non-json",
                statusCode: response.status,
                rawBody,
            };
            if (streamResult.text.length > MAX_BODY_PREVIEW_CHARS) {
                error.bodyMetadata = createJsonParseMetadata(streamResult, response, rawBody.length);
            }
            return { ok: false, error };
        }
    }

    const error: Fetcher.NonJsonError = {
        reason: "non-json",
        statusCode: response.status,
        rawBody: streamResult.preview,
    };
    if (streamResult.metadata.truncated) {
        error.bodyMetadata = streamResult.metadata;
    }
    return { ok: false, error };
}
