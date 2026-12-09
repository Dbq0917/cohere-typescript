import { describe, expect, it, vi } from "vitest";

import { InternalServerError } from "../../../src/api/errors/InternalServerError";
import { fetcherImpl } from "../../../src/core/fetcher/Fetcher";
import { getErrorResponseBody } from "../../../src/core/fetcher/getErrorResponseBody";
import { toRawResponse } from "../../../src/core/fetcher/RawResponse";
import {
    isBoundedErrorBody,
    MAX_BODY_PREVIEW_CHARS,
    readBoundedResponseBody,
    readJsonLikeResponseBody,
} from "../../../src/core/fetcher/safeResponseBody";
import { CohereError } from "../../../src/errors/CohereError";
import { handleNonStatusCodeError } from "../../../src/errors/handleNonStatusCodeError";
import { CohereClient } from "../../../src/index";

const MARKER = '<div class="cdn-error">502 Bad Gateway from the CDN edge</div>';

function createLargeHtml(paddingLength = 200_000): string {
    return `<!doctype html><html><head><title>CDN error</title></head><body>${"x".repeat(
        paddingLength,
    )}${MARKER}</body></html>`;
}

function createClient(response: Response, maxRetries = 0): CohereClient {
    const fetchMock = vi.fn(async () => response);
    return new CohereClient({
        token: "test-token",
        fetch: fetchMock as unknown as typeof fetch,
        maxRetries,
    });
}

async function catchError(promise: Promise<unknown>): Promise<unknown> {
    try {
        await promise;
        return undefined;
    } catch (error) {
        return error;
    }
}

describe("bounded error response bodies", () => {
    it("sniffs a small HTML error page while preserving the status clue", async () => {
        const html =
            "<!doctype html><html><head><title>502 Bad Gateway</title></head><body><h1>502 Bad Gateway</h1></body></html>";
        const response = new Response(html, {
            status: 502,
            headers: { "content-type": "application/json" },
        });

        const body = await readBoundedResponseBody(response, { contentType: "application/json" });

        expect(body.kind).toBe("html");
        expect(body.truncated).toBe(false);
        expect(body.preview).toContain("502 Bad Gateway");
        expect(body.bytesRead).toBe(new TextEncoder().encode(html).byteLength);
        expect(body.diagnostic?.statusHint).toBe(502);
        expect(body.diagnostic?.title).toBe("502 Bad Gateway");
        expect(body.diagnostic?.line).toContain("502 Bad Gateway");
    });

    it("parses JSON that starts with a UTF-8 BOM", async () => {
        const payload = `\uFEFF${JSON.stringify({ message: "BOM failure", code: 500 })}`;
        const response = new Response(payload, {
            status: 500,
            headers: { "content-type": "application/json" },
        });

        const streamResult = await readJsonLikeResponseBody(response);
        expect(streamResult.mode).toBe("json");
        if (streamResult.mode === "json") {
            expect(JSON.parse(streamResult.text)).toEqual({ message: "BOM failure", code: 500 });
        }

        const errorResponse = new Response(payload, {
            status: 500,
            headers: { "content-type": "application/json" },
        });
        await expect(getErrorResponseBody(errorResponse)).resolves.toEqual({
            message: "BOM failure",
            code: 500,
        });
    });

    it("retains only a bounded prefix but scans a deep error line", async () => {
        const html = createLargeHtml();
        const response = new Response(html, {
            status: 502,
            headers: {
                "content-type": "application/json",
                "content-length": String(new TextEncoder().encode(html).byteLength),
            },
        });

        const body = await readBoundedResponseBody(response, { contentType: "application/json" });

        expect(body.preview).toHaveLength(MAX_BODY_PREVIEW_CHARS);
        expect(body.truncated).toBe(true);
        expect(body.preview.startsWith("<!doctype html>")).toBe(true);
        expect(body.preview).not.toContain("CDN edge");
        expect(body.bytesRead).toBe(new TextEncoder().encode(html).byteLength);
        expect(body.contentLength).toBe(body.bytesRead);
        expect(body.diagnostic?.statusHint).toBe(502);
        expect(body.diagnostic?.line).toContain("502 Bad Gateway");
        expect(body.diagnostic?.line).toContain("CDN edge");
    });

    it("keeps CohereError status, short body, and truncation details together", async () => {
        const html = createLargeHtml();
        const response = new Response(html, {
            status: 502,
            headers: { "content-type": "application/json" },
        });
        const rawBody = await getErrorResponseBody(response);

        expect(isBoundedErrorBody(rawBody)).toBe(true);
        if (!isBoundedErrorBody(rawBody)) {
            throw new Error("Expected a bounded error body");
        }

        expect(rawBody.preview).toHaveLength(MAX_BODY_PREVIEW_CHARS);
        const error = new CohereError({
            statusCode: response.status,
            body: rawBody,
            rawResponse: toRawResponse(response),
        });

        expect(error.statusCode).toBe(502);
        expect(error.body).toBe(rawBody.preview);
        expect(error.bodyMetadata?.truncated).toBe(true);
        expect(error.bodyMetadata?.bytesRead).toBe(rawBody.metadata.bytesRead);
        expect(error.message).toContain("Status code: 502");
        expect(error.message).toContain("Body details:");
        expect(error.message).toContain("retained 20000/20000 preview characters");
        expect(error.message).toContain("502 Bad Gateway");
        expect(error.message.length).toBeLessThan(MAX_BODY_PREVIEW_CHARS * 4 + 5000);
        expect(error.message).not.toContain("x".repeat(100_000));
    });

    it("preserves the real 502 status when a JSON-labeled error body cannot be parsed", async () => {
        const html = createLargeHtml();
        const fetchMock = vi.fn(
            async () =>
                new Response(html, {
                    status: 502,
                    headers: { "content-type": "application/json" },
                }),
        );

        const result = await fetcherImpl({
            url: "https://gateway.example.com/v1/chat",
            method: "POST",
            maxRetries: 0,
            responseType: "json",
            fetchFn: fetchMock as unknown as typeof fetch,
            headers: {},
        });

        expect(fetchMock).toHaveBeenCalledTimes(1);
        expect(result.ok).toBe(false);
        if (result.ok) {
            throw new Error("Expected the fetcher to fail");
        }
        expect(result.rawResponse.status).toBe(502);
        expect(result.error.reason).toBe("status-code");
        if (result.error.reason !== "status-code") {
            throw new Error("Expected a status-code error");
        }
        expect(result.error.statusCode).toBe(502);
        expect(isBoundedErrorBody(result.error.body)).toBe(true);
    });

    it("classifies a 200 HTML page labeled JSON as a non-json CohereError with status 200", async () => {
        const html = "<html><head><title>CDN fallback</title></head><body>CDN error page</body></html>";
        const fetchMock = vi.fn(
            async () =>
                new Response(html, {
                    status: 200,
                    headers: { "content-type": "application/json" },
                }),
        );

        const result = await fetcherImpl({
            url: "https://gateway.example.com/v1/chat",
            method: "POST",
            maxRetries: 0,
            responseType: "json",
            fetchFn: fetchMock as unknown as typeof fetch,
            headers: {},
        });

        expect(result.ok).toBe(false);
        if (result.ok) {
            throw new Error("Expected the fetcher to fail");
        }
        expect(result.error.reason).toBe("non-json");
        if (result.error.reason !== "non-json") {
            throw new Error("Expected a non-json error");
        }
        expect(result.error.statusCode).toBe(200);
        expect(result.error.rawBody).toContain("<html>");

        const error = await catchError(
            Promise.resolve().then(() =>
                handleNonStatusCodeError(result.error, result.rawResponse, "POST", "/v1/chat"),
            ),
        );

        expect(error).toBeInstanceOf(CohereError);
        const cohereError = error as CohereError;
        expect(cohereError.statusCode).toBe(200);
        expect(cohereError.rawResponse?.status).toBe(200);
        expect(cohereError.message).toContain("HTTP status 200");
        expect(cohereError.message).toContain("<html>");
    });

    it("throws the SDK error with the same status through CohereClient", async () => {
        const html = createLargeHtml(50_000);
        const client = createClient(
            new Response(html, {
                status: 502,
                headers: { "content-type": "application/json" },
            }),
        );

        const error = (await catchError(client.chat({ model: "command-a", message: "hello" }))) as CohereError;

        expect(error).toBeInstanceOf(CohereError);
        expect(error.statusCode).toBe(502);
        expect(error.body).toEqual(expect.any(String));
        expect((error.body as string).length).toBeLessThanOrEqual(MAX_BODY_PREVIEW_CHARS);
        expect(error.bodyMetadata?.truncated).toBe(true);
        expect(error.message).toContain("Status code: 502");
    });

    it("keeps a 200 disguised HTML response consistent at the client boundary", async () => {
        const client = createClient(
            new Response("<html><body>CDN error page</body></html>", {
                status: 200,
                headers: { "content-type": "application/json" },
            }),
        );

        const error = (await catchError(client.chat({ model: "command-a", message: "hello" }))) as CohereError;

        expect(error).toBeInstanceOf(CohereError);
        expect(error).not.toBeInstanceOf(InternalServerError);
        expect(error.statusCode).toBe(200);
        expect(error.message).toContain("HTTP status 200");
    });

    it("parses a BOM-prefixed JSON error through the generated client", async () => {
        const client = createClient(
            new Response(`\uFEFF${JSON.stringify({ message: "BOM failure" })}`, {
                status: 500,
                headers: { "content-type": "application/json" },
            }),
        );

        const error = (await catchError(
            client.chat({ model: "command-a", message: "hello" }),
        )) as unknown as InternalServerError;

        expect(error).toBeInstanceOf(InternalServerError);
        expect(error.statusCode).toBe(500);
        expect(error.body).toEqual({ message: "BOM failure" });
    });
});
