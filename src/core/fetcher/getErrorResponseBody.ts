import { fromJson } from "../json";
import { getResponseBody } from "./getResponseBody";
import {
    createBoundedErrorBody,
    isJsonContentType,
    normalizeContentType,
    readBoundedResponseBody,
    stripUtf8Bom,
} from "./safeResponseBody";

export async function getErrorResponseBody(response: Response): Promise<unknown> {
    const contentType = normalizeContentType(response.headers.get("Content-Type"));
    if (contentType == null) {
        return getResponseBody(response);
    }

    const body = await readBoundedResponseBody(response, { contentType });

    if (isJsonContentType(contentType)) {
        if (!body.truncated && body.preview.length > 0) {
            try {
                return fromJson(stripUtf8Bom(body.preview));
            } catch {
                return body.preview;
            }
        }
        if (body.truncated) {
            return createBoundedErrorBody(body, response, contentType);
        }
        return undefined;
    }

    if (body.truncated) {
        return createBoundedErrorBody(body, response, contentType);
    }
    return body.preview;
}
