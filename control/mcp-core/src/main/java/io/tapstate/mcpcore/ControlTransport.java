package io.tapstate.mcpcore;

import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.client.RequestBudget;
import io.tapstate.control.core.ControlError;
import io.tapstate.core.common.TapstateException;

import java.util.Map;

/** Transport seam between MCP operation mapping and either remote HTTP or in-process MVC control dispatch. */
public interface ControlTransport {

    ControlResponse get(String path);

    ControlResponse post(String path, Object body, RequestBudget budget, String expectedContentHash);

    default ControlResponse put(String path, Object body, RequestBudget budget, String expectedContentHash) {
        throw new TapstateException(
                ControlError.MALFORMED_REQUEST,
                Map.of("reason", "PUT transport is not supported for path: " + path),
                null);
    }

    ControlResponse delete(String path, String expectedContentHash);

    default ControlResponse delete(String path, String expectedContentHash, Map<String, String> extraHeaders) {
        if (extraHeaders == null || extraHeaders.isEmpty()) {
            return delete(path, expectedContentHash);
        }
        throw new TapstateException(
                ControlError.MALFORMED_REQUEST,
                Map.of("reason", "DELETE transport with extra headers is not supported for path: " + path),
                null);
    }

    default ControlResponse post(String path, Object body, RequestBudget budget) {
        return post(path, body, budget, null);
    }

    /** Posts a JSON body to an NDJSON endpoint and returns the decoded event list on success. */
    default ControlResponse postNdjson(String path, Object body, RequestBudget budget) {
        return post(path, body, budget, null);
    }

    /** Optional hook for storage/configuration operations supported only by local sidecar transports. */
    default ControlResponse executeStorage(String operationId, Map<String, Object> arguments) {
        throw new TapstateException(
                ControlError.MALFORMED_REQUEST,
                Map.of("reason", "unsupported MCP operation: " + operationId),
                null);
    }
}
