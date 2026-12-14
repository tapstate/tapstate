package io.tapstate.mcp;

import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.client.HttpControlClient;
import io.tapstate.control.client.RequestBudget;
import io.tapstate.control.client.StorageControlClient;
import io.tapstate.control.core.Operation;
import io.tapstate.mcpcore.ControlTransport;
import io.tapstate.mcpcore.McpResult;

import java.net.URI;
import java.util.Map;
import java.util.Objects;

/** Local stdio operation executor backed by the remote HTTP client and client-local environment expansion. */
final class McpOperationExecutor {

    private final io.tapstate.mcpcore.McpOperationExecutor delegate;

    McpOperationExecutor(
            URI server,
            String token,
            Map<String, String> environment,
            HttpControlClient client) {
        URI target = Objects.requireNonNull(server, "server");
        String credential = Objects.requireNonNull(token, "token");
        HttpControlClient http = Objects.requireNonNull(client, "client");
        ControlTransport transport = new ControlTransport() {
            @Override
            public ControlResponse get(String path) {
                return http.get(target, credential, path);
            }

            @Override
            public ControlResponse post(
                    String path, Object body, RequestBudget budget, String expectedContentHash) {
                return http.post(target, credential, path, body, budget, expectedContentHash);
            }

            @Override
            public ControlResponse postNdjson(String path, Object body, RequestBudget budget) {
                return http.postNdjson(target, credential, path, body, budget);
            }

            @Override
            public ControlResponse put(
                    String path, Object body, RequestBudget budget, String expectedContentHash) {
                return http.put(target, credential, path, body, budget, expectedContentHash);
            }

            @Override
            public ControlResponse delete(String path, String expectedContentHash) {
                return http.delete(target, credential, path, expectedContentHash);
            }

            @Override
            public ControlResponse delete(String path, String expectedContentHash, Map<String, String> extraHeaders) {
                return http.delete(target, credential, path, expectedContentHash, extraHeaders);
            }

            @Override
            public ControlResponse executeStorage(String operationId, Map<String, Object> arguments) {
                return StorageControlClient.execute(http, target, credential, operationId, arguments);
            }
        };
        this.delegate = new io.tapstate.mcpcore.McpOperationExecutor(
                transport, EnvironmentExpander.forEnvironment(environment));
    }

    McpResult execute(Operation operation, Map<String, Object> arguments) {
        return delegate.execute(operation, arguments);
    }
}
