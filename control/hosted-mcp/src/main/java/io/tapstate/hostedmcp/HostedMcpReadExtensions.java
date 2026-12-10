package io.tapstate.hostedmcp;

import io.tapstate.control.core.Operation;
import io.tapstate.mcpcore.McpResult;
import java.util.Map;

/** Optional read-only bridge executing the expanded Cloud MCP read operations through the control plane. */
@FunctionalInterface
public interface HostedMcpReadExtensions {

    McpResult execute(
            HostedMcpCredentialVerifier.VerifiedRequest verified,
            Operation operation,
            Map<String, Object> arguments);
}
