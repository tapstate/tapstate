package io.tapstate.hostedmcp;

import io.tapstate.control.core.Operation;
import io.tapstate.mcpcore.McpResult;
import java.util.Map;

/** Optional write bridge executing Cloud MCP write extension operations through the control plane. */
@FunctionalInterface
public interface HostedMcpWriteExtensions {

    McpResult execute(
            HostedMcpCredentialVerifier.VerifiedRequest verified,
            Operation operation,
            Map<String, Object> arguments);
}
