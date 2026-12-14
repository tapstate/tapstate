package io.tapstate.hostedmcp;

import io.tapstate.control.core.Operation;
import java.util.Map;

/** Resolves a verified hosted MCP operation against the active Cluster runtime context. */
@FunctionalInterface
public interface HostedMcpAccess {
    Object execute(HostedMcpCredentialVerifier.VerifiedRequest request, Operation operation, Map<String, Object> arguments);
}
