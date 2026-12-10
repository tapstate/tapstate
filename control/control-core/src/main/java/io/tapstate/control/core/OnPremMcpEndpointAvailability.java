package io.tapstate.control.core;

/** Reports whether the built-in On-Prem Streamable HTTP MCP endpoint is mounted in this process. */
@FunctionalInterface
public interface OnPremMcpEndpointAvailability {
    boolean enabled();
}
