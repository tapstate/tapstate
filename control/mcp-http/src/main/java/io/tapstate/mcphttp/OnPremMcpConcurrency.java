package io.tapstate.mcphttp;

/** Concurrency ceiling for in-flight On-Prem HTTP MCP tool invocations. */
public record OnPremMcpConcurrency(int maxConcurrentCalls) {

    public static final int DEFAULT_MAX_CONCURRENT_CALLS = 16;

    public OnPremMcpConcurrency {
        if (maxConcurrentCalls < 1) {
            throw new IllegalArgumentException("maxConcurrentCalls must be at least 1");
        }
    }
}
