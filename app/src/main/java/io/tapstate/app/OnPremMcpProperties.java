package io.tapstate.app;

import io.tapstate.mcphttp.OnPremMcpConcurrency;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Operator-controlled settings for the built-in On-Prem Streamable HTTP MCP endpoint. */
@ConfigurationProperties("tapstate.mcp.http")
public final class OnPremMcpProperties {

    private boolean enabled = true;
    private int maxConcurrentCalls = OnPremMcpConcurrency.DEFAULT_MAX_CONCURRENT_CALLS;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getMaxConcurrentCalls() {
        return maxConcurrentCalls;
    }

    public void setMaxConcurrentCalls(int maxConcurrentCalls) {
        this.maxConcurrentCalls = maxConcurrentCalls;
    }
}
