package io.tapstate.app;

import io.tapstate.hostedmcp.HostedMcpConfiguration;
import io.tapstate.hostedmcp.HostedMcpTrust;
import io.tapstate.hostedmcp.HostedMcpReadAccess;
import io.tapstate.core.common.TapstateException;
import io.tapstate.control.core.ControlError;
import java.net.URI;
import java.util.Map;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/** Enables the separate MCP trust chain only for an explicitly opted-in Cloud runtime. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "tapstate.cloud.mcp.enabled", havingValue = "true")
@Import(HostedMcpConfiguration.class)
class HostedMcpRuntimeConfiguration {
    @Bean
    HostedMcpReadAccess hostedMcpReadAccess(StorageRoot storage) {
        return (subject, clusterId, operation, offset, limit) -> {
            var business = storage.runtime().business().orElseThrow(() ->
                    storage.phase() == StorageRoot.Phase.SETUP_REQUIRED
                            ? new TapstateException(ControlError.STORAGE_SETUP_REQUIRED, Map.of(), null)
                            : StorageRuntime.unavailable());
            if (!(business instanceof NativeBusinessContext current)) throw StorageRuntime.unavailable();
            return current.hostedMcpRead(subject, clusterId, operation, offset, limit);
        };
    }

    @Bean
    HostedMcpTrust hostedMcpTrust(CloudRuntimeSettings settings) {
        if (!settings.cloud() || !"https".equals(settings.baseUrl().getScheme())) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "hosted MCP requires a managed HTTPS Cloud deployment"), null);
        }
        return new HostedMcpTrust(settings.clusterId(), settings.baseUrl().toString(),
                URI.create(settings.baseUrl() + "/v1/api/jwks.json"));
    }
}
