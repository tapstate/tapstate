package io.tapstate.app;

import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TapstatePrincipal;
import io.tapstate.control.core.VerifiedToken;
import io.tapstate.control.restapi.TapstateSecurityContexts;
import io.tapstate.core.common.TapstateException;
import io.tapstate.hostedmcp.HostedMcpAccess;
import io.tapstate.hostedmcp.HostedMcpConfiguration;
import io.tapstate.hostedmcp.HostedMcpCredentialVerifier;
import io.tapstate.hostedmcp.HostedMcpReadExtensions;
import io.tapstate.hostedmcp.HostedMcpTrust;
import io.tapstate.hostedmcp.HostedMcpWriteExtensions;
import io.tapstate.mcpcore.McpOperationCatalog;
import io.tapstate.mcpcore.McpOperationExecutor;
import io.tapstate.mcpcore.VariableExpander;
import jakarta.servlet.ServletContext;
import java.net.URI;
import java.time.Clock;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.web.servlet.DispatcherServlet;

/** Enables the separate MCP trust chain only for an explicitly opted-in Cloud runtime. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "tapstate.cloud.mcp.enabled", havingValue = "true")
@EnableConfigurationProperties(HostedMcpProperties.class)
@Import(HostedMcpConfiguration.class)
class HostedMcpRuntimeConfiguration {
    @Bean
    HostedMcpAccess hostedMcpAccess(StorageRoot storage) {
        return hostedMcpAccess(storage, Clock.systemUTC());
    }

    HostedMcpAccess hostedMcpAccess(StorageRoot storage, Clock clock) {
        return (request, operation, arguments) -> {
            var business = storage.runtime().business().orElseThrow(() ->
                    storage.phase() == StorageRoot.Phase.SETUP_REQUIRED
                            ? new TapstateException(ControlError.STORAGE_SETUP_REQUIRED, Map.of(), null)
                            : StorageRuntime.unavailable());
            if (!(business instanceof NativeBusinessContext current)) {
                throw StorageRuntime.unavailable();
            }
            return current.hostedMcpCall(request, operation, arguments, clock);
        };
    }

    @Bean
    HostedMcpReadExtensions hostedMcpReadExtensions(
            StorageRoot storage,
            ObjectProvider<DispatcherServlet> dispatcherServletProvider,
            ObjectProvider<ServletContext> servletContextProvider) {
        return (verified, operation, arguments) -> {
            storage.runtime().business().orElseThrow(() ->
                    storage.phase() == StorageRoot.Phase.SETUP_REQUIRED
                            ? new TapstateException(ControlError.STORAGE_SETUP_REQUIRED, Map.of(), null)
                            : StorageRuntime.unavailable());
            DispatcherServlet dispatcherServlet = dispatcherServletProvider.getIfAvailable();
            ServletContext servletContext = servletContextProvider.getIfAvailable();
            if (dispatcherServlet == null || servletContext == null) {
                throw StorageRuntime.unavailable();
            }
            McpOperationExecutor executor = new McpOperationExecutor(
                    new InProcessMvcControlTransport(dispatcherServlet, servletContext),
                    VariableExpander.disabled());
            TapstatePrincipal principal = TapstatePrincipal.cloudSession(
                    new VerifiedToken(verified.subject(), Scope.READ));
            return TapstateSecurityContexts.runAs(principal, null, () -> executor.execute(operation, arguments));
        };
    }

    @Bean
    HostedMcpWriteExtensions hostedMcpWriteExtensions(
            StorageRoot storage,
            ObjectProvider<DispatcherServlet> dispatcherServletProvider,
            ObjectProvider<ServletContext> servletContextProvider) {
        return hostedMcpWriteExtensions(storage, dispatcherServletProvider, servletContextProvider, Clock.systemUTC());
    }

    HostedMcpWriteExtensions hostedMcpWriteExtensions(
            StorageRoot storage,
            ObjectProvider<DispatcherServlet> dispatcherServletProvider,
            ObjectProvider<ServletContext> servletContextProvider,
            Clock clock) {
        return (verified, operation, arguments) -> {
            if (!verified.hasScope(HostedMcpCredentialVerifier.WRITE_SCOPE)
                    || !McpOperationCatalog.cloudWriteExtensions().contains(operation)) {
                throw new TapstateException(ControlError.FORBIDDEN, Map.of(), null);
            }
            if (!clock.instant().isBefore(verified.expiresAt())) {
                throw new TapstateException(ControlError.UNAUTHENTICATED, Map.of(), null);
            }
            storage.runtime().business().orElseThrow(() ->
                    storage.phase() == StorageRoot.Phase.SETUP_REQUIRED
                            ? new TapstateException(ControlError.STORAGE_SETUP_REQUIRED, Map.of(), null)
                            : StorageRuntime.unavailable());
            DispatcherServlet dispatcherServlet = dispatcherServletProvider.getIfAvailable();
            ServletContext servletContext = servletContextProvider.getIfAvailable();
            if (dispatcherServlet == null || servletContext == null) {
                throw StorageRuntime.unavailable();
            }
            McpOperationExecutor executor = new McpOperationExecutor(
                    new InProcessMvcControlTransport(dispatcherServlet, servletContext),
                    VariableExpander.disabled());
            TapstatePrincipal principal = TapstatePrincipal.cloudSession(
                    new VerifiedToken(verified.subject(), Scope.WRITE));
            return TapstateSecurityContexts.runAs(principal, null, () -> executor.execute(operation, arguments));
        };
    }

    @Bean
    HostedMcpTrust hostedMcpTrust(CloudRuntimeSettings settings) {
        if (!settings.cloud() || !"https".equalsIgnoreCase(settings.baseUrl().getScheme())) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "hosted MCP requires a managed HTTPS Cloud deployment"), null);
        }
        return new HostedMcpTrust(settings.clusterId(), settings.baseUrl().toString(),
                URI.create(settings.baseUrl() + "/v1/api/jwks.json"));
    }
}
