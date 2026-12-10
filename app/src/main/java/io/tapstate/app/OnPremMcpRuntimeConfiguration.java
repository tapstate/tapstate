package io.tapstate.app;

import io.tapstate.control.core.CredentialAuthentication;
import io.tapstate.control.core.CredentialAuthenticator;
import io.tapstate.control.core.CredentialEvidence;
import io.tapstate.control.core.OnPremMcpEndpointAvailability;
import io.tapstate.control.core.TapstatePrincipal;
import io.tapstate.control.core.VerifiedToken;
import io.tapstate.control.restapi.TapstateSecurityContexts;
import io.tapstate.mcpcore.ControlTransport;
import io.tapstate.mcphttp.OnPremMcpAuthenticator;
import io.tapstate.mcphttp.OnPremMcpConcurrency;
import io.tapstate.mcphttp.OnPremMcpConfiguration;
import io.tapstate.mcphttp.OnPremMcpContextBinder;
import jakarta.servlet.ServletContext;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.web.servlet.DispatcherServlet;

/** Enables the built-in On-Prem Streamable HTTP {@code /mcp} endpoint strictly outside Cloud mode. */
@Configuration(proxyBeanMethods = false)
@Conditional(OnPremDeploymentCondition.class)
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnProperty(name = "tapstate.mcp.http.enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(OnPremMcpProperties.class)
@Import(OnPremMcpConfiguration.class)
class OnPremMcpRuntimeConfiguration {

    @Bean
    OnPremMcpEndpointAvailability onPremMcpEndpointAvailability(
            CloudRuntimeSettings cloud,
            OnPremMcpProperties properties) {
        if (cloud.cloud()) {
            throw new IllegalStateException("On-Prem HTTP MCP cannot be enabled in a Cloud deployment");
        }
        return properties::isEnabled;
    }

    @Bean
    OnPremMcpConcurrency onPremMcpConcurrency(OnPremMcpProperties properties) {
        return new OnPremMcpConcurrency(properties.getMaxConcurrentCalls());
    }

    @Bean
    OnPremMcpAuthenticator onPremMcpAuthenticator(StorageRoot storage, CloudRuntimeSettings cloud) {
        if (cloud.cloud()) {
            throw new IllegalStateException("On-Prem HTTP MCP cannot authenticate in a Cloud deployment");
        }
        return bearerToken -> storage.authenticateCredentials(bearerToken, CredentialAuthenticator.Request.ORDINARY)
                .map(original -> {
                    Runnable active = original.evidence()
                            .map(CredentialEvidence::requireLocallyActive)
                            .orElse(() -> { });
                    CredentialAuthentication requestScoped = new CredentialAuthentication(
                            original.token(),
                            original.storageScope(),
                            original.organizationId(),
                            active,
                            original.evidence(),
                            original.setupScope());
                    return OnPremMcpAuthenticator.AuthenticatedSession.of(requestScoped);
                });
    }

    @Bean
    OnPremMcpContextBinder onPremMcpContextBinder() {
        return new OnPremMcpContextBinder() {
            @Override
            public <T> T runAs(
                    OnPremMcpAuthenticator.AuthenticatedSession session,
                    java.util.function.Supplier<T> action) {
                CredentialAuthentication original = session.authentication();
                VerifiedToken clamped = new VerifiedToken(original.token().subject(), session.effectiveScope());
                TapstatePrincipal principal = TapstatePrincipal.machineToken(clamped);
                return TapstateSecurityContexts.runAs(principal, original, action);
            }
        };
    }

    @Bean
    ControlTransport onPremMcpControlTransport(DispatcherServlet dispatcherServlet, ServletContext servletContext) {
        return new InProcessMvcControlTransport(dispatcherServlet, servletContext);
    }
}
