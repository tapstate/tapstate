package io.tapstate.hostedmcp;

import io.modelcontextprotocol.common.McpTransportContext;
import io.modelcontextprotocol.json.jackson3.JacksonMcpJsonMapper;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpStatelessSyncServer;
import io.modelcontextprotocol.server.transport.HttpServletStatelessServerTransport;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import org.springframework.boot.web.servlet.ServletRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.JwtIssuerValidator;
import org.springframework.security.oauth2.jwt.JwtTimestampValidator;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.context.SecurityContextHolderFilter;
import tools.jackson.databind.json.JsonMapper;

/** Explicit assembly entry point for the managed, read-only MCP transport. */
@Configuration(proxyBeanMethods = false)
public class HostedMcpConfiguration {
    @Bean
    HostedMcpCredentialVerifier hostedMcpCredentials(HostedMcpTrust trust) {
        NimbusJwtDecoder decoder = NimbusJwtDecoder.withJwkSetUri(trust.jwksUri().toString())
                .validateType(false).build();
        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
                new JwtTimestampValidator(), new JwtIssuerValidator(trust.issuer())));
        return new HostedMcpCredentialVerifier(trust, decoder, Clock.systemUTC());
    }

    @Bean
    @Order(-1)
    SecurityFilterChain hostedMcpSecurity(HttpSecurity http, HostedMcpCredentialVerifier verifier) throws Exception {
        http.securityMatcher("/mcp")
                .csrf(AbstractHttpConfigurer::disable).formLogin(AbstractHttpConfigurer::disable)
                .httpBasic(AbstractHttpConfigurer::disable).logout(AbstractHttpConfigurer::disable)
                .requestCache(AbstractHttpConfigurer::disable)
                .sessionManagement(sessions -> sessions.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .addFilterAfter(new HostedMcpRequestFilter(verifier, JsonMapper.builder().build()),
                        SecurityContextHolderFilter.class)
                .authorizeHttpRequests(authorize -> authorize.anyRequest().permitAll());
        return http.build();
    }

    @Bean
    HttpServletStatelessServerTransport hostedMcpTransport() {
        return HttpServletStatelessServerTransport.builder()
                .messageEndpoint("/mcp")
                .jsonMapper(new JacksonMcpJsonMapper(JsonMapper.builder().build()))
                .contextExtractor(request -> McpTransportContext.create(
                        Map.of(HostedMcpTools.VERIFIED_REQUEST,
                                request.getAttribute(HostedMcpTools.VERIFIED_REQUEST))))
                .build();
    }

    @Bean(destroyMethod = "close")
    McpStatelessSyncServer hostedMcpServer(HttpServletStatelessServerTransport transport,
            HostedMcpReadAccess reads) {
        return McpServer.sync(transport).serverInfo("tapstate-hosted", "1")
                .requestTimeout(Duration.ofSeconds(20))
                .immediateExecution(true)
                .tools(new HostedMcpTools(reads).specifications()).build();
    }

    @Bean
    ServletRegistrationBean<HttpServletStatelessServerTransport> hostedMcpServlet(
            HttpServletStatelessServerTransport transport, McpStatelessSyncServer server) {
        ServletRegistrationBean<HttpServletStatelessServerTransport> registration =
                new ServletRegistrationBean<>(transport, "/mcp");
        registration.setName("hostedMcp");
        return registration;
    }
}
