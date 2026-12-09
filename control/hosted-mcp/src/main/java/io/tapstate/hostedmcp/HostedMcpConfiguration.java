package io.tapstate.hostedmcp;

import io.modelcontextprotocol.common.McpTransportContext;
import io.modelcontextprotocol.json.jackson3.JacksonMcpJsonMapper;
import io.modelcontextprotocol.json.schema.JsonSchemaValidator;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpStatelessSyncServer;
import io.modelcontextprotocol.server.transport.HttpServletStatelessServerTransport;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ListBounds;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.boot.web.servlet.ServletRegistrationBean;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.JwtIssuerValidator;
import org.springframework.security.oauth2.jwt.JwtTimestampValidator;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.context.SecurityContextHolderFilter;
import org.springframework.web.client.RestTemplate;
import tools.jackson.databind.json.JsonMapper;

/** Explicit assembly entry point for the managed hosted MCP transport. */
@Configuration(proxyBeanMethods = false)
public class HostedMcpConfiguration {
    static final Duration JWKS_HTTP_TIMEOUT = Duration.ofSeconds(3);
    static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(60);

    // Explicit validator avoids MCP SDK's DefaultJsonSchemaValidator (networknt 2.x), keeping
    // the server independent of test-scope schema validators while HostedMcpOperations and
    // McpOperationExecutor enforce strict coded input validation.
    private static final JsonSchemaValidator PASSTHROUGH_SCHEMA_VALIDATOR = (schema, data) ->
            JsonSchemaValidator.ValidationResponse.asValid(
                    data == null ? null : data instanceof String json ? json : JsonWriter.write(data));

    @Bean
    HostedMcpCredentialVerifier hostedMcpCredentials(HostedMcpTrust trust) {
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(JWKS_HTTP_TIMEOUT);
        requestFactory.setReadTimeout(JWKS_HTTP_TIMEOUT);
        NimbusJwtDecoder decoder = NimbusJwtDecoder.withJwkSetUri(trust.jwksUri().toString())
                .restOperations(new RestTemplate(requestFactory))
                .validateType(false).build();
        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
                new JwtTimestampValidator(HostedMcpCredentialVerifier.DEFAULT_CLOCK_SKEW),
                new JwtIssuerValidator(trust.issuer())));
        return new HostedMcpCredentialVerifier(trust, decoder, Clock.systemUTC());
    }

    @Bean
    HostedMcpTools hostedMcpTools(ObjectProvider<HostedMcpAccess> accessProvider,
            ObjectProvider<HostedMcpReadAccess> readsProvider,
            ObjectProvider<HostedMcpReadExtensions> readExtensionsProvider,
            ObjectProvider<HostedMcpWriteExtensions> writeExtensionsProvider) {
        HostedMcpAccess access = accessProvider.getIfAvailable();
        if (access != null) {
            return new HostedMcpTools(
                    access,
                    readExtensionsProvider.getIfAvailable(),
                    writeExtensionsProvider.getIfAvailable());
        }
        return HostedMcpTools.readOnly(adaptReadAccess(readsProvider.getObject()));
    }

    @Bean
    @Order(-1)
    SecurityFilterChain hostedMcpSecurity(HttpSecurity http, HostedMcpCredentialVerifier verifier,
            HostedMcpTools tools) throws Exception {
        http.securityMatcher("/mcp")
                .csrf(AbstractHttpConfigurer::disable).formLogin(AbstractHttpConfigurer::disable)
                .httpBasic(AbstractHttpConfigurer::disable).logout(AbstractHttpConfigurer::disable)
                .requestCache(AbstractHttpConfigurer::disable)
                .sessionManagement(sessions -> sessions.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .addFilterAfter(new HostedMcpRequestFilter(verifier, tools, JsonMapper.builder().build()),
                        SecurityContextHolderFilter.class)
                .authorizeHttpRequests(authorize -> authorize.anyRequest().permitAll());
        return http.build();
    }

    @Bean("hostedMcpReadTransport")
    HttpServletStatelessServerTransport hostedMcpReadTransport() {
        return statelessTransport();
    }

    @Bean("hostedMcpWriteTransport")
    HttpServletStatelessServerTransport hostedMcpWriteTransport() {
        return statelessTransport();
    }

    @Bean(name = "hostedMcpReadServer", destroyMethod = "close")
    McpStatelessSyncServer hostedMcpReadServer(
            @Qualifier("hostedMcpReadTransport") HttpServletStatelessServerTransport transport,
            HostedMcpTools tools) {
        return McpServer.sync(transport).serverInfo("tapstate-hosted", "1")
                .jsonMapper(new JacksonMcpJsonMapper(JsonMapper.builder().build()))
                .jsonSchemaValidator(PASSTHROUGH_SCHEMA_VALIDATOR)
                .validateToolInputs(false)
                .requestTimeout(REQUEST_TIMEOUT)
                .immediateExecution(true)
                .tools(tools.specifications(false)).build();
    }

    @Bean(name = "hostedMcpWriteServer", destroyMethod = "close")
    McpStatelessSyncServer hostedMcpWriteServer(
            @Qualifier("hostedMcpWriteTransport") HttpServletStatelessServerTransport transport,
            HostedMcpTools tools) {
        return McpServer.sync(transport).serverInfo("tapstate-hosted", "1")
                .jsonMapper(new JacksonMcpJsonMapper(JsonMapper.builder().build()))
                .jsonSchemaValidator(PASSTHROUGH_SCHEMA_VALIDATOR)
                .validateToolInputs(false)
                .requestTimeout(REQUEST_TIMEOUT)
                .immediateExecution(true)
                .tools(tools.specifications(true)).build();
    }

    @Bean
    ServletRegistrationBean<DelegatingHostedMcpServlet> hostedMcpServlet(
            @Qualifier("hostedMcpReadTransport") HttpServletStatelessServerTransport readTransport,
            @Qualifier("hostedMcpWriteTransport") HttpServletStatelessServerTransport writeTransport,
            @Qualifier("hostedMcpReadServer") McpStatelessSyncServer readServer,
            @Qualifier("hostedMcpWriteServer") McpStatelessSyncServer writeServer) {
        ServletRegistrationBean<DelegatingHostedMcpServlet> registration =
                new ServletRegistrationBean<>(new DelegatingHostedMcpServlet(readTransport, writeTransport), "/mcp");
        registration.setName("hostedMcp");
        return registration;
    }

    private static HttpServletStatelessServerTransport statelessTransport() {
        return HttpServletStatelessServerTransport.builder()
                .messageEndpoint("/mcp")
                .jsonMapper(new JacksonMcpJsonMapper(JsonMapper.builder().build()))
                .contextExtractor(request -> McpTransportContext.create(
                        Map.of(HostedMcpTools.VERIFIED_REQUEST,
                                request.getAttribute(HostedMcpTools.VERIFIED_REQUEST))))
                .build();
    }

    private static HostedMcpAccess adaptReadAccess(HostedMcpReadAccess reads) {
        return (verified, operation, arguments) -> {
            int limit = bound(arguments, "limit", ListBounds.DEFAULT_LIMIT, 1, ListBounds.MAX_LIMIT);
            int offset = bound(arguments, "offset", 0, 0, Integer.MAX_VALUE);
            return reads.execute(verified.subject(), verified.clusterId(), operation, offset, limit);
        };
    }

    private static int bound(Map<String, Object> arguments, String name, int fallback, int minimum, int maximum) {
        Object value = arguments == null ? null : arguments.get(name);
        if (value == null) {
            return fallback;
        }
        if (!(value instanceof Number number) || number.doubleValue() != number.longValue()
                || number.longValue() < minimum || number.longValue() > maximum) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", name + " is outside its supported range"), null);
        }
        return number.intValue();
    }
}
