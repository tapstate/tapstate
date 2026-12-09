package io.tapstate.mcphttp;

import io.modelcontextprotocol.common.McpTransportContext;
import io.modelcontextprotocol.json.jackson3.JacksonMcpJsonMapper;
import io.modelcontextprotocol.json.schema.JsonSchemaValidator;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpStatelessSyncServer;
import io.modelcontextprotocol.server.transport.HttpServletStatelessServerTransport;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.mcpcore.ControlTransport;
import java.time.Duration;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.web.servlet.ServletRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.context.SecurityContextHolderFilter;
import tools.jackson.databind.json.JsonMapper;

/** Explicit assembly entry point for the built-in On-Prem Streamable HTTP MCP transport. */
@Configuration(proxyBeanMethods = false)
public class OnPremMcpConfiguration {

    static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(60);

    // Explicit validator avoids MCP SDK's DefaultJsonSchemaValidator (networknt 2.x), keeping
    // the server independent of test-scope schema validators while McpOperationExecutor and the
    // REST controllers enforce strict coded input validation.
    private static final JsonSchemaValidator PASSTHROUGH_SCHEMA_VALIDATOR = (schema, data) ->
            JsonSchemaValidator.ValidationResponse.asValid(
                    data == null ? null : data instanceof String json ? json : JsonWriter.write(data));

    @Bean
    OnPremMcpTools onPremMcpTools(ControlTransport transport, OnPremMcpContextBinder binder) {
        return new OnPremMcpTools(transport, binder);
    }

    @Bean
    @Order(-1)
    SecurityFilterChain onPremMcpSecurity(
            HttpSecurity http,
            OnPremMcpAuthenticator authenticator,
            OnPremMcpTools tools,
            ObjectProvider<OnPremMcpConcurrency> concurrencyProvider) throws Exception {
        int maxConcurrent = concurrencyProvider
                .getIfAvailable(() -> new OnPremMcpConcurrency(OnPremMcpConcurrency.DEFAULT_MAX_CONCURRENT_CALLS))
                .maxConcurrentCalls();
        http.securityMatcher("/mcp")
                .csrf(AbstractHttpConfigurer::disable)
                .formLogin(AbstractHttpConfigurer::disable)
                .httpBasic(AbstractHttpConfigurer::disable)
                .logout(AbstractHttpConfigurer::disable)
                .requestCache(AbstractHttpConfigurer::disable)
                .sessionManagement(sessions -> sessions.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .addFilterAfter(
                        new OnPremMcpRequestFilter(authenticator, tools, JsonMapper.builder().build(), maxConcurrent),
                        SecurityContextHolderFilter.class)
                .authorizeHttpRequests(authorize -> authorize.anyRequest().permitAll());
        return http.build();
    }

    @Bean("onPremMcpReadTransport")
    HttpServletStatelessServerTransport onPremMcpReadTransport() {
        return statelessTransport();
    }

    @Bean("onPremMcpWriteTransport")
    HttpServletStatelessServerTransport onPremMcpWriteTransport() {
        return statelessTransport();
    }

    @Bean(name = "onPremMcpReadServer", destroyMethod = "close")
    McpStatelessSyncServer onPremMcpReadServer(
            @Qualifier("onPremMcpReadTransport") HttpServletStatelessServerTransport transport,
            OnPremMcpTools tools) {
        return McpServer.sync(transport)
                .serverInfo("tapstate-op", "1")
                .jsonMapper(new JacksonMcpJsonMapper(JsonMapper.builder().build()))
                .jsonSchemaValidator(PASSTHROUGH_SCHEMA_VALIDATOR)
                .validateToolInputs(false)
                .requestTimeout(REQUEST_TIMEOUT)
                .immediateExecution(true)
                .tools(tools.specifications(false))
                .build();
    }

    @Bean(name = "onPremMcpWriteServer", destroyMethod = "close")
    McpStatelessSyncServer onPremMcpWriteServer(
            @Qualifier("onPremMcpWriteTransport") HttpServletStatelessServerTransport transport,
            OnPremMcpTools tools) {
        return McpServer.sync(transport)
                .serverInfo("tapstate-op", "1")
                .jsonMapper(new JacksonMcpJsonMapper(JsonMapper.builder().build()))
                .jsonSchemaValidator(PASSTHROUGH_SCHEMA_VALIDATOR)
                .validateToolInputs(false)
                .requestTimeout(REQUEST_TIMEOUT)
                .immediateExecution(true)
                .tools(tools.specifications(true))
                .build();
    }

    @Bean
    ServletRegistrationBean<DelegatingOnPremMcpServlet> onPremMcpServlet(
            @Qualifier("onPremMcpReadTransport") HttpServletStatelessServerTransport readTransport,
            @Qualifier("onPremMcpWriteTransport") HttpServletStatelessServerTransport writeTransport,
            @Qualifier("onPremMcpReadServer") McpStatelessSyncServer readServer,
            @Qualifier("onPremMcpWriteServer") McpStatelessSyncServer writeServer) {
        ServletRegistrationBean<DelegatingOnPremMcpServlet> registration = new ServletRegistrationBean<>(
                new DelegatingOnPremMcpServlet(readTransport, writeTransport), "/mcp");
        registration.setName("onPremMcp");
        return registration;
    }

    private static HttpServletStatelessServerTransport statelessTransport() {
        return HttpServletStatelessServerTransport.builder()
                .messageEndpoint("/mcp")
                .jsonMapper(new JacksonMcpJsonMapper(JsonMapper.builder().build()))
                .contextExtractor(request -> McpTransportContext.create(
                        Map.of(OnPremMcpTools.AUTHENTICATED_SESSION,
                                request.getAttribute(OnPremMcpTools.AUTHENTICATED_SESSION))))
                .build();
    }
}
