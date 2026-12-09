package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TokenService;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.testsupport.RequiresDocker;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Verifies the real On-Prem Streamable HTTP {@code /mcp} endpoint against real MongoDB 7:
 * single-auth MongoDB command budget parity with REST, audit writes, immediate revocation,
 * admin-token clamping, BrowserGrant {@code mcpHttpEnabled}, and opt-out kill switch.
 */
@RequiresDocker
class OnPremMcpMongoBudgetIT {

    private static final Map<String, CompletableFuture<Map<String, Object>>> RECORDINGS = new ConcurrentHashMap<>();

    @TempDir
    Path directory;

    @Test
    void onPremHttpMcpReusesSingleAuthBudgetAuditsMutationsRevokesImmediatelyAndHonorsKillSwitch() throws Exception {
        try (var mongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withLabel("io.tapstate.task", "op-remote-http-mcp-budget")
                .withCreateContainerCmdModifier(command -> command.getHostConfig()
                        .withMemory(512L * 1024 * 1024).withNanoCPUs(1_000_000_000L))) {
            mongo.start();
            var storage = NativeAppStorage.create(mongo, "op_mcp_budget", StorageBinding.Mode.OP,
                    "op-mcp-" + UUID.randomUUID());
            Path seeds = directory.resolve("no-seeds");

            try (var application = new SpringApplicationBuilder(Bootstrap.class, Measurements.class)
                    .environment(CloudFixtureEnvironment.isolated()).run(
                            "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR",
                            "--tapstate.store.mongo.uri=" + storage.configurationUri(),
                            "--tapstate.control.auth.jwt-secret=op-mcp-budget-fixture-signing-key",
                            "--tapstate.browser-auth.allow-insecure-loopback=true",
                            "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2",
                            "--tapstate.connectors.seed-dir=" + seeds,
                            "--tapstate.connectors.plugins-dir=" + directory.resolve("plugins"));
                 var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
                 var raw = MongoClients.create(mongo.getReplicaSetUrl())) {
                NativeAppStorage.awaitBusiness(application);
                String origin = "http://127.0.0.1:" + ((WebServerApplicationContext) application).getWebServer().getPort();

                // 1. BrowserGrant reports mcpHttpEnabled=true; /.well-known/tapstate stays untouched.
                var discovery = rawRequest(http, origin, "GET", "/.well-known/tapstate", null, null, Map.of());
                assertThat(discovery.status()).isEqualTo(200);
                assertThat(discovery.body().containsKey("mcpHttpEnabled")).isFalse();

                var browserLogin = rawRequest(http, origin, "POST", "/auth/browser/login", null,
                        Map.of("username", NativeAppStorage.USERNAME, "password", NativeAppStorage.PASSWORD),
                        Map.of("Origin", origin, "X-Tapstate-Browser-Request", "1"));
                assertThat(browserLogin.status()).isEqualTo(200);
                assertThat(browserLogin.body().get("mcpHttpEnabled")).isEqualTo(true);

                // 2. Issue real OP cyxt_ machine tokens (read, write, admin).
                var configuration = application.getBean(StorageRoot.class).runtime().requireConfiguration();
                var tokens = new TokenService(
                        configuration.tokens(),
                        application.getBean(io.tapstate.control.core.TokenSecrets.class),
                        Clock.systemUTC());
                String readToken = tokens.create(Scope.READ);
                String writeToken = tokens.create(Scope.WRITE);
                String adminToken = tokens.create(Scope.ADMIN);

                // 3. Compare MongoDB auth command budget: REST GET /api/sources vs MCP tools/call source_list.
                var restSources = rawRequest(http, origin, "GET", "/api/sources?limit=50&offset=0", readToken, null, Map.of());
                assertThat(restSources.status()).isEqualTo(200);
                long restAuthCommands = authCommands(restSources);
                assertThat(restAuthCommands).isEqualTo(17);

                var mcpSources = mcpRequest(http, origin, readToken,
                        Map.of("jsonrpc", "2.0", "id", 1, "method", "tools/call",
                                "params", Map.of("name", "source_list", "arguments", Map.of())));
                assertThat(mcpSources.status()).isEqualTo(200);
                assertThat(authCommands(mcpSources))
                        .as("in-process MVC dispatch must not re-authenticate or double MongoDB auth reads")
                        .isEqualTo(restAuthCommands);
                assertThat(((Map<?, ?>) mcpSources.body().get("result")).get("isError")).isEqualTo(false);

                // 4. Read token cannot invoke write tool (403 insufficient_scope).
                var readWriteRefused = mcpRequest(http, origin, readToken,
                        Map.of("jsonrpc", "2.0", "id", 2, "method", "tools/call",
                                "params", Map.of("name", "source_discover_schema", "arguments", Map.of("id", "default"))));
                assertThat(readWriteRefused.status()).isEqualTo(403);

                // 5. Write token mutating artifact_apply succeeds and writes an audit record attributed to the token.
                String transformYaml = """
                        version: tapstate/v1
                        kind: transform
                        id: mcp_budget_filter
                        type: filter
                        expr: "true"
                        """;
                var applied = mcpRequest(http, origin, writeToken,
                        Map.of("jsonrpc", "2.0", "id", 3, "method", "tools/call",
                                "params", Map.of("name", "artifact_apply",
                                        "arguments", Map.of("drafts", List.of(Map.of("content", transformYaml))))));
                assertThat(applied.status()).isEqualTo(200);
                assertThat(((Map<?, ?>) applied.body().get("result")).get("isError"))
                        .as(String.valueOf(applied.body())).isEqualTo(false);
                assertThat(authCommands(applied)).isEqualTo(restAuthCommands);

                String writeTokenId = writeToken.substring("cyxt_".length(), writeToken.indexOf('.'));
                long auditMatches = raw.getDatabase(storage.configurationDatabase()).getCollection("audit")
                        .countDocuments(new Document("operationId", "artifact.apply")
                                .append("principal", writeTokenId));
                assertThat(auditMatches).isGreaterThanOrEqualTo(1L);

                // 6. Admin token is clamped to 30 remote-safe tools (no storage/admin tools).
                var adminList = mcpRequest(http, origin, adminToken,
                        Map.of("jsonrpc", "2.0", "id", 4, "method", "tools/list"));
                assertThat(adminList.status()).isEqualTo(200);
                List<?> adminTools = (List<?>) ((Map<?, ?>) adminList.body().get("result")).get("tools");
                assertThat(adminTools).hasSize(30);
                List<String> adminToolNames = new ArrayList<>();
                for (Object item : adminTools) {
                    adminToolNames.add(String.valueOf(((Map<?, ?>) item).get("name")));
                }
                assertThat(adminToolNames)
                        .contains("source_schema", "source_discover_schema", "artifact_apply")
                        .doesNotContain("storage_status", "configuration_export", "token_create");

                // 7. Revoking writeToken immediately causes 401 on POST /mcp.
                tokens.revoke(writeTokenId);
                var revokedCall = mcpRequest(http, origin, writeToken,
                        Map.of("jsonrpc", "2.0", "id", 5, "method", "ping"));
                assertThat(revokedCall.status()).isEqualTo(401);
            }

            // 8. Opt-out kill switch: tapstate.mcp.http.enabled=false closes /mcp and reports mcpHttpEnabled=false.
            try (var disabledApp = new SpringApplicationBuilder(Bootstrap.class)
                    .environment(CloudFixtureEnvironment.isolated()).run(
                            "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR",
                            "--tapstate.store.mongo.uri=" + storage.configurationUri(),
                            "--tapstate.control.auth.jwt-secret=op-mcp-budget-fixture-signing-key",
                            "--tapstate.browser-auth.allow-insecure-loopback=true",
                            "--tapstate.mcp.http.enabled=false",
                            "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2",
                            "--tapstate.connectors.seed-dir=" + seeds,
                            "--tapstate.connectors.plugins-dir=" + directory.resolve("plugins"));
                 var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
                NativeAppStorage.awaitBusiness(disabledApp);
                String origin = "http://127.0.0.1:" + ((WebServerApplicationContext) disabledApp).getWebServer().getPort();
                var browserLogin = rawRequest(http, origin, "POST", "/auth/browser/login", null,
                        Map.of("username", NativeAppStorage.USERNAME, "password", NativeAppStorage.PASSWORD),
                        Map.of("Origin", origin, "X-Tapstate-Browser-Request", "1"));
                assertThat(browserLogin.status()).isEqualTo(200);
                assertThat(browserLogin.body().get("mcpHttpEnabled")).isEqualTo(false);

                var mcpRefused = http.send(HttpRequest.newBuilder(URI.create(origin + "/mcp"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}"))
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertThat(mcpRefused.statusCode()).isIn(401, 403, 404);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static long authCommands(Response response) {
        var phases = (Map<String, Object>) response.diagnostics().get("mongo_by_phase");
        var authentication = (Map<String, Object>) phases.get("auth_verify");
        return authentication == null ? 0 : ((Number) authentication.get("started")).longValue();
    }

    private static Response mcpRequest(HttpClient http, String origin, String token, Map<String, Object> body) throws Exception {
        return rawRequest(http, origin, "POST", "/mcp", token, body,
                Map.of("Accept", "application/json, text/event-stream", "MCP-Protocol-Version", "2025-11-25"));
    }

    private static Response rawRequest(
            HttpClient http,
            String origin,
            String method,
            String path,
            String token,
            Map<String, Object> body,
            Map<String, String> extraHeaders) throws Exception {
        String trace = UUID.randomUUID().toString();
        var recorded = new CompletableFuture<Map<String, Object>>();
        RECORDINGS.put(trace, recorded);
        try {
            var builder = HttpRequest.newBuilder(URI.create(origin + path))
                    .timeout(Duration.ofSeconds(45))
                    .header("Content-Type", "application/json")
                    .header("X-Op-Mcp-Trace", trace);
            if (token != null) {
                builder.header("Authorization", "Bearer " + token);
            }
            extraHeaders.forEach(builder::header);
            var response = http.send(builder.method(method, body == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(JsonWriter.write(body))).build(),
                    HttpResponse.BodyHandlers.ofString());
            Map<String, Object> diagnostics = recorded.getNow(Map.of());
            if (diagnostics.isEmpty()) {
                try {
                    diagnostics = recorded.get(2, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    diagnostics = Map.of();
                }
            }
            Map<?, ?> decoded = response.body() == null || response.body().isBlank()
                    ? Map.of()
                    : (Map<?, ?>) JsonReader.parse(response.body());
            return new Response(response.statusCode(), decoded, diagnostics);
        } finally {
            RECORDINGS.remove(trace);
        }
    }

    record Response(int status, Map<?, ?> body, Map<String, Object> diagnostics) { }

    @Configuration(proxyBeanMethods = false)
    static class Measurements {
        @Bean
        org.springframework.boot.web.servlet.FilterRegistrationBean<org.springframework.web.filter.OncePerRequestFilter> opMcpMeasurements() {
            var filter = new org.springframework.web.filter.OncePerRequestFilter() {
                @Override
                protected void doFilterInternal(
                        jakarta.servlet.http.HttpServletRequest request,
                        jakarta.servlet.http.HttpServletResponse response,
                        jakarta.servlet.FilterChain chain)
                        throws java.io.IOException, jakarta.servlet.ServletException {
                    var trace = request.getHeader("X-Op-Mcp-Trace");
                    var recorded = trace == null ? null : RECORDINGS.get(trace);
                    if (recorded == null) {
                        chain.doFilter(request, response);
                        return;
                    }
                    try (var scope = MongoHttpDiagnosticsScope.open()) {
                        try {
                            chain.doFilter(request, response);
                        } finally {
                            recorded.complete(scope.snapshot());
                        }
                    }
                }
            };
            var registration = new org.springframework.boot.web.servlet.FilterRegistrationBean<org.springframework.web.filter.OncePerRequestFilter>(filter);
            registration.setOrder(org.springframework.core.Ordered.HIGHEST_PRECEDENCE);
            return registration;
        }
    }
}
