package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationBootstrap;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TokenSecrets;
import io.tapstate.control.core.TokenService;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.spi.store.User;
import io.tapstate.testsupport.ContainerLabels;
import io.tapstate.testsupport.RequiresDocker;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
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
import org.springframework.core.env.StandardEnvironment;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Verifies the real On-Prem Streamable HTTP {@code /mcp} endpoint against real MongoDB 7:
 * single-auth MongoDB command budget parity with REST, audit writes, immediate revocation,
 * admin-token clamping, BrowserGrant {@code mcpHttpEnabled}, and opt-out kill switch.
 */
@RequiresDocker
class OnPremMcpMongoBudgetIT {

    private static final String USERNAME = "fixture-admin";
    private static final String PASSWORD = "fixture-native-password";
    private static final Map<String, CompletableFuture<Map<String, Object>>> RECORDINGS = new ConcurrentHashMap<>();

    @TempDir
    Path directory;

    @Test
    void onPremHttpMcpReusesSingleAuthBudgetAuditsMutationsRevokesImmediatelyAndHonorsKillSwitch() throws Exception {
        try (var mongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withCreateContainerCmdModifier(command -> command.getHostConfig()
                        .withMemory(512L * 1024 * 1024).withNanoCPUs(1_000_000_000L))) {
            ContainerLabels.configure(mongo);
            mongo.start();
            var storage = prepareOnPremStorage(mongo);
            Path seeds = directory.resolve("no-seeds");

            try (var application = new SpringApplicationBuilder(Bootstrap.class, Measurements.class)
                    .environment(isolatedEnvironment()).run(
                            "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR",
                            "--tapstate.store.mongo.uri=" + storage.configurationUri(),
                            "--tapstate.control.auth.jwt-secret=op-mcp-budget-fixture-signing-key",
                            "--tapstate.browser-auth.allow-insecure-loopback=true",
                            "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2",
                            "--tapstate.connectors.seed-dir=" + seeds,
                            "--tapstate.connectors.plugins-dir=" + directory.resolve("plugins"));
                 var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
                 var raw = MongoClients.create(mongo.getReplicaSetUrl())) {
                application.getBean(StorageRoot.class).runtime().business().orElseThrow().awaitAvailability();
                String origin = "http://127.0.0.1:" + ((WebServerApplicationContext) application).getWebServer().getPort();

                // 1. BrowserGrant reports mcpHttpEnabled=true; /.well-known/tapstate stays untouched.
                var discovery = rawRequest(http, origin, "GET", "/.well-known/tapstate", null, null, Map.of());
                assertThat(discovery.status()).isEqualTo(200);
                assertThat(discovery.body().containsKey("mcpHttpEnabled")).isFalse();

                var browserLogin = rawRequest(http, origin, "POST", "/auth/browser/login", null,
                        Map.of("username", USERNAME, "password", PASSWORD),
                        Map.of("Origin", origin, "X-Tapstate-Browser-Request", "1"));
                assertThat(browserLogin.status()).isEqualTo(200);
                assertThat(browserLogin.body().get("mcpHttpEnabled")).isEqualTo(true);

                // 2. Issue real OP cyxt_ machine tokens (read, write, admin).
                var configuration = application.getBean(StorageRoot.class).runtime().requireConfiguration();
                var tokens = new TokenService(
                        configuration.tokens(),
                        application.getBean(TokenSecrets.class),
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

                // 3b. Read token invoking pipeline_preview reuses the single-auth MongoDB command budget.
                var previewMissing = mcpRequest(http, origin, readToken,
                        Map.of("jsonrpc", "2.0", "id", 6, "method", "tools/call",
                                "params", Map.of("name", "pipeline_preview",
                                        "arguments", Map.of("pipelineId", "missing_preview_pipeline", "rootLimit", 5))));
                assertThat(previewMissing.status()).isEqualTo(200);
                assertThat(authCommands(previewMissing))
                        .as("pipeline_preview must reuse the single-auth MongoDB budget: %s",
                                previewMissing.diagnostics())
                        .isEqualTo(restAuthCommands);
                assertThat(((Map<?, ?>) previewMissing.body().get("result")).get("isError")).isEqualTo(true);

                // 4. Read token cannot invoke write or delete tools (403 insufficient_scope).
                for (String writeTool : List.of(
                        "source_discover_schema", "source_delete", "pipeline_delete", "pipeline_draft_delete")) {
                    var readWriteRefused = mcpRequest(http, origin, readToken,
                            Map.of("jsonrpc", "2.0", "id", 2, "method", "tools/call",
                                    "params", Map.of("name", writeTool, "arguments", Map.of())));
                    assertThat(readWriteRefused.status()).as(writeTool).isEqualTo(403);
                }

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

                // 6. Admin token is clamped to 37 remote-safe tools (no storage/admin tools).
                var adminList = mcpRequest(http, origin, adminToken,
                        Map.of("jsonrpc", "2.0", "id", 4, "method", "tools/list"));
                assertThat(adminList.status()).isEqualTo(200);
                List<?> adminTools = (List<?>) ((Map<?, ?>) adminList.body().get("result")).get("tools");
                assertThat(adminTools).hasSize(37);
                List<String> adminToolNames = new ArrayList<>();
                for (Object item : adminTools) {
                    adminToolNames.add(String.valueOf(((Map<?, ?>) item).get("name")));
                }
                assertThat(adminToolNames)
                        .contains("source_get", "source_create", "source_update", "source_delete",
                                "source_schema", "source_discover_schema", "artifact_apply", "pipeline_preview",
                                "pipeline_delete", "pipeline_draft_delete")
                        .doesNotContain("storage_status", "configuration_export", "token_create");

                // 6b. Write token can create and conditionally delete a Source over OP HTTP /mcp without extra auth.
                var restBeforeDelete = rawRequest(http, origin, "GET", "/api/sources?limit=50&offset=0",
                        writeToken, null, Map.of());
                assertThat(restBeforeDelete.status()).isEqualTo(200);
                long expectedAuthAfterTransform = authCommands(restBeforeDelete);

                var createdSrc = mcpRequest(http, origin, writeToken,
                        Map.of("jsonrpc", "2.0", "id", 7, "method", "tools/call",
                                "params", Map.of("name", "source_create", "arguments", Map.of(
                                        "id", "mcp_budget_src",
                                        "connector", "mysql",
                                        "mode", "snapshot",
                                        "config", Map.of(
                                                "host", "db.invalid",
                                                "port", 3306,
                                                "database", "orders",
                                                "username", "app",
                                                "password", "budget-secret-sentinel")))));
                assertThat(createdSrc.status()).isEqualTo(200);
                assertThat(authCommands(createdSrc)).isEqualTo(expectedAuthAfterTransform);
                Map<?, ?> srcResult = (Map<?, ?>) ((Map<?, ?>) createdSrc.body().get("result")).get("structuredContent");
                String srcHash = String.valueOf(srcResult.get("contentHash"));
                assertThat(srcHash).isNotBlank();
                var deletedSrc = mcpRequest(http, origin, writeToken,
                        Map.of("jsonrpc", "2.0", "id", 8, "method", "tools/call",
                                "params", Map.of("name", "source_delete", "arguments", Map.of(
                                        "id", "mcp_budget_src",
                                        "expectedContentHash", srcHash))));
                assertThat(deletedSrc.status()).isEqualTo(200);
                Map<?, ?> delEnvelope = (Map<?, ?>) deletedSrc.body().get("result");
                assertThat(delEnvelope.get("isError")).as(String.valueOf(deletedSrc.body())).isEqualTo(false);
                Map<?, ?> delContent = (Map<?, ?>) delEnvelope.get("structuredContent");
                assertThat(delContent.get("deleted")).isEqualTo(true);
                assertThat(delContent.get("kind")).isEqualTo("source");
                assertThat(authCommands(deletedSrc)).isEqualTo(expectedAuthAfterTransform);

                // 7. Revoking writeToken immediately causes 401 on POST /mcp.
                tokens.revoke(writeTokenId);
                var revokedCall = mcpRequest(http, origin, writeToken,
                        Map.of("jsonrpc", "2.0", "id", 5, "method", "ping"));
                assertThat(revokedCall.status()).isEqualTo(401);
            }

            // 8. Opt-out kill switch: tapstate.mcp.http.enabled=false closes /mcp and reports mcpHttpEnabled=false.
            try (var disabledApp = new SpringApplicationBuilder(Bootstrap.class)
                    .environment(isolatedEnvironment()).run(
                            "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR",
                            "--tapstate.store.mongo.uri=" + storage.configurationUri(),
                            "--tapstate.control.auth.jwt-secret=op-mcp-budget-fixture-signing-key",
                            "--tapstate.browser-auth.allow-insecure-loopback=true",
                            "--tapstate.mcp.http.enabled=false",
                            "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2",
                            "--tapstate.connectors.seed-dir=" + seeds,
                            "--tapstate.connectors.plugins-dir=" + directory.resolve("plugins"));
                 var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
                disabledApp.getBean(StorageRoot.class).runtime().business().orElseThrow().awaitAvailability();
                String origin = "http://127.0.0.1:" + ((WebServerApplicationContext) disabledApp).getWebServer().getPort();
                var browserLogin = rawRequest(http, origin, "POST", "/auth/browser/login", null,
                        Map.of("username", USERNAME, "password", PASSWORD),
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

    private static StandardEnvironment isolatedEnvironment() {
        var environment = new StandardEnvironment();
        environment.getPropertySources().remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
        environment.getPropertySources().remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
        return environment;
    }

    private static PreparedStorage prepareOnPremStorage(MongoDBContainer mongo) {
        String suffix = Long.toUnsignedString(System.nanoTime(), 16);
        String configUri = mongo.getReplicaSetUrl("op_mcp_budget_config_" + suffix);
        String cacheUri = mongo.getReplicaSetUrl("op_mcp_budget_cache_" + suffix);
        String masterUri = mongo.getReplicaSetUrl("op_mcp_budget_master_" + suffix);
        String configDb = new ConnectionString(configUri).getDatabase();
        String cacheDb = new ConnectionString(cacheUri).getDatabase();
        var setup = new StorageSetupScope("op-mcp-" + UUID.randomUUID(), "fixture-installation", "fixture-setup", 1);
        var cache = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, cacheUri, cacheDb, null);
        try (var configuration = MongoConfigurationBootstrap.prepare(
                new MongoConnectionSettings(configUri, null, Duration.ofSeconds(5)),
                setup.clusterId(), setup.installationId(), setup.operationId(), 1)) {
            var target = new SourceResource(StorageBinding.defaultSourceId(StorageBinding.Mode.OP), null, "mongodb",
                    Map.of("isUri", true, "uri", masterUri), null, null, null, null);
            var initial = configuration.bindings().commitWithFirstCache(setup, StorageBinding.Mode.OP, cache, target);
            try (var domain = MongoCacheDomain.connect(cache, Duration.ofSeconds(5), "op-mcp-budget-fixture")) {
                domain.prepareFirstAuth(initial.firstCreation().orElseThrow());
                domain.prepareInitialBusiness(initial.preparation(), () -> {});
            }
            configuration.bindings().complete(setup);
            configuration.firstAdmin().create(
                    configuration.firstAdmin().load().orElseThrow().scope(),
                    new User(USERNAME, new BCryptPasswordHasher().hash(PASSWORD), "admin"));
            return new PreparedStorage(configUri, configDb);
        }
    }

    record PreparedStorage(String configurationUri, String configurationDatabase) { }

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
