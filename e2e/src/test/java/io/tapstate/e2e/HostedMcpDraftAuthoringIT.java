package io.tapstate.e2e;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.control.core.SourceError;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.testsupport.RequiresCloudReleaseInputs;
import io.tapstate.testsupport.RequiresDocker;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/** The declarative specification vocabulary cannot mint byte-bound hosted MCP request credentials over HTTPS JWKS. */
@RequiresDocker
@RequiresCloudReleaseInputs
class HostedMcpDraftAuthoringIT {
    private static final String KID = "hosted-mcp-e2e-key";
    private static final String MACHINE_TOKEN = "controlled-hosted-mcp-sdk-token";
    private static final String ORGANIZATION = "123456789012345678901235";
    private static final String USER = "pilot-operator";
    private static final String SECRET_HOST = "pilot-orders-db.internal.invalid";
    private static final String SECRET_PASSWORD = "pilot-orders-secret-sentinel";
    private static final String EXCHANGE_CODE = "hosted-console-exchange-code";

    @TempDir
    Path temp;

    @Test
    void hostedCredentialsEnforceScopesAuthorSnapshotDraftsAndPublishStoppedPipelines()
            throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        KeyPair jwksKeys = generator.generateKeyPair();
        TlsMaterial tls = createLocalhostTls(temp);

        var executor = Executors.newFixedThreadPool(4);
        var cloud = HttpsServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        cloud.setHttpsConfigurator(new HttpsConfigurator(tls.serverContext()));
        cloud.setExecutor(executor);

        try (PreparedNativeStore storage = PreparedNativeStore.createCloud()) {
            String clusterId = storage.clusterId();
            String issuer = "https://127.0.0.1:" + cloud.getAddress().getPort();
            configureCloudProvider(cloud, jwksKeys, issuer, clusterId);
            cloud.start();

            List<String> jvmOptions = List.of(
                    "-Xmx768m",
                    "-XX:ActiveProcessorCount=2",
                    "-Djavax.net.ssl.trustStore=" + tls.keystorePath(),
                    "-Djavax.net.ssl.trustStorePassword=fixture-only",
                    "-Djavax.net.ssl.trustStoreType=PKCS12");
            List<String> arguments = List.of(
                    "--tapstate.cluster.id=" + clusterId,
                    "--tapstate.hz.member-port=0",
                    "--tapstate.hz.jet.cooperative-thread-count=2",
                    "--tapstate.cloud.base-url=" + issuer,
                    "--tapstate.cloud.token=" + MACHINE_TOKEN,
                    "--tapstate.cloud.atlas-uri=" + storage.configurationUri(),
                    "--tapstate.cloud.cluster-id=" + clusterId,
                    "--tapstate.connectors.seed-dir=" + AtlasRuntime.seedDirectory(),
                    "--tapstate.cloud.mcp.enabled=true",
                    "--SDK_STATUS_SENDER_ENABLED=false");

            try (RealProcessServer server = RealProcessServer.startPreparedInJvm(
                    storage.configurationUri(), jvmOptions, ignoredPort -> arguments);
                    HttpClient http = HttpClient.newBuilder()
                            .followRedirects(HttpClient.Redirect.NEVER)
                            .build()) {
                server.awaitReady();
                ControlPlane control = new ControlPlane(server.baseUrl());
                String cookie = control.exchangeCloudCode(EXCHANGE_CODE);
                storage.awaitBusiness(control);
                URI mcpUri = server.baseUrl().resolve("/mcp");

                // 1. Authenticated tool discovery exposes scoped read and write catalogs without session headers.
                byte[] listBody = JsonWriter.write(Map.of(
                        "jsonrpc", "2.0", "id", 1, "method", "tools/list")).getBytes(StandardCharsets.UTF_8);
                var readToolsList = postMcp(http, mcpUri, listBody,
                        hostedToken(jwksKeys, issuer, clusterId, listBody, "tools/list", null,
                                List.of("workload:read")));
                assertThat(readToolsList.statusCode()).as(readToolsList.body()).isEqualTo(200);
                assertThat(readToolsList.headers().firstValue("Mcp-Session-Id")).isEmpty();
                assertThat(readToolsList.body()).doesNotContain(SECRET_PASSWORD, "source_profile_list");
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> listedReadTools = (List<Map<String, Object>>)
                        ((Map<?, ?>) ((Map<?, ?>) JsonReader.parse(readToolsList.body())).get("result")).get("tools");
                assertThat(listedReadTools).extracting(tool -> (String) tool.get("name"))
                        .containsExactlyInAnyOrder(
                                "source_list", "source_get", "source_schema",
                                "connector_list", "connector_get", "connection_test_result",
                                "data_browser_collections", "data_browser_find", "data_browser_stats",
                                "pipeline_list", "pipeline_get", "pipeline_preview",
                                "pipeline_draft_list", "pipeline_draft_get", "pipeline_draft_preview",
                                "pipeline_start_checks", "pipeline_status", "pipeline_metrics",
                                "pipeline_snapshot", "pipeline_logs", "pipeline_metrics_history", "pipeline_explain");

                var writeToolsList = postMcp(http, mcpUri, listBody,
                        hostedToken(jwksKeys, issuer, clusterId, listBody, "tools/list", null,
                                List.of("workload:read", "workload:write")));
                assertThat(writeToolsList.statusCode()).as(writeToolsList.body()).isEqualTo(200);
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> listedWriteTools = (List<Map<String, Object>>)
                        ((Map<?, ?>) ((Map<?, ?>) JsonReader.parse(writeToolsList.body())).get("result")).get("tools");
                assertThat(listedWriteTools).extracting(tool -> (String) tool.get("name"))
                        .contains("source_create", "source_update", "source_delete", "source_discover_schema",
                                "connection_test",
                                "pipeline_draft_create", "pipeline_draft_replace", "pipeline_draft_publish",
                                "pipeline_draft_delete", "pipeline_delete",
                                "pipeline_start", "pipeline_stop", "pipeline_pause", "pipeline_resume")
                        .doesNotContain("source_profile_list", "artifact_apply", "artifact_delete");

                Map<String, Object> directConfig = Map.of(
                        "host", SECRET_HOST,
                        "port", 3306,
                        "database", "orders",
                        "username", "pilot",
                        "password", SECRET_PASSWORD);

                // 2. Read-only grants are challenged with HTTP 403 insufficient_scope on hosted write tools.
                var readDenied = callTool(http, mcpUri, jwksKeys, issuer, clusterId,
                        "source_create", Map.of("id", "crm_orders", "connector", "mysql", "config", directConfig),
                        List.of("workload:read"));
                assertThat(readDenied.statusCode()).isEqualTo(403);
                assertThat(readDenied.headers().firstValue("WWW-Authenticate"))
                        .contains("Bearer error=\"insufficient_scope\", scope=\"workload:read workload:write\"");

                // 3. Explicit write scope creates a Source directly from Web-form parameters without exposing secrets,
                //    and preserves the existing artifact on duplicate IDs.
                var sourceCreated = callTool(http, mcpUri, jwksKeys, issuer, clusterId,
                        "source_create",
                        Map.of("id", "crm_orders", "connector", "mysql", "mode", "cdc",
                                "metadata", Map.of("description", "Pilot orders"),
                                "config", directConfig),
                        List.of("workload:read", "workload:write"));
                assertThat(sourceCreated.statusCode()).as(sourceCreated.body()).isEqualTo(200);
                assertThat(sourceCreated.body()).doesNotContain(SECRET_PASSWORD);
                assertThat(isToolError(sourceCreated.body())).as(sourceCreated.body()).isFalse();
                @SuppressWarnings("unchecked")
                Map<String, Object> sourceResult = (Map<String, Object>) structuredContent(sourceCreated.body());
                assertThat(sourceResult)
                        .containsEntry("id", "crm_orders")
                        .containsEntry("mode", "cdc")
                        .containsEntry("configuredSecrets", List.of("password"));
                String originalSourceHash = (String) sourceResult.get("contentHash");
                assertThat(originalSourceHash).isNotBlank();

                var duplicateSource = callTool(http, mcpUri, jwksKeys, issuer, clusterId,
                        "source_create",
                        Map.of("id", "crm_orders", "connector", "mysql",
                                "metadata", Map.of("description", "Overwrite"),
                                "config", directConfig),
                        List.of("workload:read", "workload:write"));
                assertThat(isToolError(duplicateSource.body())).as(duplicateSource.body()).isTrue();
                @SuppressWarnings("unchecked")
                Map<String, Object> duplicateError = (Map<String, Object>) structuredContent(duplicateSource.body());
                assertThat(duplicateError).containsEntry("code", SourceError.ALREADY_EXISTS.code());
                assertThat(control.artifact("crm_orders")).isPresent().get()
                        .extracting(ControlPlane.StoredArtifact::contentHash)
                        .isEqualTo(originalSourceHash);

                var sourceFetched = callTool(http, mcpUri, jwksKeys, issuer, clusterId,
                        "source_get", Map.of("id", "crm_orders"), List.of("workload:read"));
                assertThat(isToolError(sourceFetched.body())).as(sourceFetched.body()).isFalse();
                assertThat(sourceFetched.body()).doesNotContain(SECRET_PASSWORD);

                var sourceUpdated = callTool(http, mcpUri, jwksKeys, issuer, clusterId,
                        "source_update",
                        Map.of("id", "crm_orders", "expectedContentHash", originalSourceHash,
                                "metadata", Map.of("description", "Pilot orders scoped"),
                                "tables", List.of(Map.of("type", "spec", "name", "orders", "pk", List.of("id")))),
                        List.of("workload:read", "workload:write"));
                assertThat(isToolError(sourceUpdated.body())).as(sourceUpdated.body()).isFalse();
                assertThat(sourceUpdated.body()).doesNotContain(SECRET_PASSWORD);
                @SuppressWarnings("unchecked")
                Map<String, Object> updatedSourceResult = (Map<String, Object>) structuredContent(sourceUpdated.body());
                String updatedSourceHash = (String) updatedSourceResult.get("contentHash");
                assertThat(updatedSourceHash).isNotBlank().isNotEqualTo(originalSourceHash);
                assertThat(control.artifact("crm_orders")).isPresent().get()
                        .extracting(ControlPlane.StoredArtifact::contentHash)
                        .isEqualTo(updatedSourceHash);

                // 4. Draft-first Pipeline authoring enforces revision CAS and supports conditional 304 checks.
                Map<String, Object> graphV1 = Map.of(
                        "nodes", List.of(
                                Map.of("id", "source-orders", "type", "source", "sourceId", "crm_orders",
                                        "table", "orders", "config", Map.of(), "metadata", Map.of()),
                                Map.of("id", "orders-view", "type", "view",
                                        "config", Map.of("primaryKey", "id", "writeMode", "upsert"),
                                        "metadata", Map.of("viewId", "orders_view"))),
                        "edges", List.of(Map.of("id", "e1", "source", "source-orders", "target", "orders-view")));
                var draftCreated = callTool(http, mcpUri, jwksKeys, issuer, clusterId,
                        "pipeline_draft_create",
                        Map.of("pipelineId", "orders_sync", "mode", "dag", "name", "Orders Sync",
                                "description", "Initial draft", "graph", graphV1),
                        List.of("workload:read", "workload:write"));
                assertThat(isToolError(draftCreated.body())).as(draftCreated.body()).isFalse();
                @SuppressWarnings("unchecked")
                Map<String, Object> createdDraft = (Map<String, Object>) structuredContent(draftCreated.body());
                assertThat(((Number) createdDraft.get("revision")).longValue()).isEqualTo(1L);
                assertThat(createdDraft).containsEntry("consolePath", "/pipelines/orders_sync/build");

                var draftReplaced = callTool(http, mcpUri, jwksKeys, issuer, clusterId,
                        "pipeline_draft_replace",
                        Map.of("pipelineId", "orders_sync", "expectedRevision", 1, "mode", "dag",
                                "name", "Orders Sync v2", "description", "Reviewed draft", "graph", graphV1),
                        List.of("workload:read", "workload:write"));
                assertThat(isToolError(draftReplaced.body())).as(draftReplaced.body()).isFalse();
                assertThat(((Number) structuredContent(draftReplaced.body()).get("revision")).longValue())
                        .isEqualTo(2L);

                var staleReplace = callTool(http, mcpUri, jwksKeys, issuer, clusterId,
                        "pipeline_draft_replace",
                        Map.of("pipelineId", "orders_sync", "expectedRevision", 1, "mode", "dag",
                                "name", "Stale edit", "graph", graphV1),
                        List.of("workload:read", "workload:write"));
                assertThat(isToolError(staleReplace.body())).as(staleReplace.body()).isTrue();
                @SuppressWarnings("unchecked")
                Map<String, Object> staleError = (Map<String, Object>) structuredContent(staleReplace.body());
                assertThat(staleError).containsEntry("code", PipelineDraftError.REVISION_CONFLICT.code());
                assertThat(control.pipelineDraft("orders_sync")).isPresent().get().satisfies(stored -> {
                    assertThat(((Number) stored.get("revision")).longValue()).isEqualTo(2L);
                    assertThat(stored).containsEntry("name", "Orders Sync v2");
                });

                // 5. Console session verifies conditional If-None-Match 304 Not Modified on the stored revision.
                var conditionalProbe = HttpRequest.newBuilder(server.baseUrl().resolve("/api/pipelines/orders_sync/draft"))
                        .timeout(Duration.ofSeconds(15))
                        .header("Cookie", cookie)
                        .header("Origin", server.baseUrl().toString())
                        .header("If-None-Match", "\"2\"")
                        .GET().build();
                var notModified = http.send(conditionalProbe, HttpResponse.BodyHandlers.ofString());
                assertThat(notModified.statusCode()).as(notModified.body()).isEqualTo(304);
                assertThat(notModified.headers().firstValue("ETag")).contains("\"2\"");
                assertThat(notModified.headers().firstValue("Cache-Control")).get().asString()
                        .contains("no-store", "no-transform");
                assertThat(notModified.body()).isEmpty();

                // 6. Read-only preview compiles the draft DSL, and explicit publication produces a stopped Pipeline.
                var previewed = callTool(http, mcpUri, jwksKeys, issuer, clusterId,
                        "pipeline_draft_preview",
                        Map.of("pipelineId", "orders_sync", "revision", 2),
                        List.of("workload:read"));
                assertThat(isToolError(previewed.body())).as(previewed.body()).isFalse();
                assertThat(String.valueOf(structuredContent(previewed.body()).get("dsl")))
                        .contains("kind: pipeline", "id: orders_sync", "- id: crm_orders");

                var published = callTool(http, mcpUri, jwksKeys, issuer, clusterId,
                        "pipeline_draft_publish",
                        Map.of("pipelineId", "orders_sync", "revision", 2),
                        List.of("workload:read", "workload:write"));
                assertThat(isToolError(published.body())).as(published.body()).isFalse();
                @SuppressWarnings("unchecked")
                Map<String, Object> publishedContent = (Map<String, Object>) structuredContent(published.body());
                assertThat(publishedContent)
                        .containsEntry("published", Boolean.TRUE)
                        .containsEntry("state", "stopped");
                String publishedHash = (String) publishedContent.get("artifactHash");
                assertThat(publishedHash).isNotBlank();
                assertThat(control.artifact("orders_sync")).isPresent().get()
                        .extracting(ControlPlane.StoredArtifact::contentHash)
                        .isEqualTo(publishedHash);

                String publishedEtag = "\"2:2:" + publishedHash + "\"";
                var postPublishRevalidate = http.send(conditionalProbe, HttpResponse.BodyHandlers.ofString());
                assertThat(postPublishRevalidate.statusCode()).as(postPublishRevalidate.body()).isEqualTo(200);
                assertThat(postPublishRevalidate.headers().firstValue("ETag")).contains(publishedEtag);
                @SuppressWarnings("unchecked")
                Map<String, Object> refreshedDraft = (Map<String, Object>) JsonReader.parse(postPublishRevalidate.body());
                assertThat(((Number) refreshedDraft.get("publishedDraftRevision")).longValue()).isEqualTo(2L);
                assertThat(refreshedDraft).containsEntry("publishedArtifactHash", publishedHash);

                var postPublishNotModified = http.send(
                        HttpRequest.newBuilder(server.baseUrl().resolve("/api/pipelines/orders_sync/draft"))
                                .timeout(Duration.ofSeconds(15))
                                .header("Cookie", cookie)
                                .header("Origin", server.baseUrl().toString())
                                .header("If-None-Match", publishedEtag)
                                .GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(postPublishNotModified.statusCode()).as(postPublishNotModified.body()).isEqualTo(304);
                assertThat(postPublishNotModified.headers().firstValue("ETag")).contains(publishedEtag);

                var listProbe = HttpRequest.newBuilder(server.baseUrl().resolve("/api/pipelines"))
                        .timeout(Duration.ofSeconds(15))
                        .header("Cookie", cookie)
                        .header("Origin", server.baseUrl().toString())
                        .GET().build();
                var listResponse = http.send(listProbe, HttpResponse.BodyHandlers.ofString());
                assertThat(listResponse.statusCode()).as(listResponse.body()).isEqualTo(200);
                List<?> items = (List<?>) ((Map<?, ?>) JsonReader.parse(listResponse.body())).get("items");
                @SuppressWarnings("unchecked")
                Map<String, Object> ordersItem = items.stream()
                        .map(item -> (Map<String, Object>) item)
                        .filter(item -> "orders_sync".equals(item.get("id")))
                        .findFirst()
                        .orElseThrow();
                assertThat(ordersItem).containsEntry("contentHash", publishedHash);
                @SuppressWarnings("unchecked")
                Map<String, Object> lifecycleStatus = (Map<String, Object>) ordersItem.get("status");
                assertThat(lifecycleStatus).doesNotContainEntry("desiredState", "RUNNING");
            }
        } finally {
            cloud.stop(0);
            executor.shutdownNow();
        }
    }

    private static HttpResponse<String> callTool(HttpClient http, URI mcpUri, KeyPair keys, String issuer,
            String clusterId, String toolName, Map<String, Object> arguments, List<String> scopes)
            throws IOException, InterruptedException {
        byte[] body = JsonWriter.write(Map.of(
                "jsonrpc", "2.0",
                "id", 2,
                "method", "tools/call",
                "params", Map.of("name", toolName, "arguments", arguments))).getBytes(StandardCharsets.UTF_8);
        String token = hostedToken(keys, issuer, clusterId, body, "tools/call", toolName, scopes);
        return postMcp(http, mcpUri, body, token);
    }

    private static HttpResponse<String> postMcp(HttpClient http, URI mcpUri, byte[] body, String token)
            throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(mcpUri)
                .timeout(Duration.ofSeconds(15))
                .header("Authorization", "Bearer " + token)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static Map<?, ?> structuredContent(String body) {
        Map<?, ?> root = (Map<?, ?>) JsonReader.parse(body);
        Map<?, ?> result = (Map<?, ?>) root.get("result");
        return (Map<?, ?>) result.get("structuredContent");
    }

    private static boolean isToolError(String body) {
        Map<?, ?> root = (Map<?, ?>) JsonReader.parse(body);
        Map<?, ?> result = (Map<?, ?>) root.get("result");
        return Boolean.TRUE.equals(result.get("isError"));
    }

    private static void configureCloudProvider(HttpsServer cloud, KeyPair keys, String issuer, String clusterId) {
        cloud.createContext("/v1/api/jwks.json", exchange -> {
            RSAPublicKey key = (RSAPublicKey) keys.getPublic();
            respond(exchange, 200, Map.of("keys", List.of(Map.of(
                    "kty", "RSA", "kid", KID, "use", "sig", "alg", "RS256",
                    "n", base64Url(unsigned(key.getModulus().toByteArray())),
                    "e", base64Url(unsigned(key.getPublicExponent().toByteArray()))))));
        });
        cloud.createContext("/v1/api/auth/exchange", exchange -> {
            Map<?, ?> body = (Map<?, ?>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            if (!"POST".equals(exchange.getRequestMethod())
                    || !MACHINE_TOKEN.equals(exchange.getRequestHeaders().getFirst("X-Cluster-Identity-Secret"))
                    || !clusterId.equals(body.get("clusterId"))
                    || !EXCHANGE_CODE.equals(body.get("exchangeCode"))) {
                respond(exchange, 401, Map.of("code", "exchange.code-consumed"));
                return;
            }
            String jti = UUID.randomUUID().toString();
            Instant expires = Instant.now().plusSeconds(900);
            String jwt = signJwt(keys, Map.of("alg", "RS256", "kid", KID), Map.of(
                    "iss", issuer, "sub", "pilot-operator@example.test", "aud", List.of("127.0.0.1"),
                    "iat", Instant.now().getEpochSecond(), "exp", expires.getEpochSecond(), "jti", jti,
                    "user_id", USER, "org_id", ORGANIZATION, "cluster_id", clusterId,
                    "scope", List.of("workload:read", "workload:write")));
            respond(exchange, 200, Map.of("opId", "hosted-e2e-exchange", "code", "ok", "msg", "ok", "data", Map.of(
                    "jwt", jwt, "expiresAt", expires.toString(), "jti", jti,
                    "userEmail", "pilot-operator@example.test", "orgId", ORGANIZATION, "clusterId", clusterId,
                    "organizationName", "Pilot Organization", "clusterName", "Pilot Cluster",
                    "region", "ap-southeast-1")));
        });
        cloud.createContext("/v1/api/clusters/" + clusterId + "/egress-address", exchange ->
                respond(exchange, 200, Map.of("code", "ok", "data", Map.of(
                        "organizationId", ORGANIZATION, "clusterId", clusterId,
                        "egressAddressStatus", "DYNAMIC"))));
        cloud.createContext("/v1/api/clusters/" + clusterId + "/events", exchange -> {
            Map<?, ?> body = (Map<?, ?>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            respond(exchange, 200, Map.of("code", "ok", "data", Map.of(
                    "id", "123456789012345678901234", "orgId", ORGANIZATION, "source", "cluster",
                    "type", String.valueOf(body.get("type")), "schemaVersion", 1,
                    "dedupeKey", String.valueOf(body.get("dedupeKey")),
                    "payload", Map.of("clusterId", clusterId))));
        });
    }

    private static String hostedToken(KeyPair keys, String issuer, String clusterId, byte[] body,
            String mcpMethod, String mcpTool, List<String> scopes) {
        Instant now = Instant.now();
        Map<String, Object> claims = new LinkedHashMap<>();
        claims.put("iss", issuer);
        claims.put("sub", USER);
        claims.put("aud", List.of("urn:tapstate:cloud:mcp:cluster:" + clusterId));
        claims.put("iat", now.minusSeconds(1).getEpochSecond());
        claims.put("exp", now.plusSeconds(20).getEpochSecond());
        claims.put("jti", "call-" + UUID.randomUUID());
        claims.put("profile", "tapstate-hosted-v1");
        claims.put("org_id", ORGANIZATION);
        claims.put("cluster_id", clusterId);
        claims.put("scope", scopes);
        claims.put("mcp_method", mcpMethod);
        if (mcpTool != null) {
            claims.put("mcp_tool", mcpTool);
        }
        claims.put("body_sha256", sha256Hex(body));
        return signJwt(keys, Map.of("typ", "tapstate-mcp+jwt", "alg", "RS256", "kid", KID), claims);
    }

    private static String signJwt(KeyPair keys, Map<String, Object> header, Map<String, Object> claims) {
        String encodedHeader = base64Url(JsonWriter.write(header).getBytes(StandardCharsets.UTF_8));
        String encodedPayload = base64Url(JsonWriter.write(claims).getBytes(StandardCharsets.UTF_8));
        String unsigned = encodedHeader + "." + encodedPayload;
        try {
            Signature signature = Signature.getInstance("SHA256withRSA");
            signature.initSign(keys.getPrivate());
            signature.update(unsigned.getBytes(StandardCharsets.US_ASCII));
            return unsigned + "." + base64Url(signature.sign());
        } catch (GeneralSecurityException failure) {
            throw new AssertionError("failed to sign fixture JWT", failure);
        }
    }

    private static String sha256Hex(byte[] body) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body));
        } catch (GeneralSecurityException unavailable) {
            throw new IllegalStateException("SHA-256 is unavailable", unavailable);
        }
    }

    private static TlsMaterial createLocalhostTls(Path temp) throws Exception {
        Path keystorePath = temp.resolve("localhost-https.p12");
        Process process = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
                "-genkeypair", "-alias", "fixture", "-keyalg", "RSA", "-keysize", "2048",
                "-validity", "2", "-dname", "CN=127.0.0.1",
                "-ext", "SAN=ip:127.0.0.1,dns:localhost", "-ext", "bc=ca:true",
                "-storetype", "PKCS12", "-keystore", keystorePath.toString(),
                "-storepass", "fixture-only", "-keypass", "fixture-only", "-noprompt")
                .redirectErrorStream(true)
                .redirectOutput(temp.resolve("keytool.log").toFile())
                .start();
        if (!process.waitFor(10, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("fixture certificate generation timed out");
        }
        assertThat(process.exitValue()).isZero();

        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try (var input = Files.newInputStream(keystorePath)) {
            keyStore.load(input, "fixture-only".toCharArray());
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, "fixture-only".toCharArray());
        SSLContext serverContext = SSLContext.getInstance("TLS");
        serverContext.init(kmf.getKeyManagers(), null, null);
        return new TlsMaterial(keystorePath, serverContext);
    }

    private static byte[] unsigned(byte[] value) {
        return value.length > 1 && value[0] == 0 ? Arrays.copyOfRange(value, 1, value.length) : value;
    }

    private static String base64Url(byte[] value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value);
    }

    private static void respond(HttpExchange exchange, int status, Map<String, ?> body) throws IOException {
        byte[] bytes = JsonWriter.write(body).getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (var output = exchange.getResponseBody()) {
            output.write(bytes);
        } finally {
            exchange.close();
        }
    }

    private record TlsMaterial(Path keystorePath, SSLContext serverContext) {
    }
}
