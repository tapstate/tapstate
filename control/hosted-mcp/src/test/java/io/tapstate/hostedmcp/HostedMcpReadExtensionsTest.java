package io.tapstate.hostedmcp;

import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import io.tapstate.control.core.ControlError;
import io.tapstate.mcpcore.McpResult;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class HostedMcpReadExtensionsTest {

    private static final KeyPair KEYS = keys();
    private static final String ISSUER = "https://cloud.example.test";
    private static final String CLUSTER = "cluster-ext";
    private static final AtomicReference<String> LAST_OPERATION = new AtomicReference<>();

    private static ServletWebServerApplicationContext application;
    private static int port;

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @BeforeAll
    static void start() {
        application = (ServletWebServerApplicationContext) SpringApplication.run(
                Application.class,
                "--server.port=0",
                "--spring.main.banner-mode=off");
        port = application.getWebServer().getPort();
    }

    @AfterAll
    static void stop() {
        if (application != null) {
            application.close();
        }
    }

    @Test
    void exposesExpandedReadOnlyCatalogUnderWorkloadReadAndLifecycleAndDeletesUnderWorkloadWrite() throws Exception {
        byte[] listBody = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}".getBytes(StandardCharsets.UTF_8);

        HttpResponse<String> readList = post(listBody,
                credential(listBody, "tools/list", null, List.of("workload:read")));
        assertThat(readList.statusCode()).isEqualTo(200);
        List<String> readNames = toolNames(readList);
        assertThat(readNames).hasSize(22)
                .contains(
                        "source_list", "source_get", "source_schema",
                        "connector_list", "connector_get", "connection_test_result",
                        "data_browser_collections", "data_browser_find", "data_browser_stats",
                        "pipeline_list", "pipeline_get", "pipeline_preview",
                        "pipeline_draft_list", "pipeline_draft_get", "pipeline_draft_preview",
                        "pipeline_start_checks", "pipeline_status", "pipeline_metrics",
                        "pipeline_snapshot", "pipeline_logs", "pipeline_metrics_history", "pipeline_explain")
                .doesNotContain(
                        "source_profile_list",
                        "source_create", "source_update", "source_delete", "source_discover_schema", "connection_test",
                        "pipeline_draft_create", "pipeline_draft_replace", "pipeline_draft_publish",
                        "pipeline_draft_delete", "pipeline_delete",
                        "pipeline_start", "pipeline_stop", "pipeline_pause", "pipeline_resume",
                        "artifact_apply", "artifact_delete");

        HttpResponse<String> writeList = post(listBody,
                credential(listBody, "tools/list", null, List.of("workload:read", "workload:write")));
        assertThat(writeList.statusCode()).isEqualTo(200);
        List<String> writeNames = toolNames(writeList);
        assertThat(writeNames).hasSize(36)
                .containsAll(readNames)
                .contains("source_create", "source_update", "source_delete", "source_discover_schema", "connection_test",
                        "pipeline_draft_create", "pipeline_draft_replace", "pipeline_draft_publish",
                        "pipeline_draft_delete", "pipeline_delete",
                        "pipeline_start", "pipeline_stop", "pipeline_pause", "pipeline_resume")
                .doesNotContain("source_profile_list", "artifact_apply", "artifact_delete");

        // Invoking expanded read-only tools succeeds under workload:read.
        for (Map.Entry<String, Map<String, Object>> entry : List.<Map.Entry<String, Map<String, Object>>>of(
                Map.entry("source_schema", Map.of("id", "orders")),
                Map.entry("connector_list", Map.of()),
                Map.entry("connection_test_result", Map.of("id", "orders")),
                Map.entry("data_browser_find", Map.of("sourceId", "orders", "collection", "users")),
                Map.entry("pipeline_preview", Map.of("pipelineId", "sync_orders", "rootLimit", 5)),
                Map.entry("pipeline_status", Map.of("id", "sync_orders")),
                Map.entry("pipeline_explain", Map.of("id", "sync_orders")))) {
            byte[] callBody = json.writeValueAsBytes(Map.of(
                    "jsonrpc", "2.0",
                    "id", 2,
                    "method", "tools/call",
                    "params", Map.of("name", entry.getKey(), "arguments", entry.getValue())));
            HttpResponse<String> callResp = post(callBody,
                    credential(callBody, "tools/call", entry.getKey(), List.of("workload:read")));
            assertThat(callResp.statusCode()).as(entry.getKey()).isEqualTo(200);
            JsonNode result = json.readTree(callResp.body()).path("result");
            assertThat(result.path("isError").asBoolean()).as(entry.getKey()).isFalse();
            assertThat(result.path("structuredContent").path("operation").asString()).isEqualTo(LAST_OPERATION.get());
        }

        // Write extensions (probes, lifecycle, and conditional deletes) require workload:write
        // (403 insufficient_scope under workload:read, 200 under workload:write).
        String hash = "a".repeat(64);
        for (Map.Entry<String, Map<String, Object>> entry : List.<Map.Entry<String, Map<String, Object>>>of(
                Map.entry("source_discover_schema", Map.of("id", "orders")),
                Map.entry("connection_test", Map.of(
                        "id", "orders", "connectorId", "mysql", "settings", Map.of("host", "db.example"))),
                Map.entry("source_delete", Map.of("id", "orders", "expectedContentHash", hash)),
                Map.entry("pipeline_delete", Map.of("id", "sync_orders", "expectedContentHash", hash,
                        "expectedDraftRevision", 2)),
                Map.entry("pipeline_draft_delete", Map.of("pipelineId", "sync_orders", "expectedRevision", 2)),
                Map.entry("pipeline_start", Map.of("id", "sync_orders")),
                Map.entry("pipeline_stop", Map.of("id", "sync_orders", "purgeState", false)),
                Map.entry("pipeline_pause", Map.of("id", "sync_orders")),
                Map.entry("pipeline_resume", Map.of("id", "sync_orders")))) {
            byte[] callBody = json.writeValueAsBytes(Map.of(
                    "jsonrpc", "2.0",
                    "id", 5,
                    "method", "tools/call",
                    "params", Map.of("name", entry.getKey(), "arguments", entry.getValue())));
            HttpResponse<String> readDenied = post(callBody,
                    credential(callBody, "tools/call", entry.getKey(), List.of("workload:read")));
            assertThat(readDenied.statusCode()).as(entry.getKey()).isEqualTo(403);
            assertThat(readDenied.headers().firstValue("WWW-Authenticate"))
                    .contains("Bearer error=\"insufficient_scope\", scope=\"workload:read workload:write\"");

            HttpResponse<String> writeOk = post(callBody,
                    credential(callBody, "tools/call", entry.getKey(), List.of("workload:read", "workload:write")));
            assertThat(writeOk.statusCode()).as(entry.getKey()).isEqualTo(200);
            JsonNode result = json.readTree(writeOk.body()).path("result");
            assertThat(result.path("isError").asBoolean()).as(entry.getKey()).isFalse();
            assertThat(result.path("structuredContent").path("operation").asString()).isEqualTo(LAST_OPERATION.get());
        }

        // Raw YAML artifact verbs and removed source_profile_list remain strictly closed (400).
        for (String closedTool : List.of("source_profile_list", "artifact_apply", "artifact_delete")) {
            byte[] callBody = json.writeValueAsBytes(Map.of(
                    "jsonrpc", "2.0",
                    "id", 3,
                    "method", "tools/call",
                    "params", Map.of("name", closedTool, "arguments", Map.of())));
            HttpResponse<String> refused = post(callBody,
                    credential(callBody, "tools/call", closedTool, List.of("workload:read", "workload:write")));
            assertThat(refused.statusCode()).as(closedTool).isEqualTo(400);
        }

        // pipeline_start confirmation refusal preserves startChecks and decisionsApplied while still scrubbing extra fields.
        byte[] startRefusalBody = json.writeValueAsBytes(Map.of(
                "jsonrpc", "2.0",
                "id", 7,
                "method", "tools/call",
                "params", Map.of("name", "pipeline_start", "arguments", Map.of("id", "needs-confirm"))));
        HttpResponse<String> startRefusalResp = post(startRefusalBody,
                credential(startRefusalBody, "tools/call", "pipeline_start",
                        List.of("workload:read", "workload:write")));
        assertThat(startRefusalResp.statusCode()).isEqualTo(200);
        JsonNode startRefusal = json.readTree(startRefusalResp.body()).path("result");
        assertThat(startRefusal.path("isError").asBoolean()).isTrue();
        assertThat(startRefusal.path("structuredContent").path("code").asString())
                .isEqualTo("lifecycle.start-needs-confirmation");
        assertThat(startRefusal.path("structuredContent").path("startChecks").path("outcome").asString())
                .isEqualTo("NEEDS_CONFIRMATION");
        assertThat(startRefusal.path("structuredContent").path("startChecks").path("findings")).hasSize(1);
        assertThat(startRefusal.path("structuredContent").path("decisionsApplied")).hasSize(1);
        assertThat(startRefusalResp.body())
                .doesNotContain("secret-extra-field", "uri-leak-secret", "bearer-leak-secret",
                        "leaked-extra-in-start-checks", "leaked-extra-in-decision");

        // Error from other write extensions is scrubbed to safe coded fields only (including stripping startChecks).
        byte[] writeErrBody = json.writeValueAsBytes(Map.of(
                "jsonrpc", "2.0",
                "id", 6,
                "method", "tools/call",
                "params", Map.of("name", "source_discover_schema", "arguments", Map.of("id", "trigger-error"))));
        HttpResponse<String> writeErrResp = post(writeErrBody,
                credential(writeErrBody, "tools/call", "source_discover_schema",
                        List.of("workload:read", "workload:write")));
        assertThat(writeErrResp.statusCode()).isEqualTo(200);
        assertThat(json.readTree(writeErrResp.body()).path("result").path("isError").asBoolean()).isTrue();
        assertThat(writeErrResp.body()).doesNotContain("secret-extra-field", "startChecks");

        // Error from read extension is scrubbed to safe coded fields only.
        byte[] errorBody = json.writeValueAsBytes(Map.of(
                "jsonrpc", "2.0",
                "id", 4,
                "method", "tools/call",
                "params", Map.of("name", "source_schema", "arguments", Map.of("id", "trigger-error"))));
        HttpResponse<String> errorResp = post(errorBody,
                credential(errorBody, "tools/call", "source_schema", List.of("workload:read")));
        assertThat(errorResp.statusCode()).isEqualTo(200);
        JsonNode errorResult = json.readTree(errorResp.body()).path("result");
        assertThat(errorResult.path("isError").asBoolean()).isTrue();
        assertThat(errorResult.path("structuredContent").path("code").asString())
                .isEqualTo(ControlError.MALFORMED_REQUEST.code());
        assertThat(errorResp.body()).doesNotContain("secret-extra-field");
    }

    private List<String> toolNames(HttpResponse<String> response) {
        List<String> names = new ArrayList<>();
        for (JsonNode tool : json.readTree(response.body()).path("result").path("tools")) {
            names.add(tool.path("name").asString());
        }
        return names;
    }

    private HttpResponse<String> post(byte[] body, String token) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/mcp"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .header("Authorization", "Bearer " + token)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String credential(byte[] body, String method, String tool, List<String> scopes) throws Exception {
        Instant now = Instant.now();
        JWTClaimsSet.Builder claims = new JWTClaimsSet.Builder()
                .issuer(ISSUER)
                .subject("user-ext")
                .audience("urn:tapstate:cloud:mcp:cluster:" + CLUSTER)
                .jwtID("call-ext")
                .issueTime(Date.from(now.minusSeconds(1)))
                .expirationTime(Date.from(now.plusSeconds(20)))
                .claim("org_id", "org-ext")
                .claim("cluster_id", CLUSTER)
                .claim("profile", HostedMcpCredentialVerifier.PROFILE)
                .claim("scope", scopes)
                .claim("mcp_method", method)
                .claim("body_sha256", HostedMcpCredentialVerifier.digest(body));
        if (tool != null) {
            claims.claim("mcp_tool", tool);
        }
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256)
                .type(new JOSEObjectType("tapstate-mcp+jwt"))
                .keyID("ext-key")
                .build(), claims.build());
        jwt.sign(new RSASSASigner((RSAPrivateKey) KEYS.getPrivate()));
        return jwt.serialize();
    }

    private static KeyPair keys() {
        try {
            KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
            generator.initialize(2048);
            return generator.generateKeyPair();
        } catch (java.security.GeneralSecurityException failure) {
            throw new IllegalStateException(failure);
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @Import(HostedMcpConfiguration.class)
    static class Application {

        @Bean
        HostedMcpTrust trust() {
            return new HostedMcpTrust(CLUSTER, ISSUER, URI.create(ISSUER + "/v1/api/jwks.json"));
        }

        @Bean
        @Primary
        HostedMcpCredentialVerifier verifier(HostedMcpTrust trust) {
            NimbusJwtDecoder decoder = NimbusJwtDecoder.withPublicKey((RSAPublicKey) KEYS.getPublic())
                    .validateType(false)
                    .build();
            decoder.setJwtValidator(jwt -> org.springframework.security.oauth2.core.OAuth2TokenValidatorResult.success());
            return new HostedMcpCredentialVerifier(trust, decoder, Clock.systemUTC());
        }

        @Bean
        HostedMcpAccess access() {
            return (verified, operation, arguments) -> Map.of("items", List.of());
        }

        @Bean
        HostedMcpReadExtensions readExtensions() {
            return (verified, operation, arguments) -> {
                LAST_OPERATION.set(operation.id());
                if ("trigger-error".equals(arguments.get("id"))) {
                    return new McpResult(true, Map.of(
                            "code", ControlError.MALFORMED_REQUEST.code(),
                            "message", "Source schema is unavailable",
                            "rawDetail", "secret-extra-field"));
                }
                return McpResult.success(Map.of("operation", operation.id(), "subject", verified.subject()));
            };
        }

        @Bean
        HostedMcpWriteExtensions writeExtensions() {
            return (verified, operation, arguments) -> {
                LAST_OPERATION.set(operation.id());
                if ("needs-confirm".equals(arguments.get("id"))) {
                    return new McpResult(true, Map.of(
                            "code", "lifecycle.start-needs-confirmation",
                            "message", "Confirmation required before start",
                            "status", 409,
                            "startChecks", Map.of(
                                    "outcome", "NEEDS_CONFIRMATION",
                                    "contentHash", "a".repeat(64),
                                    "findings", List.of(Map.of(
                                            "key", "target-not-empty/tgt/orders",
                                            "check", "target-not-empty",
                                            "params", Map.of(
                                                    "rows", 42,
                                                    "reason", "auth failed for mongodb://admin:uri-leak-secret@db.internal:27017/shop Authorization: Bearer bearer-leak-secret"),
                                            "message", "Target probe failed: mongodb://admin:uri-leak-secret@db.internal:27017/shop")),
                                    "rawSecret", "leaked-extra-in-start-checks"),
                            "decisionsApplied", List.of(Map.of(
                                    "finding", "f1",
                                    "action", "keep",
                                    "rawSecret", "leaked-extra-in-decision")),
                            "rawDetail", "secret-extra-field"));
                }
                if ("trigger-error".equals(arguments.get("id"))) {
                    return new McpResult(true, Map.of(
                            "code", ControlError.MALFORMED_REQUEST.code(),
                            "message", "Schema discovery refused",
                            "startChecks", Map.of("outcome", "IGNORED"),
                            "rawDetail", "secret-extra-field"));
                }
                return McpResult.success(Map.of("operation", operation.id(), "subject", verified.subject()));
            };
        }
    }
}
