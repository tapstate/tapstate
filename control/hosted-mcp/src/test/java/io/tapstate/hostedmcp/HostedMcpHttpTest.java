package io.tapstate.hostedmcp;

import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PipelineViewService;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.control.core.SourceView;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftSummary;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.AfterAll;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class HostedMcpHttpTest {
    private static final KeyPair KEYS = keys();
    private static final String ISSUER = "https://cloud.example.test";
    private static final String CLUSTER = "cluster-a";
    private static final byte[] LIST = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    private static final byte[] CALL = "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"source_list\",\"arguments\":{}}}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    private static ServletWebServerApplicationContext application;
    private static int port;
    private final HttpClient http = HttpClient.newHttpClient();

    @BeforeAll
    static void start() {
        application = (ServletWebServerApplicationContext) SpringApplication.run(Application.class,
                "--server.port=0", "--spring.main.banner-mode=off");
        port = application.getWebServer().getPort();
    }

    @AfterAll
    static void stop() {
        if (application != null) application.close();
    }

    @Test
    void discoversOnlyReadOnlyListCatalogForReadAccessFallback() throws Exception {
        HttpResponse<String> response = post(LIST, credential(LIST, "tools/list", null, CLUSTER), "2025-11-25");
        assertThat(response.statusCode()).isEqualTo(200);
        var tools = new tools.jackson.databind.ObjectMapper().readTree(response.body()).path("result").path("tools");
        java.util.List<String> names = new java.util.ArrayList<>();
        for (var tool : tools) {
            names.add(tool.path("name").asString());
        }
        assertThat(names).containsExactlyInAnyOrder("source_list", "pipeline_list", "pipeline_draft_list");
        assertThat(response.body()).doesNotContain(
                "source_get", "source_profile_list", "source_create", "source_update",
                "pipeline_get", "pipeline_draft_get", "pipeline_draft_create", "pipeline_draft_replace",
                "pipeline_draft_preview", "pipeline_draft_publish",
                "artifact_apply", "artifact_delete", "pipeline_start",
                "pipeline_stop", "storage_", "connection_", "data_browser_");
        assertThat(response.headers().firstValue("Mcp-Session-Id")).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "source_get", "source_profile_list", "source_create", "source_update",
            "pipeline_get", "pipeline_draft_get", "pipeline_draft_create",
            "pipeline_draft_replace", "pipeline_draft_preview", "pipeline_draft_publish"
    })
    void refusesToolsOutsideReadOnlyFallbackForReadAndWriteTokens(String tool) throws Exception {
        byte[] body = ("{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"tools/call\","
                + "\"params\":{\"name\":\"" + tool + "\",\"arguments\":{}}}")
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertThat(post(body, credential(body, "tools/call", tool, CLUSTER), "2025-11-25").statusCode())
                .isEqualTo(400);
        String writeToken = credential(body, "tools/call", tool, CLUSTER,
                claims -> claims.claim("scope", List.of("workload:read", "workload:write")));
        assertThat(post(body, writeToken, "2025-11-25").statusCode()).isEqualTo(400);
    }

    @Test
    void callsExistingSourceProjectionWithoutExposingConfiguration() throws Exception {
        HttpResponse<String> response = post(CALL, credential(CALL, "tools/call", "source_list", CLUSTER), "2025-11-25");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("orders", "mysql").doesNotContain("private-host", "private-secret", "config");
    }

    @Test
    void readsOnlyTheRequestedPageOfDraftMetadata() throws Exception {
        String tool = "pipeline_draft_list";
        byte[] body = """
                {"jsonrpc":"2.0","id":3,"method":"tools/call",
                 "params":{"name":"pipeline_draft_list","arguments":{"offset":2,"limit":1}}}
                """.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        HttpResponse<String> response = post(body, credential(body, "tools/call", tool, CLUSTER), "2025-11-25");
        var result = new tools.jackson.databind.ObjectMapper().readTree(response.body()).path("result");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(result.path("structuredContent").path("items"))
                .isEqualTo(new tools.jackson.databind.ObjectMapper().readTree("""
                        [{"pipelineId":"orders","mode":"dag","revision":4,"publishedDraftRevision":2}]
                        """));
        assertThat(response.body()).doesNotContain("private-description", "private-actor", "private-hash");
    }

    @Test
    void refusesWrongInstanceChangedBodyWrongVersionAndMissingCredential() throws Exception {
        assertThat(post(LIST, credential(LIST, "tools/list", null, "cluster-b"), "2025-11-25").statusCode()).isEqualTo(401);
        assertThat(post(CALL, credential(LIST, "tools/list", null, CLUSTER), "2025-11-25").statusCode()).isEqualTo(401);
        byte[] changedArguments = new String(CALL, java.nio.charset.StandardCharsets.UTF_8)
                .replace("\"arguments\":{}", "\"arguments\":{\"offset\":1}")
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertThat(post(changedArguments, credential(CALL, "tools/call", "source_list", CLUSTER),
                "2025-11-25").statusCode()).isEqualTo(401);
        assertThat(post(LIST, credential(LIST, "tools/list", null, CLUSTER), "2026-07-28").statusCode()).isEqualTo(400);
        assertThat(post(LIST, null, "2025-11-25").statusCode()).isEqualTo(401);
        assertThat(post(new byte[0], credential(new byte[0], "tools/list", null, CLUSTER),
                "2025-11-25").statusCode()).isEqualTo(400);
        assertThat(http.send(HttpRequest.newBuilder(base()).GET().build(), HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(405);
    }

    @Test
    void refusesOversizedCookieUnsupportedMethodToolAndBoundsReadLists() throws Exception {
        byte[] oversized = new byte[262_145];
        assertThat(post(oversized, credential(oversized, "tools/list", null, CLUSTER), "2025-11-25").statusCode())
                .isEqualTo(413);
        byte[] badMethod = "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"resources/list\"}"
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertThat(post(badMethod, credential(badMethod, "resources/list", null, CLUSTER), "2025-11-25").statusCode())
                .isEqualTo(400);
        byte[] badTool = "{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"tools/call\",\"params\":{\"name\":\"pipeline_start\"}}"
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertThat(post(badTool, credential(badTool, "tools/call", "pipeline_start", CLUSTER), "2025-11-25").statusCode())
                .isEqualTo(400);
        byte[] notObject = "[]".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertThat(post(notObject, credential(notObject, "tools/list", null, CLUSTER), "2025-11-25").statusCode())
                .isEqualTo(400);
        HttpRequest withCookie = HttpRequest.newBuilder(base())
                .header("Content-Type", "application/json")
                .header("MCP-Protocol-Version", "2025-11-25")
                .header("Authorization", "Bearer " + credential(LIST, "tools/list", null, CLUSTER))
                .header("Cookie", "SESSION=abc")
                .POST(HttpRequest.BodyPublishers.ofByteArray(LIST)).build();
        assertThat(http.send(withCookie, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(401);

        byte[] pipelineList = "{\"jsonrpc\":\"2.0\",\"id\":6,\"method\":\"tools/call\",\"params\":{\"name\":\"pipeline_list\",\"arguments\":{}}}"
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertThat(post(pipelineList, credential(pipelineList, "tools/call", "pipeline_list", CLUSTER), "2025-11-25")
                .statusCode()).isEqualTo(200);
        byte[] outOfRange = "{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"tools/call\",\"params\":{\"name\":\"pipeline_list\",\"arguments\":{\"limit\":0}}}"
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        HttpResponse<String> badLimit = post(outOfRange, credential(outOfRange, "tools/call", "pipeline_list", CLUSTER),
                "2025-11-25");
        assertThat(badLimit.statusCode()).isEqualTo(200);
        assertThat(badLimit.body()).contains("isError", "true");

        var productionVerifier = new HostedMcpConfiguration().hostedMcpCredentials(
                new HostedMcpTrust(CLUSTER, ISSUER, URI.create(ISSUER + "/v1/api/jwks.json")));
        assertThat(productionVerifier).isNotNull();
    }

    @Test
    void refusesExpiredOverlongWrongAudienceAndUnsignedClaims() throws Exception {
        assertThat(post(LIST, credential(LIST, "tools/list", null, CLUSTER,
                claims -> {
                    Instant sampled = Instant.now();
                    claims.issueTime(Date.from(sampled.minusSeconds(85)))
                            .expirationTime(Date.from(sampled.minusSeconds(65)));
                }),
                "2025-11-25").statusCode()).isEqualTo(401);
        assertThat(post(LIST, credential(LIST, "tools/list", null, CLUSTER,
                claims -> {
                    Instant sampled = Instant.now();
                    claims.issueTime(Date.from(sampled.plusSeconds(65)))
                            .expirationTime(Date.from(sampled.plusSeconds(85)));
                }),
                "2025-11-25").statusCode()).isEqualTo(401);
        assertThat(post(LIST, credential(LIST, "tools/list", null, CLUSTER,
                claims -> {
                    Instant sampled = Instant.now();
                    claims.issueTime(Date.from(sampled))
                            .expirationTime(Date.from(sampled.minusSeconds(1)));
                }),
                "2025-11-25").statusCode()).isEqualTo(401);
        assertThat(post(LIST, credential(LIST, "tools/list", null, CLUSTER,
                claims -> {
                    Instant sampled = Instant.now();
                    claims.issueTime(Date.from(sampled))
                            .expirationTime(Date.from(sampled.plusSeconds(90)));
                }),
                "2025-11-25").statusCode()).isEqualTo(401);
        assertThat(post(LIST, credential(LIST, "tools/list", null, CLUSTER,
                claims -> claims.audience("browser-console")), "2025-11-25").statusCode()).isEqualTo(401);
        String valid = credential(LIST, "tools/list", null, CLUSTER);
        int signature = valid.lastIndexOf('.') + 1;
        String corrupt = valid.substring(0, signature) + (valid.charAt(signature) == 'A' ? "B" : "A")
                + valid.substring(signature + 1);
        assertThat(post(LIST, corrupt, "2025-11-25").statusCode()).isEqualTo(401);
    }

    @Test
    void toleratesGatewayAndClusterClockSkewWithinLeeway() throws Exception {
        // Gateway clock slightly ahead of the Cluster clock (iat in the near future).
        assertThat(post(LIST, credential(LIST, "tools/list", null, CLUSTER,
                claims -> {
                    Instant sampled = Instant.now();
                    claims.issueTime(Date.from(sampled.plusSeconds(5)))
                            .expirationTime(Date.from(sampled.plusSeconds(25)));
                }),
                "2025-11-25").statusCode()).isEqualTo(200);
        // Cluster clock ahead of the gateway clock by more than the 20s token lifetime, within 60s skew.
        assertThat(post(LIST, credential(LIST, "tools/list", null, CLUSTER,
                claims -> {
                    Instant sampled = Instant.now();
                    claims.issueTime(Date.from(sampled.minusSeconds(40)))
                            .expirationTime(Date.from(sampled.minusSeconds(20)));
                }),
                "2025-11-25").statusCode()).isEqualTo(200);
        var trust = new HostedMcpTrust(CLUSTER, ISSUER, URI.create(ISSUER + "/v1/api/jwks.json"));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new HostedMcpCredentialVerifier(
                trust, NimbusJwtDecoder.withPublicKey((RSAPublicKey) KEYS.getPublic()).build(),
                Clock.systemUTC(), java.time.Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {10, 11, 12})
    void redactsTypedAndUnexpectedReadFailures(int offset) throws Exception {
        byte[] body = new String(CALL, java.nio.charset.StandardCharsets.UTF_8)
                .replace("\"arguments\":{}", "\"arguments\":{\"offset\":" + offset + "}")
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        HttpResponse<String> response = post(body, credential(body, "tools/call", "source_list", CLUSTER), "2025-11-25");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("isError", "true", "code")
                .doesNotContain("private-failure-marker", "IllegalStateException", "reason");
        if (offset >= 11) assertThat(response.body()).contains("correlationId", "-32603");
    }

    private HttpResponse<String> post(byte[] body, String token, String version) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(base())
                .header("Content-Type", "application/json").header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", version).POST(HttpRequest.BodyPublishers.ofByteArray(body));
        if (token != null) request.header("Authorization", "Bearer " + token);
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private URI base() {
        return URI.create("http://localhost:" + port + "/mcp");
    }

    static String credential(byte[] body, String method, String tool, String cluster) throws Exception {
        return credential(body, method, tool, cluster, ignored -> { });
    }

    static String credential(byte[] body, String method, String tool, String cluster,
            java.util.function.Consumer<JWTClaimsSet.Builder> changes) throws Exception {
        Instant now = Instant.now();
        JWTClaimsSet.Builder claims = new JWTClaimsSet.Builder().issuer(ISSUER).subject("user-a")
                .audience("urn:tapstate:cloud:mcp:cluster:" + cluster).jwtID("call-a")
                .issueTime(Date.from(now.minusSeconds(1))).expirationTime(Date.from(now.plusSeconds(20)))
                .claim("org_id", "org-a").claim("cluster_id", cluster)
                .claim("profile", HostedMcpCredentialVerifier.PROFILE).claim("scope", List.of("workload:read"))
                .claim("mcp_method", method).claim("body_sha256", HostedMcpCredentialVerifier.digest(body));
        if (tool != null) claims.claim("mcp_tool", tool);
        changes.accept(claims);
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256)
                .type(new JOSEObjectType("tapstate-mcp+jwt")).keyID("test-key").build(), claims.build());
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
        @Bean HostedMcpTrust trust() {
            return new HostedMcpTrust(CLUSTER, ISSUER, URI.create(ISSUER + "/v1/api/jwks.json"));
        }
        @Bean @Primary HostedMcpCredentialVerifier testCredentials(HostedMcpTrust trust) {
            NimbusJwtDecoder decoder = NimbusJwtDecoder.withPublicKey((RSAPublicKey) KEYS.getPublic())
                    .validateType(false).build();
            decoder.setJwtValidator(jwt -> org.springframework.security.oauth2.core.OAuth2TokenValidatorResult.success());
            return new HostedMcpCredentialVerifier(trust, decoder, Clock.systemUTC());
        }
        @Bean SourceProjectionService sources() {
            SourceProjectionService sources = mock(SourceProjectionService.class);
            when(sources.list()).thenReturn(List.of(new SourceView("orders", null, "mysql",
                    Map.of("host", "private-host", "password", "private-secret"), List.of("password"),
                    "snapshot", null, null, null, null, "abc")));
            return sources;
        }
        @Bean PipelineViewService pipelines() { return mock(PipelineViewService.class); }
        @Bean PipelineDraftService drafts() {
            PipelineDraftService drafts = mock(PipelineDraftService.class);
            when(drafts.listSummaries(2, 1)).thenReturn(List.of(new PipelineDraftSummary(
                    "orders", PipelineDraft.Mode.DAG, "Orders", "private-description", 4,
                    "private-hash", 2L, "private-hash", Instant.EPOCH, Instant.EPOCH, "private-actor")));
            return drafts;
        }
        @Bean AuditGate audit() { return new AuditGate(record -> { }, Clock.systemUTC()); }
        @Bean HostedMcpReadAccess reads(SourceProjectionService sources, PipelineViewService pipelines,
                PipelineDraftService drafts, AuditGate audit) {
            var reads = new HostedMcpReads(sources, pipelines, drafts, audit);
            return (subject, cluster, operation, offset, limit) -> {
                if (offset == 10) throw new io.tapstate.core.common.TapstateException(
                        io.tapstate.control.core.ControlError.MALFORMED_REQUEST,
                        Map.of("reason", "private-failure-marker"), null);
                if (offset == 11) throw new IllegalStateException("private-failure-marker");
                if (offset == 12) throw new AssertionError("private-failure-marker");
                return reads.execute(subject, cluster, operation, offset, limit);
            };
        }
    }
}
