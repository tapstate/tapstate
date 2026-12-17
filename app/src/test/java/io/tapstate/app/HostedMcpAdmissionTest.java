package io.tapstate.app;

import ch.qos.logback.classic.Logger;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PipelineViewService;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.core.common.TapstateException;
import io.tapstate.hostedmcp.HostedMcpCredentialVerifier;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class HostedMcpAdmissionTest {
    private static final HostedMcpCredentialVerifier.VerifiedRequest READ_REQUEST =
            new HostedMcpCredentialVerifier.VerifiedRequest(
                    "user", "org", "cluster", "call-1", Set.of("workload:read"),
                    Instant.now().plusSeconds(20));

    @ParameterizedTest
    @EnumSource(value = StorageRoot.Phase.class, names = {"SETUP_REQUIRED", "CACHE_UNAVAILABLE", "AUTH_READY"})
    void distinguishesSetupFromUnavailableStorage(StorageRoot.Phase phase) {
        var root = mock(StorageRoot.class, RETURNS_DEEP_STUBS);
        when(root.phase()).thenReturn(phase);
        when(root.runtime().business()).thenReturn(Optional.empty());
        var access = new HostedMcpRuntimeConfiguration().hostedMcpAccess(root);

        var failure = catchThrowable(() -> access.execute(READ_REQUEST, ControlOperations.SOURCE_LIST, Map.of()));

        assertThat(failure).isInstanceOfSatisfying(TapstateException.class, exception -> {
            var expected = phase == StorageRoot.Phase.SETUP_REQUIRED
                    ? ControlError.STORAGE_SETUP_REQUIRED : ControlError.STORAGE_UNAVAILABLE;
            assertThat(exception.code()).isEqualTo(expected);
            assertThat(exception.args()).isEmpty();
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void activeChildRefusesCallsAfterLeaseOrMembershipLoss(boolean loseMembership) {
        var root = mock(StorageRoot.class, RETURNS_DEEP_STUBS);
        var bound = mock(StorageRuntime.Bound.class);
        var storage = mock(NativeMemberStorage.class);
        var membership = mock(ClusterMembershipGate.class);
        var sources = mock(SourceProjectionService.class);
        when(sources.list()).thenReturn(List.of());
        when(storage.nodeActive()).thenReturn(true);
        when(membership.businessEligible()).thenReturn(true);
        try (var child = new GenericApplicationContext()) {
            child.registerBean(ClusterMembershipGate.class, () -> membership);
            child.registerBean(SourceProjectionService.class, () -> sources);
            child.registerBean(PipelineViewService.class, () -> mock(PipelineViewService.class));
            child.registerBean(PipelineDraftService.class, () -> mock(PipelineDraftService.class));
            child.registerBean(AuditGate.class, () -> new AuditGate(record -> { }, Clock.systemUTC()));
            child.refresh();
            var business = new NativeBusinessContext(root, bound, child);
            ReflectionTestUtils.setField(business, "context", child);
            ReflectionTestUtils.setField(business, "memberStorage", storage);
            var active = (AtomicBoolean) ReflectionTestUtils.getField(business, "active");
            active.set(true);
            business.hostedMcpCall(READ_REQUEST, ControlOperations.SOURCE_LIST, Map.of(), Clock.systemUTC());
            verify(sources).list();
            clearInvocations(sources, bound);

            if (loseMembership) {
                when(membership.businessEligible()).thenReturn(false);
            } else {
                when(storage.nodeActive()).thenReturn(false);
            }
            var failure = catchThrowable(() -> business.hostedMcpCall(
                    READ_REQUEST, ControlOperations.SOURCE_LIST, Map.of(), Clock.systemUTC()));
            assertThat(active).isTrue();
            assertThat(child.isActive()).isTrue();
            assertThat(failure).isInstanceOf(TapstateException.class);
            assertThat(((TapstateException) failure).code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE);
            verifyNoInteractions(sources, bound);
        }
    }

    @Test
    void hostedMcpPropertiesToleratesLegacyProfileBindingsWithoutExposingSecretsInStrings() {
        var profile = new HostedMcpProperties.SourceProfile();
        profile.setConnector("mysql");
        profile.setDescription("Pilot orders");
        profile.setConfig(Map.of("host", "internal-secret-host", "password", "super-secret-password"));
        var properties = new HostedMcpProperties();
        properties.setEnabled(true);
        properties.setSourceProfiles(Map.of("pilot-mysql", profile));

        assertThat(properties.isEnabled()).isTrue();
        assertThat(properties.getSourceProfiles()).containsKey("pilot-mysql");
        assertThat(properties.toString()).doesNotContain("internal-secret-host", "super-secret-password");
        assertThat(profile.toString()).doesNotContain("internal-secret-host", "super-secret-password");

        var emptyProperties = new HostedMcpProperties();
        emptyProperties.setSourceProfiles(null);
        assertThat(emptyProperties.isEnabled()).isFalse();
        assertThat(emptyProperties.getSourceProfiles()).isEmpty();
    }

    @Test
    void hostedMcpWriteExtensionsEnforcesWriteScopeDeadlineAndNarrowAllowlist() {
        var root = mock(StorageRoot.class, RETURNS_DEEP_STUBS);
        when(root.phase()).thenReturn(StorageRoot.Phase.SETUP_REQUIRED);
        when(root.runtime().business()).thenReturn(Optional.empty());
        var dispatcher = mock(org.springframework.beans.factory.ObjectProvider.class);
        var servletContext = mock(org.springframework.beans.factory.ObjectProvider.class);
        Clock fixed = Clock.fixed(Instant.parse("2026-12-09T00:00:00Z"), java.time.ZoneOffset.UTC);
        @SuppressWarnings("unchecked")
        var writeExtensions = new HostedMcpRuntimeConfiguration().hostedMcpWriteExtensions(
                root, dispatcher, servletContext, fixed);

        var readOnly = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user", "org", "cluster", "call-r", Set.of("workload:read"),
                fixed.instant().plusSeconds(20));
        var writeReq = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user", "org", "cluster", "call-w", Set.of("workload:read", "workload:write"),
                fixed.instant().plusSeconds(20));
        var expiredWrite = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user", "org", "cluster", "call-exp", Set.of("workload:read", "workload:write"),
                fixed.instant());

        for (var writeOp : List.of(
                ControlOperations.SOURCE_DISCOVER_SCHEMA,
                ControlOperations.SOURCE_DELETE,
                ControlOperations.PIPELINE_DELETE,
                ControlOperations.PIPELINE_DRAFT_DELETE,
                ControlOperations.PIPELINE_START,
                ControlOperations.PIPELINE_STOP,
                ControlOperations.PIPELINE_PAUSE,
                ControlOperations.PIPELINE_RESUME)) {
            assertThat(catchThrowable(() -> writeExtensions.execute(
                    readOnly, writeOp, Map.of("id", "orders"))))
                    .as(writeOp.id())
                    .isInstanceOfSatisfying(TapstateException.class,
                            err -> assertThat(err.code()).isEqualTo(ControlError.FORBIDDEN));
        }
        assertThat(catchThrowable(() -> writeExtensions.execute(
                writeReq, ControlOperations.ARTIFACT_APPLY, Map.of("drafts", List.of()))))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.FORBIDDEN));
        assertThat(catchThrowable(() -> writeExtensions.execute(
                writeReq, ControlOperations.ARTIFACT_DELETE, Map.of("id", "orders"))))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.FORBIDDEN));
        assertThat(catchThrowable(() -> writeExtensions.execute(
                expiredWrite, ControlOperations.CONNECTION_TEST, Map.of("id", "orders"))))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.UNAUTHENTICATED));
        assertThat(catchThrowable(() -> writeExtensions.execute(
                writeReq, ControlOperations.SOURCE_DISCOVER_SCHEMA, Map.of("id", "orders"))))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.STORAGE_SETUP_REQUIRED));

        // Read extensions enforce business availability and servlet availability cleanly.
        var readExtensions = new HostedMcpRuntimeConfiguration().hostedMcpReadExtensions(
                root, dispatcher, servletContext);
        assertThat(catchThrowable(() -> readExtensions.execute(
                readOnly, ControlOperations.CONNECTOR_LIST, Map.of())))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.STORAGE_SETUP_REQUIRED));

        var readyRoot = mock(StorageRoot.class, RETURNS_DEEP_STUBS);
        var bound = mock(StorageRuntime.Bound.class);
        var nativeStorage = mock(NativeMemberStorage.class);
        var membership = mock(ClusterMembershipGate.class);
        when(nativeStorage.nodeActive()).thenReturn(true);
        when(membership.businessEligible()).thenReturn(true);
        try (var child = new GenericApplicationContext()) {
            child.registerBean(ClusterMembershipGate.class, () -> membership);
            child.refresh();
            var business = new NativeBusinessContext(readyRoot, bound, child);
            ReflectionTestUtils.setField(business, "context", child);
            ReflectionTestUtils.setField(business, "memberStorage", nativeStorage);
            ((AtomicBoolean) ReflectionTestUtils.getField(business, "active")).set(true);
            when(readyRoot.runtime().business()).thenReturn(Optional.of(business));

            // Missing DispatcherServlet / ServletContext fails closed with STORAGE_UNAVAILABLE.
            var readWithMissingServlet = new HostedMcpRuntimeConfiguration().hostedMcpReadExtensions(
                    readyRoot, dispatcher, servletContext);
            assertThat(catchThrowable(() -> readWithMissingServlet.execute(
                    readOnly, ControlOperations.CONNECTOR_LIST, Map.of())))
                    .isInstanceOfSatisfying(TapstateException.class,
                            err -> assertThat(err.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));

            // Non-active business context also fails closed with STORAGE_UNAVAILABLE.
            when(nativeStorage.nodeActive()).thenReturn(false);
            assertThat(catchThrowable(() -> readWithMissingServlet.execute(
                    readOnly, ControlOperations.CONNECTOR_LIST, Map.of())))
                    .isInstanceOfSatisfying(TapstateException.class,
                            err -> assertThat(err.code()).isEqualTo(ControlError.STORAGE_UNAVAILABLE));

            // Present DispatcherServlet + ServletContext dispatches in-process cleanly.
            when(nativeStorage.nodeActive()).thenReturn(true);
            var servlet = mock(org.springframework.web.servlet.DispatcherServlet.class);
            var sc = mock(jakarta.servlet.ServletContext.class);
            when(servlet.getServletConfig()).thenReturn(mock(jakarta.servlet.ServletConfig.class));
            when(dispatcher.getIfAvailable()).thenReturn(servlet);
            when(servletContext.getIfAvailable()).thenReturn(sc);
            var readDispatched = new HostedMcpRuntimeConfiguration().hostedMcpReadExtensions(
                    readyRoot, dispatcher, servletContext);
            var result = readDispatched.execute(readOnly, ControlOperations.CONNECTOR_LIST, Map.of());
            assertThat(result.error()).isFalse();

            var writeDispatched = new HostedMcpRuntimeConfiguration().hostedMcpWriteExtensions(
                    readyRoot, dispatcher, servletContext, fixed);
            var writeResult = writeDispatched.execute(writeReq, ControlOperations.SOURCE_DISCOVER_SCHEMA,
                    Map.of("id", "orders"));
            assertThat(writeResult.error()).isFalse();
        }
    }

    @Test
    void hostedMcpTrustRequiresHttpsCloudSettings() {
        var config = new HostedMcpRuntimeConfiguration();
        var onPrem = CloudRuntimeSettings.resolve(new CloudProperties());
        assertThat(catchThrowable(() -> config.hostedMcpTrust(onPrem)))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.MALFORMED_REQUEST));

        var httpProps = new CloudProperties();
        httpProps.setBaseUrl("http://127.0.0.1:8080");
        httpProps.setToken("tok");
        httpProps.setAtlasUri("mongodb://127.0.0.1:27017/cfg");
        httpProps.setClusterId("cluster-1");
        var httpCloud = CloudRuntimeSettings.resolve(httpProps);
        assertThat(catchThrowable(() -> config.hostedMcpTrust(httpCloud)))
                .isInstanceOfSatisfying(TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(ControlError.MALFORMED_REQUEST));

        var httpsProps = new CloudProperties();
        httpsProps.setBaseUrl("https://cloud.example.test");
        httpsProps.setToken("tok");
        httpsProps.setAtlasUri("mongodb://127.0.0.1:27017/cfg");
        httpsProps.setClusterId("cluster-1");
        var trust = config.hostedMcpTrust(CloudRuntimeSettings.resolve(httpsProps));
        assertThat(trust.clusterId()).isEqualTo("cluster-1");
        assertThat(trust.issuer()).isEqualTo("https://cloud.example.test");
        assertThat(trust.jwksUri().toString()).isEqualTo("https://cloud.example.test/v1/api/jwks.json");

        var upperHttpsProps = new CloudProperties();
        upperHttpsProps.setBaseUrl("HTTPS://cloud.example.test");
        upperHttpsProps.setToken("tok");
        upperHttpsProps.setAtlasUri("mongodb://127.0.0.1:27017/cfg");
        upperHttpsProps.setClusterId("cluster-1");
        var upperTrust = config.hostedMcpTrust(CloudRuntimeSettings.resolve(upperHttpsProps));
        assertThat(upperTrust.clusterId()).isEqualTo("cluster-1");
        assertThat(upperTrust.issuer()).isEqualTo("HTTPS://cloud.example.test");
        assertThat(upperTrust.jwksUri().toString()).isEqualTo("HTTPS://cloud.example.test/v1/api/jwks.json");
    }

    @Test
    void hostedMcpPipelineStartPreservesStartChecksDecisionsAppliedAndRedactsSecretsOverRealMvcChain()
            throws Exception {
        String cluster = "cluster-start-refusal";
        String issuer = "https://cloud.example.test";
        String uriSecret = "uri-secret-456";
        String customSecret = "registered-auth-token-999";
        String bearerSecret = "bearer-secret-111";

        var json = tools.jackson.databind.json.JsonMapper.builder().build();
        var root = mock(StorageRoot.class, RETURNS_DEEP_STUBS);
        var bound = mock(StorageRuntime.Bound.class);
        var nativeStorage = mock(NativeMemberStorage.class);
        var membership = mock(ClusterMembershipGate.class);
        when(nativeStorage.nodeActive()).thenReturn(true);
        when(membership.businessEligible()).thenReturn(true);

        var rootLogger = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        var originalLevel = rootLogger.getLevel();
        try (var child = new GenericApplicationContext()) {
            child.registerBean(ClusterMembershipGate.class, () -> membership);
            child.refresh();
            var business = new NativeBusinessContext(root, bound, child);
            ReflectionTestUtils.setField(business, "context", child);
            ReflectionTestUtils.setField(business, "memberStorage", nativeStorage);
            ((AtomicBoolean) ReflectionTestUtils.getField(business, "active")).set(true);
            when(root.runtime().business()).thenReturn(Optional.of(business));

            try (var app = new org.springframework.boot.builder.SpringApplicationBuilder(StartRefusalMvcApp.class)
                    .initializers(context -> {
                        var beans = context.getBeanFactory();
                        beans.registerSingleton("hostedMcpTrust",
                                new io.tapstate.hostedmcp.HostedMcpTrust(
                                        cluster, issuer, java.net.URI.create(issuer + "/v1/api/jwks.json")));
                        beans.registerSingleton("startRefusalStorageRoot", root);
                        beans.registerSingleton("startRefusalJwtDecoder",
                                (org.springframework.security.oauth2.jwt.JwtDecoder) token -> {
                                    boolean writable = token.startsWith("write:");
                                    String digest = token.substring(token.indexOf(':') + 1);
                                    Instant now = Instant.now();
                                    return org.springframework.security.oauth2.jwt.Jwt.withTokenValue(token)
                                            .header("typ", "tapstate-mcp+jwt")
                                            .header("alg", "RS256")
                                            .header("kid", "fixture")
                                            .issuer(issuer)
                                            .subject("cloud-operator")
                                            .jti("call-start-" + (writable ? "w" : "r"))
                                            .audience(List.of("urn:tapstate:cloud:mcp:cluster:" + cluster))
                                            .issuedAt(now.minusSeconds(1))
                                            .expiresAt(now.plusSeconds(20))
                                            .claim("profile", HostedMcpCredentialVerifier.PROFILE)
                                            .claim("org_id", "org-start")
                                            .claim("cluster_id", cluster)
                                            .claim("scope", writable
                                                    ? List.of("workload:read", "workload:write")
                                                    : List.of("workload:read"))
                                            .claim("mcp_method", "tools/call")
                                            .claim("mcp_tool", "pipeline_start")
                                            .claim("body_sha256", digest)
                                            .build();
                                });
                    })
                    .run("--server.address=127.0.0.1", "--server.port=0", "--spring.main.banner-mode=off",
                            "--logging.level.root=ERROR");
                    var http = java.net.http.HttpClient.newHttpClient()) {
                int port = ((org.springframework.boot.web.server.context.WebServerApplicationContext) app)
                        .getWebServer().getPort();
                var mcpUri = java.net.URI.create("http://127.0.0.1:" + port + "/mcp");
                var artifacts = app.getBean(StartRefusalArtifacts.class);
                String originalHash = io.tapstate.core.model.canonical.CanonicalHash.of(
                        artifacts.get("orders_sync").orElseThrow());

                // 1. workload:read token is refused with 403 insufficient_scope before reaching MVC.
                byte[] startBody = json.writeValueAsBytes(Map.of(
                        "jsonrpc", "2.0",
                        "id", 1,
                        "method", "tools/call",
                        "params", Map.of("name", "pipeline_start", "arguments", Map.of("id", "orders_sync"))));
                var readDenied = sendHostedMcp(http, mcpUri, startBody,
                        "read:" + HostedMcpCredentialVerifier.digest(startBody));
                assertThat(readDenied.statusCode()).isEqualTo(403);
                assertThat(readDenied.headers().firstValue("WWW-Authenticate"))
                        .contains("Bearer error=\"insufficient_scope\", scope=\"workload:read workload:write\"");

                // 2. Real PipelineController -> ApiExceptionHandler 409 START_NEEDS_CONFIRMATION ->
                // InProcessMvcControlTransport -> McpResult -> HostedMcpTools preserves startChecks
                // and redacts URI, Bearer, and registered custom catalog secrets end-to-end.
                var confirmResp = sendHostedMcp(http, mcpUri, startBody,
                        "write:" + HostedMcpCredentialVerifier.digest(startBody));
                assertThat(confirmResp.statusCode()).as(confirmResp.body()).isEqualTo(200);
                var confirmResult = json.readTree(confirmResp.body()).path("result");
                assertThat(confirmResult.path("isError").asBoolean()).isTrue();
                var confirmContent = confirmResult.path("structuredContent");
                assertThat(confirmContent.path("code").asString())
                        .isEqualTo(io.tapstate.core.lifecycle.LifecycleError.START_NEEDS_CONFIRMATION.code());
                assertThat(confirmContent.path("status").asInt()).isEqualTo(409);
                assertThat(confirmContent.path("message").asString()).isNotBlank();
                assertThat(confirmContent.has("params")).isFalse();

                var startChecks = confirmContent.path("startChecks");
                assertThat(startChecks.path("pipelineId").asString()).isEqualTo("orders_sync");
                assertThat(startChecks.path("intent").asString()).isEqualTo("START");
                assertThat(startChecks.path("contentHash").asString()).isEqualTo(originalHash);
                assertThat(startChecks.path("outcome").asString()).isEqualTo("NEEDS_CONFIRMATION");
                assertThat(startChecks.path("evaluatedAt").asString()).isNotBlank();
                assertThat(startChecks.path("plan")).hasSize(2);
                var findings = startChecks.path("findings");
                assertThat(findings).hasSize(2);
                boolean sawConfirm = false;
                boolean sawUnavailable = false;
                for (var finding : findings) {
                    String key = finding.path("key").asString();
                    if ("target-not-empty/warehouse/orders".equals(key)) {
                        sawConfirm = true;
                        assertThat(finding.path("behavior").asString()).isEqualTo("CONFIRM");
                        assertThat(finding.path("actions")).hasSize(2);
                    } else if ("target-not-empty/warehouse/audit_events".equals(key)) {
                        sawUnavailable = true;
                        assertThat(finding.path("behavior").asString()).isEqualTo("WARN");
                        assertThat(finding.path("evaluation").asString()).isEqualTo("UNAVAILABLE");
                    }
                }
                assertThat(sawConfirm).isTrue();
                assertThat(sawUnavailable).isTrue();
                assertThat(confirmResp.body())
                        .doesNotContain(uriSecret, customSecret, bearerSecret, "raw-secret-cause");

                // 3. Real post-rewrite 409 StartRefusal preserves decisionsApplied end-to-end.
                byte[] decisionBody = json.writeValueAsBytes(Map.of(
                        "jsonrpc", "2.0",
                        "id", 2,
                        "method", "tools/call",
                        "params", Map.of(
                                "name", "pipeline_start",
                                "arguments", Map.of(
                                        "id", "orders_sync",
                                        "expectedContentHash", originalHash,
                                        "decisions", List.of(Map.of(
                                                "finding", "target-not-empty/warehouse/orders",
                                                "action", "clear"))))));
                var appliedResp = sendHostedMcp(http, mcpUri, decisionBody,
                        "write:" + HostedMcpCredentialVerifier.digest(decisionBody));
                assertThat(appliedResp.statusCode()).as(appliedResp.body()).isEqualTo(200);
                var appliedResult = json.readTree(appliedResp.body()).path("result");
                assertThat(appliedResult.path("isError").asBoolean()).isTrue();
                var appliedContent = appliedResult.path("structuredContent");
                assertThat(appliedContent.path("code").asString())
                        .isEqualTo(io.tapstate.core.lifecycle.LifecycleError.ILLEGAL_TRANSITION.code());
                assertThat(appliedContent.path("status").asInt()).isEqualTo(409);
                var decisionsApplied = appliedContent.path("decisionsApplied");
                assertThat(decisionsApplied).hasSize(1);
                var appliedEntry = decisionsApplied.get(0);
                assertThat(appliedEntry.path("finding").asString()).isEqualTo("target-not-empty/warehouse/orders");
                assertThat(appliedEntry.path("action").asString()).isEqualTo("clear");
                assertThat(appliedEntry.path("changes")).isNotEmpty();
                assertThat(appliedEntry.path("contentHash").asString())
                        .isNotBlank()
                        .isNotEqualTo(originalHash);
            }
        } finally {
            rootLogger.setLevel(originalLevel);
        }
    }

    private static java.net.http.HttpResponse<String> sendHostedMcp(
            java.net.http.HttpClient http, java.net.URI uri, byte[] body, String bearerToken) throws Exception {
        return http.send(java.net.http.HttpRequest.newBuilder(uri)
                .timeout(java.time.Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .header("Authorization", "Bearer " + bearerToken)
                .POST(java.net.http.HttpRequest.BodyPublishers.ofByteArray(body))
                .build(), java.net.http.HttpResponse.BodyHandlers.ofString());
    }

    static final class StartRefusalArtifacts implements io.tapstate.spi.store.ArtifactStore {
        private final Map<String, io.tapstate.core.model.Resource> byId = new java.util.LinkedHashMap<>();

        StartRefusalArtifacts() {
            var parser = new io.tapstate.core.dsl.DslParser();
            for (String yaml : List.of(
                    """
                    version: tapstate/v1
                    kind: source
                    id: src
                    connector: mysql
                    config: { host: 10.0.0.1, database: crm, username: u, password: p }
                    mode: cdc
                    tables: [ orders, audit_events ]
                    """,
                    """
                    version: tapstate/v1
                    kind: source
                    id: warehouse
                    connector: mongodb
                    config:
                      uri: "mongodb://admin:uri-secret-456@db.internal:27017/dw"
                      authToken: "registered-auth-token-999"
                    """,
                    """
                    version: tapstate/v1
                    kind: pipeline
                    id: orders_sync
                    source: src
                    serve:
                      from: /.*/
                      sync: [ { id: out, source: warehouse } ]
                    """)) {
                var parsed = parser.parse(yaml);
                byId.put(parsed.id(), parsed);
            }
        }

        @Override
        public io.tapstate.spi.store.ArtifactMutation replace(
                String id, String expectedContentHash, io.tapstate.core.model.Resource replacement) {
            var current = byId.get(id);
            if (current == null) {
                return io.tapstate.spi.store.ArtifactMutation.NOT_FOUND;
            }
            if (!io.tapstate.core.model.canonical.CanonicalHash.of(current).equals(expectedContentHash)) {
                return io.tapstate.spi.store.ArtifactMutation.VERSION_CONFLICT;
            }
            byId.put(id, replacement);
            return io.tapstate.spi.store.ArtifactMutation.REPLACED;
        }

        @Override
        public void saveAll(List<io.tapstate.core.model.Resource> artifacts) {
            artifacts.forEach(resource -> byId.put(resource.id(), resource));
        }

        @Override
        public Optional<String> saveAll(
                List<io.tapstate.core.model.Resource> artifacts, Map<String, String> expectedContentHashes) {
            for (var entry : expectedContentHashes.entrySet()) {
                var stored = byId.get(entry.getKey());
                if (stored == null
                        || !io.tapstate.core.model.canonical.CanonicalHash.of(stored).equals(entry.getValue())) {
                    return Optional.of(entry.getKey());
                }
            }
            saveAll(artifacts);
            return Optional.empty();
        }

        @Override
        public Optional<io.tapstate.core.model.Resource> get(String id) {
            return Optional.ofNullable(byId.get(id));
        }

        @Override
        public List<io.tapstate.core.model.Resource> list() {
            return List.copyOf(byId.values());
        }
    }

    @org.springframework.boot.SpringBootConfiguration
    @org.springframework.boot.autoconfigure.EnableAutoConfiguration
    @org.springframework.context.annotation.Import({
            io.tapstate.hostedmcp.HostedMcpConfiguration.class,
            io.tapstate.control.restapi.RestApiConfiguration.class
    })
    @org.springframework.context.annotation.ComponentScan(
            basePackages = "io.tapstate.control.restapi",
            useDefaultFilters = false,
            includeFilters = @org.springframework.context.annotation.ComponentScan.Filter(
                    type = org.springframework.context.annotation.FilterType.REGEX,
                    pattern = ".*\\.(PipelineController|ApiExceptionHandler)$"))
    static class StartRefusalMvcApp {

        @org.springframework.context.annotation.Bean
        @org.springframework.context.annotation.Primary
        HostedMcpCredentialVerifier startRefusalVerifier(
                io.tapstate.hostedmcp.HostedMcpTrust trust,
                org.springframework.security.oauth2.jwt.JwtDecoder decoder) {
            return new HostedMcpCredentialVerifier(trust, decoder, Clock.systemUTC());
        }

        @org.springframework.context.annotation.Bean
        io.tapstate.hostedmcp.HostedMcpAccess startRefusalAccess() {
            return (verified, operation, arguments) -> Map.of("items", List.of());
        }

        @org.springframework.context.annotation.Bean
        io.tapstate.hostedmcp.HostedMcpWriteExtensions startRefusalWriteExtensions(
                StorageRoot storage,
                org.springframework.beans.factory.ObjectProvider<org.springframework.web.servlet.DispatcherServlet> dispatcher,
                org.springframework.beans.factory.ObjectProvider<jakarta.servlet.ServletContext> servletContext) {
            return new HostedMcpRuntimeConfiguration().hostedMcpWriteExtensions(storage, dispatcher, servletContext);
        }

        @org.springframework.context.annotation.Bean
        StartRefusalArtifacts startRefusalArtifacts() {
            return new StartRefusalArtifacts();
        }

        @org.springframework.context.annotation.Bean
        io.tapstate.control.core.PipelineProjectionService pipelineProjectionService() {
            return mock(io.tapstate.control.core.PipelineProjectionService.class);
        }

        @org.springframework.context.annotation.Bean(destroyMethod = "close")
        java.util.concurrent.ExecutorService startCheckExecutor() {
            return java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor();
        }

        @org.springframework.context.annotation.Bean
        Map<String, io.tapstate.core.lifecycle.DesiredState> desiredStateMap() {
            return new java.util.concurrent.ConcurrentHashMap<>();
        }

        @org.springframework.context.annotation.Bean
        io.tapstate.control.core.PipelineLifecycleService pipelineLifecycleService(
                StartRefusalArtifacts artifacts,
                Map<String, io.tapstate.core.lifecycle.DesiredState> desiredById) {
            var desiredStore = new io.tapstate.spi.store.DesiredStore() {
                @Override
                public void save(io.tapstate.core.lifecycle.DesiredState state) {
                    desiredById.put(state.pipelineId(), state);
                }

                @Override
                public Optional<io.tapstate.core.lifecycle.DesiredState> read(String pipelineId) {
                    return Optional.ofNullable(desiredById.get(pipelineId));
                }

                @Override
                public List<String> pipelineIds() {
                    return List.copyOf(desiredById.keySet());
                }

                @Override
                public void delete(String pipelineId) {
                    desiredById.remove(pipelineId);
                }
            };
            return new io.tapstate.control.core.PipelineLifecycleService(
                    new io.tapstate.control.core.ArtifactQueryService(artifacts),
                    desiredStore,
                    new AuditGate(record -> { }, Clock.systemUTC()),
                    pipelineId -> Optional.empty());
        }

        @org.springframework.context.annotation.Bean
        io.tapstate.control.core.PipelineStartService pipelineStartService(
                StartRefusalArtifacts artifacts,
                io.tapstate.control.core.PipelineLifecycleService lifecycle,
                Map<String, io.tapstate.core.lifecycle.DesiredState> desiredById,
                java.util.concurrent.ExecutorService startCheckExecutor) {
            var bundled = io.tapstate.core.catalog.TapstateCatalog.load();
            var customMongo = io.tapstate.core.catalog.CatalogEntryReader.read("""
                    {
                      "id": "mongodb", "name": "MongoDB", "displayName": "MongoDB", "icon": "icons/mongodb.png",
                      "group": "database", "modes": ["snapshot", "cdc"], "discovery": "catalog",
                      "sink": {"capable": true, "writeSemantics": ["upsert", "append"]}, "pushOut": false,
                      "config": [
                        {"name": "authToken", "type": "string", "label": {"en": "Auth Token"},
                         "required": false, "default": null, "secret": true, "options": [], "visibleWhen": null}
                      ],
                      "provenance": {"specPath": "spec.json", "specContentHash": "h",
                        "pdkApiVersion": "1.0.0", "requiredLevel": null,
                        "modeSource": {"snapshot": "derived", "cdc": "derived"}}
                    }
                    """);
            var mergedCatalog = io.tapstate.core.catalog.TapstateCatalog.merged(bundled, List.of(customMongo));
            var resolver = new io.tapstate.control.core.SourceConnectionResolver(artifacts, () -> mergedCatalog);
            var schemaStore = new io.tapstate.spi.store.SchemaStore() {
                @Override
                public void save(io.tapstate.spi.store.DiscoveredSourceModel discovered) { }

                @Override
                public Optional<io.tapstate.spi.store.DiscoveredSourceModel> get(String connectionId) {
                    return Optional.empty();
                }
            };
            var dataBrowser = new ControlPlaneConfiguration().dataBrowserService(
                    artifacts,
                    schemaStore,
                    config -> List.of("orders", "audit_events"),
                    (config, collection) -> new io.tapstate.spi.store.DataBrowserTableInfo(42L, 1024L, 24L),
                    (config, query) -> {
                        if ("audit_events".equals(query.collection())) {
                            String leak = "connect failed for mongodb://admin:uri-secret-456@db.internal:27017/dw "
                                    + "authToken=registered-auth-token-999 Authorization: Bearer bearer-secret-111";
                            throw new TapstateException(
                                    ControlError.MALFORMED_REQUEST,
                                    Map.of("reason", leak),
                                    new RuntimeException("raw-secret-cause"));
                        }
                        return new io.tapstate.spi.store.DataBrowserPreview(List.of(Map.of("id", 1)), 42L, false);
                    },
                    (config, request, listener) -> {
                        throw new AssertionError("follow probe must not be opened during start checks");
                    },
                    resolver);

            io.tapstate.control.core.StartPlanner planner = new io.tapstate.control.core.StartPlanner(definition -> {
                List<io.tapstate.control.core.PipelineWriteTargets.WriteTarget> targets = new java.util.ArrayList<>();
                if (definition.serve() instanceof io.tapstate.core.model.ServeBlock.Inline inline) {
                    for (var sync : inline.sync()) {
                        var onFullLoad = sync.onFullLoad() == null
                                ? io.tapstate.core.model.OnFullLoad.APPEND
                                : sync.onFullLoad();
                        for (String table : List.of("orders", "audit_events")) {
                            targets.add(new io.tapstate.control.core.PipelineWriteTargets.WriteTarget(
                                    sync.id(),
                                    io.tapstate.control.core.PipelineWriteTargets.WriteTarget.Kind.SYNC,
                                    sync.source(),
                                    table,
                                    onFullLoad,
                                    null));
                        }
                    }
                }
                return new io.tapstate.control.core.StartPlanner.Reads(
                        List::of,
                        chainId -> Optional.empty(),
                        () -> targets,
                        () -> { },
                        Optional::empty);
            });
            var messages = io.tapstate.messages.MessageCatalog.bundled();
            var evaluator = new io.tapstate.control.core.StartCheckEvaluator(
                    io.tapstate.control.core.StartChecks.registered(),
                    planner,
                    new io.tapstate.control.core.DataBrowserTargetProbe(dataBrowser),
                    (code, params) -> messages.render(code, params).message(),
                    startCheckExecutor,
                    Clock.systemUTC());
            var apply = new io.tapstate.control.core.ApplyService(
                    () -> mergedCatalog,
                    artifacts,
                    new AuditGate(record -> { }, Clock.systemUTC()),
                    schemaStore,
                    io.tapstate.control.core.PlanAdvisories.none(),
                    io.tapstate.control.core.SchemaDerivation.none());
            var baseWriter = io.tapstate.control.core.StartDefinitionWriter.through(apply);
            io.tapstate.control.core.StartDefinitionWriter racingWriter =
                    (principal, changed, expectedContentHash, changes) -> {
                        String changedHash = baseWriter.write(principal, changed, expectedContentHash, changes);
                        // Simulate a concurrent start arriving after the definition rewrite so
                        // PipelineStartService throws a real 409 StartRefusal carrying decisionsApplied.
                        desiredById.put(changed.id(), new io.tapstate.core.lifecycle.DesiredState(
                                changed.id(),
                                io.tapstate.core.lifecycle.PipelineState.RUNNING,
                                changedHash,
                                false,
                                null,
                                false,
                                null));
                        return changedHash;
                    };
            return new io.tapstate.control.core.PipelineStartService(lifecycle, evaluator, racingWriter);
        }
    }
}
