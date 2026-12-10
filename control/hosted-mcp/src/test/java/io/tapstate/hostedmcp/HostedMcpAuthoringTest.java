package io.tapstate.hostedmcp;

import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import io.tapstate.control.core.ApplyService;
import io.tapstate.control.core.ArtifactMutationService;
import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.DataBrowserFollows;
import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PipelineRepresentation;
import io.tapstate.control.core.PipelineViewService;
import io.tapstate.control.core.PlanAdvisories;
import io.tapstate.control.core.SchemaDerivation;
import io.tapstate.control.core.SourceError;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.control.core.SourceRepresentation;
import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.Observation;
import io.tapstate.core.model.Metadata;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.ArtifactMutation;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.AuditRecord;
import io.tapstate.spi.store.ConsumerOffset;
import io.tapstate.spi.store.DesiredStore;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.ObservationStore;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.spi.store.PipelineDraftStore;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.SchemaVersion;
import io.tapstate.spi.store.SrsMeta;
import io.tapstate.spi.store.SrsMetaStore;
import io.tapstate.spi.store.StateStore;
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
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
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

class HostedMcpAuthoringTest {
    private static final KeyPair KEYS = keys();
    private static final String ISSUER = "https://cloud.example.test";
    private static final String CLUSTER_A = "cluster-a";
    private static final String CLUSTER_B = "cluster-b";
    private static final String SECRET_HOST = "pilot-db-secret.internal";
    private static final String SECRET_PASSWORD = "top-secret-password-marker";
    private static final Instant BASE_TIME = Instant.parse("2026-12-06T12:00:00Z");

    private static ServletWebServerApplicationContext application;
    private static int port;
    private static MutableClock clock;
    private static InMemoryArtifactStore artifacts;
    private static InMemoryDraftStore drafts;
    private static RecordingDesiredStore desired;
    private static List<AuditRecord> audits;
    private static AtomicReference<Runnable> beforeWriteHook;

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @BeforeAll
    static void start() {
        clock = new MutableClock(BASE_TIME);
        artifacts = new InMemoryArtifactStore();
        drafts = new InMemoryDraftStore(artifacts);
        desired = new RecordingDesiredStore();
        audits = new ArrayList<>();
        beforeWriteHook = new AtomicReference<>(() -> { });
        application = (ServletWebServerApplicationContext) SpringApplication.run(Application.class,
                "--server.port=0", "--spring.main.banner-mode=off");
        port = application.getWebServer().getPort();
    }

    @AfterAll
    static void stop() {
        if (application != null) {
            application.close();
        }
    }

    @BeforeEach
    void resetState() {
        clock.set(BASE_TIME);
        beforeWriteHook.set(() -> { });
        artifacts.clear();
        drafts.clear();
        desired.clear();
        audits.clear();
        artifacts.seed(new SourceResource(
                "existing_orders",
                new Metadata(Map.of(), "Pre-seeded source"),
                "mysql",
                Map.of("host", SECRET_HOST, "port", "3306", "database", "orders",
                        "username", "pilot", "password", SECRET_PASSWORD),
                SourceMode.SNAPSHOT,
                null,
                null,
                null));
    }

    private static Map<String, Object> mysqlConfig(String password) {
        return Map.of(
                "host", SECRET_HOST,
                "port", 3306,
                "database", "orders",
                "username", "pilot",
                "password", password);
    }

    @Test
    void createsSourcesDirectlyWithWebFormParametersWithoutSecretsOrOverwritingDuplicates() throws Exception {
        // Legacy source_profile_list tool is permanently removed.
        HttpResponse<String> legacyList = callTool("source_profile_list", Map.of(), List.of("workload:read"), CLUSTER_A);
        assertThat(legacyList.statusCode()).isEqualTo(400);

        // Legacy profileId parameter is rejected before dispatch.
        HttpResponse<String> profileRefused = callTool("source_create",
                Map.of("id", "legacy_orders", "profileId", "pilot-mysql"),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(profileRefused.statusCode()).isEqualTo(200);
        assertThat(isToolError(profileRefused)).isTrue();
        assertThat(structured(profileRefused).path("code").asString()).isEqualTo(ControlError.MALFORMED_REQUEST.code());
        assertThat(artifacts.get("legacy_orders")).isEmpty();
        assertThat(audits).isEmpty();

        // Direct Web-form Source creation supports CDC mode (not restricted to snapshot), stores credentials verbatim
        // without expanding server env vars, and returns redacted config + configuredSecrets names only.
        HttpResponse<String> createdCdc = callTool("source_create",
                Map.of(
                        "id", "cdc_orders",
                        "connector", "mysql",
                        "mode", "cdc",
                        "metadata", Map.of("labels", Map.of("env", "prod"), "description", "CDC orders"),
                        "config", mysqlConfig("${PATH}")),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(createdCdc.statusCode()).isEqualTo(200);
        assertThat(isToolError(createdCdc)).as(createdCdc.body()).isFalse();
        JsonNode cdcResult = structured(createdCdc);
        assertThat(cdcResult.path("id").asString()).isEqualTo("cdc_orders");
        assertThat(cdcResult.path("connector").asString()).isEqualTo("mysql");
        assertThat(cdcResult.path("mode").asString()).isEqualTo("cdc");
        assertThat(cdcResult.path("metadata").path("description").asString()).isEqualTo("CDC orders");
        assertThat(cdcResult.path("config").path("host").asString()).isEqualTo(SECRET_HOST);
        assertThat(cdcResult.path("config").has("password")).isFalse();
        assertThat(cdcResult.path("configuredSecrets").get(0).asString()).isEqualTo("password");
        assertThat(cdcResult.has("profileId")).isFalse();
        assertThat(createdCdc.body()).doesNotContain("${PATH}");
        SourceResource storedCdc = (SourceResource) artifacts.get("cdc_orders").orElseThrow();
        assertThat(storedCdc.mode()).isEqualTo(SourceMode.CDC);
        assertThat(storedCdc.config()).containsEntry("password", "${PATH}");

        // Valid snapshot Source creation with user-supplied password returns a secret-redacted view.
        HttpResponse<String> created = callTool("source_create",
                Map.of(
                        "id", "pilot_orders",
                        "connector", "mysql",
                        "mode", "snapshot",
                        "metadata", Map.of("description", "Orders snapshot"),
                        "config", mysqlConfig(SECRET_PASSWORD)),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(created.statusCode()).isEqualTo(200);
        assertThat(isToolError(created)).as(created.body()).isFalse();
        JsonNode createdResult = structured(created);
        assertThat(createdResult.path("id").asString()).isEqualTo("pilot_orders");
        assertThat(createdResult.path("connector").asString()).isEqualTo("mysql");
        assertThat(createdResult.path("mode").asString()).isEqualTo("snapshot");
        assertThat(createdResult.path("config").has("password")).isFalse();
        assertThat(createdResult.path("configuredSecrets").get(0).asString()).isEqualTo("password");
        assertThat(createdResult.path("contentHash").asString()).isNotBlank();
        assertThat(createdResult.path("callId").asString()).isEqualTo("call-a");
        assertThat(created.body()).doesNotContain(SECRET_PASSWORD);

        SourceResource stored = (SourceResource) artifacts.get("pilot_orders").orElseThrow();
        String originalHash = CanonicalHash.of(stored);
        assertThat(stored.mode()).isEqualTo(SourceMode.SNAPSHOT);
        assertThat(stored.connector()).isEqualTo("mysql");
        assertThat(stored.config()).containsEntry("password", SECRET_PASSWORD);
        assertThat(stored.metadata().description()).isEqualTo("Orders snapshot");
        assertThat(audits).hasSize(2);
        assertThat(audits.get(1)).satisfies(record -> {
            assertThat(record.principal()).isEqualTo("user-a");
            assertThat(record.operationId()).isEqualTo("source.create");
            assertThat(record.resourceId()).isEqualTo("pilot_orders");
        });

        // Duplicate ID preserves the existing artifact and its content hash without disclosing passwords.
        HttpResponse<String> duplicate = callTool("source_create",
                Map.of(
                        "id", "pilot_orders",
                        "connector", "mysql",
                        "metadata", Map.of("description", "Overwrite attempt"),
                        "config", mysqlConfig(SECRET_PASSWORD)),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(duplicate.statusCode()).isEqualTo(200);
        assertThat(isToolError(duplicate)).isTrue();
        assertThat(structured(duplicate).path("code").asString()).isEqualTo(SourceError.ALREADY_EXISTS.code());
        assertThat(CanonicalHash.of(artifacts.get("pilot_orders").orElseThrow())).isEqualTo(originalHash);
        assertThat(duplicate.body()).doesNotContain(SECRET_PASSWORD);

        // Pre-seeded Source is likewise preserved on duplicate ID.
        String seededHash = CanonicalHash.of(artifacts.get("existing_orders").orElseThrow());
        HttpResponse<String> duplicateSeeded = callTool("source_create",
                Map.of("id", "existing_orders", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD)),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(isToolError(duplicateSeeded)).isTrue();
        assertThat(structured(duplicateSeeded).path("code").asString()).isEqualTo(SourceError.ALREADY_EXISTS.code());
        assertThat(CanonicalHash.of(artifacts.get("existing_orders").orElseThrow())).isEqualTo(seededHash);
    }

    @Test
    void createsReadsEditsPreviewsAndPublishesDraftAsStoppedPipeline() throws Exception {
        // 1. Create Source directly with Web-form config so the Pipeline references a real Source.
        HttpResponse<String> createdSource = callTool("source_create",
                Map.of("id", "crm_orders", "connector", "mysql", "mode", "snapshot",
                        "config", mysqlConfig(SECRET_PASSWORD)),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(isToolError(createdSource)).as(createdSource.body()).isFalse();

        Map<String, Object> initialGraph = Map.of(
                "nodes", List.of(
                        Map.of("id", "source-orders", "type", "source", "sourceId", "crm_orders",
                                "table", "orders", "config", Map.of(), "metadata", Map.of()),
                        Map.of("id", "orders-view", "type", "view",
                                "config", Map.of("primaryKey", "id", "writeMode", "upsert"),
                                "metadata", Map.of("viewId", "orders_view"))),
                "edges", List.of(
                        Map.of("id", "e1", "source", "source-orders", "target", "orders-view")));

        // 2. Create editable DAG draft (revision 1).
        HttpResponse<String> createdDraft = callTool("pipeline_draft_create",
                Map.of("pipelineId", "orders_sync", "mode", "dag", "name", "Orders Sync",
                        "description", "Initial draft", "graph", initialGraph),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(createdDraft.statusCode()).isEqualTo(200);
        assertThat(isToolError(createdDraft)).isFalse();
        JsonNode draftBody = structured(createdDraft);
        assertThat(draftBody.path("pipelineId").asText()).isEqualTo("orders_sync");
        assertThat(draftBody.path("revision").asLong()).isEqualTo(1L);
        assertThat(draftBody.path("mode").asText()).isEqualTo("dag");
        assertThat(draftBody.path("updatedBy").asText()).isEqualTo("user-a");
        assertThat(draftBody.path("consolePath").asText()).isEqualTo("/pipelines/orders_sync/build");
        assertThat(artifacts.get("orders_sync")).isEmpty();

        // Duplicate create preserves revision 1 intact.
        HttpResponse<String> duplicateDraft = callTool("pipeline_draft_create",
                Map.of("pipelineId", "orders_sync", "mode", "dag", "name", "Overwrite",
                        "graph", initialGraph),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(isToolError(duplicateDraft)).isTrue();
        assertThat(structured(duplicateDraft).path("code").asText())
                .isEqualTo(PipelineDraftError.ALREADY_EXISTS.code());

        // 3. Read back full editable draft with read-only grant.
        HttpResponse<String> fetched = callTool("pipeline_draft_get",
                Map.of("pipelineId", "orders_sync"), List.of("workload:read"), CLUSTER_A);
        assertThat(fetched.statusCode()).isEqualTo(200);
        assertThat(isToolError(fetched)).isFalse();
        assertThat(structured(fetched).path("revision").asLong()).isEqualTo(1L);
        assertThat(structured(fetched).path("name").asText()).isEqualTo("Orders Sync");
        assertThat(structured(fetched).path("graph").path("nodes")).hasSize(2);
        assertThat(structured(fetched).path("consolePath").asText()).isEqualTo("/pipelines/orders_sync/build");

        // 4. Edit draft using expectedRevision=1 -> advances to revision 2.
        Map<String, Object> editedGraph = Map.of(
                "nodes", List.of(
                        Map.of("id", "source-orders", "type", "source", "sourceId", "crm_orders",
                                "table", "orders", "config", Map.of(), "metadata", Map.of()),
                        Map.of("id", "orders-view", "type", "view",
                                "config", Map.of("primaryKey", "id", "writeMode", "append"),
                                "metadata", Map.of("viewId", "orders_view"))),
                "edges", List.of(
                        Map.of("id", "e1", "source", "source-orders", "target", "orders-view")));
        HttpResponse<String> edited = callTool("pipeline_draft_replace",
                Map.of("pipelineId", "orders_sync", "expectedRevision", 1, "mode", "dag",
                        "name", "Orders Sync v2", "description", "Append mode", "graph", editedGraph),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(edited.statusCode()).isEqualTo(200);
        assertThat(isToolError(edited)).isFalse();
        assertThat(structured(edited).path("revision").asLong()).isEqualTo(2L);
        assertThat(structured(edited).path("updatedBy").asText()).isEqualTo("user-a");

        // 5. Stale expectedRevision=1 returns REVISION_CONFLICT and preserves revision 2.
        HttpResponse<String> conflict = callTool("pipeline_draft_replace",
                Map.of("pipelineId", "orders_sync", "expectedRevision", 1, "mode", "dag",
                        "name", "Stale Edit", "graph", initialGraph),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(conflict.statusCode()).isEqualTo(200);
        assertThat(isToolError(conflict)).isTrue();
        assertThat(structured(conflict).path("code").asText())
                .isEqualTo(PipelineDraftError.REVISION_CONFLICT.code());
        assertThat(drafts.get("orders_sync").orElseThrow().revision()).isEqualTo(2L);
        assertThat(drafts.get("orders_sync").orElseThrow().name()).isEqualTo("Orders Sync v2");

        // 6. Preview revision 2 compiles valid DSL without mutating applied artifacts.
        HttpResponse<String> preview = callTool("pipeline_draft_preview",
                Map.of("pipelineId", "orders_sync", "revision", 2),
                List.of("workload:read"), CLUSTER_A);
        assertThat(preview.statusCode()).isEqualTo(200);
        assertThat(isToolError(preview)).isFalse();
        assertThat(structured(preview).path("dsl").asText())
                .contains("kind: pipeline", "id: orders_sync", "- id: crm_orders", "write_mode: append");
        assertThat(artifacts.get("orders_sync")).isEmpty();

        // 7. Explicitly publish reviewed revision 2 -> produces a stopped Pipeline, never starts it.
        HttpResponse<String> published = callTool("pipeline_draft_publish",
                Map.of("pipelineId", "orders_sync", "revision", 2),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(published.statusCode()).isEqualTo(200);
        assertThat(isToolError(published)).isFalse();
        JsonNode pubResult = structured(published);
        assertThat(pubResult.path("published").asBoolean()).isTrue();
        assertThat(pubResult.path("state").asText()).isEqualTo("stopped");
        assertThat(pubResult.path("artifactHash").asText()).isNotBlank();
        assertThat(pubResult.path("consolePath").asText()).isEqualTo("/pipelines/orders_sync/build");
        assertThat(artifacts.get("orders_sync")).isPresent().get().isInstanceOf(PipelineResource.class);
        assertThat(desired.saves).isEmpty();

        // 8. pipeline_get reads the published Pipeline cleanly without Source credentials.
        HttpResponse<String> applied = callTool("pipeline_get",
                Map.of("id", "orders_sync"), List.of("workload:read"), CLUSTER_A);
        assertThat(applied.statusCode()).isEqualTo(200);
        assertThat(isToolError(applied)).isFalse();
        assertThat(structured(applied).path("id").asText()).isEqualTo("orders_sync");
        assertThat(structured(applied).path("contentHash").asText()).isEqualTo(pubResult.path("artifactHash").asText());
        assertThat(structured(applied).path("state").asText()).isEqualTo("stopped");
        assertThat(structured(applied).path("sources").get(0).path("id").asText()).isEqualTo("crm_orders");
        assertThat(structured(applied).path("sources").get(0).path("connector").asText()).isEqualTo("mysql");
        assertThat(applied.body()).doesNotContain(SECRET_HOST, SECRET_PASSWORD);

        // 9. Republishing over an existing Pipeline is refused with ARTIFACT_CONFLICT to preserve first-publish semantics.
        HttpResponse<String> republished = callTool("pipeline_draft_publish",
                Map.of("pipelineId", "orders_sync", "revision", 2),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(republished.statusCode()).isEqualTo(200);
        assertThat(isToolError(republished)).isTrue();
        assertThat(structured(republished).path("code").asText())
                .isEqualTo(PipelineDraftError.ARTIFACT_CONFLICT.code());
        assertThat(CanonicalHash.of(artifacts.get("orders_sync").orElseThrow()))
                .isEqualTo(pubResult.path("artifactHash").asText());
    }

    @Test
    void enforcesWriteScopeDeadlineAndInstanceBindingBeforeDurableDispatch() throws Exception {
        // Read-only grant gets 403 insufficient_scope and never touches storage or audit.
        HttpResponse<String> scopeDenied = callTool("source_create",
                Map.of("id", "blocked_source", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD)),
                List.of("workload:read"), CLUSTER_A);
        assertThat(scopeDenied.statusCode()).isEqualTo(403);
        assertThat(scopeDenied.headers().firstValue("WWW-Authenticate"))
                .contains("Bearer error=\"insufficient_scope\", scope=\"workload:read workload:write\"");
        assertThat(artifacts.get("blocked_source")).isEmpty();
        assertThat(audits).isEmpty();

        // Wrong Cluster identity gets 401 and never touches storage.
        HttpResponse<String> wrongCluster = callTool("source_create",
                Map.of("id", "wrong_cluster_source", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD)),
                List.of("workload:read", "workload:write"), CLUSTER_B);
        assertThat(wrongCluster.statusCode()).isEqualTo(401);
        assertThat(artifacts.get("wrong_cluster_source")).isEmpty();

        // Tampered request body bytes with signature from original body get 401.
        byte[] signedBody = requestBody("source_create",
                Map.of("id", "orig", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD)));
        byte[] tamperedBody = requestBody("source_create",
                Map.of("id", "tampered", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD)));
        String tokenForOrig = credential(signedBody, "tools/call", "source_create",
                List.of("workload:read", "workload:write"), CLUSTER_A);
        HttpResponse<String> tampered = post(tamperedBody, tokenForOrig);
        assertThat(tampered.statusCode()).isEqualTo(401);
        assertThat(artifacts.get("tampered")).isEmpty();

        // Pause a valid write right before durable dispatch until its signed deadline passes -> cannot start.
        beforeWriteHook.set(() -> clock.set(BASE_TIME.plusSeconds(25)));
        HttpResponse<String> expiredAtDispatch = callTool("source_create",
                Map.of("id", "late_source", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD)),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(expiredAtDispatch.statusCode()).isEqualTo(200);
        assertThat(isToolError(expiredAtDispatch)).isTrue();
        assertThat(structured(expiredAtDispatch).path("code").asString())
                .isEqualTo(ControlError.UNAUTHENTICATED.code());
        assertThat(artifacts.get("late_source")).isEmpty();
        assertThat(audits).isEmpty();

        // Cluster clock ahead of gateway within skew leeway still allows immediate write,
        // while keeping the local dispatch deadline bounded to the token TTL.
        clock.set(BASE_TIME);
        beforeWriteHook.set(() -> { });
        byte[] skewedBody = requestBody("source_create",
                Map.of("id", "skewed_source", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD)));
        String skewedToken = credential(skewedBody, "tools/call", "source_create",
                List.of("workload:read", "workload:write"), CLUSTER_A,
                claims -> claims.issueTime(Date.from(clock.instant().minusSeconds(40)))
                        .expirationTime(Date.from(clock.instant().minusSeconds(20))));
        HttpResponse<String> skewedOk = post(skewedBody, skewedToken);
        assertThat(skewedOk.statusCode()).isEqualTo(200);
        assertThat(isToolError(skewedOk)).as(skewedOk.body()).isFalse();
        assertThat(artifacts.get("skewed_source")).isPresent();

        // A skewed token stalled beyond its 20s TTL is still refused before durable dispatch.
        clock.set(BASE_TIME);
        beforeWriteHook.set(() -> clock.set(BASE_TIME.plusSeconds(21)));
        byte[] stalledSkewedBody = requestBody("source_create",
                Map.of("id", "stalled_skewed_source", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD)));
        String stalledSkewedToken = credential(stalledSkewedBody, "tools/call", "source_create",
                List.of("workload:read", "workload:write"), CLUSTER_A,
                claims -> claims.issueTime(Date.from(clock.instant().plusSeconds(5)))
                        .expirationTime(Date.from(clock.instant().plusSeconds(25))));
        HttpResponse<String> stalledSkewed = post(stalledSkewedBody, stalledSkewedToken);
        assertThat(stalledSkewed.statusCode()).isEqualTo(200);
        assertThat(isToolError(stalledSkewed)).isTrue();
        assertThat(structured(stalledSkewed).path("code").asString())
                .isEqualTo(ControlError.UNAUTHENTICATED.code());
        assertThat(artifacts.get("stalled_skewed_source")).isEmpty();

        // A past-exp skewed token stalled beyond its 20s TTL is also refused before durable dispatch.
        clock.set(BASE_TIME);
        beforeWriteHook.set(() -> clock.set(BASE_TIME.plusSeconds(21)));
        byte[] stalledPastBody = requestBody("source_create",
                Map.of("id", "stalled_past_skewed_source", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD)));
        String stalledPastToken = credential(stalledPastBody, "tools/call", "source_create",
                List.of("workload:read", "workload:write"), CLUSTER_A,
                claims -> claims.issueTime(Date.from(clock.instant().minusSeconds(40)))
                        .expirationTime(Date.from(clock.instant().minusSeconds(20))));
        HttpResponse<String> stalledPast = post(stalledPastBody, stalledPastToken);
        assertThat(stalledPast.statusCode()).isEqualTo(200);
        assertThat(isToolError(stalledPast)).isTrue();
        assertThat(structured(stalledPast).path("code").asString())
                .isEqualTo(ControlError.UNAUTHENTICATED.code());
        assertThat(artifacts.get("stalled_past_skewed_source")).isEmpty();
    }

    @Test
    void authorsWizardDraftsAndListsResourcesThroughOperationsFacade() throws Exception {
        Map<String, Object> wizardV1 = Map.of(
                "root", Map.of(
                        "id", "root-orders",
                        "sourceId", "existing_orders",
                        "table", "orders",
                        "key", List.of("id"),
                        "preTransforms", List.of(
                                Map.of("id", "t-clean", "type", "map",
                                        "fields", Map.of("id", "id"), "softDelete", "   "))),
                "related", List.of(
                        Map.of("id", "rel-customer", "parentId", "root-orders",
                                "sourceId", "existing_orders", "table", "customers",
                                "relation", Map.of(
                                        "on", List.of(Map.of("childField", "id", "parentField", "customer_id")),
                                        "shape", "object",
                                        "path", "customer"),
                                "preTransforms", List.of())),
                "transforms", List.of(
                        Map.of("id", "t-doc", "type", "map",
                                "fields", Map.of("status", "status"), "softDelete", "is_deleted")),
                "output", Map.of("kind", "view", "config", Map.of("viewId", "orders_wizard_view")));

        HttpResponse<String> created = callTool("pipeline_draft_create",
                Map.of("pipelineId", "wizard_sync", "mode", "wizard", "name", "Wizard Sync",
                        "wizard", wizardV1),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(isToolError(created)).isFalse();
        assertThat(structured(created).path("mode").asText()).isEqualTo("wizard");

        HttpResponse<String> fetched = callTool("pipeline_draft_get",
                Map.of("pipelineId", "wizard_sync"), List.of("workload:read"), CLUSTER_A);
        assertThat(isToolError(fetched)).isFalse();
        JsonNode wizardWire = structured(fetched).path("wizard");
        assertThat(wizardWire.path("related").get(0).path("relation").path("shape").asText()).isEqualTo("object");
        assertThat(wizardWire.path("related").get(0).path("relation").has("orOn")).isFalse();
        assertThat(wizardWire.path("root").path("preTransforms").get(0).path("softDelete").isNull()).isTrue();

        HttpResponse<String> replaced = callTool("pipeline_draft_replace",
                Map.of("pipelineId", "wizard_sync", "expectedRevision", 1, "mode", "wizard",
                        "name", "Wizard Sync v2", "wizard", wizardV1),
                List.of("workload:read", "workload:write"), CLUSTER_A);
        assertThat(isToolError(replaced)).isFalse();
        assertThat(structured(replaced).path("revision").asLong()).isEqualTo(2L);

        // Publish a DAG draft as well so pipeline_list and pipeline_draft_list cover published markers.
        Map<String, Object> dagGraph = Map.of(
                "nodes", List.of(
                        Map.of("id", "s1", "type", "source", "sourceId", "existing_orders",
                                "table", "orders", "config", Map.of(), "metadata", Map.of()),
                        Map.of("id", "v1", "type", "view",
                                "config", Map.of("primaryKey", "id", "writeMode", "append"),
                                "metadata", Map.of("viewId", "dag_v1"))),
                "edges", List.of(Map.of("id", "e1", "source", "s1", "target", "v1")));
        assertThat(isToolError(callTool("pipeline_draft_create",
                Map.of("pipelineId", "dag_published", "mode", "dag", "graph", dagGraph),
                List.of("workload:read", "workload:write"), CLUSTER_A))).isFalse();
        assertThat(isToolError(callTool("pipeline_draft_publish",
                Map.of("pipelineId", "dag_published", "revision", 1),
                List.of("workload:read", "workload:write"), CLUSTER_A))).isFalse();

        HttpResponse<String> sourcesList = callTool("source_list",
                Map.of("limit", 10, "offset", 0), List.of("workload:read"), CLUSTER_A);
        assertThat(structured(sourcesList).path("items")).hasSize(1);

        HttpResponse<String> pipelinesList = callTool("pipeline_list",
                Map.of("limit", 10, "offset", 0), List.of("workload:read"), CLUSTER_A);
        assertThat(structured(pipelinesList).path("items")).hasSize(1);

        HttpResponse<String> draftsList = callTool("pipeline_draft_list",
                Map.of("limit", 10, "offset", 0), List.of("workload:read"), CLUSTER_A);
        assertThat(structured(draftsList).path("items")).hasSize(2);
    }

    @Test
    void validatesDraftPayloadsOperationArgumentsAndSourceProfileInvariants() {
        var directAccess = application.getBean(HostedMcpAccess.class);
        var writeReq = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user-a", "org-a", CLUSTER_A, "call-val",
                java.util.Set.of("workload:read", "workload:write"), clock.instant().plusSeconds(20));
        var readReq = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user-a", "org-a", CLUSTER_A, "call-read",
                java.util.Set.of("workload:read"), clock.instant().plusSeconds(20));

        assertRefused(directAccess, readReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "s", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD)), ControlError.FORBIDDEN);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "s", "profileId", "legacy-profile"), ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "s", "connector", "mysql", "config", "not-an-object"), ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "s", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD), "mode", "invalid"),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, readReq, io.tapstate.control.core.ControlOperations.SOURCE_LIST,
                Map.of("extra", 1), ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, readReq, io.tapstate.control.core.ControlOperations.SOURCE_LIST,
                Map.of("limit", 0), ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, readReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_GET,
                Map.of("pipelineId", "missing_draft"), PipelineDraftError.NOT_FOUND);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_REPLACE,
                Map.of("pipelineId", "missing_draft", "expectedRevision", 1, "mode", "dag", "graph", Map.of()),
                PipelineDraftError.NOT_FOUND);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_PUBLISH,
                Map.of("pipelineId", "missing_draft", "revision", 1), PipelineDraftError.NOT_FOUND);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_PUBLISH,
                Map.of("pipelineId", "missing_draft", "revision", 0), ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_CREATE,
                Map.of("pipelineId", "bad_schema", "schemaVersion", "one", "mode", "dag", "graph", Map.of()),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_CREATE,
                Map.of("pipelineId", "bad_hash", "mode", "dag", "baseArtifactHash", 123, "graph", Map.of()),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_CREATE,
                Map.of("pipelineId", "bad_graph", "mode", "dag", "graph", "not-an-object"),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_CREATE,
                Map.of("pipelineId", "bad_soft_delete", "mode", "wizard", "wizard", Map.of(
                        "transforms", List.of(Map.of("id", "t1", "type", "filter", "softDelete", "del")))),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_CREATE,
                Map.of("pipelineId", "dup_soft_delete", "mode", "wizard", "wizard", Map.of(
                        "transforms", List.of(Map.of("id", "t1", "type", "map",
                                "fields", Map.of("del", "del"), "softDelete", "del")))),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_CREATE,
                Map.of("pipelineId", "typo_graph_key", "mode", "dag", "graph", Map.of("nods", List.of())),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_CREATE,
                Map.of("pipelineId", "typo_node_key", "mode", "dag", "graph", Map.of(
                        "nodes", List.of(Map.of("id", "s1", "type", "source", "sourceID", "existing_orders")))),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_CREATE,
                Map.of("pipelineId", "typo_wizard_key", "mode", "wizard", "wizard", Map.of(
                        "transforms", List.of(Map.of("id", "t1", "type", "map",
                                "fields", Map.of("id", "id"), "softDelte", "is_deleted")))),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_CREATE,
                Map.of("pipelineId", "numeric_or_on", "mode", "wizard", "wizard", Map.of(
                        "related", List.of(Map.of("id", "rel-1", "parentId", "root-1",
                                "sourceId", "existing_orders", "table", "customers",
                                "relation", Map.of("on", List.of(Map.of("childField", "id", "parentField", "cid")),
                                        "orOn", List.of(Map.of("childId", 123)),
                                        "shape", "object", "path", "customer"))))),
                ControlError.MALFORMED_REQUEST);
        assertThat(drafts.get("numeric_or_on")).isEmpty();

        @SuppressWarnings("unchecked")
        Map<String, Object> validOrOn = (Map<String, Object>) directAccess.execute(
                writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_CREATE,
                Map.of("pipelineId", "valid_or_on", "mode", "wizard", "wizard", Map.of(
                        "related", List.of(Map.of("id", "rel-1", "parentId", "root-1",
                                "sourceId", "existing_orders", "table", "customers",
                                "relation", Map.of("on", List.of(Map.of("childField", "id", "parentField", "cid")),
                                        "orOn", List.of(Map.of("childId", "parentId")),
                                        "shape", "object", "path", "customer"))))));
        assertThat(validOrOn).containsEntry("revision", 1L);
        assertThat(drafts.get("valid_or_on").orElseThrow().wizard().related().getFirst().relation().orOn())
                .containsExactly(Map.of("childId", "parentId"));
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_REPLACE,
                Map.of("pipelineId", "valid_or_on", "expectedRevision", Long.MAX_VALUE, "mode", "wizard",
                        "wizard", Map.of()),
                PipelineDraftError.REVISION_CONFLICT);
    }

    @Test
    void recreatingDeletedDraftReturnsCommittedTombstoneIncrementedRevision() {
        var directAccess = application.getBean(HostedMcpAccess.class);
        var writeReq = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user-a", "org-a", CLUSTER_A, "call-revive",
                java.util.Set.of("workload:read", "workload:write"), clock.instant().plusSeconds(20));

        @SuppressWarnings("unchecked")
        Map<String, Object> first = (Map<String, Object>) directAccess.execute(
                writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_CREATE,
                Map.of("pipelineId", "revived_sync", "mode", "dag", "graph", Map.of()));
        assertThat(first).containsEntry("revision", 1L);

        directAccess.execute(writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_REPLACE,
                Map.of("pipelineId", "revived_sync", "expectedRevision", 1, "mode", "dag", "graph", Map.of()));
        assertThat(drafts.delete("revived_sync", 2)).isEqualTo(PipelineDraftMutation.DELETED);

        @SuppressWarnings("unchecked")
        Map<String, Object> recreated = (Map<String, Object>) directAccess.execute(
                writeReq, io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_CREATE,
                Map.of("pipelineId", "revived_sync", "mode", "dag", "graph", Map.of()));
        assertThat(recreated).containsEntry("revision", 3L);
    }

    @Test
    void readsAndUpdatesSourcesWithWebFormConfigSecretPreservationClearSecretsAndOptimisticLocking() throws Exception {
        var scopes = List.of("workload:read", "workload:write");
        var createdResp = callTool("source_create", Map.of(
                "id", "adjustable_orders",
                "connector", "mysql",
                "mode", "snapshot",
                "metadata", Map.of("description", "Initial orders"),
                "config", mysqlConfig(SECRET_PASSWORD),
                "tables", List.of(
                        Map.of("type", "literal", "name", "orders"),
                        Map.of("type", "regex", "pattern", "audit_.*"))),
                scopes, CLUSTER_A);
        assertThat(isToolError(createdResp)).as(createdResp.body()).isFalse();
        assertThat(createdResp.body()).doesNotContain(SECRET_PASSWORD);
        JsonNode created = structured(createdResp);
        assertThat(created.path("config").path("host").asString()).isEqualTo(SECRET_HOST);
        assertThat(created.path("config").has("password")).isFalse();
        assertThat(created.path("configuredSecrets").get(0).asString()).isEqualTo("password");
        String hashV1 = created.path("contentHash").asString();
        assertThat(hashV1).isNotBlank();

        var fetchedResp = callTool("source_get", Map.of("id", "adjustable_orders"),
                List.of("workload:read"), CLUSTER_A);
        assertThat(isToolError(fetchedResp)).as(fetchedResp.body()).isFalse();
        assertThat(fetchedResp.body()).doesNotContain(SECRET_PASSWORD);
        JsonNode fetched = structured(fetchedResp);
        assertThat(fetched.path("contentHash").asString()).isEqualTo(hashV1);
        assertThat(fetched.path("config").has("password")).isFalse();
        assertThat(fetched.path("configuredSecrets").get(0).asString()).isEqualTo("password");
        assertThat(fetched.path("tables")).hasSize(2);

        // Partial update (metadata + tables + mode -> cdc) preserves stored config & password.
        var updatedArgs = new LinkedHashMap<String, Object>();
        updatedArgs.put("id", "adjustable_orders");
        updatedArgs.put("expectedContentHash", hashV1);
        updatedArgs.put("mode", "cdc");
        updatedArgs.put("metadata", Map.of("description", "Refined orders"));
        updatedArgs.put("tables", List.of(Map.of(
                "type", "spec", "name", "orders", "filter", "status = 'PAID'", "pk", List.of("id"))));
        var updatedResp = callTool("source_update", updatedArgs, scopes, CLUSTER_A);
        assertThat(isToolError(updatedResp)).as(updatedResp.body()).isFalse();
        assertThat(updatedResp.body()).doesNotContain(SECRET_PASSWORD);
        JsonNode updated = structured(updatedResp);
        String hashV2 = updated.path("contentHash").asString();
        assertThat(hashV2).isNotBlank().isNotEqualTo(hashV1);
        assertThat(updated.path("mode").asString()).isEqualTo("cdc");
        assertThat(updated.path("metadata").path("description").asString()).isEqualTo("Refined orders");
        assertThat(updated.path("tables").get(0).path("filter").asString()).isEqualTo("status = 'PAID'");

        SourceResource stored = (SourceResource) artifacts.get("adjustable_orders").orElseThrow();
        assertThat(stored.mode()).isEqualTo(SourceMode.CDC);
        assertThat(stored.config()).containsEntry("password", SECRET_PASSWORD).containsEntry("host", SECRET_HOST);

        // Stale expectedContentHash is refused with VERSION_CONFLICT.
        var staleResp = callTool("source_update", Map.of(
                "id", "adjustable_orders", "expectedContentHash", hashV1,
                "metadata", Map.of("description", "Stale")),
                scopes, CLUSTER_A);
        assertThat(isToolError(staleResp)).isTrue();
        assertThat(structured(staleResp).path("code").asString()).isEqualTo(SourceError.VERSION_CONFLICT.code());

        // Direct config update with rotated password and cleared metadata/tables succeeds without leaking new secret.
        String rotatedPassword = "rotated-secret-password";
        var rotatedArgs = new LinkedHashMap<String, Object>();
        rotatedArgs.put("id", "adjustable_orders");
        rotatedArgs.put("expectedContentHash", hashV2);
        rotatedArgs.put("config", Map.of("host", "replica.internal", "port", 3307,
                "database", "orders_ro", "username", "pilot", "password", rotatedPassword));
        rotatedArgs.put("metadata", null);
        rotatedArgs.put("tables", null);
        var rotatedResp = callTool("source_update", rotatedArgs, scopes, CLUSTER_A);
        assertThat(isToolError(rotatedResp)).as(rotatedResp.body()).isFalse();
        assertThat(rotatedResp.body()).doesNotContain(SECRET_PASSWORD, rotatedPassword);
        JsonNode rotated = structured(rotatedResp);
        assertThat(rotated.path("config").path("host").asString()).isEqualTo("replica.internal");
        assertThat(rotated.path("config").has("password")).isFalse();
        assertThat(rotated.has("metadata")).isFalse();
        assertThat(rotated.has("tables")).isFalse();
        SourceResource rotatedStored = (SourceResource) artifacts.get("adjustable_orders").orElseThrow();
        assertThat(rotatedStored.config()).containsEntry("password", rotatedPassword)
                .containsEntry("host", "replica.internal");

        // AWS RDS MySQL supports clearing optional password via clearSecrets.
        var rdsCreated = callTool("source_create", Map.of(
                "id", "rds_orders",
                "connector", "aws-rds-mysql",
                "config", Map.of("host", "rds.internal", "port", 3306, "database", "orders",
                        "username", "reader", "password", SECRET_PASSWORD)),
                scopes, CLUSTER_A);
        assertThat(isToolError(rdsCreated)).as(rdsCreated.body()).isFalse();
        assertThat(rdsCreated.body()).doesNotContain(SECRET_PASSWORD);
        String rdsHash = structured(rdsCreated).path("contentHash").asString();
        var rdsCleared = callTool("source_update", Map.of(
                "id", "rds_orders",
                "expectedContentHash", rdsHash,
                "clearSecrets", List.of("password")),
                scopes, CLUSTER_A);
        assertThat(isToolError(rdsCleared)).as(rdsCleared.body()).isFalse();
        assertThat(structured(rdsCleared).path("configuredSecrets")).isEmpty();
        assertThat(((SourceResource) artifacts.get("rds_orders").orElseThrow()).config())
                .doesNotContainKey("password");

        // Metadata-only update on a MongoDB alias Source preserves its stored credentialed URI without leaking it.
        String mongoUri = "mongodb://pilot:" + SECRET_PASSWORD + "@" + SECRET_HOST + ":27017/orders";
        artifacts.seed(new SourceResource("aliyun_mongo_orders", new Metadata(Map.of(), "Before"),
                "aliyun-db-mongodb", Map.of("isUri", true, "uri", mongoUri),
                SourceMode.SNAPSHOT, null, null, null));
        String mongoHash = CanonicalHash.of(artifacts.get("aliyun_mongo_orders").orElseThrow());
        var mongoUpdated = callTool("source_update", Map.of(
                "id", "aliyun_mongo_orders", "expectedContentHash", mongoHash,
                "metadata", Map.of("description", "After")),
                scopes, CLUSTER_A);
        assertThat(isToolError(mongoUpdated)).as(mongoUpdated.body()).isFalse();
        assertThat(mongoUpdated.body()).doesNotContain(SECRET_PASSWORD);
        assertThat(structured(mongoUpdated).path("config").path("uri").asString())
                .isEqualTo("mongodb://<redacted>@" + SECRET_HOST + ":27017/orders");
        SourceResource updatedMongo = (SourceResource) artifacts.get("aliyun_mongo_orders").orElseThrow();
        assertThat(updatedMongo.metadata().description()).isEqualTo("After");
        assertThat(updatedMongo.config()).containsEntry("uri", mongoUri);
    }

    @Test
    void rejectsConnectorChangeWithoutConfigWhilePreservingSecretsOnSameConnectorUpdate() throws Exception {
        var scopes = List.of("workload:read", "workload:write");
        var createdResp = callTool("source_create", Map.of(
                "id", "connector_guard_orders",
                "connector", "mysql",
                "mode", "snapshot",
                "config", mysqlConfig(SECRET_PASSWORD)),
                scopes, CLUSTER_A);
        assertThat(isToolError(createdResp)).as(createdResp.body()).isFalse();
        String hashV1 = structured(createdResp).path("contentHash").asString();

        // Changing connector without supplying config is rejected and leaves stored source and password intact.
        var rejectedResp = callTool("source_update", Map.of(
                "id", "connector_guard_orders",
                "expectedContentHash", hashV1,
                "connector", "aws-rds-mysql"),
                scopes, CLUSTER_A);
        assertThat(isToolError(rejectedResp)).as(rejectedResp.body()).isTrue();
        assertThat(structured(rejectedResp).path("code").asString()).isEqualTo(ControlError.MALFORMED_REQUEST.code());
        assertThat(rejectedResp.body()).doesNotContain(SECRET_PASSWORD);
        SourceResource unchanged = (SourceResource) artifacts.get("connector_guard_orders").orElseThrow();
        assertThat(unchanged.connector()).isEqualTo("mysql");
        assertThat(unchanged.config()).containsEntry("password", SECRET_PASSWORD).containsEntry("host", SECRET_HOST);
        assertThat(CanonicalHash.of(unchanged)).isEqualTo(hashV1);

        // Passing the same connector without config still succeeds and preserves stored config and secrets.
        var sameConnectorResp = callTool("source_update", Map.of(
                "id", "connector_guard_orders",
                "expectedContentHash", hashV1,
                "connector", "mysql",
                "metadata", Map.of("description", "Same connector update")),
                scopes, CLUSTER_A);
        assertThat(isToolError(sameConnectorResp)).as(sameConnectorResp.body()).isFalse();
        assertThat(sameConnectorResp.body()).doesNotContain(SECRET_PASSWORD);
        JsonNode sameConnectorBody = structured(sameConnectorResp);
        String hashV2 = sameConnectorBody.path("contentHash").asString();
        assertThat(sameConnectorBody.path("configuredSecrets").get(0).asString()).isEqualTo("password");
        SourceResource afterSameConnector = (SourceResource) artifacts.get("connector_guard_orders").orElseThrow();
        assertThat(afterSameConnector.connector()).isEqualTo("mysql");
        assertThat(afterSameConnector.metadata().description()).isEqualTo("Same connector update");
        assertThat(afterSameConnector.config()).containsEntry("password", SECRET_PASSWORD)
                .containsEntry("host", SECRET_HOST);

        // Changing connector WITH explicit config succeeds and replaces connector and config cleanly.
        String rdsPassword = "rds-explicit-password";
        var explicitChangeResp = callTool("source_update", Map.of(
                "id", "connector_guard_orders",
                "expectedContentHash", hashV2,
                "connector", "aws-rds-mysql",
                "config", Map.of("host", "rds.internal", "port", 3306, "database", "orders",
                        "username", "reader", "password", rdsPassword)),
                scopes, CLUSTER_A);
        assertThat(isToolError(explicitChangeResp)).as(explicitChangeResp.body()).isFalse();
        assertThat(explicitChangeResp.body()).doesNotContain(SECRET_PASSWORD, rdsPassword);
        SourceResource afterExplicitChange = (SourceResource) artifacts.get("connector_guard_orders").orElseThrow();
        assertThat(afterExplicitChange.connector()).isEqualTo("aws-rds-mysql");
        assertThat(afterExplicitChange.config()).containsEntry("host", "rds.internal")
                .containsEntry("password", rdsPassword);

        // Direct operation check verifies sources.replace is never called when connector changes without config.
        SourceProjectionService mockSources = org.mockito.Mockito.mock(SourceProjectionService.class);
        org.mockito.Mockito.when(mockSources.get("guarded_src")).thenReturn(new io.tapstate.control.core.SourceView(
                "guarded_src", null, "mysql", Map.of("host", SECRET_HOST), List.of("password"),
                "snapshot", null, Map.of(), null, null, "hash-guard"));
        HostedMcpOperations directOps = new HostedMcpOperations(mockSources, null, null,
                new AuditGate(record -> { }, clock), clock);
        var writeReq = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user-a", "org-a", CLUSTER_A, "call-connector-guard",
                java.util.Set.of("workload:read", "workload:write"), clock.instant().plusSeconds(20));
        assertRefused(directOps, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_UPDATE,
                Map.of("id", "guarded_src", "expectedContentHash", "hash-guard", "connector", "aws-rds-mysql"),
                ControlError.MALFORMED_REQUEST);
        org.mockito.Mockito.verify(mockSources, org.mockito.Mockito.never())
                .replace(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                        org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
    }

    @Test
    void mergesPartialNestedMetadataFieldsAndAllowsExplicitClearing() throws Exception {
        var scopes = List.of("workload:read", "workload:write");
        var createdResp = callTool("source_create", Map.of(
                "id", "metadata_merge_orders",
                "connector", "mysql",
                "mode", "snapshot",
                "metadata", Map.of("labels", Map.of("team", "sales"), "description", "old"),
                "config", mysqlConfig(SECRET_PASSWORD)),
                scopes, CLUSTER_A);
        assertThat(isToolError(createdResp)).as(createdResp.body()).isFalse();
        String hashV1 = structured(createdResp).path("contentHash").asString();

        // Updating only description preserves existing labels.
        var descOnlyResp = callTool("source_update", Map.of(
                "id", "metadata_merge_orders",
                "expectedContentHash", hashV1,
                "metadata", Map.of("description", "new")),
                scopes, CLUSTER_A);
        assertThat(isToolError(descOnlyResp)).as(descOnlyResp.body()).isFalse();
        JsonNode descOnlyBody = structured(descOnlyResp);
        assertThat(descOnlyBody.path("metadata").path("description").asString()).isEqualTo("new");
        assertThat(descOnlyBody.path("metadata").path("labels").path("team").asString()).isEqualTo("sales");
        SourceResource afterDescOnly = (SourceResource) artifacts.get("metadata_merge_orders").orElseThrow();
        assertThat(afterDescOnly.metadata().description()).isEqualTo("new");
        assertThat(afterDescOnly.metadata().labels()).containsExactlyEntriesOf(Map.of("team", "sales"));
        String hashV2 = descOnlyBody.path("contentHash").asString();

        // Updating only labels preserves existing description.
        var labelsOnlyResp = callTool("source_update", Map.of(
                "id", "metadata_merge_orders",
                "expectedContentHash", hashV2,
                "metadata", Map.of("labels", Map.of("env", "prod"))),
                scopes, CLUSTER_A);
        assertThat(isToolError(labelsOnlyResp)).as(labelsOnlyResp.body()).isFalse();
        JsonNode labelsOnlyBody = structured(labelsOnlyResp);
        assertThat(labelsOnlyBody.path("metadata").path("description").asString()).isEqualTo("new");
        assertThat(labelsOnlyBody.path("metadata").path("labels").path("env").asString()).isEqualTo("prod");
        assertThat(labelsOnlyBody.path("metadata").path("labels").has("team")).isFalse();
        SourceResource afterLabelsOnly = (SourceResource) artifacts.get("metadata_merge_orders").orElseThrow();
        assertThat(afterLabelsOnly.metadata().description()).isEqualTo("new");
        assertThat(afterLabelsOnly.metadata().labels()).containsExactlyEntriesOf(Map.of("env", "prod"));
        String hashV3 = labelsOnlyBody.path("contentHash").asString();

        // Explicit empty labels map clears labels while preserving description.
        var clearLabelsResp = callTool("source_update", Map.of(
                "id", "metadata_merge_orders",
                "expectedContentHash", hashV3,
                "metadata", Map.of("labels", Map.of())),
                scopes, CLUSTER_A);
        assertThat(isToolError(clearLabelsResp)).as(clearLabelsResp.body()).isFalse();
        JsonNode clearLabelsBody = structured(clearLabelsResp);
        assertThat(clearLabelsBody.path("metadata").has("labels")).isFalse();
        assertThat(clearLabelsBody.path("metadata").path("description").asString()).isEqualTo("new");
        SourceResource afterClearLabels = (SourceResource) artifacts.get("metadata_merge_orders").orElseThrow();
        assertThat(afterClearLabels.metadata().labels()).isEmpty();
        assertThat(afterClearLabels.metadata().description()).isEqualTo("new");
        String hashV4 = clearLabelsBody.path("contentHash").asString();

        // Re-seed labels, then clear description via empty string while preserving labels.
        var restoreLabelsResp = callTool("source_update", Map.of(
                "id", "metadata_merge_orders",
                "expectedContentHash", hashV4,
                "metadata", Map.of("labels", Map.of("tier", "gold"))),
                scopes, CLUSTER_A);
        assertThat(isToolError(restoreLabelsResp)).as(restoreLabelsResp.body()).isFalse();
        String hashV5 = structured(restoreLabelsResp).path("contentHash").asString();

        var clearDescResp = callTool("source_update", Map.of(
                "id", "metadata_merge_orders",
                "expectedContentHash", hashV5,
                "metadata", Map.of("description", "")),
                scopes, CLUSTER_A);
        assertThat(isToolError(clearDescResp)).as(clearDescResp.body()).isFalse();
        JsonNode clearDescBody = structured(clearDescResp);
        assertThat(clearDescBody.path("metadata").has("description")).isFalse();
        assertThat(clearDescBody.path("metadata").path("labels").path("tier").asString()).isEqualTo("gold");
        SourceResource afterClearDesc = (SourceResource) artifacts.get("metadata_merge_orders").orElseThrow();
        assertThat(afterClearDesc.metadata().description()).isNull();
        assertThat(afterClearDesc.metadata().labels()).containsExactlyEntriesOf(Map.of("tier", "gold"));

        // Explicit description: null also clears description while preserving labels.
        var setDescResp = callTool("source_update", Map.of(
                "id", "metadata_merge_orders",
                "expectedContentHash", clearDescBody.path("contentHash").asString(),
                "metadata", Map.of("description", "temporary")),
                scopes, CLUSTER_A);
        assertThat(isToolError(setDescResp)).as(setDescResp.body()).isFalse();
        Map<String, Object> nullDescMap = new LinkedHashMap<>();
        nullDescMap.put("description", null);
        var clearNullDescResp = callTool("source_update", Map.of(
                "id", "metadata_merge_orders",
                "expectedContentHash", structured(setDescResp).path("contentHash").asString(),
                "metadata", nullDescMap),
                scopes, CLUSTER_A);
        assertThat(isToolError(clearNullDescResp)).as(clearNullDescResp.body()).isFalse();
        JsonNode clearNullDescBody = structured(clearNullDescResp);
        assertThat(clearNullDescBody.path("metadata").has("description")).isFalse();
        assertThat(clearNullDescBody.path("metadata").path("labels").path("tier").asString()).isEqualTo("gold");

        // Non-string metadata description is still rejected.
        var directAccess = application.getBean(HostedMcpAccess.class);
        var writeReq = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user-a", "org-a", CLUSTER_A, "call-meta-bad-desc",
                java.util.Set.of("workload:read", "workload:write"), clock.instant().plusSeconds(20));
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_UPDATE,
                Map.of("id", "metadata_merge_orders", "expectedContentHash",
                        clearNullDescBody.path("contentHash").asString(),
                        "metadata", Map.of("description", 123)),
                ControlError.MALFORMED_REQUEST);
    }

    @Test
    void refusesInvalidHostedSourceReadAndUpdateInputs() {
        var directAccess = application.getBean(HostedMcpAccess.class);
        var writeReq = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user-a", "org-a", CLUSTER_A, "call-src-val",
                java.util.Set.of("workload:read", "workload:write"), clock.instant().plusSeconds(20));
        var readReq = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user-a", "org-a", CLUSTER_A, "call-src-read",
                java.util.Set.of("workload:read"), clock.instant().plusSeconds(20));
        var expiredWriteReq = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user-a", "org-a", CLUSTER_A, "call-src-expired",
                java.util.Set.of("workload:read", "workload:write"), clock.instant());

        assertRefused(directAccess, expiredWriteReq, io.tapstate.control.core.ControlOperations.SOURCE_UPDATE,
                Map.of("id", "missing_src", "expectedContentHash", "abc"), ControlError.UNAUTHENTICATED);
        assertRefused(directAccess, readReq, io.tapstate.control.core.ControlOperations.SOURCE_GET,
                Map.of("id", "missing_src"), SourceError.NOT_FOUND);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_UPDATE,
                Map.of("id", "missing_src", "expectedContentHash", "abc"), SourceError.NOT_FOUND);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_UPDATE,
                Map.of("id", "s", "expectedContentHash", "abc", "profileId", "legacy-profile"),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "s", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD),
                        "tables", "not-a-list"),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "s", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD),
                        "tables", List.of("bad-item")),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "s", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD),
                        "tables", List.of(Map.of("type", "spec", "name", "orders", "pk", "id"))),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "s", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD),
                        "tables", List.of(Map.of("type", "spec", "name", "orders", "pk", List.of(" ")))),
                ControlError.MALFORMED_REQUEST);

        // Connection-only Sources (mode == null) can also be read and updated cleanly.
        artifacts.seed(new SourceResource("connection_only", null, "mysql",
                Map.of("host", SECRET_HOST, "port", 3306, "database", "orders",
                        "username", "pilot", "password", SECRET_PASSWORD),
                null, null, null, null, Map.of()));
        String connectionOnlyHash = CanonicalHash.of(artifacts.get("connection_only").orElseThrow());
        @SuppressWarnings("unchecked")
        Map<String, Object> connectionOnlyView = (Map<String, Object>) directAccess.execute(
                readReq, io.tapstate.control.core.ControlOperations.SOURCE_GET, Map.of("id", "connection_only"));
        assertThat(connectionOnlyView)
                .containsEntry("id", "connection_only")
                .containsEntry("connector", "mysql")
                .containsEntry("contentHash", connectionOnlyHash)
                .doesNotContainKey("mode");
        @SuppressWarnings("unchecked")
        Map<String, Object> updatedConnectionOnly = (Map<String, Object>) directAccess.execute(
                writeReq, io.tapstate.control.core.ControlOperations.SOURCE_UPDATE,
                Map.of("id", "connection_only", "expectedContentHash", connectionOnlyHash,
                        "metadata", Map.of("description", "Updated connection")));
        assertThat(updatedConnectionOnly).doesNotContainKey("mode");
        SourceResource updatedSupplier = (SourceResource) artifacts.get("connection_only").orElseThrow();
        assertThat(updatedSupplier.mode()).isNull();
        assertThat(updatedSupplier.metadata().description()).isEqualTo("Updated connection");
        assertThat(updatedSupplier.config()).containsEntry("password", SECRET_PASSWORD);

        // If sources.get stalls past request.expiresAt(), updateSource refuses before calling sources.replace.
        MutableClock stallClock = new MutableClock(BASE_TIME);
        SourceProjectionService slowSources = org.mockito.Mockito.mock(SourceProjectionService.class);
        org.mockito.Mockito.when(slowSources.get("stalled_src")).thenAnswer(inv -> {
            stallClock.set(BASE_TIME.plusSeconds(25));
            return new io.tapstate.control.core.SourceView("stalled_src", null, "mysql",
                    Map.of("host", SECRET_HOST), List.of(), "snapshot", null, Map.of(), null, null, "hash-1");
        });
        HostedMcpOperations slowOps = new HostedMcpOperations(slowSources, null, null,
                new AuditGate(record -> { }, stallClock), stallClock);
        var stallReq = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user-a", "org-a", CLUSTER_A, "call-src-stall",
                java.util.Set.of("workload:read", "workload:write"), BASE_TIME.plusSeconds(20));
        assertRefused(slowOps, stallReq, io.tapstate.control.core.ControlOperations.SOURCE_UPDATE,
                Map.of("id", "stalled_src", "expectedContentHash", "hash-1",
                        "metadata", Map.of("description", "late")),
                ControlError.UNAUTHENTICATED);
        org.mockito.Mockito.verify(slowSources, org.mockito.Mockito.never())
                .replace(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                        org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
    }

    @Test
    void supportsFullWebFormSourceFieldsAndRejectsMalformedNestedInputs() throws Exception {
        var scopes = List.of("workload:read", "workload:write");
        Map<String, Object> createArgs = new LinkedHashMap<>();
        createArgs.put("id", "rich_orders");
        createArgs.put("connector", "mysql");
        createArgs.put("mode", "cdc");
        createArgs.put("metadata", Map.of("labels", Map.of("team", "data"), "description", "Rich source"));
        createArgs.put("config", mysqlConfig(SECRET_PASSWORD));
        createArgs.put("tables", List.of(Map.of("type", "literal", "name", "orders")));
        createArgs.put("options", Map.of());
        createArgs.put("srs", Map.of(
                "key", "orders-srs", "retention", "24h", "schemaEvolution", "track",
                "queryable", false, "enabled", true));
        createArgs.put("execution", Map.of("parallelism", 2, "batch", Map.of("maxRecords", 256, "maxWait", "100ms")));
        createArgs.put("experimental", Map.of("flag", true));
        createArgs.put("clearSecrets", List.of());

        var created = callTool("source_create", createArgs, scopes, CLUSTER_A);
        assertThat(isToolError(created)).as(created.body()).isFalse();
        assertThat(created.body()).doesNotContain(SECRET_PASSWORD);
        JsonNode createdBody = structured(created);
        assertThat(createdBody.path("metadata").path("labels").path("team").asString()).isEqualTo("data");
        assertThat(createdBody.path("srs").path("key").asString()).isEqualTo("orders-srs");
        assertThat(createdBody.path("srs").path("enabled").asBoolean()).isTrue();
        assertThat(createdBody.path("execution").path("parallelism").asInt()).isEqualTo(2);
        assertThat(createdBody.path("experimental").path("flag").asBoolean()).isTrue();

        // Update clearing srs, execution, experimental, and metadata with explicit null.
        Map<String, Object> clearArgs = new LinkedHashMap<>();
        clearArgs.put("id", "rich_orders");
        clearArgs.put("expectedContentHash", createdBody.path("contentHash").asString());
        clearArgs.put("srs", null);
        clearArgs.put("execution", null);
        clearArgs.put("experimental", null);
        clearArgs.put("options", null);
        clearArgs.put("metadata", null);
        var cleared = callTool("source_update", clearArgs, scopes, CLUSTER_A);
        assertThat(isToolError(cleared)).as(cleared.body()).isFalse();
        JsonNode clearedBody = structured(cleared);
        assertThat(clearedBody.has("srs")).isFalse();
        assertThat(clearedBody.has("execution")).isFalse();
        assertThat(clearedBody.has("experimental")).isFalse();
        assertThat(clearedBody.has("metadata")).isFalse();

        // Direct validation coverage for malformed nested Source fields and non-storable numbers.
        var directAccess = application.getBean(HostedMcpAccess.class);
        var writeReq = new HostedMcpCredentialVerifier.VerifiedRequest(
                "user-a", "org-a", CLUSTER_A, "call-nested-val",
                java.util.Set.of("workload:read", "workload:write"), clock.instant().plusSeconds(20));
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "b1", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD), "metadata", "bad"),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "b2", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD),
                        "metadata", Map.of("labels", "not-map")),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "b3", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD),
                        "metadata", Map.of("labels", Map.of("k", 123))),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "b4", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD), "srs", "bad"),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "b5", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD),
                        "srs", Map.of("enabled", "yes")),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "b6", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD), "execution", "bad"),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "b7", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD), "clearSecrets", "bad"),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "b8", "connector", "mysql", "config", mysqlConfig(SECRET_PASSWORD),
                        "clearSecrets", List.of(" ")),
                ControlError.MALFORMED_REQUEST);
        assertRefused(directAccess, writeReq, io.tapstate.control.core.ControlOperations.SOURCE_CREATE,
                Map.of("id", "b9", "connector", "mysql",
                        "config", Map.of("host", SECRET_HOST, "port", java.math.BigInteger.ONE.shiftLeft(80))),
                ControlError.MALFORMED_REQUEST);
    }

    @Test
    void discoversFullHostedCatalogWithoutBackendHandshake() throws Exception {
        byte[] listBody = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}"
                .getBytes(StandardCharsets.UTF_8);
        HttpResponse<String> readOnlyResponse = post(listBody,
                credential(listBody, "tools/list", null, List.of("workload:read"), CLUSTER_A));
        assertThat(readOnlyResponse.statusCode()).isEqualTo(200);
        List<String> readToolNames = new ArrayList<>();
        for (JsonNode tool : json.readTree(readOnlyResponse.body()).path("result").path("tools")) {
            readToolNames.add(tool.path("name").asString());
        }
        assertThat(readToolNames).containsExactlyInAnyOrder(
                "source_list", "source_get",
                "pipeline_list", "pipeline_get",
                "pipeline_draft_list", "pipeline_draft_get",
                "pipeline_draft_preview");
        assertThat(readOnlyResponse.body()).doesNotContain(
                "source_profile_list", "profileId",
                "source_create", "source_update",
                "pipeline_draft_create", "pipeline_draft_replace", "pipeline_draft_publish");
        assertThat(readOnlyResponse.headers().firstValue("Mcp-Session-Id")).isEmpty();

        HttpResponse<String> writeResponse = post(listBody,
                credential(listBody, "tools/list", null, List.of("workload:read", "workload:write"), CLUSTER_A));
        assertThat(writeResponse.statusCode()).isEqualTo(200);
        List<String> writeToolNames = new ArrayList<>();
        for (JsonNode tool : json.readTree(writeResponse.body()).path("result").path("tools")) {
            writeToolNames.add(tool.path("name").asString());
        }
        assertThat(writeToolNames).containsExactlyInAnyOrder(
                "source_list", "source_get",
                "source_create", "source_update",
                "pipeline_list", "pipeline_get",
                "pipeline_draft_list", "pipeline_draft_get",
                "pipeline_draft_create", "pipeline_draft_replace",
                "pipeline_draft_preview", "pipeline_draft_publish");
        assertThat(writeResponse.body()).doesNotContain("source_profile_list", "profileId",
                "artifact_apply", "artifact_delete", "pipeline_start",
                "pipeline_stop", "storage_", "connection_", "data_browser_");
        assertThat(writeResponse.headers().firstValue("Mcp-Session-Id")).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "source_create", "source_update",
            "pipeline_draft_create", "pipeline_draft_replace", "pipeline_draft_publish"
    })
    void challengesReadOnlyCredentialsCallingAnyHostedWriteTool(String tool) throws Exception {
        HttpResponse<String> response = callTool(tool, Map.of(), List.of("workload:read"), CLUSTER_A);
        assertThat(response.statusCode()).isEqualTo(403);
        assertThat(response.headers().firstValue("WWW-Authenticate"))
                .contains("Bearer error=\"insufficient_scope\", scope=\"workload:read workload:write\"");
    }

    private static void assertRefused(HostedMcpAccess access, HostedMcpCredentialVerifier.VerifiedRequest request,
            io.tapstate.control.core.Operation operation, Map<String, Object> args,
            io.tapstate.core.common.TapstateErrorCode expectedCode) {
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> access.execute(request, operation, args))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        err -> assertThat(err.code()).isEqualTo(expectedCode));
    }

    private HttpResponse<String> callTool(String tool, Map<String, Object> arguments,
            List<String> scopes, String cluster) throws Exception {
        byte[] body = requestBody(tool, arguments);
        return post(body, credential(body, "tools/call", tool, scopes, cluster));
    }

    private byte[] requestBody(String tool, Map<String, Object> arguments) {
        Map<String, Object> payload = Map.of(
                "jsonrpc", "2.0",
                "id", 1,
                "method", "tools/call",
                "params", Map.of("name", tool, "arguments", arguments));
        return json.writeValueAsBytes(payload);
    }

    private HttpResponse<String> post(byte[] body, String token) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/mcp"))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-11-25")
                .header("Authorization", "Bearer " + token)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private JsonNode structured(HttpResponse<String> response) {
        return json.readTree(response.body()).path("result").path("structuredContent");
    }

    private boolean isToolError(HttpResponse<String> response) {
        return json.readTree(response.body()).path("result").path("isError").asBoolean(false);
    }

    private static String credential(byte[] body, String method, String tool, List<String> scopes, String cluster)
            throws Exception {
        return credential(body, method, tool, scopes, cluster, ignored -> { });
    }

    private static String credential(byte[] body, String method, String tool, List<String> scopes, String cluster,
            java.util.function.Consumer<JWTClaimsSet.Builder> changes)
            throws Exception {
        Instant now = clock.instant();
        JWTClaimsSet.Builder claimsBuilder = new JWTClaimsSet.Builder()
                .issuer(ISSUER)
                .subject("user-a")
                .audience("urn:tapstate:cloud:mcp:cluster:" + cluster)
                .jwtID("call-a")
                .issueTime(Date.from(now.minusSeconds(1)))
                .expirationTime(Date.from(now.plusSeconds(20)))
                .claim("org_id", "org-a")
                .claim("cluster_id", cluster)
                .claim("profile", HostedMcpCredentialVerifier.PROFILE)
                .claim("scope", scopes)
                .claim("mcp_method", method)
                .claim("body_sha256", HostedMcpCredentialVerifier.digest(body));
        if (tool != null) {
            claimsBuilder.claim("mcp_tool", tool);
        }
        changes.accept(claimsBuilder);
        JWTClaimsSet claims = claimsBuilder.build();
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256)
                .type(new JOSEObjectType("tapstate-mcp+jwt")).keyID("test-key").build(), claims);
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
            return new HostedMcpTrust(CLUSTER_A, ISSUER, URI.create(ISSUER + "/v1/api/jwks.json"));
        }

        @Bean @Primary HostedMcpCredentialVerifier testCredentials(HostedMcpTrust trust) {
            NimbusJwtDecoder decoder = NimbusJwtDecoder.withPublicKey((RSAPublicKey) KEYS.getPublic())
                    .validateType(false).build();
            decoder.setJwtValidator(jwt -> org.springframework.security.oauth2.core.OAuth2TokenValidatorResult.success());
            return new HostedMcpCredentialVerifier(trust, decoder, clock);
        }

        @Bean HostedMcpAccess access() {
            TapstateCatalog catalog = TapstateCatalog.load();
            AuditGate auditGate = new AuditGate(record -> audits.add(record), clock);
            SchemaStore schemas = new EmptySchemaStore();
            ApplyService apply = new ApplyService(() -> catalog, artifacts, auditGate,
                    schemas, PlanAdvisories.none(), SchemaDerivation.none());
            ArtifactQueryService queries = new ArtifactQueryService(artifacts);
            ArtifactMutationService mutations = new ArtifactMutationService(
                    artifacts, desired, new EmptyStateStore(), new EmptyObservationStore(),
                    new EmptySrsMetaStore(), auditGate, DataBrowserFollows.NONE);
            SourceProjectionService sources = new SourceProjectionService(
                    apply, queries, mutations, new SourceRepresentation(() -> catalog));
            PipelineViewService pipelines = new PipelineViewService(queries, new PipelineRepresentation());
            PipelineDraftService draftService = new PipelineDraftService(drafts, queries, auditGate, apply);
            return new HostedMcpOperations(sources, pipelines, draftService, auditGate,
                    clock, () -> beforeWriteHook.get().run());
        }
    }

    private static final class MutableClock extends Clock {
        private volatile Instant current;

        private MutableClock(Instant initial) {
            this.current = initial;
        }

        void set(Instant next) {
            this.current = next;
        }

        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return current; }
    }

    private static final class InMemoryArtifactStore implements ArtifactStore {
        private final Map<String, Resource> resources = new LinkedHashMap<>();

        void clear() { resources.clear(); }
        void seed(Resource resource) { resources.put(resource.id(), resource); }

        @Override
        public ArtifactMutation create(Resource artifact) {
            if (resources.containsKey(artifact.id())) {
                return ArtifactMutation.ALREADY_EXISTS;
            }
            resources.put(artifact.id(), artifact);
            return ArtifactMutation.CREATED;
        }

        @Override
        public ArtifactMutation replace(String id, String expectedContentHash, Resource replacement) {
            Resource current = resources.get(id);
            if (current == null) return ArtifactMutation.NOT_FOUND;
            if (!CanonicalHash.of(current).equals(expectedContentHash)) return ArtifactMutation.VERSION_CONFLICT;
            resources.put(id, replacement);
            return ArtifactMutation.REPLACED;
        }

        @Override
        public ArtifactMutation delete(String id, String expectedContentHash) {
            Resource current = resources.get(id);
            if (current == null) return ArtifactMutation.NOT_FOUND;
            if (!CanonicalHash.of(current).equals(expectedContentHash)) return ArtifactMutation.VERSION_CONFLICT;
            resources.remove(id);
            return ArtifactMutation.DELETED;
        }

        @Override
        public void saveAll(List<Resource> items) {
            items.forEach(item -> resources.put(item.id(), item));
        }

        @Override
        public Optional<Resource> get(String id) {
            return Optional.ofNullable(resources.get(id));
        }

        @Override
        public List<Resource> list() {
            return List.copyOf(resources.values());
        }
    }

    private static final class InMemoryDraftStore implements PipelineDraftStore {
        private final InMemoryArtifactStore artifacts;
        private final Map<String, PipelineDraft> entries = new LinkedHashMap<>();
        private final Map<String, Long> tombstones = new LinkedHashMap<>();

        private InMemoryDraftStore(InMemoryArtifactStore artifacts) {
            this.artifacts = artifacts;
        }

        void clear() {
            entries.clear();
            tombstones.clear();
        }

        @Override
        public Optional<PipelineDraft> get(String pipelineId) {
            return Optional.ofNullable(entries.get(pipelineId));
        }

        @Override
        public List<PipelineDraft> list() {
            return entries.values().stream()
                    .sorted(Comparator.comparing(PipelineDraft::pipelineId))
                    .toList();
        }

        @Override
        public PipelineDraftMutation create(PipelineDraft draft) {
            return createWithDraft(draft).mutation();
        }

        @Override
        public Created createWithDraft(PipelineDraft draft) {
            if (entries.containsKey(draft.pipelineId())) {
                return new Created(PipelineDraftMutation.ALREADY_EXISTS, null);
            }
            Long tombstone = tombstones.remove(draft.pipelineId());
            PipelineDraft stored = tombstone == null ? draft : new PipelineDraft(
                    draft.pipelineId(), draft.schemaVersion(), tombstone + 1, draft.mode(),
                    draft.name(), draft.description(), draft.graph(), draft.wizard(),
                    draft.baseArtifactHash(), draft.publishedDraftRevision(), draft.publishedArtifactHash(),
                    draft.createdAt(), draft.updatedAt(), draft.updatedBy());
            entries.put(draft.pipelineId(), stored);
            return new Created(PipelineDraftMutation.CREATED, stored);
        }

        @Override
        public PipelineDraftMutation replace(String pipelineId, long expectedRevision, PipelineDraft replacement) {
            PipelineDraft current = entries.get(pipelineId);
            if (current == null) return PipelineDraftMutation.NOT_FOUND;
            if (current.revision() != expectedRevision) return PipelineDraftMutation.REVISION_CONFLICT;
            entries.put(pipelineId, replacement);
            return PipelineDraftMutation.REPLACED;
        }

        @Override
        public PipelineDraftMutation delete(String pipelineId, long expectedRevision) {
            PipelineDraft current = entries.get(pipelineId);
            if (current == null) return PipelineDraftMutation.NOT_FOUND;
            if (current.revision() != expectedRevision) return PipelineDraftMutation.REVISION_CONFLICT;
            entries.remove(pipelineId);
            tombstones.put(pipelineId, current.revision());
            return PipelineDraftMutation.DELETED;
        }

        @Override
        public PipelineDraftMutation publish(PipelineDraft.Publication publication) {
            PipelineDraft current = entries.get(publication.pipelineId());
            if (current == null) return PipelineDraftMutation.NOT_FOUND;
            if (current.revision() != publication.expectedDraftRevision()) {
                return PipelineDraftMutation.REVISION_CONFLICT;
            }
            Resource existing = artifacts.get(publication.pipelineId()).orElse(null);
            String actualHash = existing == null ? null : CanonicalHash.of(existing);
            if (!java.util.Objects.equals(publication.expectedArtifactHash(), actualHash)) {
                return PipelineDraftMutation.ARTIFACT_CONFLICT;
            }
            artifacts.save(publication.artifact());
            entries.put(publication.pipelineId(), new PipelineDraft(
                    current.pipelineId(), current.schemaVersion(), current.revision(), current.mode(),
                    current.name(), current.description(), current.graph(), current.wizard(),
                    publication.publishedArtifactHash(), current.revision(), publication.publishedArtifactHash(),
                    current.createdAt(), publication.publishedAt(), publication.updatedBy()));
            return PipelineDraftMutation.PUBLISHED;
        }
    }

    private static final class EmptySchemaStore implements SchemaStore {
        @Override public void save(DiscoveredSourceModel discovered) { }
        @Override public Optional<DiscoveredSourceModel> get(String connectionId) { return Optional.empty(); }
    }

    private static final class RecordingDesiredStore implements DesiredStore {
        final List<DesiredState> saves = new ArrayList<>();
        void clear() { saves.clear(); }
        @Override public Optional<DesiredState> read(String pipelineId) { return Optional.empty(); }
        @Override public void save(DesiredState desired) { saves.add(desired); }
        @Override public List<String> pipelineIds() { return List.of(); }
        @Override public void delete(String pipelineId) { }
    }

    private static final class EmptyStateStore implements StateStore {
        @Override public Optional<CheckpointDoc> read(String pipelineId) { return Optional.empty(); }
        @Override public void create(String pipelineId, String stateJson, Instant touchTime) { }
        @Override public CasOutcome compareAndSwap(String pipelineId, long expectedEpoch, String nextStateJson, Instant touchTime) {
            throw new UnsupportedOperationException();
        }
        @Override public void delete(String pipelineId) { }
    }

    private static final class EmptyObservationStore implements ObservationStore {
        @Override public Optional<Observation> read(String pipelineId) { return Optional.empty(); }
        @Override public void save(Observation observation) { }
        @Override public void delete(String pipelineId) { }
    }

    private static final class EmptySrsMetaStore implements SrsMetaStore {
        @Override public Optional<SrsMeta> read(String miningChainId) { return Optional.empty(); }
        @Override public void create(String miningChainId, String retention) { }
        @Override public void advanceSourceReadOffset(String miningChainId, ChainPosition sourceReadOffset) { }
        @Override public void rewindSourceReadOffset(String miningChainId, String token) { }
        @Override public void upsertConsumerOffset(String miningChainId, ConsumerOffset offset) { }
        @Override public void advanceConsumerReadSeq(String miningChainId, String pipelineId, String table, long lastReadSeq) { }
        @Override public void advanceSinkAcked(String miningChainId, String pipelineId, ChainPosition position) { }
        @Override public void setCdcStart(String miningChainId, String pipelineId, String cdcStartPosition, long snapshotEpoch) { }
        @Override public long openEpoch(String miningChainId) { return 0; }
        @Override public void appendSchemaVersion(String miningChainId, SchemaVersion version) { }
        @Override public void markSnapshotComplete(String miningChainId, String pipelineId, String table) { }
        @Override public List<String> miningChainIdsWithConsumer(String pipelineId) { return List.of(); }
        @Override public void detachConsumer(String miningChainId, String pipelineId) { }
        @Override public void dropChain(String miningChainId) { }
    }
}
