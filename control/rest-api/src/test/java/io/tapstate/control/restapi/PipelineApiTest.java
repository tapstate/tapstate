package io.tapstate.control.restapi;

import io.tapstate.control.core.TargetProbe;

import io.tapstate.control.core.ApplyService;
import io.tapstate.control.core.AccessTokenService;
import io.tapstate.control.core.ArtifactMutationService;
import io.tapstate.control.core.PlanAdvisories;
import io.tapstate.control.core.SchemaDerivation;
import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.BootstrapService;
import io.tapstate.control.core.ConnectionTestResultQueryService;
import io.tapstate.control.core.ConnectionTestService;
import io.tapstate.spi.store.ConnectorRegistration;
import io.tapstate.spi.store.ConnectorRegistry;
import io.tapstate.spi.store.ConnectorSpecStore;
import io.tapstate.spi.store.RegistrationOutcome;
import io.tapstate.spi.store.RegistrationSource;
import io.tapstate.control.core.ConnectorCatalogView;
import io.tapstate.control.core.ConnectorRegisterService;
import io.tapstate.control.core.ClusterIdentityService;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.CredentialAuthenticator;
import io.tapstate.control.core.DataBrowserFollows;
import io.tapstate.control.core.DataBrowserService;
import io.tapstate.control.core.GeneratedSecret;
import io.tapstate.control.core.LoginService;
import io.tapstate.control.core.OperationRegistry;
import io.tapstate.control.core.PasswordHasher;
import io.tapstate.control.core.PipelineLifecycleService;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PipelineDeletionService;
import io.tapstate.control.core.PipelineCatalogService;
import io.tapstate.control.core.PipelineLayoutService;
import io.tapstate.control.core.PipelineLogQueryService;
import io.tapstate.control.core.PipelineObservationQueryService;
import io.tapstate.control.core.PipelineProjectionService;
import io.tapstate.control.core.PipelineRepresentation;
import io.tapstate.control.core.PipelineViewService;
import io.tapstate.control.core.SchemaDiscoveryService;
import io.tapstate.control.core.SchemaQueryService;
import io.tapstate.control.core.SessionService;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.SourceSchemaQueryService;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.control.core.ViewCatalogService;
import io.tapstate.control.core.SampleSourceService;
import io.tapstate.control.core.SampleSourceCredentialsProvider;
import io.tapstate.control.core.SourceRepresentation;
import io.tapstate.control.core.StateStoreSetupService;
import io.tapstate.control.core.DeploymentProfile;
import io.tapstate.control.core.TokenSecrets;
import io.tapstate.control.core.TokenService;
import io.tapstate.control.core.TokenSigner;
import io.tapstate.control.core.VerifiedToken;
import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.Resource;
import io.tapstate.core.lifecycle.Observation;
import io.tapstate.core.model.canonical.AssemblyIdentity;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.runtime.probe.ConnectionProbe;
import io.tapstate.runtime.probe.SchemaDiscoveryProbe;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.AuditRecord;
import io.tapstate.spi.store.AuditStore;
import io.tapstate.spi.store.ConnectionTestResult;
import io.tapstate.spi.store.ConnectionTestResultStore;
import io.tapstate.spi.store.ClusterIdentity;
import io.tapstate.spi.store.ClusterIdentityStore;
import io.tapstate.spi.store.DesiredStore;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.core.logging.LogSink;
import io.tapstate.core.logging.RingBufferLogSink;
import io.tapstate.spi.store.ObservationStore;
import io.tapstate.spi.store.PipelineLayout;
import io.tapstate.spi.store.PipelineLayoutStore;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.spi.store.PipelineDraftStore;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.spi.store.TokenRecord;
import io.tapstate.spi.store.TokenStore;
import io.tapstate.spi.store.SessionRecord;
import io.tapstate.spi.store.SessionStore;
import io.tapstate.spi.store.User;
import io.tapstate.spi.store.UserStore;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestClient;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The Pipeline write verbs projected onto the authenticated {@code /api} surface: structured replacement
 * through {@code PUT /api/pipelines/{id}} plus start / stop / pause / resume custom methods on a pipeline
 * instance ({@code POST /api/pipelines/{id}:start}). It proves the replacement and lifecycle verbs
 * round-trip through the real control-core service (over in-memory fakes), that the
 * state-machine and revision refusals surface as their proper 4xx coded bodies rather than a bare 500, that
 * the grade check guards them like any write verb, and that the authenticated caller becomes the audit
 * principal recorded for the audited write. The context is booted programmatically so the module stays on
 * the reactor's JUnit line, and it imports the whole {@link ControlHttpFace} bundle so it exercises the
 * exact assembly the running server uses.
 */
class PipelineApiTest {

    /** A follow probe that is never driven: nothing here streams, and one that answered
     * would let a case pass by following instead of reading. */
    private static final io.tapstate.runtime.probe.DataBrowserTailProbe NO_FOLLOWS =
            (config, request, listener) -> {
                throw new AssertionError("no case here opens a follow");
            };

    private static final Instant NOW = Instant.parse("2026-07-11T12:00:00Z");

    private static ConfigurableApplicationContext context;
    private static int port;

    @BeforeAll
    static void startServer() {
        context = new SpringApplicationBuilder(TestApp.class).properties("server.port=0").run();
        port = ((WebServerApplicationContext) context).getWebServer().getPort();
    }

    @AfterAll
    static void stopServer() {
        if (context != null) {
            context.close();
        }
    }

    @BeforeEach
    void resetState() {
        context.getBean(FakeUserStore.class).clear();
        context.getBean(FakeTokenStore.class).clear();
        context.getBean(FakeDesiredStore.class).clear();
        context.getBean(FakePipelineLayoutStore.class).clear();
        context.getBean(FakePipelineDraftStore.class).clear();
        context.getBean(RecordingAuditStore.class).clear();
        context.getBean(StartChecksTestConfiguration.StartCheckTargets.class).clear();
        FakeArtifactStore artifacts = context.getBean(FakeArtifactStore.class);
        artifacts.clear();
        // Every test starts from one applied, never-run pipeline (state NEW) and its complete reference closure.
        artifacts.seed(SOURCE_X);
        artifacts.seed(SOURCE_TARGET);
        artifacts.seed(PIPELINE_V1);
        context.getBean(DeletionReclaims.class).clear();
    }

    private RestClient client() {
        return RestClient.create("http://127.0.0.1:" + port);
    }

    /** Mints a machine token of the given grade through the real token service and returns the bearer string. */
    private String machineToken(Scope scope) {
        return context.getBean(TokenService.class).create(scope);
    }

    // ---- the four verbs round-trip through the service ----

    @Test
    void structuredWritesRejectNullReplacementWithoutChangingAnArtifact() {
        var store = context.getBean(FakeArtifactStore.class);
        String bearer = "Bearer " + machineToken(Scope.WRITE);
        var original = store.get("pl1").orElseThrow();
        var rule = new LinkedHashMap<String, Object>();
        rule.put("prefix", "live_");
        rule.put("replace", null);
        var body = new LinkedHashMap<String, Object>();
        body.put("sources", List.of("src_x"));
        body.put("transforms", List.of());
        body.put("serve", Map.of("from", "src_x.orders", "sync", List.of(Map.of("source", "tgt_x", "rename", rule))));
        for (String id : List.of("pl1", "fresh")) {
            body.put("id", id);
            var request = id.equals("fresh") ? client().post().uri("/api/pipelines")
                    : client().put().uri("/api/pipelines/pl1").header(HttpHeaders.IF_MATCH, "\"" + revisionOf(PIPELINE_V1) + "\"");
            request.header(HttpHeaders.AUTHORIZATION, bearer).contentType(MediaType.APPLICATION_JSON)
                    .body(body).exchange((req, res) -> {
                        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                        var error = res.bodyTo(ApiError.class);
                        assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST.code());
                        assertThat(error.params()).containsEntry("reason", "rename.replace must be an object");
                        assertThat(error.message()).isEqualTo("The request is malformed: rename.replace must be an object.");
                        return null;
                    });
            assertThat(store.get("fresh")).isEmpty();
            assertThat(store.get("pl1")).contains(original);
        }
        body.put("id", "pl1");
        rule.remove("replace");
        assertThat(client().put().uri("/api/pipelines/pl1").header(HttpHeaders.AUTHORIZATION, bearer)
                .header(HttpHeaders.IF_MATCH, "\"" + revisionOf(PIPELINE_V1) + "\"")
                .contentType(MediaType.APPLICATION_JSON).body(body).retrieve().toBodilessEntity().getStatusCode())
                .isEqualTo(HttpStatus.OK);
        assertThat(store.get("pl1").orElseThrow()).isNotEqualTo(original);
    }

    @Test
    void creatingAPipelineWithSpacesReturnsAnEncodedUsableLocation() {
        String token = machineToken(Scope.WRITE);
        ResponseEntity<Map> created = client().post().uri("/api/pipelines")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("id", "atlas pipeline", "sources", List.of(), "transforms", List.of()))
                .exchange((req, res) -> ResponseEntity.status(res.getStatusCode()).headers(res.getHeaders())
                        .body(res.bodyTo(Map.class)));
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getHeaders().getLocation().toASCIIString()).isEqualTo("/api/pipelines/atlas%20pipeline");
        Map fetched = client().get()
                .uri(java.net.URI.create("http://127.0.0.1:" + port).resolve(created.getHeaders().getLocation()))
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token).retrieve().body(Map.class);
        assertThat(fetched).containsEntry("id", "atlas pipeline");
    }

    @Test
    void browserPipelineMetadataRoundTripsWithoutDerivedBeanProperties() {
        String token = machineToken(Scope.WRITE);
        Map<String, Object> input = new LinkedHashMap<>(Map.of(
                "id", "metadata_round_trip", "metadata", Map.of("labels", Map.of(), "description", "draft"),
                "sources", List.of(), "transforms", List.of()));
        ResponseEntity<Map> created = client().post().uri("/api/pipelines")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(input).retrieve().toEntity(Map.class);
        assertThat(created.getHeaders().getCacheControl()).contains("no-store", "no-transform");
        ResponseEntity<Map> loaded = client().get().uri("/api/pipelines/metadata_round_trip")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token).retrieve().toEntity(Map.class);
        assertThat(loaded.getHeaders().getCacheControl()).contains("no-store", "no-transform");
        Map<String, Object> echoedMetadata = new LinkedHashMap<>((Map<String, Object>) created.getBody().get("metadata"));
        echoedMetadata.put("description", "updated through the browser");
        input.put("metadata", echoedMetadata);
        ResponseEntity<Map> replaced = client().put().uri("/api/pipelines/metadata_round_trip")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_MATCH, created.getHeaders().getETag())
                .contentType(MediaType.APPLICATION_JSON).body(input).exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
                    return ResponseEntity.status(response.getStatusCode()).headers(response.getHeaders())
                            .body(response.bodyTo(Map.class));
                });
        assertThat(replaced.getHeaders().getCacheControl()).contains("no-store", "no-transform");
        assertThat((Map<String, Object>) replaced.getBody().get("metadata"))
                .containsOnlyKeys("labels", "description");
        assertThat(((Map<?, ?>) replaced.getBody().get("metadata")).get("description"))
                .isEqualTo("updated through the browser");
    }

    @Test
    void aCachedDerivedMetadataFlagIsIgnoredWithoutAcceptingUnknownMetadataFields() {
        String token = machineToken(Scope.WRITE);
        Map<String, Object> metadata = new LinkedHashMap<>(Map.of("labels", Map.of(), "description", "draft", "empty", false));
        Map<String, Object> input = new LinkedHashMap<>(Map.of(
                "id", "legacy_metadata", "metadata", metadata, "sources", List.of(), "transforms", List.of()));
        Map<String, Object> created = client().post().uri("/api/pipelines")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(input).retrieve().body(Map.class);
        assertThat((Map<String, Object>) created.get("metadata")).doesNotContainKey("empty");
        metadata.put("unknown_metadata_field", true);
        input.put("id", "unknown_metadata");
        client().post().uri("/api/pipelines")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(input).exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    assertThat(response.bodyTo(ApiError.class).code()).isEqualTo(ControlError.MALFORMED_REQUEST.code());
                    return null;
                });
    }

    @Test
    void provenanceOnlySourceMetadataKeepsTheNullableDescriptionInPipelineResponses() {
        context.getBean(FakeArtifactStore.class).seed(SOURCE_X.replace(
                "id: src_x", "id: src_x\nmetadata: {cloud: true, user_id: fixture-cloud-user}"));
        Map<?, ?> pipeline = client().get().uri("/api/pipelines/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().body(Map.class);
        Map<?, ?> source = (Map<?, ?>) ((List<?>) pipeline.get("sources")).getFirst();
        Map<String, Object> metadata = (Map<String, Object>) source.get("metadata");
        assertThat(metadata).containsKey("description");
        assertThat(metadata.get("description")).isNull();
        assertThat(metadata).containsEntry("cloud", true).containsEntry("user_id", "fixture-cloud-user");
        assertThat(metadata).doesNotContainKey("empty");
    }

    @Test
    void createPersistsABlankEditorDraftBeforeTheFirstTypedDagSave() {
        String mutation = """
                {"id":"blank_draft","metadata":{"labels":{},"description":"draft"},
                 "sources":[],"transforms":[],"view":null,"serve":null,"settings":null,"experimental":null}
                """;

        ResponseEntity<Map> created = client().post().uri("/api/pipelines")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .contentType(MediaType.APPLICATION_JSON)
                .body(mutation)
                .retrieve().toEntity(Map.class);

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getHeaders().getLocation().toString()).endsWith("/api/pipelines/blank_draft");
        assertThat(created.getHeaders().getETag()).matches("\"[0-9a-f]{64}\"");
        assertThat(created.getBody()).containsEntry("id", "blank_draft");
        Map<?, ?> dag = (Map<?, ?>) created.getBody().get("dag");
        assertThat(dag).isNotNull();
        assertThat(dag.get("nodes")).isEqualTo(List.of());
        assertThat(dag.get("edges")).isEqualTo(List.of());
    }

    @Test
    void startWithAWriteCredentialWritesRunningDesiredAtTheLatestRevision() {
        DesiredState body = client().post().uri("/api/pipelines/pl1:start")
                .header("Authorization", "Bearer " + machineToken(Scope.WRITE))
                .retrieve().toEntity(DesiredState.class).getBody();

        assertThat(body).isEqualTo(new DesiredState("pl1", PipelineState.RUNNING,
                revisionOf(PIPELINE_V1), false, assemblyOf(PIPELINE_V1), false));
        assertThat(context.getBean(FakeDesiredStore.class).read("pl1")).contains(body);
    }

    @Test
    void draftAuthoringUsesRevisionEtagsAndPublishesThroughTheDraftContract() {
        String token = machineToken(Scope.WRITE);
        String draft = """
                {"pipelineId":"draft-p1","mode":"dag","name":"Orders","description":"",
                 "graph":{"nodes":[],"edges":[],"viewport":{"x":0,"y":0,"zoom":1}}}
                """;

        ResponseEntity<Map> created = client().post().uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toEntity(Map.class);

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getHeaders().getETag()).isEqualTo("\"1\"");
        assertThat(created.getHeaders().getCacheControl()).contains("no-store", "no-transform");
        assertThat(created.getBody()).containsEntry("mode", "dag").containsEntry("revision", 1);
        assertThat(created.getBody().get("updatedBy")).isInstanceOf(String.class);

        ResponseEntity<Map> fetched = client().get().uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .retrieve().toEntity(Map.class);
        assertThat(fetched.getHeaders().getETag()).isEqualTo("\"1\"");
        assertThat(fetched.getHeaders().getCacheControl()).contains("no-store", "no-transform");

        ResponseEntity<Map> replaced = client().put().uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_MATCH, "\"1\"")
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toEntity(Map.class);
        assertThat(replaced.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(replaced.getHeaders().getETag()).isEqualTo("\"2\"");
        assertThat(replaced.getHeaders().getCacheControl()).contains("no-store", "no-transform");
        assertThat(replaced.getBody()).containsEntry("revision", 2);

        ResponseEntity<Void> unchanged = client().get().uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_NONE_MATCH, "\"2\"")
                .retrieve().toBodilessEntity();
        assertThat(unchanged.getStatusCode()).isEqualTo(HttpStatus.NOT_MODIFIED);
        assertThat(unchanged.getHeaders().getETag()).isEqualTo("\"2\"");
        assertThat(unchanged.getHeaders().getCacheControl()).contains("no-store");

        ResponseEntity<Void> weakListMatch = client().get().uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_NONE_MATCH, "\"1\", W/\"2\"")
                .retrieve().toBodilessEntity();
        assertThat(weakListMatch.getStatusCode()).isEqualTo(HttpStatus.NOT_MODIFIED);

        ResponseEntity<Void> literalBackslashListMatch = client().get().uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_NONE_MATCH, "\"old\\\", \"2\"")
                .retrieve().toBodilessEntity();
        assertThat(literalBackslashListMatch.getStatusCode()).isEqualTo(HttpStatus.NOT_MODIFIED);

        ResponseEntity<Map> quotedCommaWildcard = client().get().uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_NONE_MATCH, "\"a,*,b\"")
                .retrieve().toEntity(Map.class);
        assertThat(quotedCommaWildcard.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(quotedCommaWildcard.getBody()).containsEntry("revision", 2);

        ResponseEntity<Map> refreshed = client().get().uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_NONE_MATCH, "\"1\"")
                .retrieve().toEntity(Map.class);
        assertThat(refreshed.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(refreshed.getHeaders().getETag()).isEqualTo("\"2\"");
        assertThat(refreshed.getHeaders().getCacheControl()).contains("no-store");
        assertThat(refreshed.getBody()).containsEntry("revision", 2);

        int missingStatus = client().get().uri("/api/pipelines/missing-draft/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_NONE_MATCH, "\"1\"")
                .exchange((req, res) -> res.getStatusCode().value());
        assertThat(missingStatus).isEqualTo(404);

        String overlayDraft = """
                {"pipelineId":"pl1","mode":"wizard","name":"Orders pipeline","description":"Updated definition",
                 "baseArtifactHash":"%s",
                 "wizard":{"root":{"id":"root","sourceId":"src_x","table":"orders","key":[],
                   "preTransforms":[]},"related":[],"transforms":[]}}
                """.formatted(CanonicalHash.of(parse(PIPELINE_V1)));
        client().post().uri("/api/pipelines/pl1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(overlayDraft).retrieve().toBodilessEntity();
        PipelineDraft overlay = context.getBean(FakePipelineDraftStore.class).get("pl1").orElseThrow();
        assertThat(overlay.baseArtifactHash()).isEqualTo(CanonicalHash.of(parse(PIPELINE_V1)));

        ResponseEntity<Map> catalog = client().get().uri("/api/pipelines")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class);
        List<?> catalogItems = (List<?>) catalog.getBody().get("items");
        assertThat(catalogItems).hasSize(2);
        Map<?, ?> draftOnly = catalogItems.stream()
                .map(item -> (Map<?, ?>) item)
                .filter(item -> "draft-p1".equals(item.get("id")))
                .findFirst().orElseThrow();
        assertThat(draftOnly.get("id")).isEqualTo("draft-p1");
        assertThat(draftOnly.get("name")).isEqualTo("Orders");
        assertThat(draftOnly.get("mode")).isEqualTo("dag");
        assertThat(draftOnly.get("revision")).isEqualTo(2);
        assertThat(draftOnly.get("hasArtifact")).isEqualTo(false);
        for (String forbidden : List.of("graph", "wizard", "dag", "transforms")) {
            assertThat(draftOnly.containsKey(forbidden)).as(forbidden).isFalse();
        }
        assertThat(((Map<?, ?>) draftOnly.get("status")).get("state")).isEqualTo("NEW");
        assertThat(((Map<?, ?>) draftOnly.get("status")).get("displayState")).isEqualTo("DRAFT");

        Map<?, ?> merged = catalogItems.stream()
                .map(item -> (Map<?, ?>) item)
                .filter(item -> "pl1".equals(item.get("id")))
                .findFirst().orElseThrow();
        assertThat(merged.get("name")).isEqualTo("Orders pipeline");
        assertThat(merged.get("mode")).isEqualTo("wizard");
        assertThat(merged.get("hasArtifact")).isEqualTo(true);
        assertThat(merged.get("contentHash")).isInstanceOf(String.class);
        assertThat(((Map<?, ?>) merged.get("status")).get("state")).isEqualTo("NEW");

        client().post().uri("/api/pipelines/pl1:start")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .retrieve().toBodilessEntity();
        ResponseEntity<Map> afterStart = client().get().uri("/api/pipelines")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class);
        Map<?, ?> starting = ((List<?>) afterStart.getBody().get("items")).stream()
                .map(item -> (Map<?, ?>) item)
                .filter(item -> "pl1".equals(item.get("id")))
                .findFirst().orElseThrow();
        assertThat(((Map<?, ?>) starting.get("status")).get("state")).isEqualTo("STARTING");
        assertThat(((Map<?, ?>) starting.get("status")).get("desiredState")).isEqualTo("RUNNING");

        stop(token, "pl1", false);
        ResponseEntity<Map> afterStop = client().get().uri("/api/pipelines")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class);
        Map<?, ?> stopping = ((List<?>) afterStop.getBody().get("items")).stream()
                .map(item -> (Map<?, ?>) item)
                .filter(item -> "pl1".equals(item.get("id")))
                .findFirst().orElseThrow();
        assertThat(((Map<?, ?>) stopping.get("status")).get("state")).isEqualTo("STOPPING");
        assertThat(((Map<?, ?>) stopping.get("status")).get("desiredState")).isEqualTo("STOPPED");

        ApiError stale = client().put().uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_MATCH, "\"1\"")
                .contentType(MediaType.APPLICATION_JSON).body(draft)
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.PRECONDITION_FAILED);
                    return response.bodyTo(ApiError.class);
                });
        assertThat(stale.code()).isEqualTo("TS0250004");

        ResponseEntity<Map> published = client().post().uri("/api/pipelines/draft-p1/draft:publish")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("revision", 2)).retrieve().toEntity(Map.class);
        assertThat(published.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(published.getBody()).containsEntry("published", true).containsKey("artifactHash");
        Map<?, ?> afterPublish = ((List<?>) client().get().uri("/api/pipelines")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class).getBody().get("items")).stream()
                .map(item -> (Map<?, ?>) item)
                .filter(item -> "draft-p1".equals(item.get("id")))
                .findFirst().orElseThrow();
        assertThat(afterPublish.get("hasArtifact")).isEqualTo(true);
        assertThat(afterPublish.get("contentHash")).isEqualTo(published.getBody().get("artifactHash"));
        assertThat(((Map<?, ?>) afterPublish.get("status")).get("state")).isEqualTo("NEW");
        assertThat(((Map<?, ?>) afterPublish.get("status")).get("displayState")).isEqualTo("NOT_STARTED");
        assertThat(context.getBean(PipelineCatalogService.class).find("draft-p1").orElseThrow().hasArtifact())
                .isTrue();

        String publishedHash = String.valueOf(published.getBody().get("artifactHash"));
        String publishedEtag = "\"2:2:" + publishedHash + "\"";
        ResponseEntity<Map> postPublishRevalidated = client().get().uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_NONE_MATCH, "\"2\"")
                .retrieve().toEntity(Map.class);
        assertThat(postPublishRevalidated.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(postPublishRevalidated.getHeaders().getETag()).isEqualTo(publishedEtag);
        assertThat(postPublishRevalidated.getBody())
                .containsEntry("revision", 2)
                .containsEntry("publishedDraftRevision", 2)
                .containsEntry("publishedArtifactHash", publishedHash)
                .containsEntry("baseArtifactHash", publishedHash);

        ResponseEntity<Void> postPublishUnchanged = client().get().uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_NONE_MATCH, publishedEtag)
                .retrieve().toBodilessEntity();
        assertThat(postPublishUnchanged.getStatusCode()).isEqualTo(HttpStatus.NOT_MODIFIED);
        assertThat(postPublishUnchanged.getHeaders().getETag()).isEqualTo(publishedEtag);

        int emptyMarkerStatus = client().method(HttpMethod.DELETE).uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_MATCH, "\"2::\"")
                .exchange((req, res) -> res.getStatusCode().value());
        assertThat(emptyMarkerStatus).isEqualTo(428);

        int staleMarkerStatus = client().method(HttpMethod.DELETE).uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_MATCH, "\"2:1:" + publishedHash + "\"")
                .exchange((req, res) -> res.getStatusCode().value());
        assertThat(staleMarkerStatus).isEqualTo(412);

        ResponseEntity<Void> deleted = client().method(HttpMethod.DELETE)
                .uri("/api/pipelines/draft-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_MATCH, publishedEtag)
                .retrieve().toBodilessEntity();
        assertThat(deleted.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(context.getBean(FakePipelineDraftStore.class).get("draft-p1")).isEmpty();
    }

    @Test
    void deletingAWebPipelineRemovesItsArtifactAndDraftInOneConditionalRequest() {
        String token = machineToken(Scope.WRITE);
        String artifactHash = CanonicalHash.of(context.getBean(FakeArtifactStore.class)
                .get("pl1").orElseThrow());
        String draft = """
                {"pipelineId":"pl1","mode":"dag","name":"Orders pipeline",
                 "baseArtifactHash":"%s",
                 "graph":{"nodes":[],"edges":[],"viewport":{"x":0,"y":0,"zoom":1}}}
                """.formatted(artifactHash);
        ResponseEntity<Map> created = client().post().uri("/api/pipelines/pl1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toEntity(Map.class);

        context.getBean(DeletionReclaims.class).seed("pl1");
        ResponseEntity<Void> deleted = client().method(HttpMethod.DELETE).uri("/api/pipelines/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_MATCH, "\"" + artifactHash + "\"")
                .header("If-Draft-Match", created.getHeaders().getETag())
                .exchange((request, response) -> ResponseEntity.status(response.getStatusCode())
                        .headers(response.getHeaders()).build());

        assertThat(deleted.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isEmpty();
        assertThat(context.getBean(FakePipelineDraftStore.class).get("pl1")).isEmpty();
        assertThat(context.getBean(DeletionReclaims.class).records).isEmpty();
        assertThat(context.getBean(RecordingAuditStore.class).records.stream()
                .map(AuditRecord::operationId).filter(operation -> operation.endsWith(".delete")).toList())
                .containsExactly("pipeline.delete", "pipeline-draft.delete");
    }

    @Test
    void deletingAWebPipelineWithoutADraftAcceptsTheNonePrecondition() {
        String hash = CanonicalHash.of(context.getBean(FakeArtifactStore.class).get("pl1").orElseThrow());
        ResponseEntity<Void> deleted = client().method(HttpMethod.DELETE).uri("/api/pipelines/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .header(HttpHeaders.IF_MATCH, "\"" + hash + "\"")
                .header("If-Draft-Match", "\"none\"")
                .retrieve().toBodilessEntity();

        assertThat(deleted.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isEmpty();
        assertThat(context.getBean(FakePipelineDraftStore.class).get("pl1")).isEmpty();
    }

    @Test
    void wholePipelineDeletionRejectsMissingMalformedAndOverflowingDraftPreconditions() {
        String hash = seedDeletionDraft();
        ApiError missing = client().method(HttpMethod.DELETE).uri("/api/pipelines/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .header(HttpHeaders.IF_MATCH, "\"" + hash + "\"")
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.PRECONDITION_REQUIRED);
                    return response.bodyTo(ApiError.class);
                });
        ApiError malformed = deleteWebPipeline(hash, "1x", Scope.WRITE, HttpStatus.PRECONDITION_REQUIRED);
        ApiError overflow = deleteWebPipeline(hash, "9".repeat(20), Scope.WRITE, HttpStatus.PRECONDITION_REQUIRED);

        assertThat(missing.code()).isEqualTo("TS0250003");
        assertThat(malformed.code()).isEqualTo("TS0250003");
        assertThat(overflow.code()).isEqualTo("TS0250003");
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isPresent();
        assertThat(context.getBean(FakePipelineDraftStore.class).get("pl1")).isPresent();
    }

    @Test
    void wholePipelineDeletionDoesNotDeleteAnArtifactOfAnotherKind() {
        String hash = CanonicalHash.of(context.getBean(FakeArtifactStore.class).get("src_x").orElseThrow());
        ApiError refusal = client().method(HttpMethod.DELETE).uri("/api/pipelines/src_x")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .header(HttpHeaders.IF_MATCH, "\"" + hash + "\"")
                .header("If-Draft-Match", "\"none\"")
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(refusal.code()).isEqualTo("TS0230002");
        assertThat(context.getBean(FakeArtifactStore.class).get("src_x")).isPresent();
    }

    @Test
    void aLifecycleRefusalLeavesTheArtifactAndDraftUntouched() {
        String token = machineToken(Scope.WRITE);
        String artifactHash = CanonicalHash.of(context.getBean(FakeArtifactStore.class)
                .get("pl1").orElseThrow());
        String draft = """
                {"pipelineId":"pl1","mode":"dag","name":"Orders pipeline",
                 "baseArtifactHash":"%s",
                 "graph":{"nodes":[],"edges":[],"viewport":{"x":0,"y":0,"zoom":1}}}
                """.formatted(artifactHash);
        ResponseEntity<Map> created = client().post().uri("/api/pipelines/pl1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toEntity(Map.class);
        client().post().uri("/api/pipelines/pl1:start")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .retrieve().toBodilessEntity();

        ApiError refusal = client().method(HttpMethod.DELETE).uri("/api/pipelines/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_MATCH, "\"" + artifactHash + "\"")
                .header("If-Draft-Match", created.getHeaders().getETag())
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(refusal.code()).isEqualTo("TS0240005");
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isPresent();
        assertThat(context.getBean(FakePipelineDraftStore.class).get("pl1")).isPresent();
        assertThat(context.getBean(RecordingAuditStore.class).records)
                .extracting(AuditRecord::operationId)
                .doesNotContain("pipeline.delete", "pipeline-draft.delete", "artifact.delete");
    }

    @Test
    void aStaleArtifactPreconditionLeavesTheArtifactAndDraftUntouched() {
        String currentHash = seedDeletionDraft();
        String staleHash = "0".repeat(64);
        assertThat(staleHash).isNotEqualTo(currentHash);

        ApiError refusal = deleteWebPipeline(staleHash, "1", Scope.WRITE, HttpStatus.PRECONDITION_FAILED);

        assertThat(refusal.code()).isEqualTo("TS0240003");
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isPresent();
        assertThat(context.getBean(FakePipelineDraftStore.class).get("pl1")).hasValueSatisfying(
                draft -> assertThat(draft.revision()).isEqualTo(1));
    }

    @Test
    void aReferencedPipelineCannotBeDeletedAndItsArtifactAndDraftStayIntact() {
        String hash = seedDeletionDraft();
        context.getBean(FakeArtifactStore.class).seed("""
                version: tapstate/v1
                kind: pipeline
                id: downstream
                source: pl1
                """);

        ApiError refusal = deleteWebPipeline(hash, "1", Scope.WRITE, HttpStatus.CONFLICT);

        assertThat(refusal.code()).isEqualTo("TS0240004");
        assertThat(refusal.params().get("referrers").toString()).contains("downstream");
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isPresent();
        assertThat(context.getBean(FakePipelineDraftStore.class).get("pl1")).isPresent();
        assertThat(context.getBean(FakeArtifactStore.class).get("downstream")).isPresent();
        assertThat(context.getBean(RecordingAuditStore.class).records)
                .extracting(AuditRecord::operationId)
                .doesNotContain("pipeline.delete", "pipeline-draft.delete", "artifact.delete");
    }

    @Test
    void wholePipelineDeletionRequiresWriteScopeAndTheDraftRevisionThatWasRead() {
        String hash = seedDeletionDraft();
        ApiError forbidden = deleteWebPipeline(hash, "1", Scope.READ, HttpStatus.FORBIDDEN);
        assertThat(forbidden.code()).isEqualTo("TS0210004");
        ApiError stale = deleteWebPipeline(hash, "2", Scope.WRITE, HttpStatus.PRECONDITION_FAILED);
        assertThat(stale.code()).isEqualTo("TS0250004");
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isPresent();
        assertThat(context.getBean(FakePipelineDraftStore.class).get("pl1")).isPresent();
    }

    @Test
    void aDraftEditedDuringArtifactDeletionIsPreservedAndReportedAsIncomplete() {
        String hash = seedDeletionDraft();
        FakePipelineDraftStore drafts = context.getBean(FakePipelineDraftStore.class);
        context.getBean(FakeArtifactStore.class).afterDelete = () -> {
            PipelineDraft current = drafts.get("pl1").orElseThrow();
            assertThat(drafts.replace("pl1", current.revision(),
                    FakePipelineDraftStore.withRevision(current, current.revision() + 1)))
                    .isEqualTo(PipelineDraftMutation.REPLACED);
        };

        ApiError partial = deleteWebPipeline(hash, "1", Scope.WRITE, HttpStatus.INTERNAL_SERVER_ERROR);

        assertThat(partial.code()).isEqualTo("TS0240006");
        assertThat(((List<?>) partial.params().get("residue")).stream().map(String::valueOf).toList())
                .contains("pipeline-draft:pl1");
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isEmpty();
        assertThat(drafts.get("pl1").orElseThrow().revision()).isEqualTo(2);
    }

    @Test
    void anUncodedArtifactFailureIsRethrownWithoutMaskingIt() {
        String hash = seedDeletionDraft();
        TapstateException failure = new TapstateException(null, Map.of(), null);
        context.getBean(FakeArtifactStore.class).afterDelete = () -> { throw failure; };

        assertThatThrownBy(() -> context.getBean(PipelineDeletionService.class).delete("test", "pl1", hash, 1L))
                .isSameAs(failure);
    }

    @Test
    void aFailedReclaimReportsItsResidueAfterTheDraftIsRemoved() {
        String hash = seedDeletionDraft();
        DeletionReclaims reclaim = context.getBean(DeletionReclaims.class);
        reclaim.seed("pl1");
        reclaim.failStateDelete = true;

        ApiError partial = deleteWebPipeline(hash, "1", Scope.WRITE, HttpStatus.INTERNAL_SERVER_ERROR);

        assertThat(partial.code()).isEqualTo("TS0240006");
        assertThat(partial.params().get("reason")).isEqualTo("step-failed");
        assertThat(((List<?>) partial.params().get("residue")).stream().map(String::valueOf).toList())
                .contains("state");
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isEmpty();
        assertThat(context.getBean(FakePipelineDraftStore.class).get("pl1")).isEmpty();
    }

    @Test
    void aFailedReclaimAndConcurrentDraftEditReportBothResidues() {
        String hash = seedDeletionDraft();
        DeletionReclaims reclaim = context.getBean(DeletionReclaims.class);
        reclaim.seed("pl1");
        reclaim.failStateDelete = true;
        FakePipelineDraftStore drafts = context.getBean(FakePipelineDraftStore.class);
        context.getBean(FakeArtifactStore.class).afterDelete = () -> {
            PipelineDraft current = drafts.get("pl1").orElseThrow();
            assertThat(drafts.replace("pl1", current.revision(),
                    FakePipelineDraftStore.withRevision(current, current.revision() + 1)))
                    .isEqualTo(PipelineDraftMutation.REPLACED);
        };

        ApiError partial = deleteWebPipeline(hash, "1", Scope.WRITE, HttpStatus.INTERNAL_SERVER_ERROR);

        assertThat(partial.code()).isEqualTo("TS0240006");
        assertThat(((List<?>) partial.params().get("residue")).stream().map(String::valueOf).toList())
                .contains("state", "pipeline-draft:pl1");
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isEmpty();
        assertThat(drafts.get("pl1").orElseThrow().revision()).isEqualTo(2);
    }

    @Test
    void aConcurrentStartWithoutADraftReportsOnlyTheRuntimeResidue() {
        String hash = CanonicalHash.of(context.getBean(FakeArtifactStore.class).get("pl1").orElseThrow());
        context.getBean(FakeArtifactStore.class).afterDelete = () ->
                context.getBean(FakeDesiredStore.class).save(new DesiredState("pl1", PipelineState.RUNNING, hash));

        ApiError partial = deleteWebPipeline(hash, "none", Scope.WRITE, HttpStatus.INTERNAL_SERVER_ERROR);

        assertThat(partial.code()).isEqualTo("TS0240006");
        assertThat(partial.params().get("reason")).isEqualTo("pipeline-live");
        assertThat(((List<?>) partial.params().get("residue")).stream().map(String::valueOf).toList())
                .contains("desired").doesNotContain("pipeline-draft:pl1");
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isEmpty();
        assertThat(context.getBean(FakePipelineDraftStore.class).get("pl1")).isEmpty();
    }

    @Test
    void aConcurrentStartAndNewDraftAfterArtifactRemovalReportsThePreservedDraft() {
        String hash = CanonicalHash.of(context.getBean(FakeArtifactStore.class).get("pl1").orElseThrow());
        FakePipelineDraftStore drafts = context.getBean(FakePipelineDraftStore.class);
        context.getBean(FakeArtifactStore.class).afterDelete = () -> {
            context.getBean(FakeDesiredStore.class).save(new DesiredState("pl1", PipelineState.RUNNING, hash));
            PipelineDraft concurrent = new PipelineDraft("pl1", PipelineDraft.CURRENT_SCHEMA_VERSION,
                    1, PipelineDraft.Mode.DAG, "Concurrent authoring", null,
                    new PipelineDraft.Graph(List.of(), List.of(), new PipelineDraft.Viewport(0, 0, 1)),
                    null, null, null, null, NOW, NOW, "concurrent-author");
            assertThat(drafts.create(concurrent)).isEqualTo(PipelineDraftMutation.CREATED);
        };

        ApiError partial = deleteWebPipeline(hash, "none", Scope.WRITE, HttpStatus.INTERNAL_SERVER_ERROR);

        assertThat(partial.code()).isEqualTo("TS0240006");
        assertThat(((List<?>) partial.params().get("residue")).stream().map(String::valueOf).toList())
                .contains("pipeline-draft:pl1", "desired");
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isEmpty();
        assertThat(drafts.get("pl1").orElseThrow().name()).isEqualTo("Concurrent authoring");
        assertThat(context.getBean(FakeDesiredStore.class).read("pl1").orElseThrow().targetState())
                .isEqualTo(PipelineState.RUNNING);
        assertThat(context.getBean(RecordingAuditStore.class).records)
                .extracting(AuditRecord::operationId).contains("pipeline.delete")
                .doesNotContain("pipeline-draft.delete");
    }

    @Test
    void rawArtifactDeletionRetainsTheAuthoringDraft() {
        String hash = seedDeletionDraft();
        ResponseEntity<Void> deleted = client().method(HttpMethod.DELETE).uri("/api/artifacts/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .header(HttpHeaders.IF_MATCH, "\"" + hash + "\"")
                .retrieve().toBodilessEntity();

        assertThat(deleted.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(context.getBean(FakeArtifactStore.class).get("pl1")).isEmpty();
        assertThat(context.getBean(FakePipelineDraftStore.class).get("pl1")).isPresent();
        assertThat(context.getBean(PipelineCatalogService.class).find("pl1").orElseThrow().hasArtifact()).isFalse();
    }

    private String seedDeletionDraft() {
        String hash = CanonicalHash.of(context.getBean(FakeArtifactStore.class).get("pl1").orElseThrow());
        String draft = """
                {"pipelineId":"pl1","mode":"dag","name":"Orders pipeline",
                 "baseArtifactHash":"%s",
                 "graph":{"nodes":[],"edges":[],"viewport":{"x":0,"y":0,"zoom":1}}}
                """.formatted(hash);
        client().post().uri("/api/pipelines/pl1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toBodilessEntity();
        return hash;
    }

    private ApiError deleteWebPipeline(String hash, String draftRevision, Scope scope, HttpStatus expectedStatus) {
        return client().method(HttpMethod.DELETE).uri("/api/pipelines/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(scope))
                .header(HttpHeaders.IF_MATCH, "\"" + hash + "\"")
                .header("If-Draft-Match", "\"" + draftRevision + "\"")
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(expectedStatus);
                    return response.bodyTo(ApiError.class);
                });
    }

    @Test
    void draftEndpointsRejectIntegerValuesThatOverflowTheirContracts() {
        String token = machineToken(Scope.WRITE);
        String draft = """
                {"pipelineId":"overflow-revision","mode":"dag","name":"Orders",
                 "graph":{"nodes":[],"edges":[],"viewport":{"x":0,"y":0,"zoom":1}}}
                """;
        client().post().uri("/api/pipelines/overflow-revision/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toBodilessEntity();

        ApiError overflowRevision = client().post().uri("/api/pipelines/overflow-revision/draft:publish")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .body("{\"revision\":18446744073709551617}")
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    return response.bodyTo(ApiError.class);
                });
        assertThat(overflowRevision.code()).isEqualTo("TS0210001");
        assertThat(context.getBean(FakePipelineDraftStore.class).get("overflow-revision").orElseThrow().revision())
                .isEqualTo(1L);
        assertThat(context.getBean(FakeArtifactStore.class).get("overflow-revision")).isEmpty();

        String schemaDraft = """
                {"pipelineId":"overflow-schema","schemaVersion":4294967297,"mode":"dag","name":"Orders",
                 "graph":{"nodes":[],"edges":[],"viewport":{"x":0,"y":0,"zoom":1}}}
                """;
        ApiError overflowSchema = client().post().uri("/api/pipelines/overflow-schema/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(schemaDraft)
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    return response.bodyTo(ApiError.class);
                });
        assertThat(overflowSchema.code()).isEqualTo("TS0210001");
        assertThat(context.getBean(FakePipelineDraftStore.class).get("overflow-schema")).isEmpty();

        ApiError overflowEtag = client().put().uri("/api/pipelines/overflow-revision/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_MATCH, "\"9223372036854775808\"")
                .contentType(MediaType.APPLICATION_JSON).body(draft)
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.PRECONDITION_REQUIRED);
                    return response.bodyTo(ApiError.class);
                });
        assertThat(overflowEtag.code()).isEqualTo("TS0250003");
    }

    @Test
    void pipelineIdAvailabilityIsWriteScopedAndCoversDraftsAndPublishedArtifacts() {
        String write = machineToken(Scope.WRITE);
        assertAvailability("new-id", write, true);
        assertAvailability("pl1", write, false);
        assertAvailability("src_x", write, false);

        var draft = """
                {"pipelineId":"draft-only","mode":"dag","name":"Orders",
                 "graph":{"nodes":[],"edges":[],"viewport":{"x":0,"y":0,"zoom":1}}}
                """;
        assertThat(client().post().uri("/api/pipelines/draft-only/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + write)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toBodilessEntity().getStatusCode())
                .isEqualTo(HttpStatus.CREATED);
        assertAvailability("draft-only", write, false);

        for (String query : List.of("", "?id=", "?id=invalid.dot")) {
            assertThat(client().get().uri("/api/pipelines:id-availability" + query)
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + write)
                    .<HttpStatus>exchange((request, response) -> (HttpStatus) response.getStatusCode()))
                    .isEqualTo(HttpStatus.BAD_REQUEST);
        }
        assertThat(client().get().uri("/api/pipelines:id-availability?id=new-id")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .<HttpStatus>exchange((request, response) -> (HttpStatus) response.getStatusCode()))
                .isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(client().get().uri("/api/pipelines:id-availability?id=new-id")
                .<HttpStatus>exchange((request, response) -> (HttpStatus) response.getStatusCode()))
                .isEqualTo(HttpStatus.UNAUTHORIZED);
    }

    private void assertAvailability(String id, String token, boolean available) {
        ResponseEntity<Map> result = client().get()
                .uri(uriBuilder -> uriBuilder.path("/api/pipelines:id-availability").queryParam("id", id).build())
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token).retrieve().toEntity(Map.class);
        assertThat(result.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(result.getHeaders().getCacheControl()).isEqualTo("no-store");
        assertThat(result.getBody()).isEqualTo(Map.of("available", available));
    }

    @Test
    void draftCreationEncodesPipelineIdInLocationHeader() {
        String id = "pipeline with spaces";
        String draft = """
                {"pipelineId":"pipeline with spaces","mode":"dag","name":"Orders",
                 "graph":{"nodes":[],"edges":[],"viewport":{"x":0,"y":0,"zoom":1}}}
                """;

        ResponseEntity<Map> created = client().post()
                .uri(uriBuilder -> uriBuilder.path("/api/pipelines/{id}/draft").build(id))
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toEntity(Map.class);

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getHeaders().getLocation()).isNotNull();
        assertThat(created.getHeaders().getLocation().toASCIIString())
                .endsWith("/api/pipelines/pipeline%20with%20spaces/draft");
    }

    @Test
    void draftReadPreviewAndSummaryRoutesExposeThePersistedAuthoringState() {
        String token = machineToken(Scope.WRITE);
        String draft = """
                {"pipelineId":"preview-draft","mode":"wizard","name":"Preview orders",
                 "wizard":{"root":{"id":"orders","sourceId":"crm","table":"orders",
                   "key":["id"],"preTransforms":[]},"related":[],"transforms":[],
                   "output":{"kind":"atlas","config":{"sourceId":"atlas","table":"orders_output"}}}}
                """;
        client().post().uri("/api/pipelines/preview-draft/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toBodilessEntity();

        ResponseEntity<Map> fetched = client().get().uri("/api/pipelines/preview-draft/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token).retrieve().toEntity(Map.class);
        assertThat(fetched.getHeaders().getETag()).isEqualTo("\"1\"");
        assertThat(fetched.getBody()).containsEntry("pipelineId", "preview-draft")
                .containsEntry("mode", "wizard");

        ResponseEntity<Map> preview = client().post().uri("/api/pipelines/preview-draft/draft:preview")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token).retrieve().toEntity(Map.class);
        assertThat(preview.getBody()).containsEntry("pipelineId", "preview-draft")
                .containsEntry("revision", 1).containsKey("artifact").containsKey("dsl");

        ResponseEntity<Map> summaries = client().get().uri("/api/pipeline-drafts?limit=10&offset=0")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class);
        List<?> items = (List<?>) summaries.getBody().get("items");
        assertThat(items).singleElement().satisfies(item -> {
            Map<?, ?> summary = (Map<?, ?>) item;
            assertThat(summary.get("pipelineId")).isEqualTo("preview-draft");
            assertThat(summary.get("name")).isEqualTo("Preview orders");
            assertThat(summary.get("mode")).isEqualTo("wizard");
            assertThat(summary.get("revision")).isEqualTo(1);
        });

        ResponseEntity<Map> artifacts = client().get().uri("/api/pipelines:artifacts?limit=10&offset=0")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class);
        assertThat(artifacts.getBody()).containsKey("items");
    }

    @Test
    void bulkRuleRefusalRendersOnEveryDraftEditRoute() {
        String auth = "Bearer " + machineToken(Scope.WRITE);
        String path = "/api/pipelines/rule-edit/draft";
        String body = """
                {"pipelineId":"rule-edit","mode":"dag","name":"copy","graph":{"nodes":[
                {"id":"src","type":"source","sourceId":"crm","table":"orders","config":{},"metadata":{}},
                %s{"id":"dest","type":"target","sourceId":"warehouse","config":{"rename":{"prefix":"live_"}},"metadata":{}}],
                "edges":[],"viewport":{"x":0,"y":0,"zoom":1}}}
                """;
        String edit = body.formatted("{\"id\":\"f\",\"type\":\"filter\",\"config\":{\"expr\":\"true\"},\"metadata\":{}},");
        String candidate = "{\"revision\":1,\"nodeIds\":[\"dest\"],\"candidate\":" + edit + "}";
        assertNamingRefused(client().post().uri(path), auth, edit);
        var status = client().get().uri(path).header(HttpHeaders.AUTHORIZATION, auth)
                .exchange((req, res) -> res.getStatusCode());
        assertThat(status).isEqualTo(HttpStatus.NOT_FOUND);
        client().post().uri(path).header(HttpHeaders.AUTHORIZATION, auth).contentType(MediaType.APPLICATION_JSON)
                .body(body.formatted("")).retrieve().toBodilessEntity();
        assertNamingRefused(client().put().uri(path).header(HttpHeaders.IF_MATCH, "\"1\""), auth, edit);
        for (String suffix : List.of(":preview", ":node-models")) {
            assertNamingRefused(client().post().uri(path + suffix).header(HttpHeaders.IF_MATCH, "\"1\""), auth, candidate);
        }
        assertThat(client().get().uri(path).header(HttpHeaders.AUTHORIZATION, auth).retrieve()
                .toBodilessEntity().getHeaders().getETag()).isEqualTo("\"1\"");
    }

    private static void assertNamingRefused(RestClient.RequestBodySpec request, String auth, String body) {
        var error = request.header(HttpHeaders.AUTHORIZATION, auth).contentType(MediaType.APPLICATION_JSON).body(body)
                .exchange((req, res) -> {
                    assertThat(res.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    return res.bodyTo(ApiError.class);
                });
        assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST.code());
        assertThat(error.message()).contains("Clear table naming rules");
    }

    @Test
    void candidatePreviewCompilesUnsavedEditorStateWithoutChangingTheStoredDraft() {
        String token = machineToken(Scope.WRITE);
        String draft = """
                {"pipelineId":"candidate-preview","mode":"wizard","name":"Stored orders",
                 "wizard":{"root":{"id":"orders","sourceId":"crm","table":"orders",
                   "key":["id"],"preTransforms":[]},"related":[],"transforms":[],
                   "output":{"kind":"atlas","config":{"sourceId":"atlas","table":"orders_output"}}}}
                """;
        client().post().uri("/api/pipelines/candidate-preview/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toBodilessEntity();
        Map<String, Object> candidate = Map.of(
                "pipelineId", "candidate-preview", "mode", "wizard", "name", "Unsaved candidate",
                "wizard", Map.of("root", Map.of("id", "orders", "sourceId", "crm", "table", "orders",
                                "key", List.of("id"), "preTransforms", List.of()),
                        "related", List.of(), "transforms", List.of(),
                        "output", Map.of("kind", "atlas",
                                "config", Map.of("sourceId", "atlas", "table", "candidate_output"))));

        ResponseEntity<Map> preview = client().post().uri("/api/pipelines/candidate-preview/draft:preview")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(Map.of("revision", 1, "candidate", candidate))
                .retrieve().toEntity(Map.class);
        ResponseEntity<Map> stored = client().get().uri("/api/pipelines/candidate-preview/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token).retrieve().toEntity(Map.class);

        assertThat(preview.getBody()).containsEntry("pipelineId", "candidate-preview").containsKey("dsl");
        assertThat((String) preview.getBody().get("dsl")).contains("candidate_output");
        assertThat(stored.getBody()).containsEntry("name", "Stored orders").containsEntry("revision", 1);
        ApiError malformedCandidate = client().post().uri("/api/pipelines/candidate-preview/draft:preview")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(Map.of("candidate", List.of()))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    return response.bodyTo(ApiError.class);
                });
        assertThat(malformedCandidate.code()).isEqualTo("TS0210001");
    }

    @Test
    void rebaseRequiresARevisionAndAnExplicitArtifactHashValue() {
        String token = machineToken(Scope.WRITE);
        String draft = """
                {"pipelineId":"rebase-draft","mode":"dag","name":"Orders",
                 "graph":{"nodes":[],"edges":[],"viewport":{"x":0,"y":0,"zoom":1}}}
                """;
        client().post().uri("/api/pipelines/rebase-draft/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toBodilessEntity();

        ApiError missingEtag = client().put().uri("/api/pipelines/rebase-draft/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft)
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.PRECONDITION_REQUIRED);
                    return response.bodyTo(ApiError.class);
                });
        assertThat(missingEtag.code()).isEqualTo("TS0250003");

        ApiError invalidHash = client().post().uri("/api/pipelines/rebase-draft/draft:rebase")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body("{\"revision\":1,\"artifactHash\":7}")
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    return response.bodyTo(ApiError.class);
                });
        assertThat(invalidHash.code()).isEqualTo("TS0210001");

        ResponseEntity<Map> rebased = client().post().uri("/api/pipelines/rebase-draft/draft:rebase")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body("{\"revision\":1,\"artifactHash\":null}")
                .retrieve().toEntity(Map.class);
        assertThat(rebased.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(rebased.getHeaders().getETag()).isEqualTo("\"2\"");
        assertThat(rebased.getBody()).containsEntry("revision", 2);
    }

    @Test
    void wizardDraftRoundTripsLowerCaseRelationShapes() {
        String token = machineToken(Scope.WRITE);
        String draft = """
                {"pipelineId":"wizard-shape-p1","mode":"wizard","name":"Orders",
                 "wizard":{"root":{"id":"root","sourceId":"orders-source","table":"orders",
                   "key":["_id"],"preTransforms":[]},
                   "related":[{"id":"items","parentId":"root","sourceId":"orders-source",
                     "table":"items","relation":{"on":[{"childField":"order_id",
                       "parentField":"_id"}],"shape":"array","path":"items","key":["_id"],
                       "arrayKey":["_id"]},"preTransforms":[]}],
                   "transforms":[{"id":"preserve-config","type":"map",
                     "fields":{"mode":"Append","shape":"SubDocument"}}],
                   "output":{"kind":"atlas","config":{"sourceId":"target",
                     "table":"orders_output"}}}}
                """;

        ResponseEntity<Map> created = client().post().uri("/api/pipelines/wizard-shape-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toEntity(Map.class);

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(shapeOf(created.getBody())).isEqualTo("array");
        Map<?, ?> wizard = (Map<?, ?>) created.getBody().get("wizard");
        Map<?, ?> transform = (Map<?, ?>) ((List<?>) wizard.get("transforms")).getFirst();
        Map<?, ?> fields = (Map<?, ?>) transform.get("fields");
        assertThat(fields.get("mode")).isEqualTo("Append");
        assertThat(fields.get("shape")).isEqualTo("SubDocument");

        ResponseEntity<Map> replaced = client().put().uri("/api/pipelines/wizard-shape-p1/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_MATCH, "\"1\"")
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toEntity(Map.class);

        assertThat(replaced.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(replaced.getBody()).containsEntry("revision", 2);
        assertThat(shapeOf(replaced.getBody())).isEqualTo("array");
    }

    @Test
    void wizardPreviewKeepsChildKeysSeparateFromArrayOverridesAndTargetMatching() {
        String token = machineToken(Scope.WRITE);
        String base = "/api/pipelines/wizard-match-fields/draft";
        String draft = """
                {"pipelineId":"wizard-match-fields","mode":"wizard","name":"Orders",
                 "wizard":{"root":{"id":"orders","sourceId":"shop","table":"orders","key":["id"]},
                   "related":[{"id":"items","parentId":"orders","sourceId":"shop","table":"items",
                     "relation":{"on":[{"childField":"order_id","parentField":"id"}],
                       "orOn":[{"old_order_id":"id"}],"shape":"array","path":"items","key":["tenant","item_id"]}},
                     {"id":"lines","parentId":"items","sourceId":"shop","table":"lines",
                      "relation":{"on":[{"childField":"item_id","parentField":"item_id"}],
                        "shape":"array","path":"lines","key":["detail_id"],"arrayKey":["line_no"]}}],
                   "transforms":[],"output":{"kind":"atlas","config":{"sourceId":"target","table":"order_docs",
                     "matchFields":["tenant","order_no"]}}}}
                """;
        client().post().uri(base).header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toBodilessEntity();
        Map saved = client().get().uri(base).header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .retrieve().body(Map.class);
        assertThat(wizardRelation(saved, 0).get("key")).isEqualTo(List.of("tenant", "item_id"));
        assertThat(wizardRelation(saved, 1).get("arrayKey")).isEqualTo(List.of("line_no"));

        Map preview = client().post().uri(base + ":preview").header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .retrieve().body(Map.class);
        var artifact = (PipelineResource) new DslParser().parse((String) preview.get("dsl"));
        var nest = (TransformBody.Nest) ((Step.Inline) artifact.transforms().getFirst()).body();
        var items = nest.root().embed().getFirst();
        assertThat(items.key()).containsExactly("tenant", "item_id");
        assertThat(items.arrayKey()).isNull();
        assertThat(items.orOn()).containsExactly(Map.of("old_order_id", "id"));
        var lines = items.embed().getFirst();
        assertThat(lines.key()).containsExactly("detail_id");
        assertThat(lines.arrayKey()).containsExactly("line_no");
        assertThat(((ServeBlock.Inline) artifact.serve()).sync().getFirst().matchFields())
                .containsExactly("tenant", "order_no");
    }

    @Test
    void savesReloadsAndCompilesOrderedWizardNestAlternatives() {
        String token = machineToken(Scope.WRITE);
        String base = "/api/pipelines/wizard-nest-alternatives/draft";
        String draft = """
                {"pipelineId":"wizard-nest-alternatives","mode":"wizard","name":"Wallet",
                 "wizard":{"root":{"id":"wallet","sourceId":"wallet-src","table":"wallet",
                   "key":["id"],"preTransforms":[]},
                   "related":[{"id":"location","parentId":"wallet","sourceId":"wallet-src",
                     "table":"locations","relation":{"on":[{"childField":"code","parentField":"location_code"}],
                       "orOn":[{"hub_id":"hub_location_id"},{"old_id":"old_location_id","tenant":"tenant"}],
                       "shape":"object","path":"location","key":["id"]},"preTransforms":[]},
                     {"id":"detail","parentId":"location","sourceId":"wallet-src",
                      "table":"details","relation":{"on":[{"childField":"id","parentField":"detail_id"}],
                        "shape":"object","path":"detail","key":["id"]},"preTransforms":[]}],
                   "transforms":[],"output":{"kind":"atlas","config":{"sourceId":"target","table":"wallet_docs"}}}}
                """;
        var hub = Map.of("hub_id", "hub_location_id");
        var legacy = Map.of("old_id", "old_location_id", "tenant", "tenant");

        ResponseEntity<Map> created = client().post().uri(base)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toEntity(Map.class);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(wizardRelation(created.getBody(), 0).get("orOn")).isEqualTo(List.of(hub, legacy));
        assertThat(wizardRelation(created.getBody(), 1).containsKey("orOn")).isFalse();

        String reordered = draft.replace(
                "{\"hub_id\":\"hub_location_id\"},{\"old_id\":\"old_location_id\",\"tenant\":\"tenant\"}",
                "{\"old_id\":\"old_location_id\",\"tenant\":\"tenant\"},{\"hub_id\":\"hub_location_id\"}");
        client().put().uri(base).header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(HttpHeaders.IF_MATCH, "\"1\"")
                .contentType(MediaType.APPLICATION_JSON).body(reordered).retrieve().toBodilessEntity();

        ResponseEntity<Map> reloaded = client().get().uri(base)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token).retrieve().toEntity(Map.class);
        assertThat(reloaded.getHeaders().getETag()).isEqualTo("\"2\"");
        assertThat(wizardRelation(reloaded.getBody(), 0).get("orOn")).isEqualTo(List.of(legacy, hub));

        Map savedPreview = client().post().uri(base + ":preview")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token).retrieve().body(Map.class);
        Embed saved = previewEmbed(savedPreview);
        assertThat(saved.on()).containsExactlyEntriesOf(Map.of("code", "location_code"));
        assertThat(saved.orOn()).containsExactly(legacy, hub);
        assertThat(saved.embed()).singleElement().satisfies(child -> {
            assertThat(child.from()).isEqualTo("detail");
            assertThat(child.on()).containsExactlyEntriesOf(Map.of("id", "detail_id"));
            assertThat(child.orOn()).isNull();
        });

        Map candidatePreview = client().post().uri(base + ":preview")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .body("{\"revision\":2,\"candidate\":" + draft + "}")
                .retrieve().body(Map.class);
        assertThat(previewEmbed(candidatePreview).orOn()).containsExactly(hub, legacy);
        Map unchanged = client().get().uri(base).header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .retrieve().body(Map.class);
        assertThat(wizardRelation(unchanged, 0).get("orOn")).isEqualTo(List.of(legacy, hub));
    }

    private static Map<?, ?> wizardRelation(Map<?, ?> draft, int index) {
        Map<?, ?> wizard = (Map<?, ?>) draft.get("wizard");
        Map<?, ?> table = (Map<?, ?>) ((List<?>) wizard.get("related")).get(index);
        return (Map<?, ?>) table.get("relation");
    }

    private static Embed previewEmbed(Map<?, ?> preview) {
        PipelineResource artifact = (PipelineResource) new DslParser().parse((String) preview.get("dsl"));
        Step.Inline step = (Step.Inline) artifact.transforms().getFirst();
        return ((TransformBody.Nest) step.body()).root().embed().getFirst();
    }

    @Test
    void dagDraftDoesNotNormalizeArbitraryConnectorConfigValues() {
        String token = machineToken(Scope.WRITE);
        String draft = """
                {"pipelineId":"case-sensitive-config","mode":"dag","name":"Case test",
                 "graph":{"nodes":[{"id":"source","type":"source","sourceId":"mysql",
                   "table":"items","config":{"mode":"Append","shape":"SubDocument"},
                   "metadata":{}}],"edges":[],"viewport":{"x":0,"y":0,"zoom":1}}}
                """;

        ResponseEntity<Map> created = client().post().uri("/api/pipelines/case-sensitive-config/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toEntity(Map.class);

        Map<?, ?> graph = (Map<?, ?>) created.getBody().get("graph");
        Map<?, ?> node = (Map<?, ?>) ((List<?>) graph.get("nodes")).getFirst();
        Map<?, ?> config = (Map<?, ?>) node.get("config");
        assertThat(config.get("mode")).isEqualTo("Append");
        assertThat(config.get("shape")).isEqualTo("SubDocument");
    }

    private static String shapeOf(Map<?, ?> draft) {
        Map<?, ?> wizard = (Map<?, ?>) draft.get("wizard");
        Map<?, ?> related = (Map<?, ?>) ((List<?>) wizard.get("related")).getFirst();
        Map<?, ?> relation = (Map<?, ?>) related.get("relation");
        return (String) relation.get("shape");
    }

    @Test
    void draftPreviewReturnsAStableClientErrorForAnUncompilableDraft() {
        String token = machineToken(Scope.WRITE);
        String draft = """
                {"pipelineId":"invalid-preview","mode":"dag","name":"Orders",
                 "graph":{"nodes":[
                   {"id":"source","type":"source","sourceId":"orders","config":{},"metadata":{}},
                   {"id":"filter","type":"filter","config":{"expr":""},"metadata":{}}],
                   "edges":[{"id":"source-filter","source":"source","target":"filter"}],
                   "viewport":{"x":0,"y":0,"zoom":1}}}
                """;

        client().post().uri("/api/pipelines/invalid-preview/draft")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(draft).retrieve().toBodilessEntity();

        ApiError error = client().post().uri("/api/pipelines/invalid-preview/draft:preview")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON).body(Map.of("revision", 1))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    return response.bodyTo(ApiError.class);
                });
        assertThat(error.code()).isEqualTo("TS0250005");
        assertThat(error.params()).containsEntry("id", "invalid-preview");
    }

    @Test
    void theFourVerbsDriveTheFullLifecycleOverHttp() {
        String token = machineToken(Scope.WRITE);
        String rev = revisionOf(PIPELINE_V1);

        String assembly = assemblyOf(PIPELINE_V1);
        assertThat(verb(token, "pl1", "start"))
                .isEqualTo(new DesiredState("pl1", PipelineState.RUNNING, rev, false, assembly, false));
        assertThat(verb(token, "pl1", "pause"))
                .isEqualTo(new DesiredState("pl1", PipelineState.PAUSED, rev, false, assembly, false));
        assertThat(verb(token, "pl1", "resume"))
                .isEqualTo(new DesiredState("pl1", PipelineState.RUNNING, rev, false, assembly, false));
        assertThat(stop(token, "pl1", false))
                .isEqualTo(new DesiredState("pl1", PipelineState.STOPPED, rev, false, assembly, false));

        assertThat(context.getBean(FakeDesiredStore.class).read("pl1"))
                .contains(new DesiredState("pl1", PipelineState.STOPPED, rev, false, assembly, false));
    }

    // ---- a stop must say what becomes of the pipeline's state, and the three answers differ ----

    @Test
    void aStopThatAsksToClearWritesThatIntent() {
        String token = machineToken(Scope.WRITE);
        String rev = revisionOf(PIPELINE_V1);
        verb(token, "pl1", "start");

        assertThat(stop(token, "pl1", true))
                .isEqualTo(new DesiredState("pl1", PipelineState.STOPPED, rev, true,
                        assemblyOf(PIPELINE_V1), false));
    }

    @Test
    void aStopThatAsksToKeepWritesThatIntent() {
        String token = machineToken(Scope.WRITE);
        String rev = revisionOf(PIPELINE_V1);
        verb(token, "pl1", "start");

        // Its pair above is what makes this an assertion rather than a restatement of the default: both
        // answers reach STOPPED, and only the field tells them apart.
        assertThat(stop(token, "pl1", false))
                .isEqualTo(new DesiredState("pl1", PipelineState.STOPPED, rev, false,
                        assemblyOf(PIPELINE_V1), false));
    }

    @Test
    void aStopThatSaysNothingIsRefusedWithACodedBodyAndWritesNoIntent() {
        String token = machineToken(Scope.WRITE);
        verb(token, "pl1", "start");
        DesiredState running = context.getBean(FakeDesiredStore.class).read("pl1").orElseThrow();

        ApiError body = client().post().uri("/api/pipelines/pl1:stop")
                .header("Authorization", "Bearer " + token)
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0280003");
        assertThat(body.params()).containsEntry("pipeline", "pl1");
        // The refusal is worth nothing if the stop happened anyway: this is the assertion that says the
        // pipeline is untouched, not merely that the caller was told off.
        assertThat(context.getBean(FakeDesiredStore.class).read("pl1")).contains(running);
    }

    @Test
    void aStopWhoseBodyCarriesNoAnswerIsRefusedTheSameWay() {
        String token = machineToken(Scope.WRITE);
        verb(token, "pl1", "start");

        // An empty object is a body, so it reaches the handler where a missing body does not. Both have
        // to refuse: telling them apart would make one of the two ways of saying nothing mean something.
        ApiError body = client().post().uri("/api/pipelines/pl1:stop")
                .header("Authorization", "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .body("{}")
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0280003");
    }

    private DesiredState verb(String token, String id, String verb) {
        return client().post().uri("/api/pipelines/" + id + ":" + verb)
                .header("Authorization", "Bearer " + token)
                .retrieve().toEntity(DesiredState.class).getBody();
    }

    private DesiredState stop(String token, String id, boolean purgeState) {
        return client().post().uri("/api/pipelines/" + id + ":stop")
                .header("Authorization", "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .body("{\"purgeState\":" + purgeState + "}")
                .retrieve().toEntity(DesiredState.class).getBody();
    }

    // ---- lifecycle refusals surface as their proper 4xx coded bodies, never a bare 500 ----

    @Test
    void anUnknownPipelineIsNotFoundWithACodedBody() {
        ApiError body = client().post().uri("/api/pipelines/ghost:start")
                .header("Authorization", "Bearer " + machineToken(Scope.WRITE))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0280005");
        assertThat(body.params()).containsEntry("pipeline", "ghost");
    }

    @Test
    void anIllegalTransitionIsAConflictWithACodedBody() {
        // pause is legal only from RUNNING; the seeded pipeline is NEW, so pausing it is refused.
        ApiError body = client().post().uri("/api/pipelines/pl1:pause")
                .header("Authorization", "Bearer " + machineToken(Scope.WRITE))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0280001");
        assertThat(body.params()).containsEntry("from", "NEW").containsEntry("verb", "pause");
    }

    @Test
    void resumeAtAStaleRevisionIsAConflictWithACodedBody() {
        String token = machineToken(Scope.WRITE);
        verb(token, "pl1", "start"); // RUNNING at v1
        verb(token, "pl1", "pause"); // PAUSED at v1
        // The pipeline is re-applied while paused, so the latest revision moves to v2.
        context.getBean(FakeArtifactStore.class).seed(PIPELINE_V2);

        ApiError body = client().post().uri("/api/pipelines/pl1:resume")
                .header("Authorization", "Bearer " + token)
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0280002");
        assertThat(body.params())
                .containsEntry("requested", revisionOf(PIPELINE_V1))
                .containsEntry("latest", revisionOf(PIPELINE_V2));
    }

    // ---- the grade check guards a lifecycle verb like any other write ----

    @Test
    void aReadCredentialIsForbiddenFromALifecycleVerb() {
        ApiError body = client().post().uri("/api/pipelines/pl1:start")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0210004");
        assertThat(body.params()).containsEntry("op", "pipeline.start").containsEntry("required", "write");
    }

    @Test
    void anUnauthenticatedCallerIsUnauthorized() {
        ApiError body = client().post().uri("/api/pipelines/pl1:start")
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0210003");
    }

    // ---- the authenticated caller becomes the audit principal of the audited write ----

    @Test
    void theAuthenticatedCallerBecomesTheAuditPrincipal() {
        // A human session token carries the username as its subject, so the audited write records that name.
        seedUser("alice", "s3cret", "admin");
        String session = client().post().uri("/auth/login")
                .contentType(MediaType.APPLICATION_JSON)
                .body(new LoginRequest("alice", "s3cret"))
                .retrieve().toEntity(LoginResponse.class).getBody().token();

        DesiredState body = client().post().uri("/api/pipelines/pl1:start")
                .header("Authorization", "Bearer " + session)
                .retrieve().toEntity(DesiredState.class).getBody();

        assertThat(body.targetState()).isEqualTo(PipelineState.RUNNING);
        List<AuditRecord> records = context.getBean(RecordingAuditStore.class).records;
        assertThat(records).singleElement().satisfies(r -> {
            assertThat(r.operationId()).isEqualTo("pipeline.start");
            assertThat(r.principal()).isEqualTo("alice");
            assertThat(r.resourceId()).isEqualTo("pl1");
        });
    }

    @Test
    void listAndGetExposeTheStaticPipelineViewWithoutCanonicalYamlOrObservationState() {
        context.getBean(FakeArtifactStore.class).seed(SOURCE_X);

        ResponseEntity<Map> listed = client().get().uri("/api/pipelines")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class);

        assertThat(listed.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(listed.getBody()).containsOnlyKeys("items");
        assertThat((List<?>) listed.getBody().get("items")).hasSize(1);

        ResponseEntity<Map> got = client().get().uri("/api/pipelines/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class);

        assertThat(got.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(got.getHeaders().getETag()).matches("\"[0-9a-f]{64}\"");
        assertPipelineView(got.getBody());
        Map<?, ?> source = (Map<?, ?>) ((List<?>) got.getBody().get("sources")).getFirst();
        assertThat(source.get("id")).isEqualTo("src_x");
        assertThat(source.get("connector")).isEqualTo("mysql");
        Map<?, ?> dag = (Map<?, ?>) got.getBody().get("dag");
        List<?> nodes = (List<?>) dag.get("nodes");
        List<?> edges = (List<?>) dag.get("edges");
        assertThat(nodes).allSatisfy(node -> assertThat(((Map<?, ?>) node).get("type")).isNotEqualTo("serve"));
        assertThat(nodes).anySatisfy(node -> {
            Map<?, ?> mapped = (Map<?, ?>) node;
            assertThat(mapped.get("id")).isEqualTo("source:src_x:/.*/");
            assertThat(mapped.get("label")).isEqualTo("/.*/");
            assertThat(mapped.get("detail")).isEqualTo("src_x");
        });
        assertThat(nodes).anySatisfy(node -> {
            Map<?, ?> mapped = (Map<?, ?>) node;
            assertThat(mapped.get("id")).isEqualTo("target:tgt_x:/.*/");
            assertThat(mapped.get("label")).isEqualTo("/.*/");
            assertThat(mapped.get("detail")).isEqualTo("tgt_x");
        });
        assertThat(edges).anySatisfy(edge -> {
            Map<?, ?> mapped = (Map<?, ?>) edge;
            assertThat(mapped.get("source")).isEqualTo("source:src_x:/.*/");
            assertThat(mapped.get("target")).isEqualTo("target:tgt_x:/.*/");
            assertThat(mapped.get("label")).isEqualTo("sink1");
        });

        ApiError missing = client().get().uri("/api/pipelines/ghost")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(missing.code()).isEqualTo("TS0230002");
        assertThat(missing.params()).containsEntry("id", "ghost");
    }

    @Test
    void updateReplacesTheStructuredPipelineAndReturnsANewEtag() {
        context.getBean(FakeArtifactStore.class).seed(SOURCE_X);
        context.getBean(FakeArtifactStore.class).seed(SOURCE_TARGET);
        ResponseEntity<Map> current = client().get().uri("/api/pipelines/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class);
        String etag = current.getHeaders().getETag();

        String mutation = """
                {"id":"pl1","sources":["src_x"],"transforms":[],"view":null,
                 "serve":{"id":"serve","from":"/.*/","sync":[{"id":"sink1","source":"tgt_x","writeMode":"append","ddl":"apply"}]},
                 "settings":{"readMode":"cdc_only"},"metadata":null,"experimental":null}
                """;
        ResponseEntity<Map> replaced = client().put().uri("/api/pipelines/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .header(HttpHeaders.IF_MATCH, etag)
                .contentType(MediaType.APPLICATION_JSON)
                .body(mutation)
                .retrieve().toEntity(Map.class);

        assertThat(replaced.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(replaced.getHeaders().getETag()).matches("\"[0-9a-f]{64}\"")
                .isNotEqualTo(etag);
        assertThat(((Map<?, ?>) replaced.getBody().get("settings")).get("readMode")).isEqualTo("CDC_ONLY");
        assertThat(context.getBean(RecordingAuditStore.class).records)
                .anySatisfy(record -> assertThat(record.operationId()).isEqualTo("pipeline.update"));
    }

    @Test
    void getBodyRoundTripsThroughPutForInlineTransformsAndFieldRules() {
        context.getBean(FakeArtifactStore.class).seed("""
                version: tapstate/v1
                kind: pipeline
                id: roundtrip
                source: src_x
                transforms:
                  - id: projected
                    type: map
                    from: /.*/
                    fields: { old: false, renamed: $old, computed: =1 + 1 }
                serve: { from: projected }
                """);
        ResponseEntity<Map> current = client().get().uri("/api/pipelines/roundtrip")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class);

        ResponseEntity<Map> replaced = client().put().uri("/api/pipelines/roundtrip")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .header(HttpHeaders.IF_MATCH, current.getHeaders().getETag())
                .contentType(MediaType.APPLICATION_JSON)
                .body(current.getBody())
                .retrieve().toEntity(Map.class);

        assertThat(replaced.getStatusCode()).isEqualTo(HttpStatus.OK);
        Map<?, ?> transform = (Map<?, ?>) ((List<?>) replaced.getBody().get("transforms")).getFirst();
        assertThat(transform.get("type")).isEqualTo("map");
        Map<?, ?> fields = (Map<?, ?>) transform.get("fields");
        assertThat(fields.get("old")).isEqualTo(false);
        assertThat(fields.get("renamed")).isEqualTo("$old");
        assertThat(fields.get("computed")).isEqualTo("=1 + 1");

        // The first write materializes source defaults. A projection-only echo must not change that configuration.
        Map<String, Object> echo = new java.util.LinkedHashMap<>(replaced.getBody());
        echo.put("outputTargets", Map.of("outputs", List.of(Map.of(
                "element", "injected", "kind", "view", "connection", "tgt_x", "table", "not_configured",
                "identity", "injected")), "unresolved", List.of()));
        ResponseEntity<Map> echoed = client().put().uri("/api/pipelines/roundtrip")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .header(HttpHeaders.IF_MATCH, replaced.getHeaders().getETag())
                .contentType(MediaType.APPLICATION_JSON).body(echo).retrieve().toEntity(Map.class);
        assertThat(echoed.getBody().get("contentHash")).isEqualTo(replaced.getBody().get("contentHash"));
        assertThat(echoed.getBody().get("outputTargets")).isNull();
    }

    @Test
    void updateRequiresTheCurrentEtag() {
        context.getBean(FakeArtifactStore.class).seed(SOURCE_X);
        String mutation = "{\"id\":\"pl1\",\"sources\":[\"src_x\"]}";
        ApiError error = client().put().uri("/api/pipelines/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .contentType(MediaType.APPLICATION_JSON)
                .body(mutation)
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.PRECONDITION_REQUIRED);
                    return response.bodyTo(ApiError.class);
                });
        assertThat(error.code()).isEqualTo("TS0230004");
    }

    @Test
    void layoutIsSavedSeparatelyFromThePipelineArtifactAndRequiresWriteScope() {
        context.getBean(FakeArtifactStore.class).seed(SOURCE_X);
        String pipelineEtag = client().get().uri("/api/pipelines/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class).getHeaders().getETag();

        ResponseEntity<Map> empty = client().get().uri("/api/pipelines/pl1/layout")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class);

        assertThat(empty.getBody()).containsEntry("pipelineId", "pl1");
        assertThat((Map<?, ?>) empty.getBody().get("nodes")).isEmpty();
        assertThat(empty.getBody()).containsEntry("viewport", null);

        Map<String, Object> update = Map.of(
                "nodes", Map.of("source:src_x", Map.of("x", 120.0, "y", 240.0)),
                "viewport", Map.of("x", -10.0, "y", 20.0, "zoom", 0.75));
        ResponseEntity<Map> saved = client().put().uri("/api/pipelines/pl1/layout")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .contentType(MediaType.APPLICATION_JSON)
                .body(update)
                .retrieve().toEntity(Map.class);

        assertThat(saved.getBody()).containsEntry("pipelineId", "pl1");
        assertThat(((Map<?, ?>) saved.getBody().get("nodes")).get("source:src_x"))
                .isEqualTo(Map.of("x", 120.0, "y", 240.0));
        assertThat(saved.getBody()).containsEntry("viewport", Map.of("x", -10.0, "y", 20.0, "zoom", 0.75));
        assertThat(client().get().uri("/api/pipelines/pl1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class).getHeaders().getETag())
                .isEqualTo(pipelineEtag);

        ApiError forbidden = client().put().uri("/api/pipelines/pl1/layout")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .contentType(MediaType.APPLICATION_JSON)
                .body(update)
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(forbidden.code()).isEqualTo("TS0210004");
        assertThat(forbidden.params()).containsEntry("op", "pipeline.layout.update").containsEntry("required", "write");
    }

    @Test
    void joinTargetManagementRequiresPipelineWritePermission() {
        for (var verb : List.of("request-join-target", "submit-join-receipt")) {
            ApiError denied = client().post().uri("/api/pipelines/pl1:" + verb)
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                    .contentType(MediaType.APPLICATION_JSON).body(Map.of())
                    .exchange((request, response) -> {
                        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
                        return response.bodyTo(ApiError.class);
                    });
            assertThat(denied.params()).containsEntry("op", "pipeline." + verb).containsEntry("required", "write");
        }
    }

    // ---- the endpoint table is a derivation of the registry: the pipeline verbs project onto /api ----

    @Test
    void everyPipelineRouteProjectsARegisteredOperation() {
        var registry = ControlOperations.registry();
        Set<String> cliExposed = registry
                .exposedOn(io.tapstate.control.core.Frontend.CLI).stream()
                .map(io.tapstate.control.core.Operation::id).collect(Collectors.toSet());

        RequestMappingHandlerMapping mapping =
                context.getBean("requestMappingHandlerMapping", RequestMappingHandlerMapping.class);

        List<String> projectedPipelineVerbs = new ArrayList<>();
        List<String> historyRoutes = new ArrayList<>();
        mapping.getHandlerMethods().forEach((info, handler) -> {
            Verb verb = handler.getMethodAnnotation(Verb.class);
            if (verb != null && verb.value().startsWith("pipeline.")) {
                projectedPipelineVerbs.add(verb.value());
                if ("pipeline.metrics.history".equals(verb.value())) {
                    historyRoutes.addAll(info.getPatternValues());
                }
                var operation = registry.resolve(verb.value());
                if (!cliExposed.contains(verb.value())) {
                    if ("pipeline.delete".equals(verb.value())) {
                        assertThat(operation.exposure()).as(verb.value())
                                .containsOnlyKeys(
                                        io.tapstate.control.core.Frontend.REST,
                                        io.tapstate.control.core.Frontend.MCP);
                    } else {
                        assertThat(operation.exposure()).as(verb.value())
                                .containsOnlyKeys(io.tapstate.control.core.Frontend.REST);
                    }
                }
            }
        });

        assertThat(projectedPipelineVerbs)
                .as("the full pipeline surface — static reads, lifecycle writes, observation reads, position "
                        + "operations, and derived schemas — projects onto the authenticated /api surface")
                .containsExactlyInAnyOrder(
                        "pipeline.list", "pipeline.catalog", "pipeline.get", "pipeline.layout.get", "pipeline.layout.update", "pipeline.create",
                        "pipeline.update", "pipeline.delete", "pipeline.id-availability",
                        "pipeline.request-join-target", "pipeline.submit-join-receipt",
                        "pipeline.preview",
                        "pipeline.start", "pipeline.start-checks", "pipeline.stop", "pipeline.pause",
                        "pipeline.resume",
                        "pipeline.status", "pipeline.run-progress",
                        "pipeline.metrics", "pipeline.snapshot", "pipeline.logs", "pipeline.log-level", "pipeline.logs",

                        "pipeline.metrics.history", "pipeline.metrics.history", "pipeline.explain",
                        "pipeline.position", "pipeline.set-position",
                        "pipeline.derived-schema", "pipeline.accept-derived-schema",
                        "pipeline.aggregate-check", "pipeline.aggregate-repair");

        assertThat(historyRoutes).containsExactlyInAnyOrder(
                "/api/pipelines/{id}/metrics/history", "/api/pipelines/{id}/metrics/node-history");

        // The other direction, and it is the one that was missing. Above, every projected verb is checked
        // to be a registered one; nothing checked that every registered one is projected. A controller
        // that exists, is tested, and is simply never mounted answers 404 in the product while its own
        // tests pass -- which is what happened to the two position verbs, and what this closes.
        assertThat(projectedPipelineVerbs)
                .as("every pipeline verb the registry exposes to the terminal has a route: a controller "
                        + "left out of the face bundle is invisible except as a 404 nobody is testing for")
                .containsAll(cliExposed.stream().filter(id -> id.startsWith("pipeline.")).toList());
    }

    // ---- fixtures ----

    private static Resource parse(String dsl) {
        return new DslParser().parse(dsl);
    }

    /** The revision of a pipeline is the content hash of its canonical form — the value apply stamps. */
    private static String revisionOf(String dsl) {
        return CanonicalHash.of(parse(dsl));
    }

    /** What an artifact's run is assembled from: the same canonical text, with whitelisted fields erased. */
    private static String assemblyOf(String dsl) {
        return AssemblyIdentity.of(parse(dsl));
    }

    private static void assertPipelineView(Map<?, ?> view) {
        for (String field : List.of("id", "sources", "settings", "serve", "dag", "contentHash")) {
            assertThat(view.containsKey(field)).as(field).isTrue();
        }
        assertThat(view.get("id")).isEqualTo("pl1");
        assertThat(String.valueOf(view.get("contentHash"))).matches("[0-9a-f]{64}");
        assertThat(((Map<?, ?>) view.get("dag")).containsKey("nodes")).isTrue();
        assertThat(((Map<?, ?>) view.get("dag")).containsKey("edges")).isTrue();
        for (String forbidden : List.of(
                "version", "kind", "canonicalForm", "desiredState", "state", "metrics", "logs", "positions")) {
            assertThat(view.containsKey(forbidden)).as(forbidden).isFalse();
        }
    }

    private void seedUser(String username, String password, String role) {
        FakeHasher hasher = context.getBean(FakeHasher.class);
        context.getBean(FakeUserStore.class).save(new User(username, hasher.hash(password), role));
    }

    private static final String PIPELINE_V1 = """
            version: tapstate/v1
            kind: pipeline
            id: pl1
            source: src_x
            settings: { read_mode: snapshot_and_cdc }
            serve:
              from: /.*/
              sync:
                - id: sink1
                  source: tgt_x
                  write_mode: upsert
                  ddl: apply
            """;

    /** The same pipeline re-applied with a changed setting, so its canonical form — and revision — differ. */
    private static final String PIPELINE_V2 = """
            version: tapstate/v1
            kind: pipeline
            id: pl1
            source: src_x
            settings: { read_mode: cdc_only }
            serve:
              from: /.*/
              sync:
                - id: sink1
                  source: tgt_x
                  write_mode: upsert
                  ddl: apply
            """;

    // Read by the pipelines below, so it has to say how it is read. The write target under it
    // deliberately does not: only a source a pipeline reads is asked for a mode.
    private static final String SOURCE_X = """
            version: tapstate/v1
            kind: source
            id: src_x
            connector: mysql
            mode: cdc
            """;

    private static final String SOURCE_TARGET = """
            version: tapstate/v1
            kind: source
            id: tgt_x
            connector: mongodb
            """;

    /**
     * A minimal boot config: auto-configures Web MVC + the embedded servlet container, imports the whole
     * HTTP control face as one bundle ({@link ControlHttpFace}), and constructs the real control-core
     * services over in-memory fakes — including the pipeline lifecycle service over a fake desired store and
     * a recording audit store, so the audited write can be observed.
     */
    @SpringBootConfiguration
    @EnableAutoConfiguration
    @Import({ControlHttpFace.class, SourceDraftTestConfiguration.class, SourceProjectionServiceTestConfiguration.class,
            PipelinePositionTestConfiguration.class, ClusterTopologyTestConfiguration.class,
            DerivedSchemaTestConfiguration.class, AggregateStepChecksTestConfiguration.class, ObservabilityTestConfiguration.class,
            StartChecksTestConfiguration.class, PipelinePreviewTestConfiguration.class})
    static class TestApp {

        @Bean
        Clock clock() {
            return Clock.fixed(NOW, ZoneOffset.UTC);
        }

        @Bean
        FakeUserStore userStore() {
            return new FakeUserStore();
        }

        @Bean
        FakeTokenStore tokenStore() {
            return new FakeTokenStore();
        }

        @Bean
        RecordingAuditStore auditStore() {
            return new RecordingAuditStore();
        }

        @Bean
        FakeArtifactStore artifactStore() {
            return new FakeArtifactStore();
        }

        @Bean
        FakeDesiredStore desiredStore() {
            return new FakeDesiredStore();
        }

        @Bean
        FakePipelineDraftStore pipelineDraftStore(FakeArtifactStore artifacts) {
            return new FakePipelineDraftStore(artifacts);
        }

        @Bean
        PipelineDraftService pipelineDraftService(
                FakePipelineDraftStore store, ArtifactQueryService artifacts, AuditGate auditGate) {
            return new PipelineDraftService(store, artifacts, auditGate, null);
        }

        @Bean
        FakeHasher passwordHasher() {
            return new FakeHasher();
        }

        @Bean
        TokenSecrets tokenSecrets() {
            return new FakeTokenSecrets();
        }

        @Bean
        TokenSigner tokenSigner() {
            return new FakeSigner();
        }

        @Bean
        ClusterIdentityService clusterIdentityService() {
            ClusterIdentity identity = new ClusterIdentity("01J5PIPELINEFIXTURE");
            ClusterIdentityStore store = new ClusterIdentityStore() {
                @Override
                public Optional<ClusterIdentity> find() {
                    return Optional.of(identity);
                }

                @Override
                public ClusterIdentity createIfAbsent(ClusterIdentity proposed) {
                    return identity;
                }
            };
            return new ClusterIdentityService(store, () -> "unused");
        }

        @Bean
        SessionStore sessionStore() {
            return new SessionStore() {
                @Override
                public void save(SessionRecord record) {
                }

                @Override
                public Optional<SessionRecord> find(String sessionId) {
                    return Optional.empty();
                }

                @Override
                public Optional<SessionRecord> exchange(
                        String sessionId, String secretHash, String issuer, Instant now, Instant idleExpiresAt) {
                    return Optional.empty();
                }

                @Override
                public boolean revoke(String sessionId, String secretHash, String issuer, Instant now) {
                    return false;
                }
            };
        }

        @Bean
        AccessTokenService accessTokenService(TokenSigner signer, Clock clock) {
            return new AccessTokenService(signer, clock);
        }

        @Bean
        SessionService sessionService(
                SessionStore store, TokenSecrets secrets, AccessTokenService accessTokens, Clock clock) {
            return new SessionService(store, secrets, accessTokens, clock);
        }

        @Bean
        TokenService tokenService(TokenStore store, TokenSecrets secrets, Clock clock) {
            return new TokenService(store, secrets, clock);
        }

        @Bean
        LoginService loginService(UserStore users, PasswordHasher hasher, AccessTokenService accessTokens) {
            return new LoginService(users, hasher, accessTokens);
        }

        @Bean
        AuditGate auditGate(AuditStore store, Clock clock) {
            return new AuditGate(store, clock);
        }

        @Bean
        BootstrapService bootstrapService(UserStore users, PasswordHasher hasher, AuditGate gate) {
            return new BootstrapService(users, hasher, gate);
        }

        @Bean
        OperationRegistry operationRegistry() {
            return ControlOperations.registry();
        }

        @Bean
        CredentialAuthenticator credentialAuthenticator(TokenService tokens, TokenSigner signer) {
            return new CredentialAuthenticator(tokens, signer);
        }

        @Bean
        ApplyService applyService(ArtifactStore store, AuditGate auditGate) {
            return new ApplyService(TapstateCatalog::load, store, auditGate, new EmptySchemaStore(),
                    PlanAdvisories.none(), SchemaDerivation.none());
        }

        @Bean
        ArtifactQueryService artifactQueryService(ArtifactStore store) {
            return new ArtifactQueryService(store);
        }

        @Bean
        PipelineRepresentation pipelineRepresentation() {
            return new PipelineRepresentation();
        }

        @Bean
        PipelineViewService pipelineViewService(
                ArtifactQueryService artifactQueryService, PipelineRepresentation representation) {
            return new PipelineViewService(artifactQueryService, representation);
        }

        @Bean
        PipelineCatalogService pipelineCatalogService(
                ArtifactQueryService artifacts,
                PipelineDraftService drafts,
                PipelineObservationQueryService observations,
                FakeDesiredStore desired) {
            return new PipelineCatalogService(artifacts, drafts, desired, observations);
        }

        @Bean
        PipelineProjectionService pipelineProjectionService(
                ApplyService applyService,
                ArtifactQueryService artifactQueryService,
                PipelineRepresentation representation,
                PipelineViewService pipelineViewService) {
            return new PipelineProjectionService(
                    applyService, artifactQueryService, representation, pipelineViewService);
        }

        @Bean
        FakePipelineLayoutStore pipelineLayoutStore() {
            return new FakePipelineLayoutStore();
        }

        @Bean
        PipelineLayoutService pipelineLayoutService(
                PipelineViewService pipelines, PipelineLayoutStore layouts) {
            return new PipelineLayoutService(pipelines, layouts);
        }

        @Bean
        DeletionReclaims deletionReclaims() {
            return new DeletionReclaims();
        }

        @Bean
        PipelineDeletionService pipelineDeletionService(
                ArtifactQueryService artifacts, ArtifactMutationService mutations, PipelineDraftService drafts) {
            return new PipelineDeletionService(artifacts, mutations, drafts);
        }

        @Bean
        ArtifactMutationService artifactMutationService(ArtifactStore store, FakeDesiredStore desired,
                FakePipelineLayoutStore layouts, ObservationStore observations,
                DeletionReclaims reclaim, AuditGate auditGate) {
            return new ArtifactMutationService(store, desired, reclaim.state(), observations, layouts,
                    reclaim.srs(), reclaim.derived(), reclaim.rates(), auditGate, DataBrowserFollows.NONE);
        }

        ArtifactMutationService artifactMutationService(ArtifactStore store, AuditGate auditGate) {
            return new ArtifactMutationService(store, NoReclaimStores.desired(), NoReclaimStores.state(),
                    NoReclaimStores.observations(), NoReclaimStores.srsMeta(),
                    NoReclaimStores.derivedSchemas(), auditGate, DataBrowserFollows.NONE);
        }

        // The data-browser controller is bundled too, so its service must be present for the context to
        // stand up; this suite exercises the pipeline verbs, not the reads, so every probe is inert (their
        // behaviour is proven in DataBrowserApiTest).
        @Bean
        DataBrowserService dataBrowserService(ArtifactStore store) {
            return new DataBrowserService(
                    store,
                    new NoDiscoveries(),
                    config -> {
                        throw new UnsupportedOperationException(
                                "data-browser.collections is not exercised in this test");
                    },
                    (config, collection) -> {
                        throw new UnsupportedOperationException(
                                "data-browser.stats is not exercised in this test");
                    },
                    (config, query) -> {
                        throw new UnsupportedOperationException(
                                "data-browser.find is not exercised in this test");
                    }, NO_FOLLOWS);
        }

        // The connection / connector controllers come in with the whole ControlHttpFace bundle, so their
        // services must be present for the context to stand up. This suite exercises the pipeline verbs, not
        // the probe / registration, so these only need to construct — their probes and stores are inert.
        @Bean
        ConnectionTestService connectionTestService(AuditGate auditGate) {
            ConnectionProbe probe = config -> {
                throw new UnsupportedOperationException("connection.test is not exercised in this test");
            };
            ConnectionTestResultStore resultStore = new ConnectionTestResultStore() {
                @Override
                public void save(ConnectionTestResult result) {
                }

                @Override
                public Optional<ConnectionTestResult> find(String connectionId) {
                    return Optional.empty();
                }
            };
            return new ConnectionTestService(probe, resultStore, auditGate, null,
                    io.tapstate.control.core.SourceConnectionResolver.forAdHocConnections());
        }

        @Bean
        ConnectionTestResultQueryService connectionTestResultQueryService() {
            return new ConnectionTestResultQueryService(new ConnectionTestResultStore() {
                @Override
                public void save(ConnectionTestResult result) {
                }

                @Override
                public Optional<ConnectionTestResult> find(String connectionId) {
                    return Optional.empty();
                }
            });
        }

        @Bean
        SchemaDiscoveryService schemaDiscoveryService(AuditGate auditGate) {
            SchemaDiscoveryProbe probe = config -> {
                throw new UnsupportedOperationException("connection.discover-schema is not exercised in this test");
            };
            return new SchemaDiscoveryService(probe, new SchemaStore() {
                @Override
                public void save(DiscoveredSourceModel discovered) {
                }

                @Override
                public Optional<DiscoveredSourceModel> get(String connectionId) {
                    return Optional.empty();
                }
            }, auditGate, Clock.systemUTC(), null,
                    io.tapstate.control.core.SourceConnectionResolver.forAdHocConnections());
        }

        @Bean
        SchemaQueryService schemaQueryService() {
            return new SchemaQueryService(new SchemaStore() {
                @Override
                public void save(DiscoveredSourceModel discovered) {
                }

                @Override
                public Optional<DiscoveredSourceModel> get(String connectionId) {
                    return Optional.empty();
                }
            });
        }

        @Bean
        SourceSchemaQueryService sourceSchemaQueryService(ArtifactStore store) {
            return new SourceSchemaQueryService(store, new EmptySchemaStore());
        }

        @Bean
        ViewCatalogService viewCatalogService(ArtifactQueryService artifacts,
                PipelineObservationQueryService observations, DataBrowserService browser,
                SourceSchemaQueryService schemas, Clock clock) {
            return new ViewCatalogService(artifacts, observations, browser, pipeline -> List.of(), clock);
        }

        @Bean
        SampleSourceService sampleSourceService(SourceProjectionService sources,
                SchemaDiscoveryService discovery, ConnectionTestService connections,
                ConnectorCatalogView connectors) {
            return new SampleSourceService(sources, discovery, connections, connectors,
                    new SampleSourceCredentialsProvider() {
                        @Override public boolean available() { return false; }
                        @Override public Credentials fetch() {
                            throw new IllegalStateException("Sample credentials are not configured in this fixture");
                        }
                    });
        }

        @Bean
        StateStoreSetupService stateStoreSetupService(ApplyService apply, ArtifactQueryService artifacts,
                SourceRepresentation representation, ConnectionTestService connections) {
            return new StateStoreSetupService(apply, artifacts, representation,
                    DeploymentProfile.ON_PREM, connections);
        }

        @Bean
        ConnectorRegisterService connectorRegisterService(AuditGate auditGate) {
            io.tapstate.spi.store.ConnectorRegistrar registrar = (artifact, source) -> {
                throw new UnsupportedOperationException("connector.register is not exercised in this test");
            };
            return new ConnectorRegisterService(registrar, auditGate);
        }

        @Bean
        ConnectorCatalogView connectorCatalogView() {
            io.tapstate.spi.store.ConnectorCatalogStore store = new io.tapstate.spi.store.ConnectorCatalogStore() {
                @Override
                public void upsert(io.tapstate.core.catalog.ConnectorCatalogEntry entry) {
                }

                @Override
                public Optional<io.tapstate.core.catalog.ConnectorCatalogEntry> get(String connectorId) {
                    return Optional.empty();
                }

                @Override
                public List<io.tapstate.core.catalog.ConnectorCatalogEntry> list() {
                    return List.of();
                }
            };
            return new ConnectorCatalogView(
                    TapstateCatalog.load(), store, emptySpecStore(), emptyConnectorRegistry());
        }

        @Bean
        PipelineLifecycleService pipelineLifecycleService(
                ArtifactQueryService artifacts, DesiredStore desired, AuditGate auditGate) {
            // Nothing converges in this bundle, so the pipeline has no fencing epoch to read.
            return new PipelineLifecycleService(
                    artifacts, desired, auditGate, pipelineId -> java.util.Optional.empty());
        }

        @Bean
        ObservationStore observationStore() {
            // The lifecycle write tests do not read observations; the empty store is enough to bring the read
            // controller up so the full-face bundle boots. The read faces are proven in PipelineObservationApiTest.
            return new ObservationStore() {
                @Override
                public void delete(String pipelineId) {
                    context.getBean(DeletionReclaims.class).records.remove("observation:" + pipelineId);
                }

                @Override
                public void save(Observation observation) {
                }

                @Override
                public Optional<Observation> read(String pipelineId) {
                    return Optional.empty();
                }
            };
        }

        @Bean
        PipelineObservationQueryService pipelineObservationQueryService(ObservationStore observations) {
            return new PipelineObservationQueryService(new ArtifactQueryService(appliedPipelines()), observations);
        }

        @Bean
        LogSink logSink() {
            // The lifecycle write tests do not read logs; an empty node-local sink is enough to bring the
            // logs controller up so the full-face bundle boots. The logs face is proven in PipelineLogsApiTest.
            return new RingBufferLogSink(64, 200);
        }

        @Bean
        PipelineLogQueryService pipelineLogQueryService(LogSink sink) {
            return new PipelineLogQueryService(sink);
        }

    }

    // ---- start checks: a start asks before a new full load goes into a target that already holds rows ----

    private static final String TARGET_KEY = "target-not-empty/tgt_x/orders";

    private StartChecksTestConfiguration.StartCheckTargets targetHolds(long rows) {
        StartChecksTestConfiguration.StartCheckTargets targets =
                context.getBean(StartChecksTestConfiguration.StartCheckTargets.class);
        targets.tables.put("sink1", "orders");
        targets.rows.put("tgt_x/orders", new TargetProbe.TargetRows(false, rows, false));
        return targets;
    }

    private RestClient.RequestBodySpec start(String pipelineId, Scope scope) {
        return client().post().uri("/api/pipelines/" + pipelineId + ":start")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(scope));
    }

    private static Map<String, Object> answer(String action) {
        return Map.of("decisions", List.of(Map.of("finding", TARGET_KEY, "action", action)));
    }

    @Test
    void aStartThatNeedsAnAnswerIsRefusedInTheShapeEveryClientAlreadyReads() {
        targetHolds(5);

        ApiError plain = start("pl1", Scope.WRITE).exchange((request, response) -> {
            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
            return response.bodyTo(ApiError.class);
        });

        assertThat(plain.code()).isEqualTo("TS0280006");
        assertThat(plain.params()).containsEntry("pipeline", "pl1").containsEntry("count", 1)
                .containsEntry("check", "target-not-empty").containsEntry("subject", "tgt_x/orders");
        assertThat(plain.message()).as("the message alone says how to answer")
                .contains("tapstate start pl1 --decide").contains("-y");
        assertThat(context.getBean(FakeDesiredStore.class).read("pl1")).isEmpty();
        assertThat(context.getBean(RecordingAuditStore.class).records).isEmpty();
    }

    @Test
    void aRefusedStartCarriesTheWholeReportBesideTheCodedError() {
        targetHolds(5);

        Map<?, ?> body = start("pl1", Scope.WRITE).exchange((request, response) -> response.bodyTo(Map.class));

        Map<?, ?> report = (Map<?, ?>) body.get("startChecks");
        assertThat(report.get("outcome")).isEqualTo("NEEDS_CONFIRMATION");
        assertThat(report.get("contentHash")).isEqualTo(revisionOf(PIPELINE_V1));
        Map<?, ?> finding = (Map<?, ?>) ((List<?>) report.get("findings")).getFirst();
        assertThat(finding.get("key")).isEqualTo(TARGET_KEY);
        assertThat(finding.get("behavior")).isEqualTo("CONFIRM");
        assertThat((String) finding.get("message")).contains("orders").contains("5 rows");
        assertThat(((List<?>) finding.get("actions")).stream().map(action -> String.valueOf(((Map<?, ?>) action).get("id"))).toList())
                .containsExactly("clear", "keep");
    }

    @Test
    void keepingTheRowsStartsAndAnswersWithTheIntentAndTheReport() {
        targetHolds(5);

        Map<?, ?> body = start("pl1", Scope.WRITE)
                .header(HttpHeaders.IF_MATCH, "\"" + revisionOf(PIPELINE_V1) + "\"")
                .contentType(MediaType.APPLICATION_JSON).body(answer("keep"))
                .retrieve().toEntity(Map.class).getBody();

        assertThat(body.get("pipelineId")).isEqualTo("pl1");
        assertThat(body.get("targetState")).isEqualTo("RUNNING");
        assertThat(body.get("revision")).isEqualTo(revisionOf(PIPELINE_V1));
        assertThat(((Map<?, ?>) body.get("startChecks")).get("outcome")).isEqualTo("READY");
        assertThat(((Map<?, ?>) ((List<?>) body.get("decisionsApplied")).getFirst()).get("action")).isEqualTo("keep");
        assertThat(context.getBean(FakeDesiredStore.class).read("pl1")).isPresent();
    }

    @Test
    void clearingFirstRewritesTheDefinitionAndStartsTheRewrittenOne() {
        targetHolds(5);

        Map<?, ?> body = start("pl1", Scope.WRITE)
                .header(HttpHeaders.IF_MATCH, "\"" + revisionOf(PIPELINE_V1) + "\"")
                .contentType(MediaType.APPLICATION_JSON).body(answer("clear"))
                .retrieve().toEntity(Map.class).getBody();

        Resource rewritten = context.getBean(FakeArtifactStore.class).get("pl1").orElseThrow();
        String rewrittenHash = CanonicalHash.of(rewritten);
        assertThat(new io.tapstate.core.model.canonical.CanonicalWriter().write(rewritten)).contains("on_full_load: clear");
        assertThat(body.get("revision")).isEqualTo(rewrittenHash);
        assertThat(((Map<?, ?>) ((List<?>) body.get("decisionsApplied")).getFirst()).get("contentHash"))
                .isEqualTo(rewrittenHash);
        assertThat(context.getBean(RecordingAuditStore.class).records)
                .extracting(AuditRecord::operationId).containsExactly("pipeline.update", "pipeline.start");
    }

    @Test
    void anAnswerSentWithoutTheDefinitionItAnswersIsRefusedAndWritesNothing() {
        targetHolds(5);

        ApiError body = start("pl1", Scope.WRITE).contentType(MediaType.APPLICATION_JSON).body(answer("keep"))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.PRECONDITION_REQUIRED);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0230004");
        assertThat(context.getBean(FakeDesiredStore.class).read("pl1")).isEmpty();
    }

    @Test
    void anAnswerGivenAgainstAnOlderDefinitionIsRefusedAndWritesNothing() {
        targetHolds(5);

        ApiError body = start("pl1", Scope.WRITE)
                .header(HttpHeaders.IF_MATCH, "\"" + revisionOf(PIPELINE_V2) + "\"")
                .contentType(MediaType.APPLICATION_JSON).body(answer("clear"))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.PRECONDITION_FAILED);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0230005");
        assertThat(CanonicalHash.of(context.getBean(FakeArtifactStore.class).get("pl1").orElseThrow()))
                .isEqualTo(revisionOf(PIPELINE_V1));
        assertThat(context.getBean(FakeDesiredStore.class).read("pl1")).isEmpty();
    }

    @Test
    void aRefusalStandsWhateverIsAnswered() {
        context.getBean(FakeArtifactStore.class).seed(PIPELINE_V1.replace("ddl: apply", "ddl: apply\n      on_full_load: fail"));
        targetHolds(5);

        ApiError body = start("pl1", Scope.WRITE)
                .header(HttpHeaders.IF_MATCH, "\"" + CanonicalHash.of(
                        context.getBean(FakeArtifactStore.class).get("pl1").orElseThrow()) + "\"")
                .contentType(MediaType.APPLICATION_JSON).body(answer("keep"))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0280007");
        assertThat(context.getBean(FakeDesiredStore.class).read("pl1")).isEmpty();
    }

    @Test
    void anAnswerTheQuestionDoesNotOfferIsTheCallersToFix() {
        targetHolds(5);

        ApiError body = start("pl1", Scope.WRITE)
                .header(HttpHeaders.IF_MATCH, "\"" + revisionOf(PIPELINE_V1) + "\"")
                .contentType(MediaType.APPLICATION_JSON).body(answer("truncate"))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0280008");
        assertThat(body.params()).containsEntry("finding", TARGET_KEY).containsEntry("action", "truncate");
    }

    @Test
    void anAnswerToAQuestionNoLongerAskedIsReportedStale() {
        targetHolds(0).rows.put("tgt_x/orders", TargetProbe.TargetRows.EMPTY);

        Map<?, ?> body = start("pl1", Scope.WRITE)
                .header(HttpHeaders.IF_MATCH, "\"" + revisionOf(PIPELINE_V1) + "\"")
                .contentType(MediaType.APPLICATION_JSON).body(answer("clear"))
                .retrieve().toEntity(Map.class).getBody();

        assertThat(body.get("targetState")).isEqualTo("RUNNING");
        assertThat(body.get("staleDecisions")).isEqualTo(List.of(Map.of("finding", TARGET_KEY, "action", "clear")));
        assertThat(new io.tapstate.core.model.canonical.CanonicalWriter().write(
                context.getBean(FakeArtifactStore.class).get("pl1").orElseThrow())).doesNotContain("on_full_load");
    }

    @Test
    void theStartChecksCanBeReadWithoutStartingAnything() {
        targetHolds(5);

        Map<?, ?> report = client().get().uri("/api/pipelines/pl1/start-checks")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(Map.class).getBody();

        assertThat(report.get("intent")).isEqualTo("START");
        assertThat(report.get("outcome")).isEqualTo("NEEDS_CONFIRMATION");
        assertThat(context.getBean(FakeDesiredStore.class).read("pl1")).isEmpty();
        assertThat(context.getBean(RecordingAuditStore.class).records).isEmpty();
    }

    @Test
    void theStartChecksOfAPipelineNeverAppliedAreNotFound() {
        ApiError body = client().get().uri("/api/pipelines/ghost/start-checks?intent=rerun")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
                    return response.bodyTo(ApiError.class);
                });
        assertThat(body.code()).isEqualTo("TS0280005");
    }

    @Test
    void anIntentTheServerDoesNotKnowIsRefusedRatherThanReadAsAPlainStart() {
        ApiError body = client().get().uri("/api/pipelines/pl1/start-checks?intent=restart")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.READ))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    return response.bodyTo(ApiError.class);
                });
        assertThat(body.code()).isEqualTo("TS0210001");
    }

    @Test
    void startingADraftThatCannotRunYetIsAConflictNotAServerFailure() {
        client().post().uri("/api/pipelines")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + machineToken(Scope.WRITE))
                .contentType(MediaType.APPLICATION_JSON)
                .body("""
                        {"id":"blank_draft","metadata":{"labels":{},"description":"draft"},
                         "sources":[],"transforms":[],"view":null,"serve":null,"settings":null,"experimental":null}
                        """)
                .retrieve().toBodilessEntity();

        ApiError body = start("blank_draft", Scope.WRITE).exchange((request, response) -> {
            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
            return response.bodyTo(ApiError.class);
        });
        assertThat(body.code()).isEqualTo("TS0280004");
    }

    // ---- fakes ----

    /** An in-memory artifact store holding resources by id, seedable from pipeline DSL. */
    static final class FakeArtifactStore implements ArtifactStore {
        private final Map<String, Resource> byId = new LinkedHashMap<>();
        Runnable afterDelete = () -> {};

        void clear() {
            byId.clear();
            afterDelete = () -> {};
        }

        void seed(String dsl) {
            Resource r = parse(dsl);
            byId.put(r.id(), r);
        }

        @Override
        public void saveAll(List<Resource> artifacts) {
            artifacts.forEach(r -> byId.put(r.id(), r));
        }

        @Override
        public Optional<String> saveAll(List<Resource> artifacts, Map<String, String> expectedContentHashes) {
            for (Map.Entry<String, String> expected : expectedContentHashes.entrySet()) {
                Resource current = byId.get(expected.getKey());
                if (current == null
                        || !CanonicalHash.of(current).equals(expected.getValue())) {
                    return Optional.of(expected.getKey());
                }
            }
            saveAll(artifacts);
            return Optional.empty();
        }

        @Override
        public io.tapstate.spi.store.ArtifactMutation create(Resource artifact) {
            if (byId.containsKey(artifact.id())) {
                return io.tapstate.spi.store.ArtifactMutation.ALREADY_EXISTS;
            }
            byId.put(artifact.id(), artifact);
            return io.tapstate.spi.store.ArtifactMutation.CREATED;
        }

        @Override
        public io.tapstate.spi.store.ArtifactMutation replace(
                String id, String expectedContentHash, Resource replacement) {
            Resource current = byId.get(id);
            if (current == null) {
                return io.tapstate.spi.store.ArtifactMutation.NOT_FOUND;
            }
            if (!CanonicalHash.of(current).equals(expectedContentHash)) {
                return io.tapstate.spi.store.ArtifactMutation.VERSION_CONFLICT;
            }
            byId.put(id, replacement);
            return io.tapstate.spi.store.ArtifactMutation.REPLACED;
        }

        @Override
        public io.tapstate.spi.store.ArtifactMutation delete(String id, String expectedContentHash) {
            Resource current = byId.get(id);
            if (current == null) return io.tapstate.spi.store.ArtifactMutation.NOT_FOUND;
            if (!CanonicalHash.of(current).equals(expectedContentHash)) {
                return io.tapstate.spi.store.ArtifactMutation.VERSION_CONFLICT;
            }
            byId.remove(id);
            afterDelete.run();
            return io.tapstate.spi.store.ArtifactMutation.DELETED;
        }

        @Override
        public Optional<Resource> get(String id) {
            return Optional.ofNullable(byId.get(id));
        }

        @Override
        public List<Resource> list() {
            return List.copyOf(byId.values());
        }
    }

    /** An in-memory desired store, last write wins per pipeline id. */
    static final class FakeDesiredStore implements DesiredStore {
        @Override
        public void delete(String pipelineId) {
            byId.remove(pipelineId);
        }

        private final Map<String, DesiredState> byId = new LinkedHashMap<>();

        void clear() {
            byId.clear();
        }

        @Override
        public void save(DesiredState desired) {
            byId.put(desired.pipelineId(), desired);
        }

        @Override
        public Optional<DesiredState> read(String pipelineId) {
            return Optional.ofNullable(byId.get(pipelineId));
        }

        @Override
        public List<String> pipelineIds() {
            return List.copyOf(byId.keySet());
        }
    }

    /** An in-memory draft store that preserves the same revision and publication preconditions as Mongo. */
    static final class FakePipelineDraftStore implements PipelineDraftStore {
        private final Map<String, PipelineDraft> drafts = new LinkedHashMap<>();
        private final Map<String, Long> lastRevision = new LinkedHashMap<>();
        private final FakeArtifactStore artifacts;

        FakePipelineDraftStore() {
            this(null);
        }

        FakePipelineDraftStore(FakeArtifactStore artifacts) {
            this.artifacts = artifacts;
        }

        synchronized void clear() {
            drafts.clear();
            lastRevision.clear();
        }

        @Override
        public synchronized Optional<PipelineDraft> get(String pipelineId) {
            return Optional.ofNullable(drafts.get(pipelineId));
        }

        @Override
        public synchronized List<PipelineDraft> list() {
            return List.copyOf(drafts.values());
        }

        @Override
        public synchronized PipelineDraftMutation create(PipelineDraft draft) {
            if (drafts.containsKey(draft.pipelineId())) {
                return PipelineDraftMutation.ALREADY_EXISTS;
            }
            long revision = Math.max(draft.revision(), lastRevision.getOrDefault(draft.pipelineId(), 0L) + 1);
            drafts.put(draft.pipelineId(), withRevision(draft, revision));
            lastRevision.put(draft.pipelineId(), revision);
            return PipelineDraftMutation.CREATED;
        }

        @Override
        public synchronized PipelineDraftMutation replace(String pipelineId, long expectedRevision,
                PipelineDraft replacement) {
            return replaceGuarded(pipelineId, expectedRevision, replacement.baseArtifactHash(), replacement);
        }

        @Override
        public synchronized PipelineDraftMutation rebase(String pipelineId, long expectedRevision,
                String expectedBaseArtifactHash, PipelineDraft replacement) {
            return replaceGuarded(pipelineId, expectedRevision, expectedBaseArtifactHash, replacement);
        }

        private PipelineDraftMutation replaceGuarded(String pipelineId, long expectedRevision,
                String expectedBaseArtifactHash, PipelineDraft replacement) {
            PipelineDraft current = drafts.get(pipelineId);
            if (current == null) {
                return PipelineDraftMutation.NOT_FOUND;
            }
            if (current.mode() != replacement.mode()) {
                return PipelineDraftMutation.MODE_CONFLICT;
            }
            if (current.revision() != expectedRevision) {
                return PipelineDraftMutation.REVISION_CONFLICT;
            }
            if (!Objects.equals(current.baseArtifactHash(), expectedBaseArtifactHash)
                    || !Objects.equals(current.publishedDraftRevision(), replacement.publishedDraftRevision())
                    || !Objects.equals(current.publishedArtifactHash(), replacement.publishedArtifactHash())) {
                return PipelineDraftMutation.REVISION_CONFLICT;
            }
            drafts.put(pipelineId, replacement);
            lastRevision.put(pipelineId, replacement.revision());
            return PipelineDraftMutation.REPLACED;
        }

        @Override
        public synchronized PipelineDraftMutation delete(String pipelineId, long expectedRevision) {
            PipelineDraft current = drafts.get(pipelineId);
            if (current == null) {
                return PipelineDraftMutation.NOT_FOUND;
            }
            if (current.revision() != expectedRevision) {
                return PipelineDraftMutation.REVISION_CONFLICT;
            }
            drafts.remove(pipelineId);
            return PipelineDraftMutation.DELETED;
        }

        @Override
        public synchronized PipelineDraftMutation publish(PipelineDraft.Publication publication) {
            PipelineDraft current = drafts.get(publication.pipelineId());
            if (current == null) {
                return PipelineDraftMutation.NOT_FOUND;
            }
            if (current.revision() != publication.expectedDraftRevision()) {
                return PipelineDraftMutation.REVISION_CONFLICT;
            }
            if (!Objects.equals(current.baseArtifactHash(), publication.expectedArtifactHash())) {
                return PipelineDraftMutation.ARTIFACT_CONFLICT;
            }
            if (artifacts == null) {
                throw new AssertionError("a publication fixture must own its artifact store");
            }
            Resource existing = artifacts.get(publication.pipelineId()).orElse(null);
            if ((existing != null && !(existing instanceof PipelineResource))
                    || !Objects.equals(existing == null ? null : CanonicalHash.of(existing),
                            publication.expectedArtifactHash())) {
                return PipelineDraftMutation.ARTIFACT_CONFLICT;
            }
            for (Map.Entry<String, String> dependency : publication.workspacePreconditions().entrySet()) {
                Resource resource = artifacts.get(dependency.getKey()).orElse(null);
                if (resource == null || !Objects.equals(CanonicalHash.of(resource), dependency.getValue())) {
                    return PipelineDraftMutation.ARTIFACT_CONFLICT;
                }
            }
            artifacts.saveAll(List.of(publication.artifact()));
            drafts.put(publication.pipelineId(), new PipelineDraft(
                    current.pipelineId(), current.schemaVersion(), current.revision(), current.mode(),
                    current.name(), current.description(), current.graph(), current.wizard(),
                    publication.publishedArtifactHash(), publication.expectedDraftRevision(),
                    publication.publishedArtifactHash(), current.createdAt(), publication.publishedAt(),
                    publication.updatedBy()));
            return PipelineDraftMutation.PUBLISHED;
        }

        private static PipelineDraft withRevision(PipelineDraft draft, long revision) {
            return new PipelineDraft(draft.pipelineId(), draft.schemaVersion(), revision, draft.mode(), draft.name(),
                    draft.description(), draft.graph(), draft.wizard(), draft.baseArtifactHash(),
                    draft.publishedDraftRevision(), draft.publishedArtifactHash(), draft.createdAt(),
                    draft.updatedAt(), draft.updatedBy(), draft.settings());
        }
    }

    /** An in-memory layout store that is intentionally independent from the artifact test double. */
    static final class FakePipelineLayoutStore implements PipelineLayoutStore {
        private final Map<String, PipelineLayout> byPipeline = new LinkedHashMap<>();

        void clear() {
            byPipeline.clear();
        }

        @Override
        public Optional<PipelineLayout> get(String pipelineId) {
            return Optional.ofNullable(byPipeline.get(pipelineId));
        }

        @Override
        public void save(PipelineLayout layout) {
            byPipeline.put(layout.pipelineId(), layout);
        }

        @Override
        public void delete(String pipelineId) {
            byPipeline.remove(pipelineId);
        }
    }

    /** Seeded bookkeeping whose removal is observed through the real reclaim sequence. */
    static final class DeletionReclaims {
        final Set<String> records = new java.util.LinkedHashSet<>();
        boolean failStateDelete;

        void clear() { records.clear(); failStateDelete = false; }

        void seed(String id) {
            for (String kind : List.of("state", "observation", "consumer", "derived", "rate")) {
                records.add(kind + ":" + id);
            }
        }

        io.tapstate.spi.store.StateStore state() {
            return proxy(io.tapstate.spi.store.StateStore.class, (method, args) -> switch (method) {
                case "read" -> records.contains("state:" + args[0])
                        ? Optional.of(io.tapstate.core.lifecycle.CheckpointDoc.initial((String) args[0],
                                io.tapstate.core.lifecycle.StateJson.of(PipelineState.STOPPED), NOW))
                        : Optional.empty();
                case "delete" -> {
                    if (failStateDelete) throw new IllegalStateException("state reclaim failed");
                    records.remove("state:" + args[0]);
                    yield null;
                }
                default -> throw new AssertionError("unexpected state operation " + method);
            });
        }

        io.tapstate.spi.store.SrsMetaStore srs() {
            return proxy(io.tapstate.spi.store.SrsMetaStore.class, (method, args) -> switch (method) {
                case "miningChainIdsWithConsumer" -> records.contains("consumer:" + args[0])
                        ? List.of("fixture-chain") : List.of();
                case "detachConsumer" -> { records.remove("consumer:" + args[1]); yield null; }
                default -> throw new AssertionError("unexpected SRS operation " + method);
            });
        }

        io.tapstate.spi.store.DerivedSchemaStore derived() {
            return proxy(io.tapstate.spi.store.DerivedSchemaStore.class, (method, args) -> {
                if (!"delete".equals(method)) throw new AssertionError("unexpected derived operation " + method);
                records.remove("derived:" + args[0]);
                return null;
            });
        }

        io.tapstate.spi.store.RateHistoryStore rates() {
            return proxy(io.tapstate.spi.store.RateHistoryStore.class, (method, args) -> {
                if (!"deleteAll".equals(method)) throw new AssertionError("unexpected rate operation " + method);
                records.remove("rate:" + args[0]);
                return null;
            });
        }

        private static <T> T proxy(Class<T> type, java.util.function.BiFunction<String, Object[], Object> operation) {
            return type.cast(java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                    (proxy, method, args) -> operation.apply(method.getName(), args)));
        }
    }

    /** An audit store that captures every record written through it. */
    static final class RecordingAuditStore implements AuditStore {
        final List<AuditRecord> records = new ArrayList<>();

        void clear() {
            records.clear();
        }

        @Override
        public void record(AuditRecord record) {
            records.add(record);
        }
    }

    /** An in-memory user store keyed by username. */
    static final class FakeUserStore implements UserStore {
        private final Map<String, User> users = new LinkedHashMap<>();

        void clear() {
            users.clear();
        }

        @Override
        public Optional<User> find(String username) {
            return Optional.ofNullable(users.get(username));
        }

        @Override
        public void save(User user) {
            users.put(user.username(), user);
        }

        @Override
        public boolean isEmpty() {
            return users.isEmpty();
        }
    }

    /** An in-memory token store keyed by token id. */
    static final class FakeTokenStore implements TokenStore {
        private final Map<String, TokenRecord> byId = new LinkedHashMap<>();

        void clear() {
            byId.clear();
        }

        @Override
        public void save(TokenRecord record) {
            byId.put(record.tokenId(), record);
        }

        @Override
        public Optional<TokenRecord> find(String tokenId) {
            return Optional.ofNullable(byId.get(tokenId));
        }

        @Override
        public void revoke(String tokenId) {
            TokenRecord existing = byId.get(tokenId);
            if (existing != null) {
                byId.put(tokenId, new TokenRecord(existing.tokenId(), existing.scope(),
                        existing.secretHash(), true, existing.createdAt()));
            }
        }

        @Override
        public List<TokenRecord> list() {
            return new ArrayList<>(byId.values());
        }
    }

    /** A deterministic password hasher (hash:raw). */
    static final class FakeHasher implements PasswordHasher {
        @Override
        public String hash(String raw) {
            return "hash:" + raw;
        }

        @Override
        public boolean matches(String raw, String storedHash) {
            return storedHash.equals(hash(raw));
        }
    }

    /** A deterministic secret minter: tok-N / sec-N with a reversible hash. */
    static final class FakeTokenSecrets implements TokenSecrets {
        private int counter;

        @Override
        public GeneratedSecret generate() {
            counter++;
            return new GeneratedSecret("tok-" + counter, "sec-" + counter, "hash:sec-" + counter);
        }

        @Override
        public boolean matches(String presentedSecret, String storedHash) {
            return storedHash.equals("hash:" + presentedSecret);
        }
    }

    /** A signer whose token is a reversible {@code subject|SCOPE} encoding, so a session token round-trips. */
    static final class FakeSigner implements TokenSigner {
        @Override
        public String issue(String subject, Scope scope) {
            return subject + "|" + scope.name();
        }

        @Override
        public Optional<VerifiedToken> verify(String token) {
            int bar = token.indexOf('|');
            if (bar < 0) {
                return Optional.empty();
            }
            return Optional.of(new VerifiedToken(token.substring(0, bar), Scope.valueOf(token.substring(bar + 1))));
        }
    }

    /**
     * An artifact store that answers for every id: this context is not about telling an applied pipeline
     * from an unapplied one, so every read of an unobserved pipeline stays the transient window it was
     * before the two were told apart.
     */
    private static ArtifactStore appliedPipelines() {
        return new ArtifactStore() {
            @Override
            public void saveAll(List<Resource> artifacts) {
            }

            @Override
            public Optional<Resource> get(String id) {
                return Optional.of(new PipelineResource(id, null, List.of(SourceRef.bare("src_x")), null, null, null, null, null));
            }

            @Override
            public List<Resource> list() {
                return List.of();
            }
        };
    }

    /** Spec sources and registrations are irrelevant here: this suite drives authorization, not catalog reads. */
    private static ConnectorSpecStore emptySpecStore() {
        return new ConnectorSpecStore() {
            @Override
            public void put(String contentHash, byte[] spec) {
            }

            @Override
            public java.util.Optional<byte[]> get(String contentHash) {
                return java.util.Optional.empty();
            }
        };
    }

    private static ConnectorRegistry emptyConnectorRegistry() {
        return new ConnectorRegistry() {
            @Override
            public RegistrationOutcome register(String id, String pdkApiVersion, RegistrationSource source, byte[] artifact) {
                throw new UnsupportedOperationException();
            }

            @Override
            public java.util.List<ConnectorRegistration> list() {
                return java.util.List.of();
            }

            @Override
            public java.util.Optional<byte[]> artifact(String contentHash) {
                return java.util.Optional.empty();
            }

            @Override
            public boolean hasArtifact(String contentHash) {
                return false;
            }
        };
    }
}
