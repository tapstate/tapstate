package io.tapstate.control.restapi;

import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.CredentialAuthenticator;
import io.tapstate.control.core.Frontend;
import io.tapstate.control.core.GeneratedSecret;
import io.tapstate.control.core.HistoryCursorCodec;
import io.tapstate.control.core.OperationRegistry;
import io.tapstate.control.core.PipelineMetrics;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.LivePipelines;
import io.tapstate.control.core.PipelineChains;
import io.tapstate.control.core.PipelineExplainService;
import io.tapstate.control.core.PipelineHistoryQueryService;
import io.tapstate.control.core.PipelineObservationQueryService;
import io.tapstate.control.core.PipelineCatalogService;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PipelinePositionService;
import io.tapstate.control.core.PipelineRunProgressQuery;
import io.tapstate.control.core.PipelineSnapshot;
import io.tapstate.control.core.PipelineStatus;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TokenSecrets;
import io.tapstate.control.core.TokenService;
import io.tapstate.control.core.TokenSigner;
import io.tapstate.control.core.VerifiedToken;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.ExecutionPlan;
import io.tapstate.core.lifecycle.ExecutionPlans;
import io.tapstate.core.lifecycle.HistogramBounds;
import io.tapstate.core.lifecycle.MetricFact;
import io.tapstate.core.lifecycle.MetricPoint;
import io.tapstate.core.lifecycle.MetricType;
import io.tapstate.core.lifecycle.Observation;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.core.lifecycle.PipelineRunProgress;
import io.tapstate.core.lifecycle.PipelineRunStage;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.RateSample;
import io.tapstate.core.lifecycle.TableSnapshot;
import io.tapstate.spi.store.AuditRecord;
import io.tapstate.spi.store.AuditStore;
import io.tapstate.spi.store.ConsumerOffset;
import io.tapstate.spi.store.DesiredStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.ObservationStore;
import io.tapstate.spi.store.RateHistoryStore;
import io.tapstate.spi.store.SchemaVersion;
import io.tapstate.spi.store.SrsMeta;
import io.tapstate.spi.store.SrsMetaStore;
import io.tapstate.spi.store.StateStore;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.TokenRecord;
import io.tapstate.spi.store.TokenStore;
import io.tapstate.messages.ExplanationCatalog;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.jackson.autoconfigure.JsonMapperBuilderCustomizer;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestClient;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The store-backed read faces projected onto the authenticated {@code /api} surface, plus the one that
 * also takes a write: status / metrics / snapshot, and the resume point, which is read and handed back
 * edited on the same path.
 *
 * <p>The resume-point cases are here rather than in a file of their own because what they need is this
 * harness: the real security interceptor, the real coded-error advice, and a real HTTP round trip. What
 * only they can prove is that the document survives it — the field names a caller edits are the ones the
 * server prints, and a document sent back with most of it left out still binds. Every other case for that
 * face constructs the record in memory, where both of those are true by construction.
 *
 * <p>Status returns a catalog projection for a known authoring draft or applied pipeline. A known
 * transition can report a display state before it has a runtime state to report. Metrics, snapshot, and
 * explanation still return {@code TS0400001} when runtime data is not yet available. The tests
 * prove the reads round-trip through the real query service, that an unknown id returns the permanent coded
 * error, that the interceptor guards a read like any other verb, and that read endpoints derive from the registry.
 * The context is booted programmatically so the module stays on the reactor's JUnit line; it imports the
 * read controller with the path configuration and the interceptor, so it exercises the guarded read path.
 */
class PipelineObservationApiTest {

    private static final Instant NOW = Instant.parse("2026-07-12T12:00:00Z");
    private static final String MYSQL_POSITION = serializedPosition("mysql-bin.000003:1544");
    private static final String POSTGRES_POSITION = serializedPosition("0/16B6C50");

    /** One running pipeline with a couple of metrics and one in-progress snapshot table. */
    private static final Observation PL1 = new Observation("pl1", PipelineState.RUNNING,
            Map.of("recordCount", 42L, "errorCount", 0L),
            Map.of("orders", new TableSnapshot(10, 100L, 10)));

    // A connector token that shares the Java magic and uses a different version byte.
    private static final String HEADER_LIKE_POSITION = "rO0ABA==";

    /** One running pipeline whose target-acked source positions have advanced, to exercise that field. */
    private static final Observation PL_POS = new Observation("pl2", PipelineState.RUNNING,
            Map.of("recordCount", 6L, "errorCount", 0L),
            Map.of(),
            Map.of("orders", "w7", "shipments", MYSQL_POSITION, "events", POSTGRES_POSITION,
                    "ledger", "binlog.000017:567", "archive", HEADER_LIKE_POSITION));

    private static String serializedPosition(String position) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(position);
        } catch (IOException ex) {
            throw new AssertionError(ex);
        }
        return Base64.getEncoder().encodeToString(bytes.toByteArray());
    }

    /** One pipeline whose job died, to exercise the coded reason the status face carries. */
    private static final Observation PL_DEAD = new Observation("pl3", PipelineState.FAILED,
            Map.of("errorCount", 1L), Map.of(), Map.of(),
            new ObservationFailure("TS0440008",
                    Map.of("pipeline", "pl3", "cause", "the sink rejected the batch"), Map.of("rawMessage", "safe captured cause")));

    private static final Instant COUNTING_SINCE = Instant.parse("2026-07-12T11:00:00Z");

    /**
     * The plan pl2's run was submitted on, on three members with nothing fencing it: a source held to one
     * processor for the cluster, and a sink worked out to three per member.
     */
    private static final ExecutionPlan PL_POS_PLAN = new ExecutionPlan("pl2", null, null, null,
            List.of("m1", "m2", "m3"),
            List.of(new ExecutionPlan.Node("orders_src", 1, "node-default", "total-one", 3, null, 1,
                            List.of("requested-one", "source-reads-not-split"), 1024, 0L, List.of("orders_src")),
                    new ExecutionPlan.Node("orders_sink", 8, "explicit", "native", 3, 3, 9, List.of("rounded-up"),
                            512, 50L, List.of("route.orders_sink", "orders_sink"))),
            Instant.parse("2026-07-12T11:30:00Z"));

    /** One pipeline publishing its measured facts beside the flat map: a counter with attributes, a gauge, a distribution. */
    private static final Observation PL_FACTS = new Observation("pl4", PipelineState.RUNNING,
            Map.of("records.in", 100L, "recordCount", 98L), Map.of(), Map.of(), null, NOW,
            List.of(
                    new MetricFact("tapstate.pipeline.records", MetricType.COUNTER, "{record}", List.of(
                            MetricPoint.accumulated(Map.of("tapstate.pipeline.id", "pl4", "tapstate.table.id",
                                    "orders", "direction", "in", "op", "insert"), COUNTING_SINCE, NOW, 100L))),
                    MetricFact.single("recordCount", MetricType.GAUGE, "{record}",
                            MetricPoint.reading(Map.of(), NOW, 98L)),
                    MetricFact.single(HistogramBounds.RECORD_DELIVERY_DURATION.instrument(), MetricType.HISTOGRAM,
                            HistogramBounds.UNIT, MetricPoint.distribution(
                                    Map.of("tapstate.pipeline.id", "pl4", "tapstate.table.id", "orders"),
                                    COUNTING_SINCE, NOW, HistogramBounds.RECORD_DELIVERY_DURATION.value(
                                            1, 0.2, sixteenBucketsWithOneIn(4))))));

    private static List<Long> sixteenBucketsWithOneIn(int bucket) {
        List<Long> counts = new ArrayList<>();
        for (int i = 0; i < HistogramBounds.RECORD_DELIVERY_DURATION.buckets(); i++) {
            counts.add(i == bucket ? 1L : 0L);
        }
        return counts;
    }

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
    void resetStore() {
        FakeObservationStore observations = context.getBean(FakeObservationStore.class);
        observations.clear();
        observations.save(PL1);
        observations.save(PL_POS);
        observations.save(PL_DEAD);
        observations.save(PL_FACTS);
        FakeRateHistoryStore history = context.getBean(FakeRateHistoryStore.class);
        history.clear();
        history.append(new RateSample("pl1", NOW.minusSeconds(120),
                Map.of("records.out", 100L, "bytes.out", 1_000L), Map.of("orders", 5L), COUNTING_SINCE));
        history.append(new RateSample("pl1", NOW.minusSeconds(60),
                Map.of("records.out", 700L, "bytes.out", 13_000L), Map.of("orders", 2L), COUNTING_SINCE));
        context.getBean(FakeChainStore.class).reset();
        context.getBean(FakeStoppedPipelines.class).reset();
        context.getBean(PipelineApiTest.FakePipelineDraftStore.class).clear();
    }

    private RestClient client() {
        return RestClient.create("http://127.0.0.1:" + port);
    }

    /** Mints a machine token of the given grade through the real token service and returns the bearer string. */
    private String machineToken(Scope scope) {
        return context.getBean(TokenService.class).create(scope);
    }

    // ---- the three read faces round-trip through the query service ----

    @Test
    void statusReturnsTheLifecycleStateForAReadCredential() {
        PipelineStatus body = client().get().uri("/api/pipelines/pl1/status")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(PipelineStatus.class).getBody();

        assertThat(body).isEqualTo(new PipelineStatus("pl1", PipelineState.RUNNING));
    }

    @Test
    void runProgressRequiresItsOwnReadOperationAndCanBeUnavailable() {
        String path = "/api/pipelines/pl1/run-progress";
        client().get().uri(path).exchange((request, response) -> {
            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
            return null;
        });
        var response = client().get().uri(path).header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});
        assertThat(response).containsOnlyKeys("availability", "runId", "version", "active", "milestones",
                "initialLoad", "failedStage", "awaitingMilestones")
                .containsEntry("availability", "UNAVAILABLE").containsEntry("runId", null)
                .containsEntry("version", null).containsEntry("active", List.of()).containsEntry("milestones", List.of())
                .containsEntry("awaitingMilestones", false);
    }

    @Test
    void runProgressSerializesItsTimestampedActivitiesAndUnknownMilestoneTimesWithReadScope() {
        var response = client().get().uri("/api/pipelines/pl2/run-progress")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});
        assertThat(response).containsOnlyKeys("availability", "runId", "version", "active", "milestones",
                "initialLoad", "failedStage", "awaitingMilestones")
                .containsEntry("availability", "AVAILABLE").containsEntry("runId", "fixture-run")
                .containsEntry("version", 4).containsEntry("awaitingMilestones", true)
                .containsEntry("active", List.of(Map.of("stage", "WAITING_FOR_CAPTURE", "since", NOW.toString())))
                .containsEntry("initialLoad", Map.of("landed", 1, "total", 2))
                .containsEntry("failedStage", null);
        Map<?, ?> milestone = (Map<?, ?>) ((List<?>) response.get("milestones")).getFirst();
        assertThat(milestone.get("stage")).isEqualTo("START_ACCEPTED");
        assertThat(milestone.containsKey("reachedAt")).isTrue();
        assertThat(milestone.get("reachedAt")).isNull();
    }

    @Test
    void lifecycleConsumersReadObservedStatesWhileUiTransitionsHaveTheirOwnField() {
        PipelineState[][] transitions = {
                {PipelineState.STOPPED, PipelineState.RUNNING},
                {PipelineState.RUNNING, PipelineState.PAUSED},
                {PipelineState.PAUSED, PipelineState.RUNNING},
                {PipelineState.RUNNING, PipelineState.STOPPED}
        };
        String[] displays = {"STARTING", "PAUSING", "RESUMING", "STOPPING"};
        FakeObservationStore observations = context.getBean(FakeObservationStore.class);
        FakeStoppedPipelines lifecycle = context.getBean(FakeStoppedPipelines.class);
        String token = machineToken(Scope.READ);
        for (int index = 0; index < transitions.length; index++) {
            PipelineState observed = transitions[index][0];
            lifecycle.intent("pl1", transitions[index][1]);
            observations.save(new Observation("pl1", observed, Map.of(), Map.of(), Map.of(), null, NOW));

            Map<String, Object> body = client().get().uri("/api/pipelines/pl1/status")
                    .header("Authorization", "Bearer " + token)
                    .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

            assertThat(PipelineState.valueOf((String) body.get("state"))).isEqualTo(observed);
            assertThat(body).containsEntry("displayState", displays[index])
                    .containsEntry("observedState", observed.name())
                    .containsEntry("desiredState", transitions[index][1].name());
        }
    }

    @Test
    void statusOfAFailedPipelineCarriesTheCodedReasonAndItsRenderedMessage() {
        // The code is the stable machine identity and the params are the variable data; the message is
        // rendered here, where the catalog lives, so every face prints one wording rather than each
        // inventing its own.
        Map<String, Object> body = client().get().uri("/api/pipelines/pl3/status")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        assertThat(body.get("state")).isEqualTo("FAILED");
        Map<?, ?> failure = (Map<?, ?>) body.get("failure");
        assertThat(failure.get("code")).isEqualTo("TS0440008");
        assertThat(failure.get("diagnostic")).isEqualTo(Map.of("rawMessage", "safe captured cause"));
        assertThat((String) failure.get("message")).contains("the sink rejected the batch");
        assertThat((Map<String, Object>) failure.get("params"))
                .containsEntry("cause", "the sink rejected the batch");
    }

    @Test
    void statusOfAHealthyPipelineOmitsTheFailure() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl1/status")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        // Absent, not present-and-null: a client reading this must not have to tell those apart.
        assertThat(body).doesNotContainKey("failure");
    }

    @Test
    void statusCarriesThePlanItsRunWasSubmittedOnAndOmitsWhatTheRunDoesNotHave() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl2/status")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        Map<String, Object> plan = (Map<String, Object>) body.get("plan");
        assertThat(plan.get("members")).isEqualTo(List.of("m1", "m2", "m3"));
        assertThat(plan.get("plannedAt")).isEqualTo("2026-07-12T11:30:00Z");
        // Nothing fences a run on a single member, so it has no generations to name: absent, not sent as zero.
        assertThat(plan).doesNotContainKeys("claimGeneration", "executionGeneration", "topologyRevision");
        List<?> nodes = (List<?>) plan.get("nodes");
        assertThat(nodes).hasSize(2);
        assertThat((Map<String, Object>) nodes.get(0)).containsExactlyInAnyOrderEntriesOf(Map.of(
                "node", "orders_src", "requested", 1, "requestedOrigin", "node-default", "scope", "total-one",
                "memberCount", 3, "effective", 1, "reasons", List.of("requested-one", "source-reads-not-split"),
                "batch", Map.of("maxRecords", 1024, "maxWaitMillis", 0)));
        assertThat((Map<String, Object>) nodes.get(1)).containsExactlyInAnyOrderEntriesOf(Map.of(
                "node", "orders_sink", "requested", 8, "requestedOrigin", "explicit", "scope", "native",
                "memberCount", 3, "computedLocal", 3, "effective", 9, "reasons", List.of("rounded-up"),
                "batch", Map.of("maxRecords", 512, "maxWaitMillis", 50)));
        // A fourth member joined after the run was planned over three: it waits for a rebalance.
        assertThat(body.get("awaitingRebalance")).isEqualTo(List.of("m4"));
    }

    @Test
    void statusOfAPipelineWhoseRunHasNoPlanRecordedOmitsThePlan() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl1/status")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        assertThat(body).containsEntry("state", "RUNNING").doesNotContainKeys("plan", "awaitingRebalance");
    }

    @Test
    void metricsReturnsTheOpenStatMap() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl1/metrics")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        assertThat(body.get("pipelineId")).isEqualTo("pl1");
        assertThat((Map<String, Object>) body.get("metrics"))
                .containsEntry("recordCount", 42).containsEntry("errorCount", 0);
    }

    @Test
    void metricsCarriesTheMeasuredFactsBesideTheFlatMap() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl4/metrics")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        // The flat map is untouched by the facts arriving beside it: same keys, same numbers.
        assertThat((Map<String, Object>) body.get("metrics"))
                .containsEntry("records.in", 100).containsEntry("recordCount", 98);
        List<Map<String, Object>> facts = (List<Map<String, Object>>) body.get("facts");
        // Sorted by name, so two reads of one observation are one document.
        assertThat(facts).extracting(fact -> fact.get("name")).containsExactly(
                "recordCount", "tapstate.pipeline.record.delivery.duration", "tapstate.pipeline.records");
        // The kind is the lower-case word, the unit rides as metadata, and the instants are ISO-8601 text
        // -- through the real server and its codec, which is what the golden over this shape stands for.
        Map<String, Object> records = facts.get(2);
        assertThat(records).containsEntry("type", "counter").containsEntry("unit", "{record}");
        Map<String, Object> inbound = ((List<Map<String, Object>>) records.get("points")).get(0);
        assertThat(inbound).containsEntry("startTime", "2026-07-12T11:00:00Z")
                .containsEntry("observedAt", "2026-07-12T12:00:00Z")
                .containsEntry("value", 100)
                .doesNotContainKeys("count", "sum", "bounds", "bucketCounts");
        // Attributes are an object of their own, keys sorted, values as the fact carries them.
        assertThat(((Map<String, Object>) inbound.get("attributes")).keySet())
                .containsExactly("direction", "op", "tapstate.pipeline.id", "tapstate.table.id");
        // A reading has no start, and the field is absent rather than null.
        Map<String, Object> reading = ((List<Map<String, Object>>) facts.get(0).get("points")).get(0);
        assertThat(reading).doesNotContainKey("startTime").containsEntry("value", 98);
        // A distribution is its four parts inline on the point, and carries no single value.
        Map<String, Object> distribution = ((List<Map<String, Object>>) facts.get(1).get("points")).get(0);
        assertThat(facts.get(1)).containsEntry("type", "histogram").containsEntry("unit", "s");
        assertThat(distribution).containsEntry("count", 1).containsEntry("sum", 0.2).doesNotContainKey("value");
        assertThat((List<Object>) distribution.get("bounds")).hasSize(15).startsWith(0.01);
        assertThat((List<Object>) distribution.get("bucketCounts")).hasSize(16);
    }

    @Test
    void metricsOfAnObservationPublishedWithoutFactsCarriesAnEmptyList() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl1/metrics")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        // Present and empty, not absent: "nothing carried" is a reading, and a document written before
        // facts travelled says so the same way an observation with no measurements does.
        assertThat(body.get("facts")).isEqualTo(List.of());
    }

    @Test
    void metricsExposesTheTargetAckedPositionWhenPositionsArePublished() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl2/metrics")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        assertThat(body.get("pipelineId")).isEqualTo("pl2");
        // A source position is a string, and the metrics map is numeric run statistics. Carrying the
        // position as a sibling rather than nested inside that map keeps every metrics cell a number,
        // so a reader never has to type-test a cell before using it.
        Map<String, String> positions = (Map<String, String>) body.get("targetAckedPosition");
        assertThat(positions).containsOnlyKeys("orders", "shipments", "events", "ledger", "archive")
                .containsEntry("orders", "w7")
                .containsEntry("ledger", "binlog.000017:567")
                .containsEntry("archive", HEADER_LIKE_POSITION);
        assertThat(positions.get("shipments")).matches("opaque-v1:[0-9a-f]{64}");
        assertThat(positions.get("events")).matches("opaque-v1:[0-9a-f]{64}").isNotEqualTo(positions.get("shipments"));
        Map<String, Object> metrics = (Map<String, Object>) body.get("metrics");
        assertThat(metrics).doesNotContainKey("targetAckedPosition");
        assertThat(metrics.get("recordCount")).isNotNull();
    }

    @Test
    void metricsNamesThePositionItCarriesRatherThanCallingItAnOffset() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl2/metrics")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        // The old name said where, not which. Three different positions could have sat under it, they move
        // at three different times, and a caller that guessed wrong read a stalled target as an idle source
        // — so the field says which one it is and the ambiguous name is gone rather than kept beside it.
        assertThat(body).containsKey("targetAckedPosition");
        assertThat(body).doesNotContainKey("perTableOffset");
    }

    @Test
    void metricsNamesThePositionsThisProductDoesNotCollect() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl2/metrics")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        // A position that is simply missing from the document reads exactly like one the product has no
        // concept of, and a caller cannot act on a difference it cannot see. Naming them makes "not
        // measured" a reading, and makes a later wiring of one an absence from this list rather than a
        // field that quietly begins appearing.
        assertThat(body.get("positionsNotCollected"))
                .isEqualTo(List.of("sourceHeadPosition", "processedPosition"));
    }

    @Test
    void metricsOmitsTheTargetAckedPositionWhenNoPositionsArePublished() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl1/metrics")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        // Absent, not an empty object: no position has been acked, which is the same never-faked rule the
        // numeric metrics follow. The names of what is not collected still travel — this pipeline's target
        // position is recorded and empty, which is not what those two are.
        assertThat(body).doesNotContainKey("targetAckedPosition");
        assertThat(body.get("positionsNotCollected"))
                .isEqualTo(List.of("sourceHeadPosition", "processedPosition"));
    }

    @Test
    void snapshotReturnsPerTableProgress() {
        PipelineSnapshot body = client().get().uri("/api/pipelines/pl1/snapshot")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(PipelineSnapshot.class).getBody();

        assertThat(body.pipelineId()).isEqualTo("pl1");
        assertThat(body.snapshot()).containsEntry("orders", new TableSnapshot(10, 100L, 10));
    }

    @Test
    void explanationCarriesTheSameCapturedDiagnosticAsStatus() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl3/explain")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});
        var evidence = (List<Map<String, Object>>) body.get("evidence");
        assertThat(evidence).anySatisfy(item -> {
            assertThat(item.get("field")).isEqualTo("failure");
            assertThat(((Map<?, ?>) item.get("value")).get("diagnostic"))
                    .isEqualTo(Map.of("rawMessage", "safe captured cause"));
        });
    }

    @Test
    void explanationLocalizesTheTypedRuntimeFailureAndKeepsCapturedEvidence() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl3/explain")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .header("Accept-Language", "zh-CN, en;q=0.8")
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});
        List<Map<String, Object>> evidence = (List<Map<String, Object>>) body.get("evidence");
        Map<?, ?> failure = (Map<?, ?>) evidence.stream().filter(item -> item.get("field").equals("failure"))
                .findFirst().orElseThrow().get("value");

        assertThat(failure.get("code")).isEqualTo("TS0440008");
        assertThat(failure.get("params")).isEqualTo(Map.of("pipeline", "pl3", "cause", "the sink rejected the batch"));
        assertThat((String) failure.get("message")).contains("\u56e0\u4f5c\u4e1a\u5931\u8d25", "the sink rejected the batch");
        assertThat((String) failure.get("solution")).contains("\u67e5\u770b Pipeline \u65e5\u5fd7");
        assertThat(failure.get("diagnostic")).isEqualTo(Map.of("rawMessage", "safe captured cause"));
    }

    @Test
    void explainReturnsTheSharedTypedShapeWithoutCachingIt() {
        ResponseEntity<Map<String, Object>> response = client().get().uri("/api/pipelines/pl1/explain")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(new ParameterizedTypeReference<Map<String, Object>>() {});

        assertThat(response.getHeaders().getCacheControl()).isEqualTo("no-store");
        Map<String, Object> body = response.getBody();
        assertThat(body).containsEntry("pipelineId", "pl1")
                .containsEntry("state", "RUNNING")
                .containsEntry("kind", "NO_MATCH")
                .containsEntry("freshness", "UNKNOWN")
                .containsKey("next")
                .doesNotContainKeys("observedAt", "observedAgeMillis", "pending");
        assertThat(body.get("next")).isNull();
        List<Map<String, Object>> evidence = (List<Map<String, Object>>) body.get("evidence");
        assertThat(evidence).anySatisfy(reading -> {
            assertThat(reading).containsEntry("source", "status")
                    .containsEntry("field", "observedAgeMillis")
                    .containsKey("value");
            assertThat(reading.get("value")).isNull();
        });
        assertThat((List<String>) body.get("cannotSay")).isNotEmpty();
    }

    @Test
    void historyReturnsResetAwareTypedPointsWithoutCachingThem() {
        ResponseEntity<Map<String, Object>> response = client().get().uri(uri -> uri
                        .path("/api/pipelines/pl1/metrics/history")
                        .queryParam("from", "2026-07-12T11:58:00Z")
                        .queryParam("to", "2026-07-12T12:00:00Z")
                        .queryParam("resolution", "raw")
                        .queryParam("table", "orders")
                        .build())
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().toEntity(new ParameterizedTypeReference<Map<String, Object>>() {});

        assertThat(response.getHeaders().getCacheControl()).isEqualTo("no-store");
        Map<String, Object> body = response.getBody();
        assertThat(body).containsEntry("pipelineId", "pl1")
                .containsEntry("effectiveResolution", "PT1M")
                .containsEntry("status", "OK")
                .containsEntry("consistency", "EVENTUAL")
                .containsKey("nextCursor");
        assertThat(body.get("nextCursor")).isNull();
        List<Map<String, Object>> segments = (List<Map<String, Object>>) body.get("segments");
        List<Map<String, Object>> points = (List<Map<String, Object>>) segments.getFirst().get("points");
        assertThat(points).hasSize(2);
        assertThat(points.getFirst()).doesNotContainKeys("recordsOut", "bytesOut");
        assertThat((Map<String, Object>) points.getLast().get("recordsOut"))
                .containsEntry("delta", 600).containsEntry("averageRate", 10);
        assertThat((List<Map<String, Object>>) points.getLast().get("lag"))
                .singleElement().satisfies(lag -> assertThat(lag)
                        .containsEntry("table", "orders").containsEntry("last", 2));

        String wire = client().get().uri(uri -> uri
                        .path("/api/pipelines/pl1/metrics/history")
                        .queryParam("from", "2026-07-12T11:58:00Z")
                        .queryParam("to", "2026-07-12T12:00:00Z")
                        .queryParam("resolution", "raw")
                        .queryParam("table", "orders")
                        .build())
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(String.class);
        assertThat(wire).contains("\"recordsOut\":{\"delta\":600,\"averageRate\":10,\"maxRate\":10}");
    }

    @Test
    void aMalformedHistoryRangeIsACodedBadRequest() {
        ApiError body = client().get().uri(uri -> uri
                        .path("/api/pipelines/pl1/metrics/history")
                        .queryParam("to", "2026-07-12T12:00:00Z")
                        .build())
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    assertThat(response.getHeaders().getCacheControl()).isEqualTo("no-store");
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0210001");
        assertThat(body.params()).containsEntry("reason", "from is required");
    }

    @Test
    void historyDoesNotRequireALatestObservation() {
        context.getBean(FakeObservationStore.class).clear();

        Map<String, Object> body = client().get().uri(uri -> uri
                        .path("/api/pipelines/pl1/metrics/history")
                        .queryParam("from", "2026-07-12T11:58:00Z")
                        .queryParam("to", "2026-07-12T12:00:00Z")
                        .build())
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        assertThat(body).containsEntry("status", "OK");
    }

    @Test
    void explainWithoutALatestObservationUsesTheSameCodedPendingWindow() {
        context.getBean(FakeObservationStore.class).clear();

        ApiError body = client().get().uri("/api/pipelines/pl1/explain")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
                    assertThat(response.getHeaders().getCacheControl()).isEqualTo("no-store");
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0400001");
        assertThat(body.params()).containsEntry("pipeline", "pl1");
    }

    @Test
    void historyOfAnUnknownPipelineIsNotAnEmptyWindow() {
        ApiError body = client().get().uri(uri -> uri
                        .path("/api/pipelines/ghost/metrics/history")
                        .queryParam("from", "2026-07-12T11:58:00Z")
                        .queryParam("to", "2026-07-12T12:00:00Z")
                        .build())
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0280005");
    }

    // ---- a known pipeline returns merged status before its first runtime observation ----

    @Test
    void aReadOfAPipelineThatWasNeverAppliedIsNotFoundAndSaysSo() {
        FakeObservationStore observations = context.getBean(FakeObservationStore.class);
        observations.clear();
        ApiError body = client().get().uri("/api/pipelines/ghost/status")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
                    return response.bodyTo(ApiError.class);
                });

        // Never applied is permanent: a caller that read this as the transient unconverged window would
        // wait out its whole bound on what is almost always a mistyped id.
        assertThat(body.code()).isEqualTo("TS0280005");
        assertThat(body.params()).containsEntry("pipeline", "ghost");
        assertThat(observations.reads()).isEqualTo(1);
    }

    @Test
    void aReadOfAnAppliedPipelineThatHasNotConvergedKeepsStateUnobservedAndShowsStarting() {
        context.getBean(FakeObservationStore.class).clear();
        context.getBean(FakeStoppedPipelines.class).intent("pl1", PipelineState.RUNNING);

        Map<String, Object> body = client().get().uri("/api/pipelines/pl1/status")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<>() {});

        assertThat(body).containsEntry("displayState", "STARTING")
                .containsEntry("desiredState", "RUNNING")
                .containsEntry("hasArtifact", true)
                .doesNotContainKeys("state", "observedState", "observedAt", "observedAgeMillis");
    }

    @Test
    void aCatalogStatusUsesItsCarriedObservationWithoutReadingItAgain() {
        FakeObservationStore observations = context.getBean(FakeObservationStore.class);
        observations.clear();
        observations.save(PL1);

        Map<String, Object> body = client().get().uri("/api/pipelines/pl1/status")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<>() {});

        assertThat(body).containsEntry("state", "RUNNING").containsEntry("observedState", "RUNNING");
        assertThat(observations.reads()).isEqualTo(1);
    }

    @Test
    void statusKeepsObservedFactsAndReturnsACodedIntentReadFailure() {
        context.getBean(FakeStoppedPipelines.class).unreadableIntent("pl1");

        Map<String, Object> body = client().get().uri("/api/pipelines/pl1/status")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<>() {});

        assertThat(body).containsEntry("state", "RUNNING")
                .containsEntry("observedState", "RUNNING")
                .containsEntry("displayState", "RUNNING")
                .containsEntry("hasArtifact", true);
        Object intentReadFailure = body.get("intentReadFailure");
        assertThat(intentReadFailure).isInstanceOf(Map.class);
        assertThat(((Map<?, ?>) intentReadFailure).get("code"))
                .isEqualTo("TS0480004");
    }

    @Test
    void unreadableIntentWithoutRuntimeStateReturnsACodedCheckpointFailure() {
        context.getBean(FakeObservationStore.class).clear();
        context.getBean(FakeStoppedPipelines.class).unreadableIntent("pl1");

        ApiError body = client().get().uri("/api/pipelines/pl1/status")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0480004");
        assertThat(body.params()).isEqualTo(Map.of("id", "pl1", "field", "checkpoint"));
    }

    @Test
    void aReadOfADraftBeforeItsFirstRuntimeObservationReturnsDraftState() {
        var draft = new io.tapstate.spi.store.PipelineDraft("draft-only", 1, 1,
                io.tapstate.spi.store.PipelineDraft.Mode.DAG, "Draft", null,
                new io.tapstate.spi.store.PipelineDraft.Graph(List.of(), List.of(),
                        new io.tapstate.spi.store.PipelineDraft.Viewport(0, 0, 1)),
                null, null, null, null, NOW, NOW, "test");
        context.getBean(PipelineApiTest.FakePipelineDraftStore.class).create(draft);

        Map<String, Object> body = client().get().uri("/api/pipelines/draft-only/status")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<>() {});

        assertThat(body).containsEntry("state", "NEW")
                .containsEntry("displayState", "DRAFT")
                .containsEntry("hasArtifact", false)
                .doesNotContainKey("observedState");
    }

    // ---- the interceptor guards a read like any other verb ----

    @Test
    void anUnauthenticatedReadIsUnauthorized() {
        ApiError body = client().get().uri("/api/pipelines/pl1/status")
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
                    assertThat(response.getHeaders().getCacheControl()).isEqualTo("no-store");
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0210003");
    }

    @Test
    void nodeHistoryUsesTheSameReadAuthorizationAsOutputHistory() {
        String request = "/api/pipelines/pl1/metrics/node-history?from=2026-11-24T14:00:00Z&to=2026-11-24T15:00:00Z";
        client().get().uri(request).exchange((ignored, response) -> {
            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
            return null;
        });
        var response = client().get().uri(request)
                .header("Authorization", "Bearer " + machineToken(Scope.READ)).retrieve()
                .toEntity(new ParameterizedTypeReference<Map<String, Object>>() {});
        assertThat(response.getBody()).containsEntry("status", "UNAVAILABLE");
        assertThat(response.getHeaders().getCacheControl()).isEqualTo("no-store");
    }

    @Test
    void nodeHistoryRejectsInvalidRangesExecutionIdsAndSelectionsBeforeReading() {
        String path = "/api/pipelines/pl1/metrics/node-history?from=2026-11-24T14:00:00Z&to=";
        String end = "2026-11-24T15:00:00Z";
        String authorization = "Bearer " + machineToken(Scope.READ);
        for (String query : List.of("2026-11-24T14:00:00Z", "2026-12-09T14:00:01Z",
                end + "&execution=1", end + "&execution=1/18446744073709551616",
                end + "&node=" + "x".repeat(257), end + "&node=x".repeat(33))) {
            ApiError error = client().get().uri(path + query).header("Authorization", authorization)
                    .exchange((request, response) -> {
                        assertThat(response.getStatusCode()).as(query).isEqualTo(HttpStatus.BAD_REQUEST);
                        return response.bodyTo(ApiError.class);
                    });
            assertThat(error.code()).isEqualTo("TS0210001");
        }
        var response = client().get().uri(path + end + "&execution=18446744073709551615/1&node=a&node=b")
                .header("Authorization", authorization).retrieve().toBodilessEntity();
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    }

    // ---- the read endpoints are a derivation of the registry ----

    @Test
    void observationRoutesProjectRegisteredOperations() {
        var registry = ControlOperations.registry();
        RequestMappingHandlerMapping mapping =
                context.getBean("requestMappingHandlerMapping", RequestMappingHandlerMapping.class);

        List<String> projectedReadFaces = new ArrayList<>();
        mapping.getHandlerMethods().forEach((info, handler) -> {
            Verb verb = handler.getMethodAnnotation(Verb.class);
            if (verb != null && verb.value().startsWith("pipeline.")) {
                projectedReadFaces.add(verb.value());
                assertThat(registry.resolve(verb.value()).exposure().keySet())
                        .as(verb.value()).anyMatch(face -> face == Frontend.REST || face == Frontend.CLI);
            }
        });

        assertThat(projectedReadFaces)
                .as("every pipeline face imported here projects onto the authenticated /api surface")
                .containsExactlyInAnyOrder("pipeline.status", "pipeline.metrics", "pipeline.snapshot",
                        "pipeline.run-progress",
                        "pipeline.metrics.history", "pipeline.metrics.history", "pipeline.explain",
                        "pipeline.position", "pipeline.set-position");
    }

    /**
     * A focused boot config: auto-configures Web MVC + the embedded servlet container, imports the path
     * configuration, Spring Security, the read controller and the coded-error advice over an in-memory token
     * graph. The observation read side is the real
     * {@link PipelineObservationQueryService} over a fake observation store.
     */
    @SpringBootConfiguration
    @EnableAutoConfiguration
    @Import({RestApiConfiguration.class, RestApiSecurityConfiguration.class,
            PipelineObservationController.class, PipelineObservabilityController.class,
            PipelinePositionController.class,
            ApiExceptionHandler.class})
    static class TestApp {

        @Bean
        Clock clock() {
            return Clock.fixed(NOW, ZoneOffset.UTC);
        }

        @Bean
        JsonMapperBuilderCustomizer strictRequestShape() {
            // The production customizer itself, not a copy of it. Without it this context binds request
            // bodies more leniently than the running server does, so every reading it takes of what a
            // write-back accepts or refuses is a reading of the harness rather than of the product.
            return new ControlHttpFace().sourceJsonContract();
        }

        @Bean
        FakeObservationStore observationStore() {
            return new FakeObservationStore();
        }

        @Bean
        PipelineRunProgressQuery pipelineRunProgressQuery() {
            var progress = new PipelineRunProgress("fixture-run", 4,
                    List.of(new PipelineRunProgress.Activity(PipelineRunStage.WAITING_FOR_CAPTURE, NOW)),
                    List.of(new PipelineRunProgress.Milestone(PipelineRunStage.START_ACCEPTED, null)),
                    new PipelineRunProgress.LoadProgress(1, 2), null);
            return pipelineId -> pipelineId.equals("pl2")
                    ? Optional.of(new PipelineRunProgressQuery.Read(progress, true)) : Optional.empty();
        }

        @Bean
        PipelineObservationQueryService pipelineObservationQueryService(ObservationStore observations) {
            ExecutionPlans plans = pipelineIds -> pipelineIds.contains("pl2") ? Map.of("pl2", PL_POS_PLAN) : Map.of();
            return new PipelineObservationQueryService(new ArtifactQueryService(appliedPipelines()), observations,
                    plans, () -> List.of("m1", "m2", "m3", "m4"));
        }

        @Bean
        PipelineCatalogService pipelineCatalogService(PipelineObservationQueryService observations,
                FakeStoppedPipelines lifecycle, PipelineApiTest.FakePipelineDraftStore drafts) {
            return new PipelineCatalogService(new ArtifactQueryService(appliedPipelines()),
                    new PipelineDraftService(drafts),
                    lifecycle.desired(), observations);
        }

        @Bean
        PipelineApiTest.FakePipelineDraftStore pipelineDraftStore() {
            return new PipelineApiTest.FakePipelineDraftStore();
        }

        @Bean
        FakeRateHistoryStore rateHistoryStore() {
            return new FakeRateHistoryStore();
        }

        @Bean
        PipelineHistoryQueryService pipelineHistoryQueryService(
                FakeRateHistoryStore history, Clock clock) {
            return new PipelineHistoryQueryService(new ArtifactQueryService(appliedPipelines()), history,
                    Duration.ofMinutes(1), clock, new HistoryCursorCodec("test-history-secret".getBytes(), clock));
        }

        @Bean
        PipelineExplainService pipelineExplainService(ObservationStore observations, Clock clock) {
            ExplanationCatalog messages = ExplanationCatalog.bundled();
            return new PipelineExplainService(new ArtifactQueryService(appliedPipelines()), observations,
                    clock, messages::render);
        }

        @Bean
        FakeStoppedPipelines stoppedPipelines() {
            return new FakeStoppedPipelines();
        }

        @Bean
        FakeChainStore chainStore() {
            return new FakeChainStore();
        }

        @Bean
        PipelinePositionService pipelinePositionService(
                FakeChainStore chains, FakeStoppedPipelines lifecycle, Clock clock) {
            PipelineChains reads = pipelineId -> List.of(
                    new PipelineChains.Chain("shop@mysql-1", "src_x", List.of("orders", "items")));
            return new PipelinePositionService(reads, chains, appliedPipelines(),
                    new LivePipelines(lifecycle.desired(), lifecycle.state()),
                    new AuditGate(record -> { }, clock));
        }

        @Bean
        FakeTokenStore tokenStore() {
            return new FakeTokenStore();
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
        TokenService tokenService(TokenStore store, TokenSecrets secrets, Clock clock) {
            return new TokenService(store, secrets, clock);
        }

        @Bean
        CredentialAuthenticator credentialAuthenticator(TokenService tokens, TokenSigner signer) {
            return new CredentialAuthenticator(tokens, signer);
        }

        @Bean
        OperationRegistry operationRegistry() {
            return ControlOperations.registry();
        }

    }

    // ---- fakes ----

    /** An in-memory observation store, last write wins per pipeline id, seedable. */
    static final class FakeObservationStore implements ObservationStore {
        private int readCount;

        @Override
        public void delete(String pipelineId) {
            throw new UnsupportedOperationException("removal is not exercised by this double");
        }

        private final Map<String, Observation> byId = new LinkedHashMap<>();

        void clear() {
            byId.clear();
            readCount = 0;
        }

        int reads() {
            return readCount;
        }

        @Override
        public void save(Observation observation) {
            byId.put(observation.pipelineId(), observation);
        }

        @Override
        public Optional<Observation> read(String pipelineId) {
            readCount++;
            return Optional.ofNullable(byId.get(pipelineId));
        }
    }

    static final class FakeRateHistoryStore implements RateHistoryStore {
        private final List<Entry> entries = new ArrayList<>();
        private int sequence;

        void clear() {
            entries.clear();
            sequence = 0;
        }

        @Override
        public void append(RateSample sample) {
            sequence++;
            entries.add(new Entry(new Key(sample.observedAt(), String.format("%08d", sequence)), sample));
            entries.sort(FakeRateHistoryStore::compare);
        }

        @Override
        public Page readPage(String pipelineId, Instant from, Instant to, Key after, int limit) {
            List<Entry> matches = entries.stream()
                    .filter(entry -> entry.sample().pipelineId().equals(pipelineId))
                    .filter(entry -> !entry.sample().observedAt().isBefore(from)
                            && entry.sample().observedAt().isBefore(to))
                    .filter(entry -> after == null || compare(entry.key(), after) > 0)
                    .toList();
            boolean hasMore = matches.size() > limit;
            return new Page(matches.subList(0, Math.min(limit, matches.size())), hasMore);
        }

        @Override
        public Optional<Entry> read(String pipelineId, Key key) {
            return entries.stream().filter(entry -> entry.sample().pipelineId().equals(pipelineId))
                    .filter(entry -> entry.key().equals(key)).findFirst();
        }

        @Override
        public Optional<Entry> predecessor(String pipelineId, Instant at) {
            return entries.stream().filter(entry -> entry.sample().pipelineId().equals(pipelineId))
                    .filter(entry -> entry.sample().observedAt().isBefore(at))
                    .max(FakeRateHistoryStore::compare);
        }

        @Override
        public Optional<Entry> successor(String pipelineId, Instant at) {
            return entries.stream().filter(entry -> entry.sample().pipelineId().equals(pipelineId))
                    .filter(entry -> !entry.sample().observedAt().isBefore(at))
                    .min(FakeRateHistoryStore::compare);
        }

        @Override
        public void deleteAll(String pipelineId) {
            entries.removeIf(entry -> entry.sample().pipelineId().equals(pipelineId));
        }

        @Override
        public Duration retention() {
            return Duration.ofDays(15);
        }

        private static int compare(Entry left, Entry right) {
            return compare(left.key(), right.key());
        }

        private static int compare(Key left, Key right) {
            int time = left.observedAt().compareTo(right.observedAt());
            return time != 0 ? time : left.internalKey().compareTo(right.internalKey());
        }
    }

    /** An in-memory token store keyed by token id. */
    static final class FakeTokenStore implements TokenStore {
        private final Map<String, TokenRecord> byId = new LinkedHashMap<>();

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

    /** A signer whose token is a reversible {@code subject|SCOPE} encoding. */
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
     * The applied pipelines this context knows about. A read of one of these that has published no
     * observation is the transient unconverged window; a read of any other id is a pipeline that was never
     * applied, and the two answer different codes.
     */
    // ---- the resume point: read on the wire, and handed back edited ----

    @Test
    void positionNamesTheChainTheContextAndWhereItResumes() {
        Map<String, Object> body = client().get().uri("/api/pipelines/pl1/position")
                .header("Authorization", "Bearer " + machineToken(Scope.READ))
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        assertThat(body.get("pipelineId")).isEqualTo("pl1");
        List<?> chains = (List<?>) body.get("chains");
        Map<?, ?> chain = (Map<?, ?>) chains.getFirst();
        // These names are the contract: they are what a caller edits and sends back, so a rename here is
        // a rename of the request too, and nothing else in the round trip would notice.
        assertThat(chain.get("chainId")).isEqualTo("shop@mysql-1");
        assertThat(chain.get("sourceId")).isEqualTo("src_x");
        assertThat(chain.get("tables")).isEqualTo(List.of("orders", "items"));
        assertThat(chain.get("resumeFrom"))
                .isEqualTo(Map.of("token", "mysql-bin.000004:154", "epoch", 3, "seq", 91201));
        assertThat(chain.get("recordedAt")).isEqualTo("2026-07-12T12:00:00Z");
        assertThat(chain.get("sharedWith")).isEqualTo(List.of("pl2"));
    }

    /**
     * The half only a real round trip can show: a document with most of it left out still binds, which is
     * what makes the two-line form of a write-back possible at all.
     */
    @Test
    void aWriteBackBindsADocumentWithOnlyTheChainAndTheTokenInIt() {
        Map<String, Object> body = client().put().uri("/api/pipelines/pl1/position")
                .header("Authorization", "Bearer " + machineToken(Scope.WRITE))
                .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
                .body("{\"chains\":[{\"chainId\":\"shop@mysql-1\","
                        + "\"resumeFrom\":{\"token\":\"mysql-bin.000001:4\"}}]}")
                .retrieve().body(new ParameterizedTypeReference<Map<String, Object>>() {});

        List<?> chains = (List<?>) body.get("chains");
        Map<?, ?> chain = (Map<?, ?>) chains.getFirst();
        // Moved, and reported with no ring coordinate: nothing here observed that token go past.
        assertThat(((Map<?, ?>) chain.get("resumeFrom")).get("token")).isEqualTo("mysql-bin.000001:4");
        assertThat(((Map<?, ?>) chain.get("resumeFrom")).get("epoch")).isNull();
    }

    @Test
    void aWriteBackCarryingTheFieldsFormerNameIsRefusedRatherThanIgnored() {
        // A client that read this document from an older server hands it back carrying the name that
        // server used. The field is not editable either way, so the only question is whether an edit that
        // cannot be honoured is refused or dropped in silence -- and a dropped one reads to the caller
        // exactly like an accepted one.
        ApiError body = client().put().uri("/api/pipelines/pl1/position")
                .header("Authorization", "Bearer " + machineToken(Scope.WRITE))
                .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
                .body("{\"chains\":[{\"chainId\":\"shop@mysql-1\","
                        + "\"resumeFrom\":{\"token\":\"mysql-bin.000001:4\"},"
                        + "\"sinkAcked\":{\"token\":\"mysql-bin.000009:12\"}}]}")
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode().is4xxClientError())
                            .as("an unknown field is refused, not accepted with that field dropped")
                            .isTrue();
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body).isNotNull();
        assertThat(body.code()).isNotBlank();
    }

    @Test
    void aWriteBackUnderARunningPipelineIsACodedRefusalNotABare500() {
        context.getBean(FakeStoppedPipelines.class).running("pl2");

        ApiError body = client().put().uri("/api/pipelines/pl1/position")
                .header("Authorization", "Bearer " + machineToken(Scope.WRITE))
                .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
                .body("{\"chains\":[{\"chainId\":\"shop@mysql-1\","
                        + "\"resumeFrom\":{\"token\":\"mysql-bin.000001:4\"}}]}")
                .exchange((request, response) -> {
                    assertThat(response.getStatusCode().is4xxClientError()).isTrue();
                    return response.bodyTo(ApiError.class);
                });

        assertThat(body.code()).isEqualTo("TS0410001");
        assertThat(body.message()).contains("pl2");
    }

    private static ArtifactStore appliedPipelines() {
        return storeHolding("pl1", "pl2", "pl3");
    }

    /**
     * The lifecycle readings the write-back guard consults. Everything is at rest until a case says
     * otherwise, which is the state a write-back is allowed from.
     */
    static final class FakeStoppedPipelines {

        private final Map<String, PipelineState> actual = new LinkedHashMap<>();
        private final Map<String, DesiredState> intents = new LinkedHashMap<>();
        private final Set<String> unreadableIntents = new java.util.HashSet<>();

        void intent(String pipelineId, PipelineState target) {
            intents.put(pipelineId, new DesiredState(pipelineId, target, "fixture-revision"));
        }

        void unreadableIntent(String pipelineId) {
            unreadableIntents.add(pipelineId);
        }

        void running(String pipelineId) {
            actual.put(pipelineId, PipelineState.RUNNING);
        }

        void reset() {
            actual.clear();
            intents.clear();
            unreadableIntents.clear();
        }

        DesiredStore desired() {
            return new DesiredStore() {
                @Override
                public void save(DesiredState desired) {
                    throw new AssertionError("no desired write is expected here");
                }

                @Override
                public Optional<DesiredState> read(String pipelineId) {
                    if (unreadableIntents.contains(pipelineId)) {
                        throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                                Map.of("id", pipelineId, "field", "targetState"), null);
                    }
                    return Optional.ofNullable(intents.get(pipelineId));
                }

                @Override
                public List<String> pipelineIds() {
                    return List.copyOf(intents.keySet());
                }

                @Override
                public void delete(String pipelineId) {
                    throw new AssertionError("no desired delete is expected here");
                }
            };
        }

        StateStore state() {
            return new StateStore() {
                @Override
                public Optional<CheckpointDoc> read(String pipelineId) {
                    PipelineState held = actual.get(pipelineId);
                    // The checkpoint carries the state's own name, not a json object wrapping it.
                    return held == null ? Optional.empty()
                            : Optional.of(new CheckpointDoc(pipelineId, held.name(), 1L, NOW));
                }

                @Override
                public void create(String pipelineId, String stateJson, Instant touchTime) {
                    throw new AssertionError("no checkpoint write is expected here");
                }

                @Override
                public CasOutcome compareAndSwap(
                        String pipelineId, long expectedEpoch, String nextStateJson, Instant touchTime) {
                    throw new AssertionError("no checkpoint write is expected here");
                }

                @Override
                public void delete(String pipelineId) {
                    throw new AssertionError("no checkpoint delete is expected here");
                }
            };
        }
    }

    /** One chain, held in memory, with the two writes to its read offset kept apart. */
    static final class FakeChainStore implements SrsMetaStore {

        private SrsMeta held = seeded();

        static SrsMeta seeded() {
            return new SrsMeta("shop@mysql-1",
                    new ChainPosition(new SourceOrder(3L, 91201L), "mysql-bin.000004:154"),
                    List.of(new ConsumerOffset("pl2", Map.of(), null)),
                    List.of(), null, 3L, NOW);
        }

        void reset() {
            held = seeded();
        }

        @Override
        public Optional<SrsMeta> read(String miningChainId) {
            return held.miningChainId().equals(miningChainId) ? Optional.of(held) : Optional.empty();
        }

        @Override
        public void rewindSourceReadOffset(String miningChainId, String token) {
            held = new SrsMeta(miningChainId, new ChainPosition(null, token), held.consumerOffsets(),
                    held.schemaHistory(), held.retention(), held.epoch(), NOW);
        }

        @Override
        public void advanceSourceReadOffset(String miningChainId, ChainPosition position) {
            throw new AssertionError("a write-back must not go through the reader's own path");
        }

        @Override
        public void create(String miningChainId, String retention) {
            throw new AssertionError("create");
        }

        @Override
        public void upsertConsumerOffset(String miningChainId, ConsumerOffset offset) {
            held = new SrsMeta(miningChainId, held.sourceRead(), List.of(offset),
                    held.schemaHistory(), held.retention(), held.epoch(), held.sourceReadAt());
        }

        @Override
        public void advanceConsumerReadSeq(
                String miningChainId, String pipelineId, String table, long lastReadSeq) {
            throw new AssertionError("advanceConsumerReadSeq");
        }

        @Override
        public void advanceSinkAcked(String miningChainId, String pipelineId, ChainPosition position) {
            throw new AssertionError("advanceSinkAcked");
        }

        @Override
        public void setCdcStart(
                String miningChainId, String pipelineId, String cdcStartPosition, long snapshotEpoch) {
            throw new AssertionError("setCdcStart");
        }

        @Override
        public long openEpoch(String miningChainId) {
            throw new AssertionError("openEpoch");
        }

        @Override
        public void appendSchemaVersion(String miningChainId, SchemaVersion version) {
            throw new AssertionError("appendSchemaVersion");
        }

        @Override
        public void markSnapshotComplete(String miningChainId, String pipelineId, String table) {
            throw new AssertionError("markSnapshotComplete");
        }

        @Override
        public List<String> miningChainIdsWithConsumer(String pipelineId) {
            throw new AssertionError("miningChainIdsWithConsumer");
        }

        @Override
        public void detachConsumer(String miningChainId, String pipelineId) {
            throw new AssertionError("detachConsumer");
        }

        @Override
        public void dropChain(String miningChainId) {
            throw new AssertionError("dropChain");
        }
    }

    /** An artifact store answering with a minimal pipeline resource for each of the given ids. */
    private static ArtifactStore storeHolding(String... ids) {
        Map<String, Resource> byId = new LinkedHashMap<>();
        for (String id : ids) {
            byId.put(id, new PipelineResource(id, null, List.of(SourceRef.bare("src_x")), null, null, null, null, null));
        }
        return new ArtifactStore() {
            @Override
            public void saveAll(List<Resource> artifacts) {
                artifacts.forEach(r -> byId.put(r.id(), r));
            }

            @Override
            public Optional<Resource> get(String id) {
                return Optional.ofNullable(byId.get(id));
            }

            @Override
            public List<Resource> list() {
                return List.copyOf(byId.values());
            }
        };
    }

}
