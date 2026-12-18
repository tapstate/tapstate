package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.TableSnapshot;
import io.tapstate.testsupport.DockerGate;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static org.assertj.core.api.Assertions.assertThat;

class KeepingStopAfterPartialSharedSnapshotIT {
    private static final String PIPELINE = "partial_snapshot";
    private static final String VIEW = "partial_snapshot_view";
    private static final Duration STOP_BOUND = Duration.ofSeconds(35);

    @BeforeAll
    static void requireRealConnectors() {
        DockerGate.require();
        RealConnectorGate.require("postgres", "mongodb");
    }

    @Test
    void keepingStopSettlesAfterALaterSharedSourceRejectsItsModel() throws Exception {
        var login = SharedPostgres.settings("partial_snapshot");
        try (var pg = SharedPostgres.connect(login);
                var sql = pg.createStatement();
                var storage = PreparedNativeStore.create().retainingConnectorDirectory();
                var config = MongoClients.create(storage.configurationUri());
                var cache = MongoClients.create(storage.cacheUri());
                var master = MongoClients.create(storage.masterUri())) {
            seed(sql);
            var configuration = config.getDatabase(storage.configurationDatabase());
            var retained = cache.getDatabase(storage.cacheDatabase());
            var target = master.getDatabase(storage.masterDatabase()).getCollection(VIEW);
            Document pin;
            boolean settledBeforeRestart;
            try (var server = launch(storage)) {
                var control = login(storage, server);
                control.registerConnector("postgres", ConnectorJars.bytesFor("postgres"));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var sources = new LinkedHashMap<String, String>();
                addSource(control, sources, login, "src_first", "earlier", "details");
                addSource(control, sources, login, "src_cards", "cards", "cards");
                sources.put(PIPELINE + ".tap.yml", pipeline());
                assertThat(control.apply(sources)).isEmpty();
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("both original shared snapshots to land", () -> {
                    var tables = control.snapshotTables(PIPELINE);
                    return tables.size() == 2 && tables.values().stream().allMatch(TableSnapshot::landed)
                            && target.countDocuments(eq("name", "original")) == 1;
                }, () -> control.pipelineStatus(PIPELINE).toString());

                control.stop(PIPELINE, true);
                Await.until("the clearing Stop to finish", () -> stopped(control.pipelineStatus(PIPELINE), "CLEARED"),
                        () -> control.pipelineStatus(PIPELINE).toString());
                sql.execute("ALTER TABLE cards.cards ALTER COLUMN name TYPE varchar(80)");
                sql.executeUpdate("UPDATE cards.cards SET name='replacement' WHERE id=1");
                sql.executeUpdate("UPDATE earlier.details SET marker='replacement-detail' WHERE id=1");
                control.startAnswering(PIPELINE, "target-not-empty", "keep");
                Await.until("the later shared snapshot to refuse the changed model",
                        () -> "FAILED".equals(control.pipelineStatus(PIPELINE).get("observedState")),
                        () -> control.pipelineStatus(PIPELINE).toString());
                var failure = control.failure(PIPELINE).orElseThrow();
                assertThat(failure.code()).isEqualTo("TS0480025");
                assertThat(target.countDocuments(eq("name", "replacement"))).isZero();
                pin = originalPin(retained, configuration, failure.params().get("chain"));

                control.stop(PIPELINE, false);
                var afterStop = awaitKeepingStop(control);
                settledBeforeRestart = stopped(afterStop, "RETAINED");
                if (!settledBeforeRestart) {
                    requireStranded(afterStop, configuration, retained, pin);
                }
            }

            try (var restarted = launch(storage)) {
                var control = login(storage, restarted);
                var afterRestart = awaitKeepingStop(control);
                if (!settledBeforeRestart && !stopped(afterRestart, "RETAINED")) {
                    var beforeStart = requireStranded(afterRestart, configuration, retained, pin);
                    var report = control.startChecks(PIPELINE);
                    var decisions = keepDecisions(report);
                    var refusal = control.start(PIPELINE, decisions,
                            decisions.isEmpty() ? null : (String) report.get("contentHash"));
                    assertThat(refusal.status()).isEqualTo(500);
                    assertThat(refusal.body()).containsEntry("code", "TS0480015");
                    assertThat(requireStranded(control.pipelineStatus(PIPELINE), configuration, retained, pin))
                            .isEqualTo(beforeStart);
                    throw new AssertionError("EXPECTED_DEFECT_PARTIAL_SHARED_SNAPSHOT_STOP: "
                            + "accepted keeping Stop stayed STOPPING/FAILED through restart, "
                            + "and the unchanged PREPARED handoff fenced Start");
                }
                assertThat(settledBeforeRestart).as("keeping Stop settles before restart").isTrue();
                assertThat(stopped(afterRestart, "RETAINED")).as("retained Stop survives restart").isTrue();
                sql.execute("ALTER TABLE cards.cards ALTER COLUMN name TYPE varchar(40)");
                control.startAnswering(PIPELINE, "target-not-empty", "keep");
                Await.until("the repaired input to land through the retained pipeline",
                        () -> target.countDocuments(new Document("name", "replacement")
                                .append("details.marker", "replacement-detail")) == 1,
                        () -> control.pipelineStatus(PIPELINE).toString());
            }
        }
    }

    private static ControlPlane login(PreparedNativeStore storage, ServerHandle server) {
        var control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        return control;
    }

    private static RealProcessServer launch(PreparedNativeStore storage) {
        try (var prepared = RealProcessServer.preparePrepared(storage.configurationUri(), "127.0.0.1",
                storage.connectorDirectory(), port -> List.of("--tapstate.cluster.id=" + storage.clusterId(),
                        "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2"),
                List.of("-Djava.io.tmpdir=" + System.getProperty("java.io.tmpdir")))) {
            var server = prepared.launch();
            try {
                server.awaitReady();
                return server;
            } catch (RuntimeException | Error failure) {
                try { server.close(); } catch (RuntimeException cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }
    }

    private static boolean stopped(Map<String, Object> status, String stopState) {
        return "STOPPED".equals(status.get("displayState")) && "STOPPED".equals(status.get("observedState"))
                && "STOPPED".equals(status.get("desiredState")) && stopState.equals(status.get("stopState"));
    }

    private static Map<String, Object> awaitKeepingStop(ControlPlane control) throws InterruptedException {
        long deadline = System.nanoTime() + STOP_BOUND.toNanos();
        var status = control.pipelineStatus(PIPELINE);
        while (!stopped(status, "RETAINED") && System.nanoTime() < deadline) {
            Await.pauseBeforeNextPoll(Duration.ofSeconds(1));
            status = control.pipelineStatus(PIPELINE);
        }
        return status;
    }

    private static Document originalPin(MongoDatabase cache, MongoDatabase config, Object failedChain) {
        assertThat(failedChain).isInstanceOf(String.class);
        var generation = config.getCollection("operator_generations").find(eq("_id", PIPELINE)).first();
        assertThat(generation).containsEntry("phase", "ACTIVE");
        var claim = cache.getCollection("workload_claims").find(
                and(eq("_id.resourceId", PIPELINE), eq("_id.resourceType", "PIPELINE_ACTUATION"))).first();
        assertThat(claim).isNotNull();
        var rebuild = claim.get("pipelineRebuild", Document.class);
        assertThat(rebuild).isNotNull();
        assertThat(rebuild.get("targetScope", Document.class)).containsEntry("stateGeneration", generation.get("stateGeneration"));
        var pinned = new ArrayList<Document>();
        for (var member : cache.getCollection("srs_consumers").find(eq("pipelineId", PIPELINE))) {
            if (!generation.get("stateGeneration").equals(member.get("stateGeneration"))
                    || member.getBoolean("detached", false)) continue;
            var key = member.get("_id", Document.class);
            var cursor = cache.getCollection("srs_consumer_offsets").find(eq("_id", key)).first();
            if (cursor != null && cursor.get("snapshot") != null) pinned.add(cursor);
        }
        assertThat(pinned).as("one earlier consumer holds a pin in the rebuilt generation").hasSize(1);
        var cursor = pinned.getFirst();
        assertThat(cursor.get("_id", Document.class)).doesNotContainEntry("chain", failedChain);
        assertThat(cursor.get("writerRun")).isNull();
        return cursor;
    }

    private static RetainedIntent requireStranded(Map<String, Object> status, MongoDatabase config, MongoDatabase cache,
            Document originalPin) {
        assertThat(status).containsEntry("displayState", "STOPPING")
                .containsEntry("desiredState", "STOPPED").containsEntry("observedState", "FAILED");
        var generation = config.getCollection("operator_generations").find(eq("_id", PIPELINE)).first();
        assertThat(generation).containsEntry("phase", "ACTIVE");
        var handoff = generation.get("connectorBindings", Document.class).get("handoff", Document.class);
        assertThat(handoff).containsEntry("phase", "PREPARED");
        var intent = config.getCollection("pipeline_intents").find(eq("_id", PIPELINE)).first();
        assertThat(intent.getLong("intentRevision")).isGreaterThan(handoff.getLong("intentRevision"));
        var held = cache.getCollection("srs_consumer_offsets").find(eq("_id", originalPin.get("_id"))).first();
        assertThat(held).isNotNull();
        assertThat(held).containsEntry("snapshot", originalPin.get("snapshot"));
        return new RetainedIntent(intent.getLong("intentRevision"), handoff);
    }

    private record RetainedIntent(long revision, Document handoff) {}

    private static List<Map<String, Object>> keepDecisions(Map<String, Object> report) {
        var decisions = new ArrayList<Map<String, Object>>();
        for (var item : (List<?>) report.get("findings")) {
            Map<Object, Object> finding = new LinkedHashMap<>((Map<?, ?>) item);
            if ("CONFIRM".equals(finding.get("behavior"))) {
                assertThat(finding).containsEntry("check", "target-not-empty");
                decisions.add(Map.of("finding", finding.get("key"), "action", "keep"));
            }
        }
        return decisions;
    }

    private static void seed(Statement sql) throws Exception {
        sql.execute("""
                CREATE SCHEMA earlier;
                CREATE SCHEMA cards;
                CREATE TABLE earlier.details (id int PRIMARY KEY, card_id int NOT NULL, marker text);
                CREATE TABLE cards.cards (id int PRIMARY KEY, name varchar(40) NOT NULL);
                ALTER TABLE earlier.details REPLICA IDENTITY FULL;
                ALTER TABLE cards.cards REPLICA IDENTITY FULL;
                INSERT INTO earlier.details VALUES (1, 1, 'original-detail');
                INSERT INTO cards.cards VALUES (1, 'original');
                """);
    }

    private static void addSource(ControlPlane control, Map<String, String> sources, Map<String, Object> login,
            String id, String schema, String table) {
        var settings = new LinkedHashMap<>(login);
        settings.put("user", settings.remove("username"));
        settings.put("schema", schema);
        var file = id + ".tap.yml";
        var source = """
                version: tapstate/v1
                kind: source
                id: %s
                connector: postgres
                mode: cdc
                config: %s
                tables: [%s]
                """.formatted(id, JsonWriter.write(settings), table);
        control.apply(Map.of(file, source));
        control.discoverSchema(id, "postgres", settings);
        sources.put(file, source);
    }

    private static String pipeline() {
        return """
                version: tapstate/v1
                kind: pipeline
                id: partial_snapshot
                source: [{id: src_first, srs: true}, {id: src_cards, srs: true}]
                settings: {read_mode: snapshot_and_cdc}
                transforms:
                  - id: assemble
                    type: nest
                    from: {card: cards, detail: details}
                    root:
                      from: card
                      key: [id]
                      embed:
                        - {from: detail, on: {card_id: id}, as: array, path: details, arrayKey: [id]}
                view:
                  id: partial_snapshot_view
                  from: assemble
                  primary_key: id
                """;
    }
}
