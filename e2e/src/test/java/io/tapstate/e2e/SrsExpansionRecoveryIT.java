package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.testsupport.DockerGate;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

class SrsExpansionRecoveryIT {
    private static final Duration WAIT = Duration.ofSeconds(60);
    private static final String SOURCE = "expansion_input";
    private static final String INPUT_DB = "srs_expansion_input";
    private static final String APP = "srs-expansion-source";
    private static final List<String> ORIGINAL = List.of("inventory", "orders");
    private static final List<String> EXPANDED = List.of("customers", "inventory", "orders");
    private static final String NEW_TABLE = "customers";

    private enum Interruption {
        BEFORE_PUBLICATION, BEFORE_PUBLICATION_TIMEOUT, BEFORE_FIRST_NEW_EVENT, AFTER_DURABLE_PROGRESS
    }

    @Test
    void unpublishedExpansionRestoresTheOriginalReaders() throws Exception {
        sourceFailure(Interruption.BEFORE_PUBLICATION);
    }

    @Test
    void unpublishedExpansionTimesOutAndRestoresTheOriginalReaders() throws Exception {
        sourceFailure(Interruption.BEFORE_PUBLICATION_TIMEOUT);
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(value = Interruption.class, names = {"BEFORE_FIRST_NEW_EVENT", "AFTER_DURABLE_PROGRESS"})
    void publishedExpansionRecoversFromItsDurableToken(Interruption interruption) throws Exception {
        sourceFailure(interruption);
    }

    private static void sourceFailure(Interruption interruption) throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var sourceDb = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withTmpFs(Map.of("/data/db", "rw,size=1g", "/data/configdb", "rw,size=16m"))
                .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--setParameter", "enableTestCommands=1")) {
            sourceDb.start();
            exercise(sourceDb, interruption);
        }
    }

    private static void exercise(MongoDBContainer sourceDb, Interruption interruption) throws Exception {
        try (var storage = PreparedNativeStore.create().retainingConnectorDirectory();
                var source = MongoClients.create(sourceDb.getReplicaSetUrl(INPUT_DB));
                var target = MongoClients.create(SharedMongo.replicaSetUrl("srs_expansion_target"));
                var cache = MongoClients.create(storage.cacheUri());
                var documents = StoreDocuments.nativeSrsAt(storage.cacheUri())) {
            String sourceUri = sourceDb.getReplicaSetUrl(INPUT_DB);
            boolean openingTimeout = interruption == Interruption.BEFORE_PUBLICATION_TIMEOUT;
            String input = sourceUri + (sourceUri.contains("?") ? "&" : "?") + "appName=" + APP;
            String outputDb = "srs_expansion_" + interruption.name().toLowerCase(java.util.Locale.ROOT);
            String output = SharedMongo.replicaSetUrl(outputDb);
            var targets = target.getDatabase(outputDb);
            targets.drop();
            var rows = source.getDatabase(INPUT_DB);
            for (String table : EXPANDED) rows.getCollection(table).insertOne(row(1, "snapshot"));
            var models = cache.getDatabase(storage.cacheDatabase()).getCollection("srs_models");
            var admin = source.getDatabase("admin");
            String chain;
            String capture;
            Map<String, Long> confirmed = new LinkedHashMap<>();
            try (var server = Tiers.REAL_PROCESS.launch(storage)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var definitions = workspace(input, output);
                control.apply(definitions);
                control.discoverSchema(SOURCE, "mongodb", Map.of("uri", input, "database", INPUT_DB, "isUri", true));
                for (String table : ORIGINAL) control.lifecycle(pipeline(table), LifecycleVerb.START);
                Await.until("both old tables to finish their snapshots", WAIT,
                        () -> ORIGINAL.stream().allMatch(table -> has(targets, table, 1, "snapshot")),
                        () -> failures(control));
                ORIGINAL.forEach(table -> rows.getCollection(table).insertOne(row(2, "before-expansion")));
                chain = Await.answered("one physical log chain", WAIT, () -> documents.miningChainIds().size() == 1
                        ? documents.miningChainIds().stream().findFirst() : Optional.empty());
                capture = documents.chain(chain).getString("captureId");
                awaitConfirmed(control, documents, chain, targets, ORIGINAL, 2, "before-expansion", Map.of());
                long epoch = documents.chain(chain).getLong("epoch");
                for (String table : ORIGINAL) confirmed.put(table, sequence(documents, chain, table));

                if (interruption == Interruption.BEFORE_PUBLICATION || openingTimeout) {
                    long beforeFailure = armFailure(admin, "listCollections", openingTimeout ? 50 : 2);
                    try {
                        definitions.put(SOURCE + ".tap.yml", source(input, EXPANDED));
                        control.apply(definitions);
                        awaitFailureCommand(admin, beforeFailure);
                        updateOriginalTables(rows, 3, "during-rejected-expansion");
                    } finally {
                        disarmFailure(admin);
                    }
                    Await.until("the old selection reopens at a successor epoch", WAIT,
                            () -> documents.chain(chain).getLong("epoch") > epoch && serving(documents, chain).equals(ORIGINAL),
                            () -> documents.chain(chain).toJson() + " " + control.srsDetails(SOURCE, ""));
                    assertThat(models.countDocuments(new Document("_id.chain", chain).append("_id.table", NEW_TABLE))).isZero();
                    awaitConfirmed(control, documents, chain, targets, ORIGINAL, 3, "during-rejected-expansion", confirmed);
                    assertFinalRows(rows, targets, ORIGINAL);
                    var status = control.srsDetails(SOURCE, "");
                    assertThat(status).containsEntry("logState", "RUNNING");
                    assertThat(status.get("failure")).as("original MongoDB opening failure").isNotNull();
                    if (openingTimeout) {
                        assertThat(status.get("failure").toString()).contains("TS0060024")
                                .contains("MongoExecutionTimeoutException");
                    } else {
                        assertThat(status.get("failure").toString()).contains("TS0060024", "BadValue");
                    }
                    assertThat(documents.miningChainIds()).containsExactly(chain);
                    assertThat(documents.chain(chain)).containsEntry("captureId", capture)
                            .containsEntry("requestedTables", ORIGINAL);
                    for (String table : ORIGINAL)
                        assertThat(control.state(pipeline(table))).contains(PipelineState.RUNNING);
                    return;
                }

                definitions.put(SOURCE + ".tap.yml", source(input, EXPANDED));
                control.apply(definitions);
                Await.until("the added table model to be published on the original chain", WAIT,
                        () -> models.countDocuments(new Document("_id.chain", chain).append("_id.table", NEW_TABLE)) > 0,
                        () -> documents.chain(chain).toJson() + " " + control.srsDetails(SOURCE, ""));
                control.discoverSchema(SOURCE, "mongodb", Map.of("uri", input, "database", INPUT_DB, "isUri", true));
                definitions.put(pipeline(NEW_TABLE) + ".tap.yml", copy(NEW_TABLE));
                control.apply(definitions);
                control.lifecycle(pipeline(NEW_TABLE), LifecycleVerb.START);
                Await.until("the new consumer to finish its snapshot", WAIT,
                        () -> has(targets, NEW_TABLE, 1, "snapshot"), () -> failures(control));
                if (interruption == Interruption.AFTER_DURABLE_PROGRESS) {
                    updateOriginalTables(rows, 3, "expanded-progress");
                    rows.getCollection(NEW_TABLE).insertOne(row(3, "expanded-progress"));
                    awaitConfirmed(control, documents, chain, targets, EXPANDED, 3, "expanded-progress", confirmed);
                }
                confirmed.clear();
                for (String table : EXPANDED) confirmed.put(table, sequence(documents, chain, table));
                Await.until("the expanded reader to publish its own durable checkpoint", WAIT, () -> {
                    var state = documents.chain(chain);
                    var checkpoint = state.get("checkpoint", Document.class);
                    return checkpoint != null && state.getLong("epoch").equals(checkpoint.getLong("epoch"));
                }, () -> documents.chain(chain).toJson());
                var beforeStreamFailure = documents.chain(chain);
                long beforeFailure = armFailure(admin, "getMore", 286);
                try {
                    awaitFailureCommand(admin, beforeFailure);
                    Await.until("the original PDK stream failure to be reported", WAIT,
                            () -> control.srsDetails(SOURCE, "").get("failure") != null,
                            () -> control.srsDetails(SOURCE, "").toString());
                    assertThat(control.srsDetails(SOURCE, "").get("failure").toString())
                            .containsAnyOf("286", "ChangeStreamHistoryLost", "getMore");
                    assertThat(serving(documents, chain)).containsExactlyElementsOf(EXPANDED);
                    // An empty batch delivered before the failed getMore may still seal a newer valid token.
                    var sealed = documents.chain(chain);
                    assertThat(sealed.getLong("checkpointRevision")).isGreaterThanOrEqualTo(beforeStreamFailure.getLong("checkpointRevision"));
                    var checkpoint = sealed.get("checkpoint", Document.class);
                    assertThat(checkpoint.getString("token")).isNotBlank();
                    assertThat(checkpoint.get("tables")).isEqualTo(beforeStreamFailure.get("checkpoint", Document.class).get("tables"));
                    confirmed.forEach((table, ack) -> assertThat(sequence(documents, chain, table)).isEqualTo(ack));
                } finally {
                    disarmFailure(admin);
                }
                for (String table : EXPANDED) control.stop(pipeline(table), false);
                Await.until("all stopped consumers to retain their state", WAIT,
                        () -> EXPANDED.stream().allMatch(table -> control.state(pipeline(table))
                                .filter(PipelineState.STOPPED::equals).isPresent()),
                        () -> EXPANDED.stream().map(table -> control.state(pipeline(table))).toList().toString());
                confirmed.forEach((table, ack) -> assertThat(sequence(documents, chain, table)).isEqualTo(ack));
            }
            updateOriginalTables(rows, 4, "after-stream-failure");
            rows.getCollection(NEW_TABLE).insertOne(row(4, "after-stream-failure"));
            try (var server = Tiers.REAL_PROCESS.launch(storage)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                for (String table : EXPANDED) control.lifecycle(pipeline(table), LifecycleVerb.START);
                awaitConfirmed(control, documents, chain, targets, EXPANDED, 4, "after-stream-failure", confirmed);
                assertThat(documents.miningChainIds()).containsExactly(chain);
                assertThat(documents.chain(chain)).containsEntry("captureId", capture);
                assertThat(serving(documents, chain)).containsExactlyElementsOf(EXPANDED);
                assertFinalRows(rows, targets, EXPANDED);
            }
        }
    }

    private static long armFailure(MongoDatabase admin, String command, int code) {
        return ((Number) admin.runCommand(new Document("configureFailPoint", "failCommand")
                .append("mode", new Document("times", 1))
                .append("data", new Document("failCommands", List.of(command)).append("appName", APP)
                        .append("errorCode", code).append("blockConnection", true).append("blockTimeMS", 2000)))
                .get("count")).longValue();
    }

    private static void awaitFailureCommand(MongoDatabase admin, long entered) {
        admin.runCommand(new Document("waitForFailPoint", "failCommand")
                .append("timesEntered", entered + 1).append("maxTimeMS", WAIT.toMillis()));
    }

    private static void disarmFailure(MongoDatabase admin) {
        admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
    }

    private static void updateOriginalTables(MongoDatabase source, int id, String name) {
        ORIGINAL.forEach(table -> source.getCollection(table).insertOne(row(id, name)));
    }

    private static void awaitConfirmed(ControlPlane control, StoreDocuments documents, String chain, MongoDatabase target,
            List<String> tables, int id, String name, Map<String, Long> previous) {
        Await.until("target delivery and durable ACKs for " + name, WAIT,
                () -> tables.stream().allMatch(table -> has(target, table, id, name)
                        && sequence(documents, chain, table) > previous.getOrDefault(table, -1L)),
                () -> tables.stream().map(table -> pipeline(table) + "{state=" + control.state(pipeline(table))
                        + ", delivered=" + has(target, table, id, name) + ", confirmed=" + sequence(documents, chain, table)
                        + ", previous=" + previous.getOrDefault(table, -1L) + "}").toList()
                        + " " + failures(control) + " " + control.srsDetails(SOURCE, ""));
    }

    private static void assertFinalRows(MongoDatabase source, MongoDatabase target, List<String> tables) {
        for (String table : tables) {
            var expected = source.getCollection(table).find().map(SrsExpansionRecoveryIT::identity).into(new java.util.ArrayList<>());
            var actual = target.getCollection(table).find().map(SrsExpansionRecoveryIT::identity).into(new java.util.ArrayList<>());
            assertThat(actual).as(table).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    private static org.assertj.core.groups.Tuple identity(Document row) {
        return org.assertj.core.groups.Tuple.tuple(((Number) row.get("oid")).longValue(), row.getString("name"));
    }

    private static boolean has(MongoDatabase target, String table, int id, String name) {
        return target.getCollection(table).countDocuments(new Document("oid", id).append("name", name)) == 1;
    }

    private static long sequence(StoreDocuments documents, String chain, String table) {
        var offset = documents.consumerOffset(chain, SrsConsumerId.of(pipeline(table), SOURCE).value());
        if (offset == null) return -1;
        return offset.getList("ringDoneThrough", Document.class, List.of()).stream()
                .filter(position -> table.equals(position.getString("table")))
                .mapToLong(position -> position.getLong("sequence")).findFirst().orElse(-1);
    }

    private static List<String> serving(StoreDocuments documents, String chain) {
        return documents.chain(chain).getList("servingTables", String.class).stream().sorted().toList();
    }

    private static String failures(ControlPlane control) {
        return EXPANDED.stream().filter(table -> control.artifact(pipeline(table)).isPresent())
                .map(table -> table + "=" + control.failure(pipeline(table))).toList().toString();
    }

    private static Document row(int id, String name) {
        return new Document("_id", id).append("oid", id).append("name", name);
    }

    private static String pipeline(String table) { return "copy_" + table; }

    private static Map<String, String> workspace(String input, String output) {
        var resources = new LinkedHashMap<String, String>();
        resources.put(SOURCE + ".tap.yml", source(input, ORIGINAL));
        resources.put("expansion_output.tap.yml", """
                version: tapstate/v1
                kind: source
                id: expansion_output
                connector: mongodb
                config: { uri: "%s" }
                """.formatted(output));
        for (String table : ORIGINAL) resources.put(pipeline(table) + ".tap.yml", copy(table));
        return resources;
    }

    private static String source(String uri, List<String> tables) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s", database: %s, isUri: true }
                mode: cdc
                tables: [%s]
                """.formatted(SOURCE, uri, INPUT_DB, String.join(", ", tables));
    }

    private static String copy(String table) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [{ id: %s, srs: true }]
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: %s
                  sync: [{ source: expansion_output }]
                """.formatted(pipeline(table), SOURCE, table);
    }
}
