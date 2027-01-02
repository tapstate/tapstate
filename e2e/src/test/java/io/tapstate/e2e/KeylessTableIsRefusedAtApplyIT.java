package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import io.tapstate.core.common.NestErrorDefinitions;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.testsupport.DockerGate;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * An upsert into a table its source declares no key for is refused, on a real database.
 *
 * <p>The unit cases prove the rule fires on the model it is handed. What they cannot prove is the step
 * before it: whether a real table without a primary key actually reaches the rule as a table without a
 * key. That answer belongs to the connector, which decides what counts as a key when it reports a
 * schema, and it is not the same answer on every engine — so it is settled here, against a real MySQL,
 * rather than assumed.
 *
 * <p>That step is what makes the second case worth its container, and it is the case that corrected
 * an assumption rather than confirming one. A table with no primary key but a unique index over a
 * non-null column can be upserted in principle - the unique column identifies the row. The connector
 * does not report it as keyed: it derives the key from a primary-key constraint alone, so such a
 * table arrives keyless and is refused. That refusal is known, deliberate for now, and deliberately
 * pinned here: the case asserts what happens today, so that widening the rule later shows up as this
 * test failing rather than as nobody noticing.
 */
class KeylessTableIsRefusedAtApplyIT {

    private static final String SOURCE_ID = "src_keyless";
    private static final String TARGET_ID = "tgt_keyless";
    private static final String UPSERT_NEEDS_KEY = "TS0010023";

    /** No primary key, no unique index: nothing a write could be matched to a row by. */
    private static final String KEYLESS = "events";

    /** No primary key either, but a unique index over a non-null column - upsertable in principle. */
    private static final String UNIQUELY_INDEXED = "accounts";

    /**
     * One MySQL container for this class. The refusal cases leave the seeded rows alone. The keyed
     * snapshot creates and removes its own two tables in the class database.
     */
    private static MySQLContainer<?> mysql;

    @BeforeAll
    static void startTheDatabase() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
        mysql = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"));
        mysql.start();
        seed(mysql);
    }

    @AfterAll
    static void stopTheDatabase() {
        if (mysql != null) {
            mysql.stop();
        }
    }

    @Test
    @DisplayName("a keyless table is refused for upsert, accepted for append, on a real MySQL")
    void aKeylessTableIsRefusedForUpsertAndAcceptedForAppend() throws Exception {
        try (PreparedNativeStore storage = PreparedNativeStore.create(); ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = NumericSource.connected(server, storage);
            Map<String, Object> config = NumericSource.config(mysql);
            String target = SharedMongo.replicaSetUrl("keyless_refused_target");

            // Discovered first, or the refusal would be the one about a source nobody discovered -
            // a different rule, and one that would pass this test for the wrong reason.
            control.discoverSchema(SOURCE_ID, "mysql", config);

            ControlPlane.Refusal refusal = control.applyExpectingRefusal(
                    workspace(config, target, KEYLESS, ""));
            assertThat(refusal.code())
                    .as("the code refusing an upsert into a table nothing can key a write by")
                    .isEqualTo(UPSERT_NEEDS_KEY);
            assertThat(refusal.params()).containsEntry("table", KEYLESS);
            assertThat(control.artifactIds())
                    .as("what the server holds after refusing the batch")
                    .doesNotContain(SOURCE_ID, TARGET_ID, "keyless_pipeline");

            // The same table, written a way that never matches rows to keys. Only the write mode
            // differs, so an implementation that refused this would be refusing the table rather
            // than the combination.
            assertThatCode(() -> control.apply(
                    workspace(config, target, KEYLESS, "\n      write_mode: append")))
                    .doesNotThrowAnyException();
        }
    }

    // Keep the historical selector for the same Nightly input.
    @Test
    @DisplayName("a nest with a keyed root and a keyless embedded child is refused at apply")
    void aNestWithAKeyedRootAndKeylessEmbeddedChildIsAcceptedOnUpsert() throws Exception {
        assertKeyedRootWithKeylessChildIsRefusedAtApply();
    }

    private void assertKeyedRootWithKeylessChildIsRefusedAtApply() throws Exception {
        try (var sql = DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
                var ddl = sql.createStatement();
                var storage = PreparedNativeStore.create();
                var server = Tiers.IN_PROCESS.launch(storage)) {
            ddl.execute("CREATE TABLE IF NOT EXISTS nest_cases (seq BIGINT PRIMARY KEY, label VARCHAR(64))");
            ControlPlane control = NumericSource.connected(server, storage);
            Map<String, Object> config = NumericSource.config(mysql);
            String target = SharedMongo.replicaSetUrl("keyless_child_nest_target");

            control.discoverSchema(SOURCE_ID, "mysql", config);

            String pipeline = "nested_upsert_pipeline";
            var keylessObject = nestDefinitions(
                    config, target, "nest_cases", KEYLESS, EmbedAs.OBJECT, pipeline, false);
            assertKeylessNestChildRefusedWithoutPublication(control, keylessObject, pipeline);

            var keylessArray = nestDefinitions(
                    config, target, "nest_cases", KEYLESS, EmbedAs.ARRAY, pipeline, false);
            assertKeylessNestChildRefusedWithoutPublication(control, keylessArray, pipeline);

            Map<String, String> keylessRootNest = new LinkedHashMap<>(keylessObject);
            keylessRootNest.put("pipeline.tap.yml", """
                    version: tapstate/v1
                    kind: pipeline
                    id: keyless_root_nest_pipeline
                    source: %s
                    transforms:
                      - id: broken_nest
                        type: nest
                        from:
                          root: %s.%s
                          child: %s.nest_cases
                        root:
                          from: root
                          embed:
                            - from: child
                              on: { seq: seq }
                              as: object
                              path: case_detail
                    serve:
                      from: broken_nest
                      sync:
                        - id: out
                          source: %s
                          write_mode: upsert
                    """.formatted(SOURCE_ID, SOURCE_ID, KEYLESS, SOURCE_ID, TARGET_ID));

            ControlPlane.Refusal refusal = control.applyExpectingRefusal(keylessRootNest);
            assertThat(refusal.code()).isEqualTo(UPSERT_NEEDS_KEY);
            assertThat(refusal.params()).containsEntry("table", KEYLESS);
            assertThat(control.artifactIds()).doesNotContain(SOURCE_ID, TARGET_ID, "keyless_root_nest_pipeline");
        }
    }

    @Test
    @DisplayName("a keyed OBJECT snapshot writes one root to an empty upsert target")
    void aNestWithAnIndependentlyKeyedObjectWritesTheRootOnUpsert() throws Exception {
        SharedMySql.grantReplication(mysql);
        String root = "nest_keyed_cases";
        String child = "nest_keyed_events";
        String pipeline = "keyed_object_snapshot_" + UUID.randomUUID().toString().replace("-", "");
        String targetDatabase = "keyed_child_nest_target";
        String targetUri = SharedMongo.replicaSetUrl(targetDatabase);
        var target = EndpointAddress.uri(targetUri);
        try (var sql = DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
                var ddl = sql.createStatement();
                AutoCloseable tables = () -> dropKeyedSnapshotTables(ddl);
                var storage = PreparedNativeStore.create();
                var server = Tiers.IN_PROCESS.launch(storage);
                var mongo = new MongoEndpoints();
                var output = MongoClients.create(targetUri)) {
            output.getDatabase(targetDatabase).getCollection(root).drop();
            dropKeyedSnapshotTables(ddl);
            ddl.execute("CREATE TABLE nest_keyed_cases (seq BIGINT PRIMARY KEY, label VARCHAR(64))");
            ddl.execute("CREATE TABLE nest_keyed_events (event_id BIGINT PRIMARY KEY, seq BIGINT, payload VARCHAR(64))");
            ddl.execute("INSERT INTO nest_keyed_cases VALUES (7, 'root')");
            ddl.execute("INSERT INTO nest_keyed_events VALUES (31, 7, 'keyed child')");

            var control = NumericSource.connected(server, storage);
            var config = NumericSource.config(mysql);
            control.discoverSchema(SOURCE_ID, "mysql", config);
            control.apply(nestDefinitions(config, targetUri, root, child, EmbedAs.OBJECT, pipeline, true));
            control.lifecycle(pipeline, LifecycleVerb.START);

            // Keep the 60-second bound for this single-row snapshot control.
            Await.until("the keyed OBJECT snapshot to finish", Duration.ofSeconds(60),
                    () -> control.state(pipeline).filter(PipelineState.COMPLETED::equals).isPresent(),
                    () -> control.state(pipeline) + " " + control.failure(pipeline));
            var row = mongo.fetch(target, root, Map.of("seq", 7L)).orElseThrow();
            assertThat(row).containsEntry("seq", 7L).containsEntry("label", "root");
            assertThat(row.get("event_detail")).isInstanceOfSatisfying(Document.class,
                    event -> assertThat(event).containsEntry("event_id", 31L)
                            .containsEntry("seq", 7L).containsEntry("payload", "keyed child"));
            assertThat(mongo.count(target, root)).isOne();
        }
    }

    private static void dropKeyedSnapshotTables(Statement ddl) throws SQLException {
        ddl.execute("DROP TABLE IF EXISTS nest_keyed_events");
        ddl.execute("DROP TABLE IF EXISTS nest_keyed_cases");
    }

    private static void assertKeylessNestChildRefusedWithoutPublication(
            ControlPlane control, Map<String, String> definitions, String pipeline) {
        var refusal = control.applyExpectingRefusal(definitions);
        assertThat(refusal.status()).isEqualTo(400);
        assertThat(refusal.code()).isEqualTo(NestErrorDefinitions.ARRAY_KEY_UNRESOLVABLE.code());
        assertThat(refusal.params()).containsEntry("embedPath", "event_detail").containsEntry("table", KEYLESS);
        assertThat(control.artifactIds()).doesNotContain(SOURCE_ID, TARGET_ID, pipeline);
    }

    private static Map<String, String> nestDefinitions(
            Map<String, Object> config, String target, String root, String child,
            EmbedAs shape, String pipeline, boolean snapshot) {
        // Nest snapshot-only runs still require a CDC-capable source with shared reading.
        String settings = snapshot ? "\nsettings: { read_mode: snapshot_only }" : "";
        var definitions = new LinkedHashMap<String, String>();
        definitions.put("src_keyless.tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mysql
                config: { host: %s, port: %s, database: %s, username: %s, password: %s }
                mode: cdc
                tables: [ %s, %s ]
                """.formatted(SOURCE_ID, config.get("host"), config.get("port"), config.get("database"),
                config.get("username"), config.get("password"), root, child));
        definitions.put("tgt_keyless.tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s" }
                """.formatted(TARGET_ID, target));
        definitions.put("pipeline.tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: %s%s
                transforms:
                  - id: case_nest
                    type: nest
                    from:
                      root: %s.%s
                      child: %s.%s
                    root:
                      from: root
                      embed:
                        - from: child
                          on: { seq: seq }
                          as: %s
                          path: event_detail
                serve:
                  from: case_nest
                  sync:
                    - id: out
                      source: %s
                      write_mode: upsert
                """.formatted(pipeline, SOURCE_ID, settings, SOURCE_ID, root, SOURCE_ID, child, shape.yaml(), TARGET_ID));
        return definitions;
    }

    /**
     * Pinned as it behaves, not as it ought to: a unique index over a non-null column could carry an
     * upsert, and is refused anyway, because the connector counts only a primary-key constraint as a
     * key. Accepted for now rather than fixed - widening the rule to any unique index would admit one
     * over a nullable column, which cannot match rows at all (null never equals null) and would write
     * silently wrong data, and telling the two apart needs a nullability the discovered model does not
     * carry. The refusal costs a reader a clear error naming both ways out; the alternative costs
     * correctness.
     */
    @Test
    @DisplayName("a table keyed only by a unique index is refused today, and that is a known limit")
    void aTableKeyedOnlyByAUniqueIndexIsRefusedForNow() throws Exception {
        try (PreparedNativeStore storage = PreparedNativeStore.create(); ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = NumericSource.connected(server, storage);
            Map<String, Object> config = NumericSource.config(mysql);
            control.discoverSchema(SOURCE_ID, "mysql", config);

            ControlPlane.Refusal refusal = control.applyExpectingRefusal(workspace(
                    config, SharedMongo.replicaSetUrl("keyless_unique_target"), UNIQUELY_INDEXED, ""));

            assertThat(refusal.code()).isEqualTo(UPSERT_NEEDS_KEY);
            assertThat(refusal.params())
                    .as("the refusal names the table, which is what makes the limit actionable")
                    .containsEntry("table", UNIQUELY_INDEXED);
        }
    }

    /**
     * Testing a connection against a real MySQL comes back with a report rather than a crash.
     *
     * <p>The probe is the verb a stranger reaches first, and it takes a path no other verb does: it
     * inits the connector, discovers, then reads a small sample as proof of life. That last step used
     * to hand the connector a table descriptor carrying no columns, which a connector reading the
     * columns off it answers by throwing - inside the connector, where the failure reads as a broken
     * connection rather than as a descriptor we failed to pass. Nothing about that is visible without
     * a real connector, so it is asserted here rather than inferred from the synthetic case.
     */
    @Test
    @DisplayName("testing a connection against a real MySQL returns a report, not a crash")
    void testingAConnectionAgainstARealMySqlReturnsAReport() throws Exception {
        try (PreparedNativeStore storage = PreparedNativeStore.create(); ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = NumericSource.connected(server, storage);

            String report = control.testConnectionBody(SOURCE_ID, "mysql", NumericSource.config(mysql));

            assertThat(report)
                    .as("the report names the connection it tested and carries the connector's checks")
                    .contains(SOURCE_ID)
                    .contains("checks");
            assertThat(report)
                    .as("a report is what comes back - not a stack trace laundered into a message")
                    .doesNotContain("NullPointerException");
        }
    }


    @Test
    void aRequiredReplicaStartsOnlyAfterARowKeyIsSaved() throws Exception {
        SharedMySql.grantReplication(mysql);
        Duration wait = Duration.ofSeconds(60);
        String pipeline = "key_selection_aggregate";
        String targetDatabase = "srs_manual_key_" + java.util.UUID.randomUUID().toString().substring(0, 8);
        String targetUri = SharedMongo.replicaSetUrl(targetDatabase);
        try (var storage = PreparedNativeStore.create();
                var server = Tiers.REAL_PROCESS.launch(storage);
                var output = MongoClients.create(targetUri)) {
            var control = NumericSource.connected(server, storage);
            var config = NumericSource.config(mysql);
            var definitions = workspace(config, targetUri, KEYLESS, "");
            definitions.put("pipeline.tap.yml", """
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: [{ id: %s, srs: true }]
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - id: totals
                        from: [%s]
                        type: aggregate
                        key: [seq]
                        groupBy: { payload: $payload }
                        fields:
                          event_count: { count: true }
                    serve:
                      from: totals
                      sync: [{ source: %s, write_mode: append, on_full_load: clear }]
                    """.formatted(pipeline, SOURCE_ID, KEYLESS, TARGET_ID));
            control.discoverSchema(SOURCE_ID, "mysql", config);
            control.apply(definitions);
            control.lifecycle(pipeline, LifecycleVerb.START);
            var failure = Await.answered("startup to require a row key before building a replica", wait,
                    () -> control.failure(pipeline));
            assertThat(failure.code()).isEqualTo("TS0480055");
            assertThat(failure.params()).containsEntry("source", SOURCE_ID).containsEntry("table", KEYLESS);
            String capture = (String) control.srsDetails(SOURCE_ID, "").get("capture");
            String suffix = "/replicas/" + KEYLESS + "?capture=" + capture;
            var excluded = control.srsDetails(SOURCE_ID, suffix);
            assertThat(excluded).containsEntry("state", "EXCLUDED").containsEntry("collection", null);
            var target = output.getDatabase(targetDatabase).getCollection("totals");
            assertThat(target.countDocuments()).isZero();
            control.stop(pipeline, false);
            Await.until("the refused startup intent to stop", wait,
                    () -> control.state(pipeline).filter(PipelineState.STOPPED::equals).isPresent(),
                    () -> control.state(pipeline) + " " + control.failure(pipeline));

            assertManualReplicaUsesOnlyTheSnapshot(control, suffix, wait);
            control.lifecycle(pipeline, LifecycleVerb.START);
            Await.until("the same dependent to run with its saved row key", wait, () -> {
                var result = target.find(new Document("payload", "a")).first();
                var count = result == null ? null : result.get("event_count");
                return count instanceof Number rows && rows.longValue() == 1
                        && "READY".equals(control.srsDetails(SOURCE_ID, suffix).get("state"));
            }, () -> control.failure(pipeline) + " " + control.srsDetails(SOURCE_ID, suffix));
        }
    }

    private static void assertManualReplicaUsesOnlyTheSnapshot(ControlPlane control, String suffix, Duration wait)
            throws Exception {
        String table = "(?:" + Pattern.quote(mysql.getDatabaseName().toLowerCase(Locale.ROOT)) + "\\.)?" + KEYLESS;
        var readsTable = Pattern.compile("\\b(?:from|join)\\s+" + table + "\\b");
        List<String> reads = new ArrayList<>();
        try (var root = DriverManager.getConnection(mysql.getJdbcUrl(), "root", mysql.getPassword());
                var observer = root.createStatement()) {
            try (var indexes = observer.executeQuery("SHOW INDEX FROM " + KEYLESS)) {
                assertThat(indexes.next()).as("the test table has no unique or primary-key index").isFalse();
            }
            Timestamp start;
            try (var clock = observer.executeQuery("SELECT NOW(6), @@GLOBAL.general_log")) {
                assertThat(clock.next()).isTrue();
                assertThat(clock.getBoolean(2)).as("the disposable fixture starts with the general log off").isFalse();
                start = clock.getTimestamp(1);
            }
            observer.execute("SET @previous_log_output = @@GLOBAL.log_output");
            observer.execute("SET GLOBAL log_output = 'TABLE'");
            try {
                observer.execute("SET GLOBAL general_log = ON");
                var configured = control.sourceResponse("PUT", "/api/sources/" + SOURCE_ID + "/srs" + suffix,
                        Map.of("enabled", true, "rowKey", Map.of("kind", "SELECTED", "fields", List.of("seq"))), null);
                assertThat(configured.statusCode()).as(configured.body()).isEqualTo(200);
                var ready = Await.answered("the selected-key replica to finish its own source scan", wait, () -> {
                    var view = control.srsDetails(SOURCE_ID, suffix);
                    return "READY".equals(view.get("state")) ? java.util.Optional.of(view) : java.util.Optional.empty();
                });
                assertThat(ready).containsEntry("rowKey", Map.of("kind", "SELECTED", "fields", List.of("seq")));
            } finally {
                observer.execute("SET GLOBAL general_log = OFF");
                observer.execute("SET GLOBAL log_output = @previous_log_output");
            }

            try (var entries = root.prepareStatement("""
                    SELECT CONVERT(argument USING utf8mb4) FROM mysql.general_log
                    WHERE event_time >= ? AND thread_id <> CONNECTION_ID() AND command_type IN ('Query', 'Execute')
                    """)) {
                entries.setTimestamp(1, start);
                try (var rows = entries.executeQuery()) {
                    while (rows.next()) {
                        String sql = rows.getString(1).toLowerCase(Locale.ROOT).replace("`", "").replace("\"", "")
                                .replaceAll("\\s+", " ").replaceAll("\\s*,\\s*", ",").strip();
                        if ((sql.startsWith("select ") || sql.startsWith("with ")) && readsTable.matcher(sql).find()) {
                            reads.add(sql);
                        }
                    }
                }
            }
        }
        assertThat(reads).as("only the pinned MySQL connector's row scan before the business job starts")
                .singleElement().satisfies(sql ->
                        assertThat(sql).matches("select (?:payload,seq|seq,payload) from " + table + ";?"));
        System.out.printf("MySQL selected-key replica snapshot reads: %s%n", reads);
    }

    @Test
    void droppingOnlyTheSelectedUniqueIndexWithdrawsTheSavedCandidateAndRefusesPublication() throws Exception {
        String table = "orders_by_number";
        String pipeline = "key_selection";
        String endpoint = "/api/pipelines/" + pipeline + "/draft";
        try (var sql = DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
                var ddl = sql.createStatement();
                var storage = PreparedNativeStore.create();
                var server = Tiers.IN_PROCESS.launch(storage);
                var mongo = MongoClients.create(storage.cacheUri())) {
            ddl.execute("CREATE TABLE orders_by_number (id BIGINT PRIMARY KEY, order_no BIGINT NOT NULL,"
                    + " optional_ref BIGINT NULL, UNIQUE KEY uq_order (order_no), UNIQUE KEY uq_optional (optional_ref))");
            var control = NumericSource.connected(server, storage);
            var config = NumericSource.config(mysql);
            var definitions = workspace(config, SharedMongo.replicaSetUrl("index_removal_target"), table, "");
            definitions.remove("pipeline.tap.yml");
            control.apply(definitions);
            control.discoverSchema(SOURCE_ID, "mysql", config);
            var graph = Map.of("nodes", List.of(
                    Map.of("id", "input", "type", "source", "sourceId", SOURCE_ID, "table", table),
                    Map.of("id", "retained", "type", "filter", "config", Map.of("expr", "true")),
                    Map.of("id", "sink", "type", "target", "sourceId", TARGET_ID, "table", "archive_orders",
                            "config", Map.of("matchFields", List.of("order_no")))),
                    "edges", List.of(Map.of("id", "in", "source", "input", "target", "retained"),
                            Map.of("id", "out", "source", "retained", "target", "sink")),
                    "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
            control.createPipelineDraft(pipeline, Map.of("pipelineId", pipeline, "mode", "dag", "graph", graph));

            var initial = savedTableModel(control, endpoint, null);
            var before = (Map<?, ?>) initial.get("model");
            assertThat(keyNames(before)).contains(List.of("id"), List.of("order_no")).doesNotContain(List.of("optional_ref"));
            var published = control.sourceRequest("POST", endpoint + ":publish", Map.of("revision", 1), null, 200);
            assertThat(((Map<?, ?>) JsonReader.parse(published.body())).get("warnings")).isEqualTo(List.of());
            var artifact = control.artifact(pipeline).orElseThrow();
            var history = SystemCollections.CACHE_DERIVED_SCHEMAS.on(mongo.getDatabase(storage.cacheDatabase()));
            var historyId = new Document("_id", pipeline + ".retained");
            var recorded = history.find(historyId).first();
            assertThat(recorded).isNotNull();
            assertThat(recorded.getList("versions", Document.class)).hasSize(1);
            var physicalHistory = history.find(com.mongodb.client.model.Filters.regex("_id",
                    "^key_selection\\.[^.]+\\.orders_by_number$")).first();
            assertThat(physicalHistory).isNotNull();
            assertThat(physicalHistory.getList("versions", Document.class)).hasSize(1);

            ddl.execute("ALTER TABLE orders_by_number DROP INDEX uq_order");
            control.discoverSchema(SOURCE_ID, "mysql", config);
            var refreshed = savedTableModel(control, endpoint, (String) initial.get("modelId"));
            var after = (Map<?, ?>) refreshed.get("model");
            assertThat(after.get("fields")).isEqualTo(before.get("fields"));
            assertThat(after.get("physicalModelFingerprint")).isNotEqualTo(before.get("physicalModelFingerprint"));
            assertThat(keyNames(after)).containsExactly(List.of("id"));
            var allowed = control.sourceRequest("POST", endpoint + ":publish", Map.of("revision", 1), null, 200);
            assertThat(((Map<?, ?>) JsonReader.parse(allowed.body())).get("published")).isEqualTo(Boolean.TRUE);
            assertThat(control.artifact(pipeline).orElseThrow().canonicalForm()).isEqualTo(artifact.canonicalForm());
            var lastPublished = control.artifact(pipeline).orElseThrow();
            var lastLogicalHistory = history.find(historyId).first();
            var physicalId = new Document("_id", physicalHistory.get("_id"));
            var lastPhysicalHistory = history.find(physicalId).first();

            ddl.execute("ALTER TABLE orders_by_number DROP COLUMN order_no");
            control.discoverSchema(SOURCE_ID, "mysql", config);
            var refused = control.sourceResponse("POST", endpoint + ":publish", Map.of("revision", 1), null);
            assertThat(refused.statusCode()).as(refused.body()).isBetween(400, 499);
            assertThat(refused.body()).contains("archive_orders.match_fields", "order_no");
            assertThat(control.artifact(pipeline).orElseThrow()).isEqualTo(lastPublished);
            assertThat(history.find(historyId).first()).isEqualTo(lastLogicalHistory);
            assertThat(history.find(physicalId).first()).isEqualTo(lastPhysicalHistory);
        }
    }

    private static Map<?, ?> savedTableModel(ControlPlane control, String endpoint, String previousId) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        Map<?, ?> latest = Map.of();
        while (System.nanoTime() < deadline) {
            var response = control.sourceRequest("POST", endpoint + ":node-models",
                    Map.of("revision", 1, "nodeIds", List.of("sink")), null, 200);
            var outputs = (List<?>) ((Map<?, ?>) JsonReader.parse(response.body())).get("outputs");
            if (!outputs.isEmpty()) {
                latest = (Map<?, ?>) outputs.getFirst();
                if (latest.get("model") instanceof Map<?, ?> && latest.get("modelId") instanceof String id
                        && !id.equals(previousId)) return latest;
            }
            Await.pauseBeforeNextPoll(Duration.ofMillis(100));
        }
        throw new AssertionError("saved target model did not refresh: " + latest);
    }

    private static List<List<?>> keyNames(Map<?, ?> model) {
        var result = new java.util.ArrayList<List<?>>();
        for (var key : (List<?>) model.get("candidateKeys")) {
            result.add((List<?>) ((Map<?, ?>) ((Map<?, ?>) key).get("sourceIdentity")).get("fields"));
        }
        return result;
    }

    /** Both shapes in one database, so a single discovery reports them together. */
    private static void seed(MySQLContainer<?> mysql) throws Exception {
        try (Connection connection =
                DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE " + KEYLESS + " (payload VARCHAR(64), seq BIGINT)");
            statement.execute("INSERT INTO " + KEYLESS + " (payload, seq) VALUES ('a', 1)");
            statement.execute("CREATE TABLE " + UNIQUELY_INDEXED
                    + " (email VARCHAR(64) NOT NULL, name VARCHAR(64), UNIQUE KEY uq_email (email))");
            statement.execute("INSERT INTO " + UNIQUELY_INDEXED + " (email, name) VALUES ('a@b.c', 'a')");
        }
    }

    /** A source selecting one table, a mongo target, and a pipeline syncing between them. */
    private static Map<String, String> workspace(
            Map<String, Object> config, String targetUri, String table, String writeMode) {
        Map<String, String> resources = new LinkedHashMap<>();
        resources.put("src_keyless.tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mysql
                config: { host: %s, port: %s, database: %s, username: %s, password: %s }
                mode: cdc
                tables: [ %s ]
                """.formatted(SOURCE_ID, config.get("host"), config.get("port"), config.get("database"),
                config.get("username"), config.get("password"), table));
        resources.put("tgt_keyless.tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s" }
                """.formatted(TARGET_ID, targetUri));
        resources.put("pipeline.tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: keyless_pipeline
                source: %s
                serve:
                  from: %s
                  sync:
                    - id: out
                      source: %s%s
                """.formatted(SOURCE_ID, table, TARGET_ID, writeMode));
        return resources;
    }
}
