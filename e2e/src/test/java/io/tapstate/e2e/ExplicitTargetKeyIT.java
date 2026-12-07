package io.tapstate.e2e;

import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import io.tapstate.adapters.mongostore.MongoTargetCatalogProbe;
import io.tapstate.adapters.pdk.ConnectorError;
import io.tapstate.adapters.pdk.ConnectorIntrospector;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.PdkSinkPort;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.store.IoError;
import io.tapstate.testsupport.DockerGate;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExplicitTargetKeyIT {
    private static final String PIPELINE = "copy_by_order";
    private static final Duration BOUND = Duration.ofMinutes(2);

    private static PdkSinkPort atlasSink() throws Exception {
        RealConnectorGate.require("mongodb-atlas");
        var jars = List.of(ConnectorJars.pathFor("mongodb-atlas"));
        var info = new ConnectorIntrospector().introspect(jars);
        var ref = new ConnectorRef(jars, info.className(), info.pdkApiVersion(), null, info.spec());
        return new PdkSinkPort(id -> ref).withCatalogFallback(MongoTargetCatalogProbe::read);
    }

    static void dropDatabaseOrCollections(MongoClient client, String database) {
        MongoDatabase db = client.getDatabase(database);
        try {
            db.drop();
        } catch (MongoCommandException denied) {
            if (denied.getErrorCode() != 8000 && denied.getErrorCode() != 13) {
                throw denied;
            }
            for (String collection : db.listCollectionNames()) {
                if (!collection.startsWith("system.")) {
                    db.getCollection(collection).drop();
                }
            }
        }
    }

    @Test
    void movingAnAbsentOldKeyCannotInsertOrConfirmARow() throws Exception {
        DockerGate.require();
        String database = "move_" + UUID.randomUUID().toString().replace("-", "");
        verifyConditionalMoves(database, SharedMongo.replicaSetUrl(database));
    }

    static void verifyConditionalMoves(String database, String uri) throws Exception {
        var sink = atlasSink();
        var config = new SinkConfig("mongodb-atlas", Map.of("isUri", true, "uri", uri), WriteMode.UPSERT, DdlPolicy.FAIL);
        var target = new TargetTable("orders", List.of(
                new TargetField("tenant", "varchar", true, TapstateType.STRING),
                new TargetField("number", "bigint", true, TapstateType.INT64),
                new TargetField("amount", "bigint", false, TapstateType.INT64),
                new TargetField("reference", "varchar", false, TapstateType.STRING)), List.of(), null, List.of("tenant", "number"));
        long old = 9_007_199_254_740_993L;
        var change = Envelope.update(1, "input", Map.of("tenant", "A", "number", old),
                Map.of("tenant", "A", "number", old + 1, "amount", 27L, "reference", "first"), null);
        try (var client = MongoClients.create(uri);
                AutoCloseable cleanup = () -> dropDatabaseOrCollections(client, database)) {
            var rows = client.getDatabase(database).getCollection("orders");
            rows.createIndex(new Document("tenant", 1).append("number", 1), new IndexOptions().unique(true));
            var peer = new Document("_id", "peer").append("tenant", "B").append("number", old);
            rows.insertOne(peer);
            try (var writer = sink.openPrepared(config, Map.of("input", target))) {
                var missing = writer.write(List.of(change)).toCompletableFuture().get();
                assertThat(missing.acknowledgedRows()).isZero();
                assertThat(rows.find().into(new ArrayList<>())).containsExactly(peer);
                rows.insertOne(new Document("_id", "original").append("tenant", "A").append("number", old).append("stale", 1));
                var moved = writer.write(List.of(change.withRemoved(java.util.Set.of("stale")))).toCompletableFuture().get();
                assertThat(moved.acknowledgedRows()).isOne();
                var original = new Document("_id", "original").append("tenant", "A").append("number", old + 1)
                        .append("amount", 27L).append("reference", "first");
                assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(peer, original);
                rows.createIndex(new Document("amount", 1), new IndexOptions().unique(true));
                rows.createIndex(new Document("reference", 1), new IndexOptions().unique(true));
                var occupied = new Document("_id", "occupied").append("tenant", "A").append("number", old + 2)
                        .append("amount", 99L).append("reference", "taken");
                rows.insertOne(occupied);
                // Each attempted move violates exactly one index, with all other values free.
                for (var conflicting : List.of(
                        Map.<String, Object>of("tenant", "A", "number", old + 2, "amount", 88L, "reference", "free"),
                        Map.<String, Object>of("tenant", "A", "number", old + 3, "amount", 99L, "reference", "free"),
                        Map.<String, Object>of("tenant", "A", "number", old + 3, "amount", 88L, "reference", "taken"))) {
                    var conflict = Envelope.update(2, "input", change.after(), conflicting, null);
                    assertThatThrownBy(() -> writer.write(List.of(conflict)).toCompletableFuture().get())
                            .hasCauseInstanceOf(TapstateException.class).hasStackTraceContaining("11000");
                    assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(peer, original, occupied);
                }
            }
        }
    }

    @Test
    void anExistingUniqueIndexCanStillContainTheWrongBsonType() throws Exception {
        DockerGate.require();
        var sink = atlasSink();
        String database = "types_" + UUID.randomUUID().toString().replace("-", "");
        String uri = SharedMongo.replicaSetUrl(database);
        var config = new SinkConfig("mongodb-atlas", Map.of("isUri", true, "uri", uri), WriteMode.UPSERT, DdlPolicy.FAIL);
        var target = new TargetTable("orders", List.of(
                new TargetField("tenant", "varchar", true, TapstateType.STRING),
                new TargetField("number", "bigint", true, TapstateType.INT64)), List.of(), null, List.of("tenant", "number"));
        try (var client = MongoClients.create(uri);
                AutoCloseable cleanup = () -> dropDatabaseOrCollections(client, database)) {
            var rows = client.getDatabase(database).getCollection("orders");
            rows.createIndex(new Document("tenant", 1).append("number", 1), new IndexOptions().unique(true));
            rows.insertMany(List.of(new Document("tenant", "A").append("number", 42L),
                    new Document("tenant", "B").append("number", 42),
                    new Document("tenant", "A").append("number", "42")));
            Runnable verify = () -> sink.verifySelectedTables(config, Map.of("orders", target),
                    Map.of("orders", proof -> assertThat(proof.provesTableWideUniqueness()).isTrue()));
            assertThatThrownBy(verify::run).isInstanceOfSatisfying(TapstateException.class, failure ->
                    assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED));
            assertThat(rows.countDocuments()).isEqualTo(3);
            rows.deleteOne(new Document("number", "42"));
            verify.run();
            assertThat(rows.countDocuments()).isEqualTo(2);
        }
    }

    @Test
    void anOrderedBusinessKeyMatchesExistingDocumentsThenMovesOnlyItsOwnTenant() throws Exception {
        verifyOrders(false, false);
    }

    @Test
    void projectedBusinessAndPrimaryKeysFollowFilterVisibilityAndSourceDeletes() throws Exception {
        verifyOrders(true, false);
    }

    @Test
    void sharedCaptureCombinesAnOverrideAndADifferentDefaultAcrossRestart() throws Exception {
        verifyOrders(false, true);
    }

    @ParameterizedTest
    @CsvSource({"true,false", "false,true"})
    void stoppedOrdinarySelectionRebuildsEveryPreparationBeforeReadingNewRows(boolean project, boolean shared) throws Exception {
        verifyOrders(project, shared, Tiers.IN_PROCESS);
    }

    @Test void mixedCaptureSwitchesThePrivateWindowAndSharedSubscriptionTogether() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb-atlas");
        String database = "mixed_" + UUID.randomUUID().toString().replace("-", "");
        try (var target = NetworkedMongo.startWithTestCommands()) {
            verifyOrders(database, target.uriForThisHost(database), false, true, Tiers.IN_PROCESS, target, true);
        }
    }

    private void verifyOrders(boolean project, boolean shared) throws Exception {
        verifyOrders(project, shared, Tiers.REAL_PROCESS);
    }

    private void verifyOrders(boolean project, boolean shared, Tiers tier) throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb-atlas");
        String database = "orders_" + UUID.randomUUID().toString().replace("-", "");
        boolean interruptSwitch = tier == Tiers.IN_PROCESS;
        try (var target = interruptSwitch ? NetworkedMongo.startWithTestCommands() : NetworkedMongo.start()) {
            verifyOrders(database, target.uriForThisHost(database), project, shared, tier, interruptSwitch ? target : null, false);
        }
    }

    static void verifyOrders(String database, String targetUri, boolean project, boolean shared) throws Exception {
        verifyOrders(database, targetUri, project, shared, Tiers.REAL_PROCESS, null, false);
    }

    private static void verifyOrders(String database, String targetUri, boolean project, boolean shared, Tiers tier,
            NetworkedMongo isolatedStore, boolean mixed) throws Exception {
        var mysql = SharedMySql.settings(database);
        try (var connection = SharedMySql.connect(mysql); Statement sql = connection.createStatement();
                AutoCloseable dropSource = () -> sql.execute("DROP DATABASE `" + database + "`");
                var client = MongoClients.create(targetUri);
                AutoCloseable dropTarget = () -> dropDatabaseOrCollections(client, database);
                var storage = isolatedStore == null ? PreparedNativeStore.create() : PreparedNativeStore.createOn(isolatedStore);
                var server = tier.launch(storage)) {
            sql.execute("CREATE TABLE ORDERS (ID INT PRIMARY KEY, TENANT INT NOT NULL, ORDER_NO INT NOT NULL, "
                    + (project ? "ALT_NO INT NOT NULL DEFAULT 900, UNIQUE KEY uq_alt (TENANT, ALT_NO), " : "")
                    + "VAL INT, UNIQUE KEY uq_order (TENANT, ORDER_NO))");
            sql.executeUpdate("INSERT INTO ORDERS (ID, TENANT, ORDER_NO, VAL) VALUES (1, 10, 42, 11), (2, 20, 42, 22)");
            String key = project ? "NUMBER" : "ORDER_NO";
            var rows = client.getDatabase(database).getCollection("live_ORDERS");
            rows.createIndex(new Document("TENANT", 1).append(key, 1), new IndexOptions().unique(true));
            rows.createIndex(new Document("ID", 1), new IndexOptions().unique(true));
            if (project) rows.createIndex(new Document("TENANT", 1).append("VAL", 1), new IndexOptions().unique(true));
            rows.insertOne(order(key, "a", 101, 10, 42, 0));
            rows.insertOne(order(key, "b", 102, 20, 42, 0));

            var byId = client.getDatabase(database).getCollection("by_id_ORDERS");
            if (project) {
                byId.createIndex(new Document("ID", 1), new IndexOptions().unique(true));
                byId.insertOne(order(key, "original", 1, 10, 9, 0));
            }
            var returns = client.getDatabase(database).getCollection("live_RETURNS");
            if (shared) {
                sql.execute("CREATE TABLE RETURNS (ID INT PRIMARY KEY, REF_NO INT NOT NULL UNIQUE"
                        + (mixed ? ", VAL INT NOT NULL DEFAULT 0" : "") + ")");
                sql.executeUpdate("INSERT INTO RETURNS (ID, REF_NO) VALUES (7, 42)");
                returns.createIndex(new Document("REF_NO", 1), new IndexOptions().unique(true));
                returns.createIndex(new Document("ID", 1), new IndexOptions().unique(true));
                returns.insertOne(new Document("_id", "r").append("ID", 107L).append("REF_NO", 42L));
            }
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
            control.registerConnector("mongodb-atlas", ConnectorJars.bytesFor("mongodb-atlas"));
            var workspace = new LinkedHashMap<String, String>();
            workspace.put("source.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: mysql_orders
                    connector: mysql
                    config: %s
                    mode: cdc
                    tables: %s
                    """.formatted(JsonWriter.write(mysql), shared && !mixed ? "[ORDERS, RETURNS]" : "[ORDERS]"));
            if (mixed) {
                workspace.put("returns.tap.yml", workspace.get("source.tap.yml")
                        .replace("mysql_orders", "mysql_returns").replace("[ORDERS]", "[RETURNS]"));
            }
            workspace.put("target.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: order_destination
                    connector: mongodb-atlas
                    config: %s
                    """.formatted(JsonWriter.write(Map.of("isUri", true, "uri", targetUri))));
            control.apply(workspace);
            control.discoverSchema("mysql_orders", "mysql", mysql);
            if (mixed) control.discoverSchema("mysql_returns", "mysql", mysql);
            String transforms = project ? """
                    transforms:
                      - { id: visible, from: ORDERS, type: filter, expr: "after.VAL >= 0", execution: { parallelism: 4 } }
                      - { id: renamed, from: visible, type: map, fields: { NUMBER: $ORDER_NO, ALT_NO: false } }
                    """ : "";
            workspace.put("orders.tap.yml", """
                    version: tapstate/v1
                    kind: pipeline
                    id: copy_by_order
                    source: [{id: mysql_orders, srs: %s}]
                    %sserve:
                      from: %s
                      sync:
                        - source: order_destination
                          write_mode: upsert
                          rename: { prefix: live_ }
                          %smatch_fields_by_table: { live_ORDERS: [TENANT, %s] }
                    """.formatted(shared, transforms, shared ? "[ORDERS, RETURNS]" : project ? "renamed" : "ORDERS",
                            shared ? "match_fields: [REF_NO]\n      " : "", key));
            if (mixed) {
                workspace.compute("orders.tap.yml", (name, text) -> text
                        .replace("srs: true}]", "srs: true}, {id: mysql_returns, as: returns_input, srs: false}]")
                        .replace("from: [ORDERS, RETURNS]", "from: [mysql_orders.ORDERS, returns_input.RETURNS]"));
            }
            if (project) {
                workspace.merge("orders.tap.yml", """
                            - id: primary_copy
                              source: order_destination
                              rename: { prefix: by_id_ }
                              match_fields: [ID]
                        """, String::concat);
            }
            control.apply(workspace);
            if (isolatedStore != null) startKeepingBothTargets(control);
            else control.startAnswering(PIPELINE, "target-not-empty", "keep");
            Await.until("snapshot matches the existing tenant documents despite different source IDs", BOUND, () -> {
                assertThat(control.failure(PIPELINE)).isEmpty();
                return rows.countDocuments(order(key, "a", 1, 10, 42, 11)) == 1
                        && rows.countDocuments(order(key, "b", 2, 20, 42, 22)) == 1
                        && (!project || byId.countDocuments(order(key, "original", 1, 10, 42, 11)) == 1);
            }, () -> control.pipelineStatus(PIPELINE) + " " + rows.find().into(new ArrayList<>()));
            assertThat(rows.countDocuments()).isEqualTo(2);
            if (shared) {
                Await.until("default matches a pre-existing return despite a different primary key", BOUND,
                        () -> returns.countDocuments(new Document("_id", "r").append("ID", 7).append("REF_NO", 42)) == 1,
                        () -> control.pipelineStatus(PIPELINE) + " " + returns.find().into(new ArrayList<>()));
            }
            sql.executeUpdate("UPDATE ORDERS SET ORDER_NO=43, VAL=33 WHERE ID=1");
            sql.executeUpdate(project
                    ? "INSERT INTO ORDERS (ID, TENANT, ORDER_NO, VAL, ALT_NO) VALUES (3, 10, 42, 44, 901)"
                    : "INSERT INTO ORDERS VALUES (3, 10, 42, 44)");
            Await.until("in-place key change and reuse of the old key", BOUND, () -> {
                assertThat(control.failure(PIPELINE)).isEmpty();
                return rows.countDocuments(order(key, "a", 1, 10, 43, 33)) == 1
                        && rows.countDocuments(new Document("ID", 3).append("TENANT", 10).append(key, 42).append("VAL", 44)) == 1
                        && (!project || byId.countDocuments(order(key, "original", 1, 10, 43, 33)) == 1
                                && byId.countDocuments(new Document("ID", 3).append(key, 42)) == 1);
            }, () -> control.pipelineStatus(PIPELINE) + " " + rows.find().into(new ArrayList<>()));
            assertThat(rows.countDocuments()).isEqualTo(3);
            if (project) {
                sql.executeUpdate("UPDATE ORDERS SET VAL=-1 WHERE ID=3");
                Await.until("the row leaving the filter is deleted", BOUND, () -> {
                    assertThat(control.failure(PIPELINE)).isEmpty();
                    return rows.countDocuments(new Document("ID", 3)) == 0
                            && byId.countDocuments(new Document("ID", 3)) == 0;
                }, () -> control.pipelineStatus(PIPELINE).toString());
                sql.executeUpdate("UPDATE ORDERS SET ORDER_NO=44, VAL=-2 WHERE ID=3");
                sql.executeUpdate("UPDATE ORDERS SET VAL=55 WHERE ID=3");
                Await.until("the row re-enters under its renamed key", BOUND, () -> {
                    assertThat(control.failure(PIPELINE)).isEmpty();
                    var visible = new Document("ID", 3).append(key, 44).append("VAL", 55);
                    return rows.countDocuments(visible) == 1 && byId.countDocuments(visible) == 1;
                }, () -> control.pipelineStatus(PIPELINE).toString());
            }
            sql.executeUpdate("DELETE FROM ORDERS WHERE ID=3");
            Await.until("delete by the complete business key", BOUND, () -> {
                assertThat(control.failure(PIPELINE)).isEmpty();
                return rows.countDocuments() == 2 && (!project || byId.countDocuments() == 2);
            }, () -> control.pipelineStatus(PIPELINE) + " " + rows.find().into(new ArrayList<>()));
            assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(
                    order(key, "a", 1, 10, 43, 33), order(key, "b", 2, 20, 42, 22));
            stopAfterConfirmedMoves(control, storage);
            sql.executeUpdate("UPDATE ORDERS SET VAL=66 WHERE ID=1");
            if (server instanceof InProcessServer local) {
                if (mixed) {
                    // Both readers have positioned deliveries waiting at the stopped boundary.
                    sql.executeUpdate("UPDATE RETURNS SET VAL=71 WHERE ID=7");
                    workspace.compute("orders.tap.yml", (name, text) -> text.replace("[REF_NO]", "[ID]"));
                    control.apply(workspace);
                } else {
                    checkStoppedSyncPreparations(local, storage, control, workspace, shared, sql, shared ? rows : byId);
                }
                if (shared) verifySharedSwitch(storage, control, sql, rows, returns, mixed);
                else verifyPrivateSwitch(storage, control, workspace, sql, rows, byId);
                return;
            }
            if (shared) sql.executeUpdate("UPDATE RETURNS SET REF_NO=43 WHERE ID=7");
            if (project) {
                // Moving the same mapping to a shared definition preserves both match-key origins.
                workspace.put("mapping.tap.yml", """
                        version: tapstate/v1
                        kind: transform
                        id: order_number
                        type: map
                        fields: { NUMBER: $ORDER_NO, ALT_NO: false }
                        """);
                var pipeline = workspace.get("orders.tap.yml");
                var reused = pipeline.replace("type: map, fields: { NUMBER: $ORDER_NO, ALT_NO: false }", "use: order_number");
                assertThat(reused).contains("use: order_number");
                workspace.put("orders.tap.yml", reused);
                control.apply(workspace);
            }
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Await.until("resume with the same ordered business key", BOUND, () -> {
                assertThat(control.failure(PIPELINE)).isEmpty();
                return rows.countDocuments(order(key, "a", 1, 10, 43, 66)) == 1
                        && (!project || byId.countDocuments(order(key, "original", 1, 10, 43, 66)) == 1)
                        && (!shared || returns.countDocuments(new Document("_id", "r").append("REF_NO", 43)) == 1);
            }, () -> control.pipelineStatus(PIPELINE) + " " + rows.find().into(new ArrayList<>()));
            assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(
                    order(key, "a", 1, 10, 43, 66), order(key, "b", 2, 20, 42, 22));
            stopAfterConfirmedMoves(control, storage);
            if (shared) {
                assertThat(returns.find().into(new ArrayList<>())).containsExactly(
                        new Document("_id", "r").append("ID", 7L).append("REF_NO", 43L));
            }
            try (var cache = MongoClients.create(storage.cacheUri())) {
                var receipts = cache.getDatabase(storage.cacheDatabase()).getCollection("sink_preparations");
                var original = receipts.find().into(new ArrayList<>());
                assertThat(original).allSatisfy(receipt -> assertThat(receipt.getString("phase")).isEqualTo("READY"));
                assertThat(original).extracting(receipt ->
                        receipt.get("input", Document.class).getList("matchFields", String.class).size())
                        .containsExactlyInAnyOrderElementsOf(shared || project ? List.of(2, 1) : List.of(2));
                var progress = sourceProgress(storage, shared);
                assertThat(progress).isNotNull();
                if (project) assertThat(progress.get("cursor", Document.class).get("sinkAcked") != null)
                        .as("acknowledged position before the edit").isTrue();
                var originalPipeline = workspace.get("orders.tap.yml");
                var selection = shared ? "[REF_NO]" : "[TENANT, " + key + "]";
                workspace.put("orders.tap.yml", originalPipeline.replace(selection, "[ID]"));
                control.apply(workspace);
                var peer = project ? byId.find(new Document("ID", 2)).first() : null;
                if (project) {
                    assertThat(peer).isNotNull();
                    sql.executeUpdate("DELETE FROM ORDERS WHERE ID=1");
                } else {
                    sql.executeUpdate("UPDATE ORDERS SET VAL=77 WHERE ID=1");
                    if (!shared) sql.executeUpdate("UPDATE ORDERS SET ORDER_NO=46 WHERE ID=1");
                }
                if (shared) sql.executeUpdate("UPDATE RETURNS SET REF_NO=44 WHERE ID=7");
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("a different match key requires a verified cutoff", BOUND,
                        () -> control.failure(PIPELINE).isPresent(), () -> control.pipelineStatus(PIPELINE).toString());
                var failure = control.failure(PIPELINE).orElseThrow();
                assertThat(failure.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED.code());
                assertThat(failure.params()).containsEntry("pipeline", PIPELINE);
                if (project) assertThat(failure.params().get("table")).isIn("by_id_ORDERS", "live_ORDERS");
                else assertThat(failure.params()).containsEntry("table", shared ? "live_RETURNS" : "live_ORDERS");
                // Keep opaque source offsets out of assertion output.
                assertThat(progress.equals(sourceProgress(storage, shared)))
                        .as("original capture and writer progress").isTrue();
                assertThat(receipts.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(original);
                if (shared) assertThat(returns.find().into(new ArrayList<>())).containsExactly(
                        new Document("_id", "r").append("ID", 7L).append("REF_NO", 43L));
                assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(
                        order(key, "a", 1, 10, 43, 66), order(key, "b", 2, 20, 42, 22));
                if (project) assertThat(byId.find().into(new ArrayList<>())).containsExactlyInAnyOrder(
                        order(key, "original", 1, 10, 43, 66), peer);
                stopAndSettle(control);
                if (!shared && !project) sql.executeUpdate("UPDATE ORDERS SET ORDER_NO=43 WHERE ID=1");
                workspace.put("orders.tap.yml", originalPipeline);
                if (project) {
                    // The two projections have the same names, types and proven unique keys.
                    var mapping = workspace.get("mapping.tap.yml");
                    workspace.put("mapping.tap.yml", mapping.replace("NUMBER: $ORDER_NO, ALT_NO: false",
                            "NUMBER: $ALT_NO, ORDER_NO: false"));
                    control.apply(workspace);
                    control.lifecycle(PIPELINE, LifecycleVerb.START);
                    Await.until("changed key origins stop both writers before the pending delete", BOUND,
                            () -> control.failure(PIPELINE).isPresent() || byId.countDocuments(new Document("ID", 1)) == 0,
                            () -> control.pipelineStatus(PIPELINE).toString());
                    assertThat(control.failure(PIPELINE).orElseThrow().code())
                            .isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED.code());
                    assertThat(progress.equals(sourceProgress(storage, shared))).isTrue();
                    assertThat(receipts.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(original);
                    assertThat(rows.countDocuments(order(key, "a", 1, 10, 43, 66))).isOne();
                    assertThat(byId.countDocuments(order(key, "original", 1, 10, 43, 66))).isOne();
                    stopAndSettle(control);
                    workspace.put("mapping.tap.yml", mapping);
                }
                control.apply(workspace);
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                if (project) {
                    Await.until("both targets replay the pending delete after restoring the business key", BOUND, () -> {
                        assertThat(control.failure(PIPELINE)).isEmpty();
                        return rows.countDocuments() == 1 && byId.countDocuments() == 1;
                    }, () -> control.pipelineStatus(PIPELINE).toString());
                    stopAndSettle(control);
                    assertThat(rows.find().into(new ArrayList<>())).containsExactly(order(key, "b", 2, 20, 42, 22));
                    assertThat(byId.find().into(new ArrayList<>())).containsExactly(peer);
                    assertThat(receipts.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(original);
                    return;
                }
                Await.until("restore the original match fields and catch up without a new full load", BOUND,
                        () -> rows.countDocuments(order(key, "a", 1, 10, 43, 77)) == 1
                                && (!shared || returns.countDocuments(new Document("_id", "r").append("REF_NO", 44)) == 1),
                        () -> control.pipelineStatus(PIPELINE).toString());
                stopAndSettle(control);
                assertThat(receipts.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(original);
                if (shared) assertThat(returns.find().into(new ArrayList<>())).containsExactly(
                        new Document("_id", "r").append("ID", 7L).append("REF_NO", 44L));
                assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(
                        order(key, "a", 1, 10, 43, 77), order(key, "b", 2, 20, 42, 22));
                if (!shared) {
                    workspace.put("orders.tap.yml", originalPipeline.replace(
                            "match_fields_by_table: { live_ORDERS: [TENANT, ORDER_NO] }", ""));
                    control.apply(workspace);
                    var prior = NativePipelineScopes.current(storage, PIPELINE);
                    control.stop(PIPELINE, true);
                    NativePipelineScopes.awaitCleared(control, storage, prior, BOUND);
                    sql.executeUpdate("DELETE FROM ORDERS WHERE ID=2");
                    sql.executeUpdate("UPDATE ORDERS SET VAL=88 WHERE ID=1");
                    assertThat(rows.countDocuments()).isEqualTo(2);
                    control.startAnswering(PIPELINE, "target-not-empty", "keep");
                    Await.until("dropping the selection after reset cannot bypass the cutoff", BOUND,
                            () -> control.failure(PIPELINE).isPresent()
                                    || rows.countDocuments(new Document("ID", 1).append("VAL", 88)) > 0,
                            () -> control.pipelineStatus(PIPELINE).toString());
                    assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(
                            order(key, "a", 1, 10, 43, 77), order(key, "b", 2, 20, 42, 22));
                    assertThat(control.failure(PIPELINE).orElseThrow().code())
                            .isEqualTo("TS0360037");
                    stopAndSettle(control);
                    workspace.put("orders.tap.yml", originalPipeline.replace("[TENANT, ORDER_NO]", "[ID]"));
                    control.apply(workspace);
                    control.startAnswering(PIPELINE, "target-not-empty", "clear");
                    Await.until("an explicitly cleared full load replaces the previous matching scheme", BOUND, () -> {
                        assertThat(control.failure(PIPELINE)).isEmpty();
                        return rows.countDocuments() == 1
                                && rows.countDocuments(new Document("ID", 1).append("VAL", 88)) == 1;
                    }, () -> control.pipelineStatus(PIPELINE).toString());
                    var rebuiltId = rows.find().first().get("_id");
                    stopAndSettle(control);
                    sql.executeUpdate("UPDATE ORDERS SET VAL=99 WHERE ID=1");
                    control.lifecycle(PIPELINE, LifecycleVerb.START);
                    Await.until("the next start resumes without clearing the rebuilt document", BOUND, () -> {
                        assertThat(control.failure(PIPELINE)).isEmpty();
                        return rows.countDocuments(new Document("_id", rebuiltId).append("VAL", 99)) == 1;
                    }, () -> control.pipelineStatus(PIPELINE).toString());
                    assertThat(rows.countDocuments()).isOne();
                    stopAndSettle(control);
                }
            }
        }
    }

    private static void startKeepingBothTargets(ControlPlane control) {
        // Warm two pooled target data-browser instances before the 1.5s per-target start-check budget
        // so high-latency managed Atlas endpoints do not cancel cold connector opens on every retry.
        java.util.concurrent.CompletableFuture.allOf(
                java.util.concurrent.CompletableFuture.runAsync(() -> control.collections("order_destination")),
                java.util.concurrent.CompletableFuture.runAsync(() -> control.collections("order_destination"))).join();
        // A cold connector can time out for just one collection. Use the same complete report for both decisions.
        var lastFindings = new java.util.concurrent.atomic.AtomicReference<Object>();
        Await.until("both target collections are visible to the initial checks", BOUND, () -> {
            var report = control.startChecks(PIPELINE);
            lastFindings.set(report.get("findings"));
            var decisions = new ArrayList<Map<String, Object>>();
            for (var item : (List<?>) report.get("findings")) {
                if (item instanceof Map<?, ?> finding && "CONFIRM".equals(finding.get("behavior"))) {
                    assertThat(finding.get("check")).isEqualTo("target-not-empty");
                    decisions.add(Map.of("finding", finding.get("key"), "action", "keep"));
                }
            }
            if (decisions.size() != 2) return false;
            var answer = control.start(PIPELINE, decisions, (String) report.get("contentHash"));
            assertThat(answer.status()).as("start keeping both targets").isEqualTo(200);
            return true;
        }, () -> "expected keep decisions for both existing targets, last findings=" + lastFindings.get());
    }

    private static void checkStoppedSyncPreparations(InProcessServer server, PreparedNativeStore storage,
            ControlPlane control, Map<String, String> workspace, boolean shared, Statement sql, MongoCollection<Document> peer) throws Exception {
        var pipeline = workspace.get("orders.tap.yml");
        var intent = NativePipelineScopes.intent(storage, PIPELINE);
        var parser = new DslParser();
        try (var cache = MongoClients.create(storage.cacheUri())) {
            var db = cache.getDatabase(storage.cacheDatabase());
            var receipts = db.getCollection("sink_preparations");
            var frozen = receipts.find().into(new ArrayList<>());
            var position = sourceProgress(storage, shared);
            long epoch = db.getCollection("pipeline_state").find(new Document("_id", PIPELINE)).first().getLong("epoch");
            var original = server.stoppedSyncPreparations(intent, epoch, (PipelineResource) parser.parse(pipeline));
            assertThat(original).hasSize(2);
            var changed = shared ? "live_RETURNS" : "live_ORDERS";
            var selection = shared ? "[REF_NO]" : "[TENANT, NUMBER]";
            var edited = pipeline.replace(selection, "[ID]");
            var candidate = (PipelineResource) parser.parse(edited);
            var proposed = server.stoppedSyncPreparations(intent, epoch, candidate);
            assertThat(proposed).hasSize(2);
            for (var previous : original) {
                if (!changed.equals(previous.key().target())) {
                    assertThat(proposed).contains(previous);
                    continue;
                }
                var next = proposed.stream().filter(t -> t.key().equals(previous.key())).findFirst().orElseThrow();
                assertThat(next.matchFields()).containsExactly("ID");
                assertThat(next.modelHash()).isEqualTo(previous.modelHash());
                assertThat(next.matchOriginHash()).isNotNull().isNotEqualTo(previous.matchOriginHash());
            }
            if (shared) {
                var fallback = pipeline.replace("match_fields: [REF_NO]", "");
                var inferred = server.stoppedSyncPreparations(intent, epoch, (PipelineResource) parser.parse(fallback));
                assertThat(inferred.stream().filter(t -> changed.equals(t.key().target())).findFirst().orElseThrow()
                        .matchFields()).isEmpty();
            }
            if (!shared) {
                // Only live_ORDERS has a destination-only unique index on (TENANT, VAL).
                // The stopped source has VAL=66, while the last confirmed target still holds 33.
                assertThatThrownBy(() -> server.compareStoppedSyncRows(intent, epoch, candidate))
                        .isInstanceOfSatisfying(TapstateException.class, error -> {
                            assertThat(error.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED);
                            assertThat(error.args()).containsEntry("table", "live_ORDERS");
                        });
                sql.executeUpdate("UPDATE ORDERS SET VAL=33 WHERE ID=1");
                sql.executeUpdate("INSERT INTO ORDERS (ID, TENANT, ORDER_NO, VAL) VALUES (4, 30, 42, -1)");
            }
            var visible = shared ? Map.of("ORDERS", 2L, "RETURNS", 1L) : Map.of("ORDERS", 2L);
            assertThat(server.compareStoppedSyncRows(intent, epoch, candidate)).isEqualTo(visible);
            var defaults = pipeline.replaceAll("(?m)^ +match_fields.*\\R", "");
            assertThat(defaults).doesNotContain("match_fields");
            var inferred = (PipelineResource) parser.parse(defaults);
            assertThat(server.stoppedSyncPreparations(intent, epoch, inferred)).hasSize(2).allSatisfy(input -> {
                assertThat(input.matchFields()).isEmpty();
                assertThat(input.matchOriginHash()).isNull();
            });
            assertThat(server.compareStoppedSyncRows(intent, epoch, inferred)).isEqualTo(visible);
            String change = shared ? "UPDATE RETURNS SET REF_NO=%d WHERE ID=7" : "UPDATE ORDERS SET ORDER_NO=%d WHERE ID=1";
            sql.executeUpdate(change.formatted(55));
            try {
                assertThatThrownBy(() -> server.compareStoppedSyncRows(intent, epoch, candidate))
                        .isInstanceOfSatisfying(TapstateException.class, error -> {
                            assertThat(error.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED);
                            if (shared) assertThat(error.args()).containsEntry("table", changed);
                            else assertThat(error.args().get("table")).isIn(changed, "by_id_ORDERS");
                        });
            } finally {
                sql.executeUpdate(change.formatted(shared ? 42 : 43));
            }
            var row = peer.find(new Document("ID", 1)).first();
            var filter = new Document("_id", row.get("_id"));
            peer.updateOne(filter, new Document("$set", new Document("ID", 99)));
            try {
                assertThatThrownBy(() -> server.compareStoppedSyncRows(intent, epoch, candidate))
                        .isInstanceOfSatisfying(TapstateException.class, error -> {
                            assertThat(error.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED);
                            assertThat(error.args()).containsEntry("table", shared ? "live_ORDERS" : "by_id_ORDERS");
                        });
            } finally {
                peer.replaceOne(filter, row);
            }
            var moved = (PipelineResource) parser.parse(edited.replace("prefix: live_", "prefix: other_"));
            assertThatThrownBy(() -> server.stoppedSyncPreparations(intent, epoch, moved)).isInstanceOf(TapstateException.class);
            // Publication replaces the CONFIG definition. The original writer selection must still be provable.
            workspace.put("orders.tap.yml", edited);
            control.apply(workspace);
            var saved = NativePipelineScopes.intent(storage, PIPELINE);
            assertThat(server.stoppedSyncPreparations(saved, epoch, candidate)).isEqualTo(proposed);
            assertThat(server.compareStoppedSyncRows(saved, epoch, candidate)).isEqualTo(visible);
            if (!shared) {
                var changedFilter = edited.replace("after.VAL >= 0", "after.VAL >= 1");
                assertThat(changedFilter).isNotEqualTo(edited);
                workspace.put("orders.tap.yml", changedFilter);
                control.apply(workspace);
                var modified = NativePipelineScopes.intent(storage, PIPELINE);
                var modifiedPipeline = (PipelineResource) parser.parse(changedFilter);
                assertThatThrownBy(() -> server.stoppedSyncPreparations(modified, epoch, modifiedPipeline))
                        .isInstanceOf(TapstateException.class);
            }
            assertThat(receipts.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(frozen);
            assertThat(sourceProgress(storage, shared).equals(position)).isTrue();
        }
    }

    private static void interruptAndRetrySwitch(PreparedNativeStore storage, ControlPlane control, boolean shared,
            MongoCollection<Document> rows, MongoCollection<Document> peer, boolean firstNestSelection, Runnable verifyRollback) {
        try (var cache = MongoClients.create(storage.cacheUri())) {
            var database = cache.getDatabase(storage.cacheDatabase());
            var receipts = database.getCollection("sink_preparations");
            var before = receipts.find().into(new ArrayList<>());
            var position = sourceProgress(storage, shared);
            var claims = database.getCollection("workload_claims");
            var scope = new Document("pipelineScope.pipelineId", PIPELINE).append("sinkPreparations", new Document("$exists", true));
            var prior = claims.find(scope).first();
            var first = rows.find().into(new ArrayList<>());
            var second = peer.find().into(new ArrayList<>());
            var roots = database.getCollection("nest_state");
            var rootScope = new Document("_id.placement.scope.pipelineId", PIPELINE);
            var history = firstNestSelection ? roots.find(rootScope).into(new ArrayList<>()) : List.<Document>of();
            if (firstNestSelection) assertThat(history).isNotEmpty();
            // The window or membership has already been staged in the transaction when its first target write fails.
            var admin = cache.getDatabase("admin");
            var fault = new Document("configureFailPoint", "failCommand");
            var rule = new Document("failCommands", List.of("update"))
                    .append("namespace", receipts.getNamespace().getFullName()).append("errorCode", 13);
            var armed = admin.runCommand(new Document(fault).append("mode", "alwaysOn").append("data", rule));
            Document disabled;
            try {
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("the interrupted switch reports the target write failure", BOUND,
                        () -> control.failure(PIPELINE).isPresent(), () -> control.pipelineStatus(PIPELINE).toString());
                assertThat(control.failure(PIPELINE).orElseThrow().code()).isEqualTo(IoError.STORE_UNAVAILABLE.code());
            } finally {
                disabled = admin.runCommand(new Document(fault).append("mode", "off"));
            }
            assertThat(disabled.get("count", Number.class).longValue()).isGreaterThan(armed.get("count", Number.class).longValue());
            stopAndSettle(control);
            var interrupted = claims.find(scope).first();
            assertThat(interrupted.getLong("executionGeneration")).isGreaterThan(prior.getLong("executionGeneration"));
            assertThat(interrupted.get("sinkPreparations")).isEqualTo(prior.get("sinkPreparations"));
            assertThat(interrupted.get("pipelineSources")).isEqualTo(prior.get("pipelineSources"));
            assertThat(receipts.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(before);
            assertThat(position.equals(sourceProgress(storage, shared))).as("old window and writer confirmations").isTrue();
            verifyRollback.run();
            assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(first);
            assertThat(peer.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(second);
            if (firstNestSelection) {
                assertThat(roots.find(rootScope).into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(history);
            }
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            if (firstNestSelection) {
                Await.until("first selection commits the root history with both targets", BOUND, () -> {
                    assertThat(control.failure(PIPELINE)).isEmpty();
                    var batch = receipts.find().into(new ArrayList<>());
                    return batch.size() == 2 && batch.stream().noneMatch(before::contains)
                            && batch.stream().allMatch(r -> "READY".equals(r.getString("phase")))
                            && roots.find(rootScope).into(new ArrayList<>()).stream().anyMatch(r -> !history.contains(r));
                }, () -> control.pipelineStatus(PIPELINE).toString());
                return;
            }
            Await.until("only the selected table changes its match fields", BOUND, () -> {
                assertThat(control.failure(PIPELINE)).isEmpty();
                var batch = receipts.find().into(new ArrayList<>());
                return batch.size() == 2 && batch.stream().allMatch(r -> "READY".equals(r.getString("phase")))
                        && batch.stream().filter(before::contains).count() == 1
                        && batch.stream().filter(r -> !before.contains(r)).allMatch(r ->
                                r.get("input", Document.class).getList("matchFields", String.class).size() == 1);
            }, () -> control.pipelineStatus(PIPELINE).toString());
        }
    }

    private static void verifySharedSwitch(PreparedNativeStore storage, ControlPlane control, Statement sql,
            MongoCollection<Document> rows, MongoCollection<Document> returns, boolean mixed) throws Exception {
        if (mixed) {
            try (var documents = new NativeSrsDocuments(storage)) {
                var direct = documents.directChannel(PIPELINE, "returns_input");
                var member = documents.pipelineMembership(PIPELINE, "mysql_orders");
                assertThat(direct).isNotNull();
                assertThat(member).isNotNull();
                interruptAndRetrySwitch(storage, control, true, rows, returns, false, () -> {
                    assertThat(documents.directChannel(PIPELINE, "returns_input")).isEqualTo(direct);
                    assertThat(documents.pipelineMembership(PIPELINE, "mysql_orders")).isEqualTo(member);
                });
                assertThat(documents.directChannel(PIPELINE, "returns_input")).isNotEqualTo(direct);
                assertThat(documents.pipelineMembership(PIPELINE, "mysql_orders")).isNotEqualTo(member);
                Await.until("the private reader delivers the held row after both switches commit", BOUND, () -> {
                    assertThat(control.failure(PIPELINE)).isEmpty();
                    return returns.countDocuments(new Document("_id", "r").append("VAL", 71)) == 1;
                }, () -> control.pipelineStatus(PIPELINE).toString());
            }
        } else {
            interruptAndRetrySwitch(storage, control, true, rows, returns, false, () -> {});
        }
        sql.executeUpdate("UPDATE RETURNS SET REF_NO=46 WHERE ID=7");
        Await.until("the unchanged table catches up and the switched table keeps its document", BOUND, () -> {
            assertThat(control.failure(PIPELINE)).isEmpty();
            return rows.countDocuments() == 2 && returns.countDocuments() == 1
                    && rows.countDocuments(order("ORDER_NO", "a", 1, 10, 43, 66)) == 1
                    && returns.countDocuments(new Document("_id", "r").append("ID", 7).append("REF_NO", 46)) == 1;
        }, () -> control.pipelineStatus(PIPELINE).toString());
        stopAfterConfirmedMoves(control, storage);
        sql.executeUpdate("DELETE FROM RETURNS WHERE ID=7");
        control.lifecycle(PIPELINE, LifecycleVerb.START);
        Await.until("the shared subscriber resumes and deletes using ID", BOUND, () -> {
            assertThat(control.failure(PIPELINE)).isEmpty();
            return returns.countDocuments() == 0 && rows.countDocuments() == 2;
        }, () -> control.pipelineStatus(PIPELINE).toString());
        stopAndSettle(control);
    }

    private static void verifyPrivateSwitch(PreparedNativeStore storage, ControlPlane control,
            Map<String, String> workspace, Statement sql, MongoCollection<Document> rows, MongoCollection<Document> peer)
            throws Exception {
        workspace.compute("orders.tap.yml", (name, text) -> text.replace("after.VAL >= 1", "after.VAL >= 0"));
        control.apply(workspace);
        interruptAndRetrySwitch(storage, control, false, rows, peer, false, () -> {});
        sql.executeUpdate("UPDATE ORDERS SET ORDER_NO=45, VAL=88 WHERE ID=1");
        Await.until("both original documents follow the new match key", BOUND, () -> {
            assertThat(control.failure(PIPELINE)).isEmpty();
            return rows.countDocuments() == 2 && peer.countDocuments() == 2
                    && rows.countDocuments(order("NUMBER", "a", 1, 10, 45, 88)) == 1
                    && peer.countDocuments(order("NUMBER", "original", 1, 10, 45, 88)) == 1;
        }, () -> control.pipelineStatus(PIPELINE).toString());
        stopAndSettle(control);
        sql.executeUpdate("UPDATE ORDERS SET VAL=89 WHERE ID=1");
        control.lifecycle(PIPELINE, LifecycleVerb.START);
        Await.until("a normal restart retains the switched key", BOUND, () -> {
            assertThat(control.failure(PIPELINE)).isEmpty();
            return rows.countDocuments(order("NUMBER", "a", 1, 10, 45, 89)) == 1
                    && peer.countDocuments(order("NUMBER", "original", 1, 10, 45, 89)) == 1;
        }, () -> control.pipelineStatus(PIPELINE).toString());
        stopAndSettle(control);
    }

    private static Document sourceProgress(PreparedNativeStore storage, boolean shared) {
        try (var documents = new NativeSrsDocuments(storage)) {
            if (!shared) return documents.directChannel(PIPELINE, "mysql_orders");
            var member = documents.pipelineMembership(PIPELINE, "mysql_orders");
            assertThat(member).isNotNull();
            var key = member.get("_id", Document.class);
            return documents.consumerOffset(key.getString("chain"), key.getString("consumer"));
        }
    }

    // Target visibility precedes durable source and writer confirmations. A planned
    // restart must not race the separate recovery guard for interrupted key moves.
    private static void stopAfterConfirmedMoves(ControlPlane control, PreparedNativeStore storage) {
        try (var config = MongoClients.create(storage.configurationUri())) {
            var windows = config.getDatabase(storage.configurationDatabase()).getCollection("pipeline_key_move_windows");
            var filter = new Document("_id", PIPELINE);
            Await.until("all key moves are durably confirmed before planned stop", BOUND, () -> {
                assertThat(control.failure(PIPELINE)).isEmpty();
                return windows.countDocuments(filter) == 0;
            }, () -> control.pipelineStatus(PIPELINE).toString());
        }
        stopAndSettle(control);
    }

    private static void stopAndSettle(ControlPlane control) {
        control.stop(PIPELINE, false);
        Await.until("stop with retained state", BOUND,
                () -> control.state(PIPELINE).filter(PipelineState.STOPPED::equals).isPresent(),
                () -> control.pipelineStatus(PIPELINE).toString());
    }

    private static Document order(String key, String documentId, long id, long tenant, long number, long value) {
        return new Document("_id", documentId).append("ID", id).append("TENANT", tenant)
                .append(key, number).append("VAL", value);
    }
}
