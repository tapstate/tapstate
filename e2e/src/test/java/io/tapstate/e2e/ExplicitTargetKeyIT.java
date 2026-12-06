package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.model.IndexOptions;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.IoError;
import io.tapstate.testsupport.DockerGate;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ExplicitTargetKeyIT {
    private static final String PIPELINE = "copy_by_order";
    private static final Duration BOUND = Duration.ofMinutes(2);

    @Test
    void anOrderedBusinessKeyMatchesExistingDocumentsThenMovesOnlyItsOwnTenant() throws Exception {
        verifyOrders(false);
    }

    @Test
    void aProjectedBusinessKeyFollowsFilterVisibilityAndSourceDeletes() throws Exception {
        verifyOrders(true);
    }

    private void verifyOrders(boolean project) throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb-atlas");
        String database = "orders_" + UUID.randomUUID().toString().replace("-", "");
        var mysql = SharedMySql.settings(database);
        try (var connection = SharedMySql.connect(mysql); Statement sql = connection.createStatement();
                var target = NetworkedMongo.start();
                var storage = PreparedNativeStore.create();
                var server = Tiers.REAL_PROCESS.launch(storage);
                var client = MongoClients.create(target.uriForThisHost(database))) {
            sql.execute("CREATE TABLE ORDERS (ID INT PRIMARY KEY, TENANT INT NOT NULL, ORDER_NO INT NOT NULL, "
                    + "VAL INT, UNIQUE KEY uq_order (TENANT, ORDER_NO))");
            sql.executeUpdate("INSERT INTO ORDERS VALUES (1, 10, 42, 11), (2, 20, 42, 22)");
            String key = project ? "NUMBER" : "ORDER_NO";
            var rows = client.getDatabase(database).getCollection("live_ORDERS");
            rows.createIndex(new Document("TENANT", 1).append(key, 1), new IndexOptions().unique(true));
            rows.createIndex(new Document("ID", 1), new IndexOptions().unique(true));
            rows.insertOne(order(key, "a", 101, 10, 42, 0));
            rows.insertOne(order(key, "b", 102, 20, 42, 0));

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
                    tables: [ORDERS]
                    """.formatted(JsonWriter.write(mysql)));
            workspace.put("target.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: order_destination
                    connector: mongodb-atlas
                    config: { isUri: true, uri: "%s" }
                    """.formatted(target.uriForThisHost(database)));
            control.apply(workspace);
            control.discoverSchema("mysql_orders", "mysql", mysql);
            String transforms = project ? """
                    transforms:
                      - { id: visible, from: ORDERS, type: filter, expr: "after.VAL >= 0" }
                      - { id: renamed, from: visible, type: map, fields: { NUMBER: $ORDER_NO } }
                    """ : "";
            workspace.put("orders.tap.yml", """
                    version: tapstate/v1
                    kind: pipeline
                    id: copy_by_order
                    source: [{id: mysql_orders, srs: false}]
                    %sserve:
                      from: %s
                      sync:
                        - source: order_destination
                          write_mode: upsert
                          rename: { prefix: live_ }
                          match_fields_by_table: { live_ORDERS: [TENANT, %s] }
                    """.formatted(transforms, project ? "renamed" : "ORDERS", key));
            control.apply(workspace);
            control.startAnswering(PIPELINE, "target-not-empty", "keep");
            Await.until("snapshot matches the existing tenant documents despite different source IDs", BOUND, () -> {
                assertThat(control.failure(PIPELINE)).isEmpty();
                return rows.countDocuments(order(key, "a", 1, 10, 42, 11)) == 1
                        && rows.countDocuments(order(key, "b", 2, 20, 42, 22)) == 1;
            }, () -> control.pipelineStatus(PIPELINE) + " " + rows.find().into(new ArrayList<>()));
            assertThat(rows.countDocuments()).isEqualTo(2);
            sql.executeUpdate("UPDATE ORDERS SET ORDER_NO=43, VAL=33 WHERE ID=1");
            sql.executeUpdate("INSERT INTO ORDERS VALUES (3, 10, 42, 44)");
            Await.until("in-place key change and reuse of the old key", BOUND, () -> {
                assertThat(control.failure(PIPELINE)).isEmpty();
                return rows.countDocuments(order(key, "a", 1, 10, 43, 33)) == 1
                        && rows.countDocuments(new Document("ID", 3).append("TENANT", 10).append(key, 42).append("VAL", 44)) == 1;
            }, () -> control.pipelineStatus(PIPELINE) + " " + rows.find().into(new ArrayList<>()));
            assertThat(rows.countDocuments()).isEqualTo(3);
            if (project) {
                sql.executeUpdate("UPDATE ORDERS SET VAL=-1 WHERE ID=3");
                Await.until("the row leaving the filter is deleted", BOUND, () -> {
                    assertThat(control.failure(PIPELINE)).isEmpty();
                    return rows.countDocuments(new Document("ID", 3)) == 0;
                }, () -> control.pipelineStatus(PIPELINE).toString());
                sql.executeUpdate("UPDATE ORDERS SET ORDER_NO=44, VAL=-2 WHERE ID=3");
                sql.executeUpdate("UPDATE ORDERS SET VAL=55 WHERE ID=3");
                Await.until("the row re-enters under its renamed key", BOUND, () -> {
                    assertThat(control.failure(PIPELINE)).isEmpty();
                    return rows.countDocuments(new Document("ID", 3).append(key, 44).append("VAL", 55)) == 1;
                }, () -> control.pipelineStatus(PIPELINE).toString());
            }
            sql.executeUpdate("DELETE FROM ORDERS WHERE ID=3");
            Await.until("delete by the complete business key", BOUND, () -> {
                assertThat(control.failure(PIPELINE)).isEmpty();
                return rows.countDocuments() == 2;
            }, () -> control.pipelineStatus(PIPELINE) + " " + rows.find().into(new ArrayList<>()));
            assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(
                    order(key, "a", 1, 10, 43, 33), order(key, "b", 2, 20, 42, 22));
            stopAndSettle(control);
            sql.executeUpdate("UPDATE ORDERS SET VAL=66 WHERE ID=1");
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Await.until("resume with the same ordered business key", BOUND, () -> {
                assertThat(control.failure(PIPELINE)).isEmpty();
                return rows.countDocuments(order(key, "a", 1, 10, 43, 66)) == 1;
            }, () -> control.pipelineStatus(PIPELINE) + " " + rows.find().into(new ArrayList<>()));
            assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(
                    order(key, "a", 1, 10, 43, 66), order(key, "b", 2, 20, 42, 22));
            stopAndSettle(control);
            if (!project) {
                try (var cache = MongoClients.create(storage.cacheUri())) {
                    var receipts = cache.getDatabase(storage.cacheDatabase()).getCollection("sink_preparations");
                    var original = receipts.find().into(new ArrayList<>());
                    assertThat(original).singleElement().satisfies(receipt -> {
                        assertThat(receipt.getString("phase")).isEqualTo("READY");
                        assertThat(receipt.get("input", Document.class).getList("matchFields", String.class)).hasSize(2);
                    });
                    workspace.computeIfPresent("orders.tap.yml", (name, yaml) -> yaml.replace("[TENANT, ORDER_NO]", "[ID]"));
                    control.apply(workspace);
                    sql.executeUpdate("UPDATE ORDERS SET VAL=77 WHERE ID=1");
                    control.lifecycle(PIPELINE, LifecycleVerb.START);
                    Await.until("a different match key requires a verified cutoff", BOUND,
                            () -> control.failure(PIPELINE).isPresent(), () -> control.pipelineStatus(PIPELINE).toString());
                    assertThat(control.failure(PIPELINE).orElseThrow().code())
                            .isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED.code());
                    assertThat(receipts.find().into(new ArrayList<>())).isEqualTo(original);
                    assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(
                            order(key, "a", 1, 10, 43, 66), order(key, "b", 2, 20, 42, 22));
                }
            }
        }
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
