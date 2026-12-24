package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Updates;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.testsupport.DockerGate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.Test;

/** Two consumers of one capture must agree about retractions, including after a cold restart. */
class FilterRetractionRecoveryIT {
    private static final String SOURCE = "filter_src";
    private static final String TABLE = "orders";
    private static final String LIVE = "filter_live";
    private static final String REPLAY = "filter_replay";

    @Test
    void anUnavailableOldDocumentStopsLiveAndRetainedUpdatesBeforeAcknowledgement() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        String prefix = "filter_" + UUID.randomUUID().toString().replace("-", "");
        String source = prefix + "_src";
        String uri = SharedMongo.replicaSetUrl(source);
        try (var store = PreparedNativeStore.create().retainingConnectorDirectory();
             var client = MongoClients.create(uri);
             var cache = MongoClients.create(store.cacheUri());
             var documents = new NativeSrsDocuments(store)) {
            var db = client.getDatabase(source);
            db.runCommand(preImages("create", true));
            var orders = db.getCollection(TABLE);
            var live = client.getDatabase(prefix + LIVE).getCollection(TABLE);
            var replay = client.getDatabase(prefix + REPLAY).getCollection(TABLE);
            var events = cache.getDatabase(store.cacheDatabase()).getCollection("srs_events");
            orders.insertMany(List.of(new Document("_id", "legal"), active("full"), active("missing")));
            Consumer first;
            Consumer second;
            Document missing;
            try (var server = Tiers.IN_PROCESS.launch(store, store.connectorDirectory())) {
                var control = new ControlPlane(server.baseUrl());
                store.loginAndAwaitBusiness(control);
                configure(control, prefix, source, uri);
                first = start(control, documents, LIVE, live);
                second = start(control, documents, REPLAY, replay);
                assertThat(second.chain()).isEqualTo(first.chain());
                pauseReplay(control);
                var legal = update(orders, events, first, "legal", new Document("_id", "legal"), 0);
                first.confirm(control, 0, active("full"), active("missing"));
                var full = update(orders, events, first, "full", active("full"), 1);
                first.confirm(control, 1, active("missing"));
                assertThat(second.ack()).isLessThan(0);
                second.assertRows(active("full"), active("missing"));

                // Let the replay sink commit both controls before the next update can fail the job.
                control.lifecycle(REPLAY, LifecycleVerb.RESUME);
                second.confirm(control, 1, active("missing"));
                pauseReplay(control);
                db.runCommand(preImages("collMod", false));
                missing = update(orders, events, first, "missing", new Document(), 2);
                for (var event : List.of(full, missing)) {
                    assertThat(event.get("epoch")).isEqualTo(legal.get("epoch"));
                    assertThat(event.get("captureFence")).isNotNull().isEqualTo(legal.get("captureFence"));
                }
                first.assertStopped(control);
            }
            try (var server = Tiers.IN_PROCESS.launch(store, store.connectorDirectory())) {
                var control = new ControlPlane(server.baseUrl());
                store.loginAndAwaitBusiness(control);
                assertThat(events.find(new Document("_id", missing.get("_id"))).first()).isEqualTo(missing);
                first.assertBoundary();
                second.assertBoundary();
                control.lifecycle(REPLAY, LifecycleVerb.RESUME);
                second.assertStopped(control);
                first.assertBoundary();
            }
        }
    }

    private static Document preImages(String command, boolean enabled) {
        return new Document(command, TABLE)
                .append("changeStreamPreAndPostImages", new Document("enabled", enabled));
    }

    private static Document active(String id) {
        return new Document("_id", id).append("status", "active");
    }

    private static Document update(MongoCollection<Document> orders, MongoCollection<Document> events,
            Consumer consumer, String id, Document expectedBefore, long seq) {
        var key = new Document("_id", id);
        assertThat(orders.find(key).first()).isEqualTo("legal".equals(id) ? key : active(id));
        assertThat(orders.updateOne(key, Updates.set("status", "inactive")).getModifiedCount()).isOne();
        var query = new Document("_id.ring", SrsRingbuffer.ringName(consumer.chain(), TABLE)).append("_id.seq", seq);
        Await.until("retained update " + seq, () -> events.countDocuments(query) == 1, query::toJson);
        var event = events.find(query).first();
        assertThat(event).containsEntry("op", "u").containsEntry("before", expectedBefore)
                .containsEntry("after", key.append("status", "inactive"));
        assertThat(event.get("rowDelta", Document.class)).containsEntry("key", "_id")
                .containsEntry("set", List.of("status"));
        return event;
    }

    private static Consumer start(ControlPlane control, NativeSrsDocuments docs, String name,
            MongoCollection<Document> target) {
        control.lifecycle(name, LifecycleVerb.START);
        Await.until(name + " snapshot confirmed", () -> {
            var snapshot = control.snapshotTables(name).get(TABLE);
            return snapshot != null && snapshot.landed() && target.countDocuments() == 2;
        }, () -> control.logs(name));
        var id = docs.pipelineMembership(name, SOURCE).get("_id", Document.class);
        String chain = id.getString("chain");
        String member = id.getString("consumer");
        var generation = docs.consumerOffset(chain, member).get("stateGeneration", Number.class);
        var consumer = new Consumer(docs, name, target, chain, member, generation.longValue());
        consumer.assertRows(active("full"), active("missing"));
        return consumer;
    }

    private static void pauseReplay(ControlPlane control) {
        control.lifecycle(REPLAY, LifecycleVerb.PAUSE);
        Await.until("paused replay consumer", () -> control.state(REPLAY).orElse(null) == PipelineState.PAUSED,
                () -> control.logs(REPLAY));
    }

    private record Consumer(NativeSrsDocuments docs, String name, MongoCollection<Document> target,
                            String chain, String id, long generation) {
        long ack() {
            var offset = docs.consumerOffset(chain, id);
            assertThat(offset.get("stateGeneration", Number.class).longValue()).isEqualTo(generation);
            return offset.getList("ringDoneThrough", Document.class, List.of()).stream()
                    .filter(row -> TABLE.equals(row.getString("table")))
                    .mapToLong(row -> row.getLong("sequence")).findFirst().orElse(-1);
        }

        void assertRows(Document... rows) {
            assertThat(target.find().into(new ArrayList<>())).containsExactlyInAnyOrder(rows);
        }

        void confirm(ControlPlane control, long sequence, Document... rows) {
            Await.until(name + " confirmed " + sequence, () -> ack() == sequence, () -> control.logs(name));
            assertThat(control.state(name)).contains(PipelineState.RUNNING);
            assertRows(rows);
        }

        void assertBoundary() {
            assertThat(docs.pipelineMembership(name, SOURCE).get("_id", Document.class))
                    .containsEntry("chain", chain).containsEntry("consumer", id);
            assertThat(ack()).isEqualTo(1);
            assertRows(active("missing"));
        }

        void assertStopped(ControlPlane control) {
            Await.until(name + " rejected or acknowledged the missing image",
                    () -> control.state(name).orElse(null) == PipelineState.FAILED || ack() >= 2,
                    () -> control.logs(name));
            assertThat(control.state(name)).as("durable acknowledgement: %s", ack()).contains(PipelineState.FAILED);
            var failure = control.failure(name).orElseThrow();
            assertThat(failure.code()).isEqualTo("TS0450010");
            assertThat(failure.params()).containsEntry("fields", "status");
            assertBoundary();
        }
    }

    private static void configure(ControlPlane control, String prefix, String source, String uri) {
        control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
        var resources = new java.util.LinkedHashMap<String, String>();
        resources.put("source.tap.yml", """
                version: tapstate/v1
                kind: source
                id: filter_src
                connector: mongodb
                config: { uri: "%s", database: %s, preImage: true }
                mode: cdc
                tables: [orders]
                """.formatted(uri, source));
        control.apply(resources);
        control.discoverSchema(SOURCE, "mongodb", Map.of("uri", uri, "database", source, "preImage", true));
        for (String pipeline : List.of(LIVE, REPLAY)) {
            String database = prefix + pipeline;
            resources.put(pipeline + "-target.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: %s_target
                    connector: mongodb
                    config: { uri: "%s", database: %s }
                    """.formatted(pipeline, SharedMongo.replicaSetUrl(database), database));
            resources.put(pipeline + ".tap.yml", """
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: filter_src
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - { id: active_only, from: [orders], type: filter, expr: "has(after.status) && after.status == 'active'" }
                    serve:
                      from: active_only
                      sync:
                        - { source: %s_target, write_mode: upsert, execution: { parallelism: 1 } }
                    """.formatted(pipeline, pipeline));
        }
        control.apply(resources);
    }
}
