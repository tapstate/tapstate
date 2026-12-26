package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary MongoDB values can widen sampled metadata without changing the collection's structure. */
class MongoSampledStringWidthRestartIT {
    private static final String SOURCE = "width_source";
    private static final String PIPELINE = "width_restart";
    private static final String TABLE = "orders";

    @Test
    void longerSampledStringsDoNotBlockRestartWithTheRetainedModelAndCheckpoint() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var mongo = mongo()) {
            String sourceUri = mongo.getReplicaSetUrl("sampled_width_source");
            String targetUri = mongo.getReplicaSetUrl("sampled_width_target");
            try (var storage = PreparedNativeStore.createOn(mongo).retainingConnectorDirectory();
                    var sourceClient = MongoClients.create(sourceUri);
                    var targetClient = MongoClients.create(targetUri);
                    var cacheClient = MongoClients.create(storage.cacheUri())) {
                var source = sourceClient.getDatabase("sampled_width_source").getCollection(TABLE);
                var target = targetClient.getDatabase("sampled_width_target").getCollection(TABLE);
                var cache = cacheClient.getDatabase(storage.cacheDatabase());
                source.insertOne(new Document("_id", 1).append("name", "a"));
                try (var first = InProcessServer.startPrepared(storage)) {
                    var control = new ControlPlane(first.baseUrl());
                    storage.loginAndAwaitBusiness(control);
                    control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                    control.apply(workspace(sourceUri, targetUri));
                    control.discoverSchema(SOURCE, "mongodb", Map.of("uri", sourceUri, "database", "sampled_width_source"));
                    control.lifecycle(PIPELINE, LifecycleVerb.START);
                    Await.until("the short snapshot value to reach the target",
                            () -> target.countDocuments(new Document("_id", 1).append("name", "a")) == 1,
                            () -> "state=" + control.state(PIPELINE) + ", failure=" + control.failure(PIPELINE));
                    Await.until("the initial snapshot to land",
                            () -> control.snapshotTables(PIPELINE).get(TABLE) != null
                                    && control.snapshotTables(PIPELINE).get(TABLE).landed(),
                            () -> "snapshot=" + control.snapshotTables(PIPELINE));
                    source.insertOne(new Document("_id", 2).append("name", "b"));
                    Await.until("a short CDC value to reach the target",
                            () -> target.countDocuments(new Document("_id", 2).append("name", "b")) == 1,
                            () -> "state=" + control.state(PIPELINE) + ", failure=" + control.failure(PIPELINE));
                }

                var models = SystemCollections.SRS_MODELS.on(cache);
                List<Document> retained = models.find(new Document("_id.table", TABLE)).into(new ArrayList<>());
                assertThat(retained).as("the original model remains in storage after service shutdown").hasSize(1);
                Document savedSchema = retained.getFirst().get("schema", Document.class);
                Document chain = SystemCollections.SRS_CHAINS.on(cache).find().first();
                assertThat(chain).isNotNull();
                Document checkpoint = chain.get("checkpoint", Document.class);
                assertThat(checkpoint).as("restart retains the original capture checkpoint").isNotNull();
                assertThat(checkpoint.getList("tables", Document.class)).singleElement()
                        .satisfies(at -> assertThat(at).containsEntry("model",retained.getFirst().get("_id")));
                assertThat(checkpoint.getString("token")).isNotBlank();

                String longer = "x".repeat(4096);
                source.insertOne(new Document("_id", 3).append("name", longer));
                try (var second = InProcessServer.startPrepared(storage)) {
                    var control = new ControlPlane(second.baseUrl());
                    storage.loginAndAwaitBusiness(control);
                    control.discoverSchema(SOURCE, "mongodb", Map.of("uri", sourceUri, "database", "sampled_width_source"));
                    Document freshSchema = discoveredTable(cache);
                    Document savedName = field(savedSchema, "name");
                    Document freshName = field(freshSchema, "name");
                    long savedWidth = savedName.get("stringType", Document.class).getLong("bytes");
                    long freshWidth = freshName.get("stringType", Document.class).getLong("bytes");
                    assertThat(freshWidth).as("ordinary values increased the connector's sampled string width").isGreaterThan(savedWidth);
                    // The connector reports the sampled width in both its native spelling and string descriptor.
                    assertThat(savedName.getString("type")).isEqualTo("STRING(" + savedWidth + ")");
                    assertThat(freshName.getString("type")).isEqualTo("STRING(" + freshWidth + ")");
                    // Remove only those two width observations to compare every other structural attribute.
                    Document comparable = Document.parse(freshSchema.toJson());
                    field(comparable, "name").get("stringType", Document.class).put("bytes", savedWidth);
                    field(comparable, "name").put("type", savedName.getString("type"));
                    assertThat(comparable.getList("fields", Document.class)).containsExactlyInAnyOrderElementsOf(savedSchema.getList("fields", Document.class));
                    assertThat(comparable).containsEntry("primaryKey",savedSchema.get("primaryKey"));
                    assertThat(comparable).containsEntry("indexes",savedSchema.get("indexes"));
                    for (Document model : retained) {
                        assertThat(models.find(new Document("_id", model.get("_id"))).first())
                                .as("restart has not lost or replaced the retained model").isEqualTo(model);
                    }

                    Await.until("restart to deliver the longer value or report its refusal",
                            () -> target.countDocuments(new Document("_id", 3).append("name", longer)) == 1
                                    || control.state(PIPELINE).filter(PipelineState.FAILED::equals).isPresent(),
                            () -> "state=" + control.state(PIPELINE) + ", failure=" + control.failure(PIPELINE));
                    assertThat(control.failure(PIPELINE))
                            .as("only sampled string width changed; saved=%s, fresh=%s, checkpoint=%s", savedName, freshName, checkpoint)
                            .isEmpty();
                    assertThat(target.countDocuments(new Document("_id", 3).append("name", longer)))
                            .as("the retained-state restart delivers the document inserted while stopped").isEqualTo(1);
                }
            }
        }
    }

    @Test
    void oneSmallTableStreamsWhenOtherSelectedModelsExceedOneMiBTogether() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var mongo = mongo();
                var storage = PreparedNativeStore.createOn(mongo).retainingConnectorDirectory();
                var client = MongoClients.create(mongo.getReplicaSetUrl());
                var cacheClient = MongoClients.create(storage.cacheUri())) {
            var source = client.getDatabase("sampled_width_source");
            var target = client.getDatabase("sampled_width_target").getCollection(TABLE);
            var models = SystemCollections.SRS_MODELS.on(cacheClient.getDatabase(storage.cacheDatabase()));
            var wide = new Document("_id", 1);
            for (int i = 0; i < 128; i++) wide.append("field" + i + "x".repeat(2200), i);
            var tables = List.of("wide1", "wide2", "wide3", "wide4");
            tables.forEach(name -> source.getCollection(name).insertOne(new Document(wide)));
            var orders = source.getCollection(TABLE);
            orders.insertOne(new Document("_id", 1).append("name", "snapshot"));
            String uri = mongo.getReplicaSetUrl(source.getName());
            var files = new java.util.HashMap<>(workspace(uri, mongo.getReplicaSetUrl("sampled_width_target")));
            files.compute("source.tap.yml", (name, yaml) -> yaml.replace("[orders]", "[orders, wide1, wide2, wide3, wide4]") + "srs: { enabled: true }\n");
            try (var server = InProcessServer.startPrepared(storage)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                control.apply(files);
                control.discoverSchema(SOURCE, "mongodb", Map.of("uri", uri, "database", source.getName()));
                Await.until("all selected peers to publish before starting the small table",
                        () -> models.countDocuments(new Document("_id.table", new Document("$in", tables))) >= tables.size(),
                        () -> "models=" + models.countDocuments() + ", source=" + control.srsDetails(SOURCE, ""));
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("the small table snapshot with wide peers",
                        () -> target.countDocuments(new Document("_id", 1).append("name", "snapshot")) == 1,
                        () -> "models=" + models.countDocuments() + ", failure=" + control.failure(PIPELINE));
                var active = models.find(new Document("_id.table", TABLE)).first();
                assertThat(active).isNotNull();
                var chain = active.get("_id", Document.class).getString("chain");
                long bytes = 0;
                for (var body : models.find(new Document("_id.chain", chain)))
                    bytes += body.toJson().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
                assertThat(bytes).isGreaterThan(1_048_576);
                orders.insertOne(new Document("_id", 2).append("name", "cdc"));
                Await.until("the committed change after the small table snapshot",
                        () -> target.countDocuments(new Document("_id", 2).append("name", "cdc")) == 1,
                        () -> "state=" + control.state(PIPELINE) + ", failure=" + control.failure(PIPELINE));
                assertThat(target.countDocuments()).isEqualTo(2);
            }
        }
    }

    @Test void sharedSnapshotAndTailDeliverEveryWideField() {
        wideRows(true, "snapshot_and_cdc", 980, "\u20ac".repeat(745));
    }

    @Test void directSnapshotAndTailDeliverEveryWideField() {
        wideRows(false, "snapshot_and_cdc", 1024, "x".repeat(2200));
    }

    @Test void directBoundedLoadCompletesWithTheWideModel() {
        wideRows(false, "snapshot_only", 1024, "x".repeat(2200));
    }

    @Test void directTailSkipsTheSeedAndDeliversEveryWideField() {
        wideRows(false, "cdc_only", 980, "\u20ac".repeat(745));
    }

    private static void wideRows(boolean shared, String mode, int fields, String suffix) {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var mongo = mongo();
                var storage = PreparedNativeStore.createOn(mongo).retainingConnectorDirectory();
                var client = MongoClients.create(mongo.getReplicaSetUrl());
                var cache = MongoClients.create(storage.cacheUri())) {
            var database = client.getDatabase("sampled_width_source");
            var source = database.getCollection(TABLE);
            var target = client.getDatabase("sampled_width_target").getCollection(TABLE);
            var state = cache.getDatabase(storage.cacheDatabase());
            var models = SystemCollections.SRS_MODELS.on(state);
            var wide = new Document("_id", 1).append("name", "snapshot");
            for (int i = 0; i < fields; i++) wide.append("field" + i + suffix, i);
            source.insertOne(wide);
            String uri = mongo.getReplicaSetUrl(database.getName());
            var files = new java.util.HashMap<>(workspace(uri, mongo.getReplicaSetUrl("sampled_width_target")));
            files.compute("pipeline.tap.yml", (name, yaml) -> yaml.replace("snapshot_and_cdc", mode));
            files.compute("source.tap.yml", (name, yaml) -> yaml + "srs: { enabled: " + shared + " }\n");
            if (!shared && !mode.equals("snapshot_only")) files.compute("pipeline.tap.yml", (name, yaml) ->
                    yaml.replace("source: width_source", "source: [{ id: width_source, srs: false }]"));
            try (var server = InProcessServer.startPrepared(storage)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                control.apply(files);
                control.discoverSchema(SOURCE, "mongodb", Map.of("uri", uri, "database", database.getName()));
                if (shared) {
                    Await.until("the shared model to publish", () -> models.countDocuments() > 0,
                            () -> control.srsDetails(SOURCE, "").toString());
                }
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                boolean bounded = mode.equals("snapshot_only");
                boolean tail = mode.equals("cdc_only");
                var expected = bounded ? PipelineState.COMPLETED : PipelineState.RUNNING;
                Await.until("the wide pipeline to start or finish", () -> control.state(PIPELINE)
                                .filter(value -> value == expected || value == PipelineState.FAILED).isPresent(),
                        () -> "state=" + control.state(PIPELINE) + ", failure=" + control.failure(PIPELINE));
                assertThat(control.failure(PIPELINE)).isEmpty();
                assertThat(control.state(PIPELINE)).contains(expected);
                if (!tail) checkWideRow(target, 1, "snapshot", fields, suffix);
                if (!bounded) {
                    source.insertOne(new Document(wide).append("_id", 2).append("name", "cdc"));
                    checkWideRow(target, 2, "cdc", fields, suffix);
                    if (!shared) {
                        var offsets = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(state);
                        var settled = new Document("_id.scope.pipelineId", PIPELINE)
                                .append("current.settledThrough", new Document("$gt", 0));
                        Await.until("the direct channel to acknowledge the change",
                                () -> offsets.countDocuments(settled) == 1,
                                () -> "direct channels=" + offsets.countDocuments());
                    }
                    control.stop(PIPELINE, false);
                    Await.until("the wide pipeline to stop", () -> control.state(PIPELINE)
                                    .filter(PipelineState.STOPPED::equals).isPresent(),
                            () -> "state=" + control.state(PIPELINE));
                }
                assertThat(target.countDocuments()).isEqualTo(tail || bounded ? 1 : 2);
                if (shared) assertThat(models.countDocuments(new Document("_id.table", TABLE))).isPositive();
                if (shared || bounded) assertThat(SystemCollections.DIRECT_CHANNEL_OFFSETS.on(state)
                        .countDocuments(new Document("_id.scope.pipelineId", PIPELINE))).isZero();
                var receipt = SystemCollections.CACHE_SINK_PREPARATIONS.on(state).find().first();
                assertThat(receipt).isNotNull();
                var canonical = receipt.get("targetModel", Document.class).get("canonical", org.bson.types.Binary.class);
                assertThat(canonical.getData().length).isGreaterThan(1_048_576);
            }
        }
    }

    private static void checkWideRow(com.mongodb.client.MongoCollection<Document> target, int id,
            String phase, int fields, String suffix) {
        var query = new Document("_id", id).append("name", phase);
        Await.until("the wide " + phase + " row", () -> target.countDocuments(query) == 1,
                () -> "rows=" + target.countDocuments());
        var delivered = target.find(query).first();
        assertThat(delivered).isNotNull();
        for (int i = 0; i < fields; i++) assertThat(delivered.get("field" + i + suffix)).isEqualTo((long) i);
    }

    private static MongoDBContainer mongo() {
        var mongo = new MongoDBContainer(DockerImageName.parse(System.getProperty("tapstate.e2e.mongo-image", "mongo:7.0")))
                .withTmpFs(Map.of("/data/db", "rw,size=1g", "/data/configdb", "rw,size=16m"));
        String owner = System.getProperty("tapstate.e2e.resource-owner");
        if (owner != null && !owner.isBlank()) {
            mongo.withLabel(System.getProperty("tapstate.e2e.resource-owner-label", "io.tapstate.e2e.resource-owner"), owner);
        }
        mongo.start();
        return mongo;
    }

    private static Document discoveredTable(MongoDatabase cache) {
        var schemas = SystemCollections.CACHE_SOURCE_SCHEMAS.on(cache);
        Document envelope = schemas.find(new Document("_id", SOURCE)).first();
        assertThat(envelope).isNotNull();
        Document table = schemas.find(new Document("generation", envelope.get("generation"))
                .append("cacheScope", envelope.get("cacheScope")).append("name", TABLE)).first();
        assertThat(table).isNotNull();
        return table;
    }

    private static Document field(Document table, String name) {
        return table.getList("fields", Document.class).stream()
                .filter(field -> name.equals(field.getString("name"))).findFirst().orElseThrow();
    }

    private static Map<String, String> workspace(String sourceUri, String targetUri) {
        return Map.of("source.tap.yml", """
                version: tapstate/v1
                kind: source
                id: width_source
                connector: mongodb
                config: { uri: "%s", database: sampled_width_source }
                mode: cdc
                tables: [orders]
                """.formatted(sourceUri), "target.tap.yml", """
                version: tapstate/v1
                kind: source
                id: width_target
                connector: mongodb
                config: { uri: "%s", database: sampled_width_target }
                """.formatted(targetUri), "pipeline.tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: width_restart
                source: width_source
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - { id: all_rows, from: [orders], type: filter, expr: "true" }
                serve:
                  from: all_rows
                  sync:
                    - source: width_target
                """);
    }
}
