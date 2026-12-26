package io.tapstate.e2e;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.TableSnapshot;
import io.tapstate.testsupport.DockerGate;
import org.bson.Document;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.tapstate.e2e.McpOnlineControlIT.*;
import static org.assertj.core.api.Assertions.assertThat;

/** Each invocation owns a source schema, an installation, a target database and an attempt ledger. */
final class NestRelationFixture implements AutoCloseable {
    private static final Path EXAMPLES = Path.of(System.getProperty("tapstate.e2e.nest-examples"));
    private final String database = "relation_" + UUID.randomUUID().toString().replace("-", "");
    private final Tiers tier;
    private final Path ledger;
    private final Map<String, Object> mysql;
    private final PreparedNativeStore storage;
    private final MongoClient client;
    private final NativeSrsDocuments positions;
    private ServerHandle server;
    private TwoMemberCluster cluster;
    private String chain;
    private String consumer;
    private PipelineIntentScope scope;
    private List<String> inputs;
    private int observed;
    private String pipeline;
    private String root;
    ControlPlane control;

    NestRelationFixture(Tiers tier, Path directory) {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
        this.tier = tier;
        ledger = directory.resolve("writes");
        mysql = SharedMySql.settings(database);
        storage = PreparedNativeStore.create().retainingConnectorDirectory();
        client = MongoClients.create(storage.cacheUri());
        positions = new NativeSrsDocuments(storage);
    }

    static String example(String name) throws IOException {
        return Files.readString(EXAMPLES.resolve("pipeline/" + name + ".tap.yml"));
    }

    void seed() throws Exception {
        for (String statement : Files.readString(EXAMPLES.resolve("seed.sql")).split(";")) {
            if (!statement.isBlank()) sql(statement);
        }
    }

    void sql(String statement) throws SQLException {
        try (var connection = SharedMySql.connect(mysql); var update = connection.createStatement()) {
            update.execute(statement);
        }
    }

    List<Document> query(String statement, Object... args) throws SQLException {
        try (var connection = SharedMySql.connect(mysql); var query = connection.prepareStatement(statement)) {
            for (int i = 0; i < args.length; i++) query.setObject(i + 1, args[i]);
            try (var rows = query.executeQuery()) {
                List<Document> result = new ArrayList<>();
                while (rows.next()) {
                    Document row = new Document();
                    for (int i = 1; i <= rows.getMetaData().getColumnCount(); i++) {
                        row.put(rows.getMetaData().getColumnLabel(i), rows.getObject(i));
                    }
                    result.add(row);
                }
                return result;
            }
        }
    }

    private void launch() {
        server = tier.launch(storage);
        control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
    }

    void twoMembers() {
        cluster = TwoMemberCluster.startPreparedSequentially(storage);
        cluster.awaitBothMembers();
        control = cluster.first();
        server = cluster.processCarrying(TwoMemberCluster.NODE_A);
    }

    void interruptWriter(long pid) throws IOException {
        String node = List.of(TwoMemberCluster.NODE_A, TwoMemberCluster.NODE_B).stream()
                .filter(id -> cluster.processCarrying(id).pid() == pid).findFirst().orElseThrow();
        control = cluster.memberOtherThan(node);
        long generation = control.executionGenerationOf(pipeline).orElseThrow();
        cluster.processCarrying(node).kill();
        Files.delete(ledger.resolveSibling("hold"));
        Await.until("replacement execution", Duration.ofMinutes(3),
                () -> control.executionGenerationOf(pipeline).orElse(-1L) > generation
                        && control.state(pipeline).filter(PipelineState.RUNNING::equals).isPresent(), this::status);
        assertThat(NativePipelineScopes.current(storage, pipeline)).isEqualTo(scope);
        System.out.printf("Takeover %s pid=%d execution=%d -> %s%n", node, pid, generation,
                control.executionGenerationOf(pipeline));
    }

    Map<String, Long> writers(String table) {
        var run = positions.consumerOffset(chain, consumer).get("writerRun", Document.class);
        Map<String, Long> result = new java.util.TreeMap<>();
        for (var row : run.getList("progress", Document.class)) {
            if (!table.equals(row.get("table"))) continue;
            for (var writer : row.getList("writers", Document.class)) {
                result.put(writer.getString("writer"), writer.get("durableThrough", Document.class).getLong("sequence"));
            }
        }
        return result;
    }

    void prepare(String tables) throws Exception {
        inputs = java.util.Arrays.stream(tables.split(",")).map(String::strip).toList();
        if (cluster == null) launch();
        control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
        control.registerConnector("mongodb", ObservedMongoConnectorJar.observeRoots(
                ConnectorJars.bytesFor("mongodb"), ledger));
        control.apply(Map.of("relations.tap.yml", """
                version: tapstate/v1
                kind: source
                id: relations
                connector: mysql
                config: %s
                mode: cdc
                tables: [%s]
                """.formatted(JsonWriter.write(mysql), tables), "documents.tap.yml", """
                version: tapstate/v1
                kind: source
                id: documents
                connector: mongodb
                config: { uri: "%s" }
                """.formatted(SharedMongo.replicaSetUrl(database))));
        control.discoverSchema("relations", "mysql", mysql);
    }

    List<?> publish(String id, String table, String yaml, boolean preview) throws Exception {
        pipeline = id;
        root = table;
        String definition = yaml.replace("- source: documents", "- id: publish\n      source: documents");
        var process = startMcp(server.baseUrl(), control.mintToken("write"), ledger.resolveSibling(id + ".log"));
        try (var input = process.outputWriter(StandardCharsets.UTF_8);
             var output = process.inputReader(StandardCharsets.UTF_8);
             var cleanup = new McpProcessCleanup(process)) {
            send(input, """
                    {"jsonrpc":"2.0","id":1,"method":"initialize","params":{
                      "protocolVersion":"2025-06-18","capabilities":{},
                      "clientInfo":{"name":"tapstate-e2e","version":"1"}}}
                    """);
            receive(output);
            send(input, "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}");
            var drafts = batch(definition, true);
            var validation = artifactTool(input, output, 2, "artifact_validate", drafts);
            assertThat(validation.get("valid")).as("%s", validation).isEqualTo(true);
            var applied = artifactTool(input, output, 3, "artifact_apply", drafts);
            assertThat((List<?>) applied.get("outcomes")).singleElement().satisfies(value ->
                    assertThat(((Map<?, ?>) value).get("id")).isEqualTo(id));
            String hash = control.contentHash(id);
            List<?> samples = preview ? preview(definition) : List.of();
            var checks = artifactTool(input, output, 4, "pipeline_start_checks", Map.of("id", id));
            assertThat(checks.get("outcome")).as("%s", checks).isEqualTo("READY");
            assertThat((List<?>) checks.get("findings")).allSatisfy(finding ->
                    assertThat(((Map<?, ?>) finding).get("behavior")).isNotIn("BLOCK", "CONFIRM"));
            artifactTool(input, output, 5, "pipeline_start", Map.of("id", id));
            assertThat(control.contentHash(id)).isEqualTo(hash);
            System.out.printf("%s %s validated, applied, checked and started %s%n", tier, id, hash);
            return samples;
        }
    }

    private List<?> preview(String definition) {
        var events = control.preview(pipeline, "publish", 20, "sample-" + pipeline,
                List.of(new ControlPlane.PreviewDraft("pipeline.tap.yml", definition)));
        assertThat(events).extracting(event -> event.get("kind")).as("%s", events)
                .endsWith("result.completed", "run.completed");
        var result = (Map<?, ?>) events.get(events.size() - 2).get("payload");
        // The Mongo target preview renders extended JSON, including $numberLong.
        return ((List<?>) result.get("documents")).stream()
                .map(row -> Document.parse(JsonWriter.write(row))).toList();
    }

    void landed(int tables) throws SQLException {
        running();
        Await.until("all snapshots to land", Duration.ofSeconds(90), () -> {
            healthy();
            var snapshots = control.snapshotTables(pipeline);
            return snapshots.size() == tables && snapshots.values().stream().allMatch(TableSnapshot::landed);
        }, () -> control.snapshotTables(pipeline) + " " + status());
        var member = positions.pipelineMembership(pipeline, "relations").get("_id", Document.class);
        chain = member.getString("chain");
        consumer = member.getString("consumer");
        scope = NativePipelineScopes.current(storage, pipeline);
        for (String table : inputs) compareReplica(table);
        assertThat(writes()).isNotEmpty();
        observed = writes().size();
        System.out.printf("%s %s landed on %s %s%n", tier, pipeline, chain, consumer);
    }

    private void compareReplica(String table) throws SQLException {
        var cache = client.getDatabase(storage.cacheDatabase());
        var replicas = SystemCollections.SRS_REPLICA_CONTROL.on(cache);
        var key = new Document("_id.sourceId", "relations").append("_id.table", table)
                .append("_id.captureBinding", positions.chain(chain).getString("captureId"));
        long head = positions.largestSequence(chain, table);
        Await.until("replica of " + table + " at " + head, () -> {
            var row = replicas.find(key).first();
            return row != null && "READY".equals(row.get("phase")) && row.get("write") == null
                    && row.getLong("acknowledgedThrough") == head;
        }, () -> "control=" + replicas.find(key).first() + ", cut=" + cut(table) + ", " + status());
        var record = replicas.find(key).first();
        var retained = cache.getCollection(record.getString("collection")).find()
                .projection(new Document("_id", 0)).into(new ArrayList<>());
        var source = query("SELECT * FROM " + table);
        // The SQL driver exposes signed INT as Integer. The replica stores the same values as BSON int64.
        for (var row : source) {
            row.replaceAll((field, value) -> value instanceof Integer number ? number.longValue() : value);
        }
        assertThat(retained).as("replica %s at %s", table, head).containsExactlyInAnyOrderElementsOf(source);
        System.out.printf("%s %s generation=%d replica %s at %d rows=%d version=%s/%s%n",
                tier, pipeline, scope.stateGeneration(), table, head, retained.size(), record.get("generation"), record.get("keyVersion"));
    }

    void verifyRelationState() {
        var cache = client.getDatabase(storage.cacheDatabase());
        var states = SystemCollections.CACHE_NEST_STATE.on(cache).find().into(new ArrayList<>());
        assertThat(states).isNotEmpty();
        var kinds = new java.util.HashSet<String>();
        for (var state : states) {
            assertThat(state.getInteger("formatVersion")).isEqualTo(5);
            var record = state.get("state", Document.class);
            kinds.add(record.getString("kind"));
            assertThat(record.toJson()).doesNotContain("private-root", "private-child", "private-detail",
                    "source_note", "source_memo", "source_description", "amount");
            if ("root".equals(record.getString("kind")))
                assertThat(record.get("payload", Document.class).getBoolean("rootKeyOnly")).isTrue();
        }
        assertThat(kinds).contains("root", "member", "references");
    }

    Map<String, List<Object>> replicaIdentities() {
        var cache = client.getDatabase(storage.cacheDatabase());
        var result = new java.util.TreeMap<String, List<Object>>();
        for (var row : SystemCollections.SRS_REPLICA_CONTROL.on(cache).find(new Document("_id.sourceId", "relations"))) {
            assertThat(row.getString("phase")).isEqualTo("READY");
            String table = row.get("_id", Document.class).getString("table");
            assertThat(result.put(table, List.of(row.get("_id"), row.get("collection"),
                    row.get("generation"), row.get("keyVersion")))).isNull();
        }
        assertThat(result.keySet()).containsExactlyInAnyOrderElementsOf(inputs);
        return result;
    }

    void restart() {
        server.close();
        launch();
        running();
        var member = positions.pipelineMembership(pipeline, "relations").get("_id", Document.class);
        assertThat(NativePipelineScopes.current(storage, pipeline)).isEqualTo(scope);
        assertThat(member).containsEntry("chain", chain).containsEntry("consumer", consumer);
    }

    private void running() {
        Await.until("running " + pipeline, () -> {
            healthy();
            return control.state(pipeline).filter(PipelineState.RUNNING::equals).isPresent();
        }, this::status);
    }

    private void healthy() {
        if (control.failure(pipeline).isPresent()) throw new AssertionError(status());
    }

    private String status() {
        return pipeline + " " + control.state(pipeline) + " " + control.failure(pipeline) + " target " + rows();
    }

    List<Document> rows() {
        return rows(root);
    }

    List<Document> rows(String table) {
        return client.getDatabase(database).getCollection(table).find().projection(new Document("_id", 0))
                .into(new ArrayList<>());
    }

    List<String> writes() {
        return attempts().stream().map(line -> line.substring(0, line.indexOf('\t'))).toList();
    }

    List<String> attempts() {
        try {
            return Files.exists(ledger) ? Files.readAllLines(ledger).stream()
                    .filter(line -> line.startsWith(root + ":")).map(line -> line.substring(root.length() + 1)).toList() : List.of();
        } catch (IOException error) {
            throw new AssertionError(error);
        }
    }

    record Cut(long head, long ack, long durable) {}

    Cut cut(String table) {
        return cut(table, consumer);
    }

    Cut peerCut(String table, String id) {
        var member = positions.pipelineMembership(id, "relations").get("_id", Document.class);
        assertThat(member).containsEntry("chain", chain);
        assertThat(member.getString("consumer")).isNotEqualTo(consumer);
        return cut(table, member.getString("consumer"));
    }

    private Cut cut(String table, String identity) {
        var offset = positions.consumerOffset(chain, identity);
        return new Cut(positions.largestSequence(chain, table),
                sequence(offset.get("progress", Document.class), "sinkAckedByTable", table),
                sequence(offset, "ringDoneThrough", table));
    }

    private static long sequence(Document offset, String name, String table) {
        for (var item : offset.getList(name, Document.class, List.of())) {
            if (table.equals(item.get("table"))) {
                var position = item.get("position", Document.class);
                return (position == null ? item : position).getLong("sequence");
            }
        }
        return -1;
    }

    // One business mutation, then no more input until both independent persisted positions cover it.
    void change(String table, String statement, String... roots) throws SQLException {
        var before = cut(table);
        sql(statement);
        Await.until(statement, () -> {
            healthy();
            var now = cut(table);
            return now.head > before.head && now.head == now.ack && now.head == now.durable;
        }, () -> cut(table) + " from " + before + " " + status());
        compareReplica(table);
        var all = writes();
        var attempts = all.subList(observed, all.size());
        System.out.printf("%s %s %s %s writes=%s%n", tier, pipeline, table, cut(table), attempts);
        assertThat(attempts).as(statement).containsOnly(roots);
        observed = all.size();
    }

    @Override public void close() {
        try (storage; client; positions) {
            if (cluster != null) cluster.close();
            else if (server != null) server.close();
        }
    }
}
