package io.tapstate.e2e;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.request.EventRequest;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsConsumerId;
import org.bson.Document;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.tapstate.e2e.AStoppedPipelineLetsGoOfItsJoinStateIT.*;
import static io.tapstate.adapters.mongostore.SystemCollections.*;
import static org.assertj.core.api.Assertions.assertThat;

/** The SQL reference uses the actual retained dimension, including any selected-key overwrite. */
final class ReplicaJoinFixture implements AutoCloseable {
    private static final String PIPELINE = "replica_load";
    private static final Duration WAIT = Duration.ofSeconds(90);
    private final Map<String, Object> mysql;
    private final KeyPair keys;
    private final String trust;
    private final String out = "join_sql_" + UUID.randomUUID().toString().substring(0, 8);
    private final String uri = SharedMongo.replicaSetUrl(out);
    private final PreparedNativeStore storage = PreparedNativeStore.create().retainingConnectorDirectory();
    private final MongoClient reader = MongoClients.create(storage.cacheUri());
    private final MongoDatabase cache = reader.getDatabase(storage.cacheDatabase());
    private final MongoCollection<Document> orders = reader.getDatabase(out).getCollection("orders");
    private RealProcessServer server;
    private ControlPlane control;
    private Map<String, Object> relationalTarget;
    private String sql;
    private String capture;

    ReplicaJoinFixture(String name) throws Exception {
        mysql = SharedMySql.settings("join_sql_" + name);
        keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        trust = "--tapstate.join.target-public-key=" + Base64.getEncoder().encodeToString(keys.getPublic().getEncoded());
    }

    private void seed(String customers) throws Exception {
        reader.getDatabase(out).createCollection("orders");
        execute(mysql, "CREATE TABLE orders (id INT PRIMARY KEY, code VARCHAR(16), hub INT, amount INT)");
        execute(mysql, "INSERT INTO orders VALUES (101,'C7',7,45)");
        execute(mysql, "CREATE TABLE customers (id INT PRIMARY KEY, code VARCHAR(16), hub INT, name VARCHAR(64))");
        execute(mysql, "INSERT INTO customers VALUES " + customers);
    }

    private void prepare(String query) throws Exception {
        prepare(query, false, "");
    }

    private String destination() {
        if (relationalTarget == null) return targetYaml(uri, out);
        return """
                version: tapstate/v1
                kind: source
                id: join_output
                connector: mysql
                config: %s
                """.formatted(io.tapstate.core.common.JsonWriter.write(relationalTarget));
    }

    private void prepare(String query, boolean selected, String output) throws Exception {
        sql = query;
        try (var setup = InProcessServer.startPrepared(storage, List.of(trust))) {
            control = new ControlPlane(setup.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mysql", ConnectorJars.signedJoinBytes("mysql"));
            control.registerConnector("mongodb", ConnectorJars.signedJoinBytes("mongodb"));
            control.apply(Map.of("shop_db.tap.yml", sourceYaml(mysql), "join_output.tap.yml", destination()));
            control.discoverSchema("shop_db", "mysql", mysql);
            capture = (String) control.srsDetails("shop_db", "").get("capture");
            var chains = SRS_CHAINS.on(cache);
            var bound = new Document("captureId", capture);
            Await.until("the original capture checkpoint", WAIT, () -> {
                var chain = chains.find(bound).first();
                return chain != null && chain.get("checkpoint") != null
                        && chain.getList("servingTables", String.class).containsAll(List.of("customers", "orders"));
            }, () -> "capture=" + capture + " registered=" + chains.countDocuments(bound));
            if (selected) {
                selectKey();
                var direct = new LinkedHashMap<>(workspace(query, output));
                direct.put("pipeline.tap.yml", """
                        version: tapstate/v1
                        kind: pipeline
                        id: direct_copy
                        source: shop_db
                        serve:
                          from: customers
                          sync: [{ id: out, source: join_output }]
                        """);
                assertThat(control.applyExpectingRefusal(direct).code()).isEqualTo("TS0010023");
            }
            control.apply(workspace(query, output));
            signTarget(control, keys, out);
        }
    }

    private Map<String, String> workspace(String query, String output) {
        return Map.of("shop_db.tap.yml", sourceYaml(mysql), "join_output.tap.yml", destination(),
                    "pipeline.tap.yml", """
                    version: tapstate/v1
                    kind: pipeline
                    id: replica_load
                    source: [{ id: shop_db, srs: true }]
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - id: widen
                        type: join
                        from: { o: orders, c: customers%s }
                        engine: builtin
                        sql: |
                          %s
                    serve:
                      from: widen
                      sync: [{ id: out, source: join_output%s }]
                    """.formatted(query.contains("JOIN d ") ? ", d: customers" : "", query, output));
    }

    void verifyUpgrade() throws Exception {
        seed("(7,'C7',0,'Alice'),(8,'B',7,'Bob')");
        execute(mysql, "INSERT INTO orders VALUES(999,'B',0,21)");
        sql = "SELECT o.id AS order_id, c.name AS customer_name FROM o LEFT JOIN c ON o.code = c.code OR o.hub = c.hub";
        String previous = System.getProperty("tapstate.e2e.join-predecessor-jar");
        var jar = previous == null ? RealProcessServer.bootJar() : java.nio.file.Path.of(previous);
        var old = RealProcessServer.startPrepared(storage.configurationUri(), jar,
                storage.connectorDirectory(), port -> List.of("--tapstate.cluster.id=" + storage.clusterId(),
                        "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2"));
        server = old;
        control = new ControlPlane(old.baseUrl());
        storage.loginAndAwaitBusiness(control);
        control.registerConnector("mysql", ConnectorJars.signedJoinBytes("mysql"));
        control.registerConnector("mongodb", ConnectorJars.signedJoinBytes("mongodb"));
        control.apply(workspace(sql, ""));
        control.discoverSchema("shop_db", "mysql", mysql);
        capture = (String) control.srsDetails("shop_db", "").get("capture");
        control.lifecycle(PIPELINE, LifecycleVerb.START);
        Await.until("private Join to publish one match per order", WAIT, () -> {
            if (control.failureCode(PIPELINE).isPresent()) throw new AssertionError("Legacy " + control.failure(PIPELINE));
            return orders.countDocuments() == 2 && offset() != null
                    && offset().get("progress", Document.class).getList("snapshotCompletedTables", String.class).size() == 2;
        }, () -> control.state(PIPELINE) + " rows=" + orders.countDocuments());
        var scope = NativePipelineScopes.current(storage, PIPELINE);
        assertThat(orders.find(new Document("order_id", 101)).first()).containsEntry("customer_name", "Alice");
        assertThat(orders.find(new Document("order_id", 999)).first()).containsEntry("customer_name", "Bob");
        assertThat(head()).isNull();
        System.out.println("Join private pid=" + old.pid() + " generation=" + scope.stateGeneration() + " target="
                + orders.find().into(new ArrayList<>()) + " predecessor=" + (previous != null));
        old.kill();
        old.close();
        var facts = CACHE_JOIN_FACTS.on(cache);
        var filter = new Document("_id.placement.scope", NativePipelineScopes.document(scope));
        // The default run exercises the old-format refusal even without the previous distribution.
        if (previous == null) {
            var bytes = new java.io.ByteArrayOutputStream();
            try (var output = new java.io.ObjectOutputStream(bytes)) { output.writeObject(Map.of("id", 101)); }
            var legacy = new Document("formatVersion", 1).append("state", new org.bson.types.Binary(bytes.toByteArray()));
            assertThat(facts.updateMany(filter, new Document("$set", legacy)).getModifiedCount()).isEqualTo(2);
        }
        var before = facts.find(filter).into(new ArrayList<>());
        assertThat(before).hasSize(2).allSatisfy(row -> assertThat(row).containsEntry("formatVersion", 1));
        var original = offset();
        var stale = orders.find().into(new ArrayList<>());
        execute(mysql, "DELETE FROM orders WHERE id=999");
        launch();
        Await.until("the replacement to report the incompatible generation", WAIT,
                () -> control.failureCode(PIPELINE).isPresent(), () -> control.state(PIPELINE).toString());
        assertThat(control.failureCode(PIPELINE)).contains(IoError.JOIN_STATE_REBUILD_REQUIRED.code());
        assertThat(offset()).isEqualTo(original);
        assertThat(facts.find(filter).into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(before);
        assertThat(orders.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(stale);
        assertThat(NativePipelineScopes.current(storage, PIPELINE)).isEqualTo(scope);
        stop();
        control.stop(PIPELINE, true);
        var current = NativePipelineScopes.awaitCleared(control, storage, scope, WAIT);
        assertThat(orders.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(stale);
        signTarget(control, keys, out);
        var oldIndex = orders.createIndex(new Document("order_id", 1), new com.mongodb.client.model.IndexOptions().unique(true));
        assertThat(joinChecks(control).get("findings").toString()).contains("TS0060003", "migrate");
        orders.dropIndex(oldIndex);
        assertThat(joinChecks(control).get("findings").toString()).contains("existing Join rows");
        assertThat(orders.deleteMany(new Document()).getDeletedCount()).isEqualTo(2);
        Await.until("the source deletion to be durable", WAIT, () -> tail("orders") == 0, () -> "tail=" + tail("orders"));
        start();
        assertThat(NativePipelineScopes.current(storage, PIPELINE)).isEqualTo(current);
        compare(-1, 0, List.of(List.of(101, "Alice"), List.of(101, "Bob")));
        execute(mysql, "DELETE FROM customers WHERE id=8");
        compare(0, 0, List.of(List.of(101, "Alice")));
        stop();
        signTarget(control, keys, out);
        server.close();
        launch();
        start();
        execute(mysql, "UPDATE customers SET name='Renamed' WHERE id=7");
        compare(1, 0, List.of(List.of(101, "Renamed")));
    }

    private void selectKey() {
        var suffix = "/replicas/customers?capture=" + capture;
        var path = "/api/sources/shop_db/srs" + suffix;
        var refusal = control.sourceResponse("PUT", path,
                Map.of("enabled", true, "rowKey", Map.of("kind", "KEYLESS", "fields", List.of())), null);
        assertThat(refusal.statusCode()).isGreaterThanOrEqualTo(400);
        assertThat(refusal.body()).as("KEYLESS response %s", refusal.statusCode()).contains("TS0480054");
        assertThat(control.srsDetails("shop_db", suffix)).containsEntry("state", "EXCLUDED");
        assertThat(replica("customers")).isNull();
        assertThat(head()).isNull();
        assertThat(offset()).isNull();
        assertThat(orders.countDocuments()).isZero();
        var key = Map.of("kind", "SELECTED", "fields", List.of("code"));
        var selected = control.sourceResponse("PUT", path, Map.of("enabled", true, "rowKey", key), null);
        assertThat(selected.statusCode()).as(selected.body()).isEqualTo(200);
        Await.until("a single retained customer", WAIT, () -> {
            var current = control.srsDetails("shop_db", suffix);
            return "READY".equals(current.get("state")) && key.equals(current.get("rowKey"));
        }, () -> control.srsDetails("shop_db", suffix).toString());
    }

    void verifySelectedKey() throws Exception {
        seed("(7,'C7',0,'Alice'),(8,'C7',7,'Bob')");
        execute(mysql, "ALTER TABLE customers DROP PRIMARY KEY");
        try (var conn = SharedMySql.connect(mysql); var stmt = conn.createStatement();
                var indexes = stmt.executeQuery("SHOW INDEX FROM customers")) {
            assertThat(indexes.next()).isFalse();
        }
        prepare("SELECT o.id AS order_id, c.name AS customer_name FROM o JOIN c ON o.code = c.code", true, "");
        launch();
        start();
        var customers = cache.getCollection(replica("customers").getString("collection"));
        assertThat(customers.countDocuments()).isOne();
        var name = customers.find().first().getString("name");
        assertThat(name).isIn("Alice", "Bob");
        compare(-1, List.of(List.of(101, name)));
        execute(mysql, "INSERT INTO customers VALUES(9,'C7',7,'Carol')");
        compare(0, List.of(List.of(101, "Carol")));
        stop();
        signTarget(control, keys, out);
        server.close();
        launch();
        start();
        execute(mysql, "INSERT INTO customers VALUES(10,'C7',7,'Dana')");
        compare(1, List.of(List.of(101, "Dana")));
        try (var conn = SharedMySql.connect(mysql); var stmt = conn.createStatement();
                var original = stmt.executeQuery("SELECT o.id, c.name FROM orders o JOIN customers c ON o.code=c.code")) {
            var source = new ArrayList<List<Object>>();
            while (original.next()) source.add(List.of(original.getInt(1), original.getString(2)));
            assertThat(source).containsExactlyInAnyOrder(List.of(101, "Alice"), List.of(101, "Bob"),
                    List.of(101, "Carol"), List.of(101, "Dana"));
            System.out.println("Join source SQL " + source + " retained=1");
        }
    }

    void verifyComposite() throws Exception {
        seed("(7,'C7',NULL,'Unknown'),(8,'C7',7,'Bob')");
        execute(mysql, "ALTER TABLE customers MODIFY hub BIGINT");
        execute(mysql, "INSERT INTO orders VALUES(102,'C7',NULL,50)");
        prepare("SELECT o.id AS order_id, c.name AS customer_name FROM o LEFT JOIN c ON o.code=c.code AND o.hub=c.hub");
        launch();
        start();
        List<Object> unmatched = java.util.Arrays.asList(102, null);
        compare(-1, List.of(List.of(101, "Bob"), unmatched));
        execute(mysql, "UPDATE customers SET hub=8 WHERE id=8");
        compare(0, List.of(java.util.Arrays.asList(101, null), unmatched));
        execute(mysql, "UPDATE customers SET hub=7 WHERE id=7");
        compare(1, List.of(List.of(101, "Unknown"), unmatched));
        execute(mysql, "UPDATE orders SET hub=7 WHERE id=102");
        awaitJoinAck(control, cache, "orders", 0);
        compare(1, 0, List.of(List.of(101, "Unknown"), List.of(102, "Unknown")));
    }

    void verifyCollision(boolean duringLoad) throws Exception {
        seed("(7,'C7',0,'Alice'),(8,'B',7,'" + (duringLoad ? "Alice" : "Bob") + "')");
        execute(mysql, "INSERT INTO orders VALUES(102,'B',9,51)");
        prepare("SELECT o.id AS order_id, c.name AS customer_name FROM o JOIN c ON o.code=c.code",
                false, ", match_fields: [customer_name]");
        launch();
        if (duringLoad) {
            requestStart();
        } else {
            start();
            compare(-1, List.of(List.of(101, "Alice"), List.of(102, "Bob")));
            execute(mysql, "UPDATE customers SET name='Alice' WHERE id=8");
        }
        Await.until("distinct facts to conflict on the manual target key", WAIT,
                () -> control.failureCode(PIPELINE).isPresent(), () -> "state=" + control.state(PIPELINE) + " head=" + head());
        assertThat(control.failureCode(PIPELINE)).contains(IoError.JOIN_RESULT_KEY_CONFLICT.code());
        assertThat(orders.countDocuments(new Document("customer_name", "Alice"))).isOne();
        assertThat(orders.find(new Document("customer_name", "Alice")).first().get("order_id", Number.class).intValue())
                .isEqualTo(101);
        assertThat(orders.countDocuments()).isEqualTo(duringLoad ? 1 : 2);
        assertThat(ack("customers")).isEqualTo(-1);
        assertThat(head()).containsEntry("complete", !duringLoad).containsEntry("prefix", duringLoad ? 1L : 2L);
        System.out.println("Join conflict snapshot=" + duringLoad + " code=" + control.failureCode(PIPELINE)
                + " target=" + orders.find().into(new ArrayList<>()) + " ACK=" + ack("customers"));
    }

    private void launch() {
        server = RealProcessServer.launchingPreparedInJvm(storage.configurationUri(), List.of("-Xmx768m",
                "-XX:ActiveProcessorCount=2", "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=127.0.0.1:0"),
                storage.connectorDirectory(), port -> List.of(trust, "--tapstate.cluster.id=" + storage.clusterId(),
                        "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2"));
        // A listening HTTP port can precede installation recovery and login admission.
        server.awaitReady();
        control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        System.out.println("Join process " + server.pid() + " log " + server.output());
    }

    private Document head() {
        return CACHE_JOIN_PROGRESS.on(cache).find(new Document("_id.scope.pipelineId", PIPELINE).append("_id.step", "widen"))
                .sort(new Document("_id.scope.stateGeneration", -1)).first();
    }

    private Document offset() {
        return offset(PIPELINE);
    }

    private Document offset(String pipeline) {
        return CACHE_SRS_CONSUMER_OFFSETS.on(cache).find(new Document("_id.consumer",
                SrsConsumerId.of(pipeline, "shop_db").value())).first();
    }

    private long ack(String table) {
        return ack(PIPELINE, table);
    }

    private long ack(String pipeline, String table) {
        var cursor = offset(pipeline);
        if (cursor == null) return -1L;
        return cursor.getList("ringDoneThrough", Document.class).stream()
                .filter(row -> table.equals(row.get("table"))).mapToLong(row -> row.getLong("sequence"))
                .findFirst().orElse(-1L);
    }

    private void requestStart() {
        var answer = Await.answered("a definitive start response", WAIT, () -> {
            var result = control.start(PIPELINE, List.of(), null);
            if (result.status() == 409 && "TS0280007".equals(result.body().get("code"))
                    && onlyJoinDeadline(result.startChecks())) return java.util.Optional.empty();
            return java.util.Optional.of(result);
        });
        assertThat(answer.status()).as("start response %s", answer.body()).isEqualTo(200);
    }

    private void start() {
        requestStart();
        Await.until("the durable Join snapshot and both consumer bounds", WAIT, () -> {
            if (control.failureCode(PIPELINE).isPresent())
                throw new AssertionError("Join failed " + control.failure(PIPELINE));
            var head = head();
            var offset = offset();
            return head != null && head.getBoolean("complete") && offset != null
                    && offset.get("progress", Document.class).getList("snapshotCompletedTables", String.class)
                            .containsAll(List.of("orders", "customers"));
        }, () -> "state=" + control.state(PIPELINE) + " head=" + head() + " offset=" + offset());
    }

    private void stop() {
        control.stop(PIPELINE, false);
        Await.until("durable retained stop", WAIT, () -> "STOPPED".equals(CACHE_PIPELINE_STATE.on(cache)
                .find(new Document("_id", PIPELINE)).first().getString("stateJson")), () -> control.state(PIPELINE).toString());
    }

    private Document replica(String table) {
        return SRS_REPLICA_CONTROL.on(cache).find(new Document("_id.sourceId", "shop_db")
                .append("_id.captureBinding", capture).append("_id.table", table)).first();
    }

    private long tail(String table) {
        var chain = SRS_CHAINS.on(cache).find(new Document("captureId", capture)).first().getString("_id");
        var ring = SrsRingbuffer.ringName(chain, table);
        var row = SRS_LOG_BOUNDS.on(cache).find(new Document("_id", "srs-log-bounds:" + ring)).first();
        return row == null ? -1L : row.getLong("largestSequence");
    }

    private boolean aligned(String table, long sequence) {
        var row = replica(table);
        return row != null && "READY".equals(row.get("phase")) && row.get("write") == null
                && row.getLong("acknowledgedThrough") == sequence && tail(table) == sequence && ack(table) == sequence;
    }

    private void compare(long sequence, List<List<Object>> expected) throws Exception {
        compare(sequence, -1, expected);
    }

    private void compare(long sequence, long factSequence, List<List<Object>> expected) throws Exception {
        if (sequence >= 0) awaitJoinAck(control, cache, "customers", sequence);
        Await.until("stable input, applied replica and consumer at " + sequence, WAIT,
                () -> aligned("customers", sequence) && aligned("orders", factSequence),
                () -> "customer=" + replica("customers") + " orders=" + replica("orders") + " ack=" + offset());
        compareRows(sequence, factSequence, expected, 1);
    }

    private void compareRows(long sequence, long factSequence, List<List<Object>> expected, int scan) throws Exception {
        var pinned = replica("customers");
        var retained = cache.getCollection(pinned.getString("collection"));
        var rows = retained.find().into(new ArrayList<>());
        var reference = new ArrayList<List<Object>>();
        var actual = new ArrayList<List<Object>>();
        var columns = new ArrayList<String>();
        String query = sql.replace("FROM o ", "FROM orders o ").replace("JOIN c ", "JOIN retained c ")
                .replace("JOIN d ", "JOIN retained_hubs d ");
        try (Connection conn = SharedMySql.connect(mysql); var statement = conn.createStatement()) {
            statement.execute("CREATE TEMPORARY TABLE retained LIKE customers");
            try (var insert = conn.prepareStatement("INSERT INTO retained VALUES (?,?,?,?)")) {
                for (var row : rows) {
                    for (int i = 0; i < 4; i++) insert.setObject(i + 1, row.get(List.of("id", "code", "hub", "name").get(i)));
                    insert.executeUpdate();
                }
            }
            if (query.contains("retained_hubs"))
                statement.execute("CREATE TEMPORARY TABLE retained_hubs AS SELECT * FROM retained");
            try (var result = statement.executeQuery(query)) {
                var metadata = result.getMetaData();
                for (int i = 1; i <= metadata.getColumnCount(); i++) columns.add(metadata.getColumnLabel(i));
                while (result.next()) {
                    var tuple = new ArrayList<Object>();
                    for (int i = 1; i <= columns.size(); i++) tuple.add(result.getObject(i));
                    reference.add(tuple);
                }
            }
        }
        if (relationalTarget != null) {
            try (var conn = SharedMySql.connect(relationalTarget); var stmt = conn.createStatement();
                    var result = stmt.executeQuery("SELECT * FROM orders")) {
                var fields = new ArrayList<String>();
                for (int i = 1; i <= result.getMetaData().getColumnCount(); i++)
                    fields.add(result.getMetaData().getColumnLabel(i));
                assertThat(fields).containsExactlyElementsOf(columns);
                while (result.next()) {
                    var tuple = new ArrayList<Object>();
                    for (var column : columns) tuple.add(result.getObject(column));
                    actual.add(tuple);
                }
            }
        } else {
            for (var row : orders.find().projection(new Document("_id", 0))) {
                assertThat(row.keySet()).containsExactlyInAnyOrderElementsOf(columns);
                actual.add(columns.stream().map(row::get).toList());
            }
        }
        if (reference.size() > 256) {
            var file = java.nio.file.Path.of(System.getProperty("tapstate.e2e.build-directory"),
                    "join-" + server.pid() + "-" + sequence + ".txt.gz");
            try (var writer = new java.util.zip.GZIPOutputStream(java.nio.file.Files.newOutputStream(file))) {
                writer.write((query + "\n" + rows + "\nSQL=" + reference + "\ntarget=" + actual + "\ncounts="
                        + bag(actual)).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
            System.out.printf("Join fanout pid=%d generation=%s scan=%s customers=%d orders=%d SQL=%d target=%d groups=%d file=%s%n",
                    server.pid(), offset().get("stateGeneration"), head().get("scan"), sequence, factSequence,
                    reference.size(), actual.size(), bag(actual).size(), file);
        } else System.out.printf("Join SQL pid=%d generation=%s scan=%s customers=%d orders=%d SQL=%s retained=%s rows=%s target=%s counts=%s%n",
                server.pid(), offset().get("stateGeneration"), head().get("scan"), sequence, factSequence, query, rows, reference, actual, bag(actual));
        assertThat(bag(reference)).isEqualTo(bag(expected));
        if (scan == 0) {
            assertThat(actual).hasSize(256);
            assertThat(bag(actual)).hasSize(2);
            assertThat(bag(reference)).containsAllEntriesOf(bag(actual));
            return;
        }
        assertThat(bag(actual)).isEqualTo(bag(reference));
        assertThat(replica("customers")).isEqualTo(pinned);
        assertThat(head()).containsEntry("scan", (long) scan).doesNotContainKeys("pending", "event", "fact");
    }

    private static Map<List<Object>, Integer> bag(List<List<Object>> rows) {
        var counts = new LinkedHashMap<List<Object>, Integer>();
        // The MySQL INT column arrives as Integer over JDBC and an INT64 carrier over PDK.
        // Widen only that representation. Preserve NULL, missing-field checks and text exactly.
        for (var row : rows) {
            var values = row.stream().map(value -> value instanceof Integer i ? (Object) i.longValue() : value).toList();
            counts.merge(values, 1, Integer::sum);
        }
        return counts;
    }

    private static List<List<Object>> equalRows(int n) {
        return java.util.Collections.nCopies(n, List.of(101, 45));
    }

    void verifyOuterJoin(boolean names) throws Exception {
        seed("(7,'C7',0,'Alice'),(8,'B',7,'Bob'),(9,'C7',7,'Carol')");
        prepare("SELECT o.id AS order_id, " + (names ? "c.name AS customer_name" : "o.amount AS amount")
                + " FROM o LEFT JOIN c ON o.code = c.code OR o.hub = c.hub");
        launch();
        start();
        compare(-1, names ? List.of(List.of(101,"Alice"), List.of(101,"Bob"), List.of(101,"Carol")) : equalRows(3));
        execute(mysql, "DELETE FROM customers WHERE id IN (7,9)");
        compare(1, names ? List.of(List.of(101,"Bob")) : equalRows(1));
        execute(mysql, "DELETE FROM customers WHERE id=8");
        List<List<Object>> outer = names ? List.of(java.util.Arrays.asList(101,null)) : equalRows(1);
        compare(2, outer);
        stop();
        signTarget(control, keys, out);
        server.close();
        launch();
        start();
        execute(mysql, "INSERT INTO customers VALUES(10,'elsewhere',0,'Other')");
        compare(3, outer);
    }

    void verifyDeletionReplay() throws Exception {
        seed("(7,'C7',0,'Alice'),(8,'C7',7,'Bob')");
        prepare("SELECT o.id AS order_id, o.amount AS amount FROM o JOIN c ON o.code = c.code");
        launch();
        start();
        compare(-1, equalRows(2));
        var indexes = cache.getCollection(replica("customers").getString("collection")).listIndexes().into(new ArrayList<>());
        assertThat(indexes).anyMatch(index -> "code".equals(index.get("key", Document.class).keySet().iterator().next()));
        interruptCommit(1, () -> execute(mysql, "DELETE FROM customers WHERE id=8"));
        assertThat(orders.countDocuments()).isOne();
        var interrupted = head();
        assertThat(interrupted.get("event", Document.class)).containsEntry("sequence", 0L);
        assertThat(interrupted).containsKeys("pending", "fact");
        assertThat(ack("customers")).isEqualTo(-1);
        var ring = SrsRingbuffer.ringName(offset().get("_id", Document.class).getString("chain"), "customers");
        var events = SRS_EVENTS.on(cache);
        var originalDelete = events.find(new Document("_id.ring", ring).append("_id.seq", 0L)).first();
        assertThat(originalDelete).containsEntry("op", "d").containsKey("before");
        System.out.println("Join lost receipt " + interrupted.get("pending") + " ACK=-1 target=1");
        server.kill();
        server.close();
        launch();
        Await.until("automatic takeover to reject the used proof", WAIT, () -> control.failureCode(PIPELINE).isPresent(),
                () -> control.state(PIPELINE).toString());
        assertThat(control.failureCode(PIPELINE)).contains(IoError.JOIN_TARGET_UNPROVEN.code());
        assertThat(head()).isEqualTo(interrupted);
        assertThat(ack("customers")).isEqualTo(-1);
        assertThat(orders.countDocuments()).isOne();
        stop();
        signTarget(control, keys, out);
        start();
        // A crash can precede the capture checkpoint. Require every re-delivery to be
        // the very same deletion and wait for all consumers at the actual log frontier.
        awaitJoinAck(control, cache, "customers", 0);
        Await.until("the complete replayed delete interval", WAIT, () -> {
            long through = tail("customers");
            return through >= 0 && aligned("customers", through) && aligned("orders", -1);
        }, () -> "tail=" + tail("customers") + " ack=" + ack("customers") + " replica=" + replica("customers"));
        long through = tail("customers");
        for (long i = 1; i <= through; i++) {
            var repeated = events.find(new Document("_id.ring", ring).append("_id.seq", i)).first();
            assertThat(repeated).containsEntry("op", "d").containsEntry("before", originalDelete.get("before"))
                    .containsEntry("ts", originalDelete.get("ts"));
        }
        compare(through, equalRows(1));
    }

    @FunctionalInterface
    private interface Action { void run() throws Exception; }

    private void interruptCommit(int count, Action action) throws Exception {
        hold("committed", count, action);
    }

    private com.sun.jdi.event.EventSet hold(String name, int count, Action action) throws Exception {
        return hold(server.attachDebugger(), name, count, action);
    }

    private static com.sun.jdi.event.EventSet hold(com.sun.jdi.VirtualMachine vm, String name,
            int count, Action action) throws Exception {
        var method = vm.classesByName("io.tapstate.adapters.mongostore.MongoJoinResultStore")
                .getFirst().methodsByName(name).getFirst();
        var point = vm.eventRequestManager().createBreakpointRequest(method.location());
        point.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
        point.addCountFilter(count);
        point.enable();
        action.run();
        var deadline = System.nanoTime() + WAIT.toNanos();
        while (true) {
            assertThat(System.nanoTime()).as("Join to reach " + name).isLessThan(deadline);
            var events = vm.eventQueue().remove(1000);
            if (events == null) continue;
            if (events.stream().anyMatch(e -> e instanceof BreakpointEvent && point.equals(e.request()))) return events;
            events.resume();
        }
    }

    /** Compare the same changes twice, once without interference and once with the original ACK held. */
    void verifyDelayedMove() throws Exception {
        seed("(7,'C7',0,'Alice'),(8,'B',7,'Bob'),(9,'C7',7,'Carol')");
        execute(mysql, "INSERT INTO orders VALUES(102,'B',8,50)");
        prepare("SELECT o.id AS order_id, c.id AS customer_id FROM o JOIN c ON o.code=c.code");
        launch();
        start();
        List<List<Object>> initial = List.of(List.of(101, 7), List.of(101, 9), List.of(102, 8));
        List<List<Object>> deleted = List.of(List.of(101, 7), List.of(102, 8));
        List<List<Object>> moved = List.of(List.of(102, 7), List.of(102, 8));
        compare(-1, initial);
        String delete = "DELETE FROM customers WHERE id=9";
        String move = "UPDATE customers SET code='B' WHERE id=7";
        execute(mysql, delete);
        compare(0, deleted);
        var afterDelete = activeKeys();
        execute(mysql, move);
        compare(1, moved);
        var afterMove = activeKeys();
        execute(mysql, "UPDATE customers SET code='C7' WHERE id=7");
        execute(mysql, "INSERT INTO customers VALUES(9,'C7',7,'Carol')");
        compare(3, initial);
        var held = hold("beginEvent", 1, () -> execute(mysql, delete));
        try {
            Await.until("replica ahead of delayed consumer", WAIT,
                    () -> replica("customers").getLong("acknowledgedThrough") == 4,
                    () -> "replica=" + replica("customers"));
            assertThat(ack("customers")).isEqualTo(3);
            assertThat(orders.countDocuments()).isEqualTo(3);
        } finally {
            held.resume();
        }
        compare(4, deleted);
        assertThat(activeKeys()).isEqualTo(afterDelete);
        hold(held.virtualMachine(), "committed", 1, () -> execute(mysql, move));
        assertThat(ack("customers")).isEqualTo(4);
        assertThat(head()).containsKeys("pending", "event", "fact");
        assertThat(orders.countDocuments(new Document("order_id", 101))).isZero();
        var windows = PIPELINE_KEY_MOVE_WINDOWS.on(reader.getDatabase(storage.configurationDatabase()));
        var interrupted = head();
        var affected = new Document("_id", PIPELINE);
        assertThat(windows.find(affected).first()).isNull();
        assertThat(interrupted.get("event", Document.class)).containsEntry("sequence", 5L).containsEntry("stream", "customers");
        var remaining = orders.find().into(new ArrayList<>());
        assertThat(remaining).hasSize(1);
        var ring = SrsRingbuffer.ringName(offset().get("_id", Document.class).getString("chain"), "customers");
        var events = SRS_EVENTS.on(cache);
        var original = events.find(new Document("_id.ring", ring).append("_id.seq", 5L)).first();
        assertThat(original).containsEntry("op", "u").containsKeys("before", "after", "ts");
        System.out.println("Join association interrupted at event 5, ACK 4, one row remaining");
        server.kill();
        server.close();
        launch();
        Await.until("interrupted move to require withdrawal of the old writer", WAIT,
                () -> control.failureCode(PIPELINE).isPresent(), () -> control.state(PIPELINE).toString());
        assertThat(ack("customers")).isEqualTo(4);
        assertThat(windows.find(affected).first()).isNull();
        assertThat(head()).isEqualTo(interrupted);
        assertThat(orders.find().into(new ArrayList<>())).isEqualTo(remaining);
        assertThat(control.failureCode(PIPELINE)).contains(IoError.JOIN_TARGET_UNPROVEN.code());
        stop();
        signTarget(control, keys, out);
        start();
        awaitJoinAck(control, cache, "customers", 5);
        Await.until("the complete replayed association interval", WAIT,
                () -> aligned("customers", tail("customers")) && aligned("orders", -1),
                () -> "tail=" + tail("customers") + " ack=" + ack("customers"));
        long through = tail("customers");
        for (long i = 6; i <= through; i++) {
            var repeated = events.find(new Document("_id.ring", ring).append("_id.seq", i)).first();
            assertThat(repeated).containsEntry("op", "u").containsEntry("before", original.get("before"))
                    .containsEntry("after", original.get("after")).containsEntry("ts", original.get("ts"));
        }
        compare(through, moved);
        assertThat(head()).doesNotContainKeys("pending", "event", "fact");
        assertThat(activeKeys()).isEqualTo(afterMove);
        System.out.println("Join association recovered with original keys and ACK " + through);
    }

    private List<String> activeKeys() {
        var results = CACHE_JOIN_RESULTS.on(cache);
        var keys = results.find(new Document("active", true)).map(row -> {
            assertThat(row).containsEntry("keyed", true).containsEntry("count", 1L);
            return row.getString("value");
        }).into(new ArrayList<>());
        assertThat(keys).hasSize(2).doesNotHaveDuplicates();
        return keys.stream().sorted().toList();
    }

    void verifyInterruptedDimension() throws Exception {
        seed("(7,'C7',0,'Alice'),(8,'C7',7,'Bob')");
        prepare("SELECT o.id AS order_id, c.id AS customer_id FROM o JOIN c ON o.code=c.code");
        launch();
        assertThat(joinChecks(control).get("outcome")).isNotEqualTo("BLOCKED");
        interruptCommit(2, this::requestStart);
        var interrupted = head();
        assertThat(interrupted).containsEntry("prefix", 0L).containsKeys("pending", "fact");
        assertThat(orders.countDocuments()).isEqualTo(2);
        assertThat(CACHE_JOIN_FACTS.on(cache).countDocuments()).isZero();
        assertThat(CACHE_JOIN_REPLAY.on(cache).countDocuments()).isEqualTo(2);
        server.kill();
        server.close();
        execute(mysql, "DELETE FROM customers WHERE id=8");
        launch();
        Await.until("unsigned recovery to stop", WAIT, () -> control.failureCode(PIPELINE).isPresent(),
                () -> control.state(PIPELINE).toString());
        assertThat(control.failureCode(PIPELINE)).contains(IoError.JOIN_TARGET_UNPROVEN.code());
        stop();
        Await.until("the replica to remove Bob before re-opening the target", WAIT, () ->
                replica("customers").getLong("acknowledgedThrough") == 0 && tail("customers") == 0,
                () -> replica("customers").toString());
        assertThat(head()).isEqualTo(interrupted);
        assertThat(orders.countDocuments()).isEqualTo(2);
        assertThat(ack("customers")).isEqualTo(-1);
        signTarget(control, keys, out);
        // Pause the asynchronous reclaimer. A settled scan may publish its bounds and open CDC.
        var cleanup = hold("reclaimPage", 1, this::requestStart);
        try {
            assertThat(head()).containsEntry("complete", true);
            assertThat(head().getLong("items")).isPositive();
            assertThat(CACHE_JOIN_REPLAY.on(cache).countDocuments(new Document("settled", true))).isPositive();
            Await.until("consumer snapshot confirmation while cleanup waits", WAIT,
                    () -> offset().get("progress", Document.class).getList("snapshotCompletedTables", String.class)
                            .containsAll(List.of("orders", "customers")), () -> offset().toString());
            assertThat(orders.countDocuments(new Document("customer_id", 8))).isZero();
        } finally {
            cleanup.resume();
        }
        awaitJoinAck(control, cache, "customers", 0);
        compareRows(0, -1, List.of(List.of(101, 7)), 2);
        Await.until("the recovered reclaimer to drain", WAIT, () -> head().getLong("items") == 0
                && head().getLong("bytes") == 0 && CACHE_JOIN_REPLAY.on(cache).countDocuments() == 0,
                () -> head().toString());
    }

    void verifyFanout() throws Exception {
        seed("(1,'C7',0,'first')");
        execute(mysql, "ALTER TABLE customers MODIFY name VARCHAR(1024)");
        execute(mysql, "DELETE FROM customers");
        var customers = new ArrayList<String>();
        var initial = new ArrayList<List<Object>>();
        var after = new ArrayList<List<Object>>();
        for (int i = 1; i <= 16; i++) {
            String value = "group-" + i + "-" + "x".repeat(960);
            customers.add("(" + i + ",'C7',0,'" + value + "')");
            initial.addAll(java.util.Collections.nCopies(128, List.of(value)));
            after.addAll(java.util.Collections.nCopies(127, List.of(value)));
        }
        for (int id = 101; id < 229; id++) customers.add("(" + id + ",'other',7,'hub')");
        execute(mysql, "INSERT INTO customers VALUES " + String.join(",", customers));
        prepare("SELECT c.name AS label FROM o JOIN c ON o.code=c.code JOIN d ON o.hub=d.hub");
        launch();
        // Hold the remainder of the generation allowance in a fixture sibling. This leaves
        // the ordinary reservation code exactly eight entries and 4096 encoded bytes.
        var scope = CACHE_JOIN_TARGET_OWNERS.on(cache).find().first().get("run", Document.class).get("scope");
        var progress = CACHE_JOIN_PROGRESS.on(cache);
        var id = new Document("scope", scope).append("step", "fixture").append("destination", "busy");
        progress.insertOne(new Document("_id", id).append("version", 1)
                .append("items", 16_384L - 8).append("bytes", 64L * 1024 * 1024 - 4096));
        assertThat(joinChecks(control).get("outcome")).isNotEqualTo("BLOCKED");
        try (var writes = orders.watch().maxAwaitTime(250, java.util.concurrent.TimeUnit.MILLISECONDS).cursor();
                var updates = progress.watch(List.of(new Document("$match",
                new Document("documentKey._id.step", "widen")))).maxAwaitTime(250, java.util.concurrent.TimeUnit.MILLISECONDS).cursor()) {
            interruptCommit(2, this::requestStart);
            var interrupted = head();
            assertThat(interrupted).containsEntry("fragment", 1L).containsEntry("prefix", 0L)
                    .containsEntry("complete", false).containsKeys("pending", "fact");
            assertThat(ack("customers")).isEqualTo(-1);
            assertThat(offset().get("progress", Document.class).getList("snapshotCompletedTables", String.class)).isEmpty();
            compareRows(-1, -1, initial, 0);
            server.kill();
            server.close();
            execute(mysql, "DELETE FROM customers WHERE id=101");
            launch();
            Await.until("takeover to require a new receipt", WAIT, () -> control.failureCode(PIPELINE).isPresent(),
                    () -> control.state(PIPELINE).toString());
            assertThat(control.failureCode(PIPELINE)).contains(IoError.JOIN_TARGET_UNPROVEN.code());
            assertThat(head()).isEqualTo(interrupted);
            assertThat(orders.countDocuments()).isEqualTo(256);
            stop();
            signTarget(control, keys, out);
            start();
            Await.until("the interrupted fan-out to settle and drain", WAIT, () ->
                    aligned("customers", 0) && aligned("orders", -1) && head().getLong("items") == 0
                            && !head().containsKey("event"), () -> "progress=" + head() + " rows=" + orders.countDocuments());
            compareRows(0, -1, after, 2);
            var transactions = new LinkedHashMap<List<Object>, Integer>();
            int physicalRows = 0;
            for (var change = writes.tryNext(); change != null; change = writes.tryNext()) {
                var operation = change.getOperationType();
                assertThat(operation).isIn(com.mongodb.client.model.changestream.OperationType.INSERT,
                        com.mongodb.client.model.changestream.OperationType.DELETE);
                physicalRows += operation == com.mongodb.client.model.changestream.OperationType.INSERT ? 1 : -1;
                transactions.merge(List.of(change.getLsid(), change.getTxnNumber()), 1, Integer::sum);
            }
            assertThat(physicalRows).isEqualTo(2032);
            assertThat(transactions.values()).contains(128, 255);
            System.out.println("Join target writes per transaction " + transactions.values());
            long peakItems = 0;
            long peakBytes = 0;
            int reservations = 0;
            for (var change = updates.tryNext(); change != null; change = updates.tryNext()) {
                var state = change.getFullDocument();
                if (state == null) continue;
                peakItems = Math.max(peakItems, state.getLong("items"));
                peakBytes = Math.max(peakBytes, state.getLong("bytes"));
                if (state.containsKey("pending")) reservations++;
            }
            System.out.println("Join peak items=" + peakItems + " bytes=" + peakBytes + " pending observations=" + reservations);
            assertThat(peakItems).isBetween(2L, 8L);
            assertThat(peakBytes).isBetween(1024L, 4096L);
            assertThat(reservations).isGreaterThan(16);
            assertThat(head()).containsEntry("bytes", 0L);
            assertThat(progress.deleteOne(new Document("_id", id)).getDeletedCount()).isOne();
        }
    }

    void verifyOwner() throws Exception {
        seed("(7,'C7',0,'Alice'),(8,'C7',7,'Bob')");
        prepare("SELECT o.id AS order_id, o.amount AS amount FROM o JOIN c ON o.code=c.code");
        launch();
        var other = new LinkedHashMap<>(workspace(sql, ""));
        other.put("pipeline.tap.yml", other.get("pipeline.tap.yml").replace("id: replica_load", "id: contender"));
        control.apply(other);
        start();
        compare(-1, equalRows(2));
        var rows = orders.find().into(new ArrayList<>());
        var owner = CACHE_JOIN_TARGET_OWNERS.on(cache).find().first();
        var original = offset();
        var request = control.sourceResponse("POST", "/api/pipelines/contender:request-join-target",
                Map.of("step", "widen", "node", "out", "allocation", out,
                        "principal", "fixture-writer", "destination", out + "/orders",
                        "expiresAt", java.time.Instant.now().plusSeconds(300).getEpochSecond()), null);
        assertThat(request.statusCode()).as(request.body()).isEqualTo(409);
        assertThat(request.body()).contains(IoError.JOIN_TARGET_UNPROVEN.code());
        var refused = control.start("contender", List.of(), null);
        assertThat(refused.status()).isEqualTo(409);
        assertThat(refused.body().get("code")).isEqualTo("TS0280007");
        assertThat(refused.findings()).anySatisfy(finding -> {
            assertThat(finding).containsEntry("check", "join-target-identity").containsEntry("behavior", "BLOCK");
            assertThat(finding.get("params").toString()).contains(IoError.JOIN_TARGET_UNPROVEN.code());
        });
        assertThat(offset("contender")).isNull();
        assertThat(orders.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(rows);
        assertThat(CACHE_JOIN_TARGET_OWNERS.on(cache).find().first()).isEqualTo(owner);
        assertThat(offset().get("progress")).isEqualTo(original.get("progress"));
        assertThat(offset().get("ringDoneThrough")).isEqualTo(original.get("ringDoneThrough"));
        System.out.println("Join competing owner refused " + refused.body().get("code") + " same rows and offset");
    }

    private void awaitIndependentCopy(long sequence, String name) {
        var copy = reader.getDatabase(out).getCollection("copy_customers");
        Await.until("independent consumer to publish " + name, WAIT, () -> {
            if (control.failureCode("customer_copy").isPresent())
                throw new AssertionError("Copy failed " + control.failure("customer_copy"));
            return copy.countDocuments(new Document("name", name)) == 1 && offset("customer_copy") != null
                    && ack("customer_copy", "customers") == sequence;
        }, () -> "copy=" + copy.find().into(new ArrayList<>()) + " B=" + offset("customer_copy"));
        System.out.printf("Join shared pid=%d A=%d B=%d name=%s%n",
                server.pid(), ack("customers"), ack("customer_copy", "customers"), name);
    }

    void verifyIndependentPositions() throws Exception {
        seed("(7,'C7',0,'Alice'),(8,'B',7,'Bob')");
        execute(mysql, "INSERT INTO orders VALUES(102,'B',2,30),(103,'B',2,40)");
        prepare("SELECT o.id AS order_id, c.name AS customer_name FROM o JOIN c ON o.code=c.code");
        launch();
        var resources = new LinkedHashMap<>(workspace(sql, ""));
        resources.put("pipeline.tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: customer_copy
                source: [{ id: shop_db, srs: true }]
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: customers
                  sync: [{ id: copy, source: join_output, rename: { prefix: copy_ } }]
                """);
        control.apply(resources);
        control.lifecycle("customer_copy", LifecycleVerb.START);
        awaitIndependentCopy(-1, "Alice");
        start();
        compare(-1, List.of(List.of(101, "Alice"), List.of(102, "Bob"), List.of(103, "Bob")));
        var prior = NativePipelineScopes.current(storage, PIPELINE);
        var copy = offset("customer_copy");
        stop();
        signTarget(control, keys, out, "out", "orders", true);
        control.stop(PIPELINE, true);
        var next = NativePipelineScopes.awaitCleared(control, storage, prior, WAIT);
        assertThat(orders.deleteMany(new Document()).getDeletedCount()).isEqualTo(3);
        signTarget(control, keys, out);
        assertThat(joinChecks(control).get("outcome")).isNotEqualTo("BLOCKED");
        interruptCommit(2, this::requestStart);
        var checkpoint = head();
        assertThat(checkpoint).containsEntry("complete", false).containsEntry("prefix", 1L).containsKey("pending");
        assertThat(checkpoint.get("_id", Document.class).get("scope")).isEqualTo(NativePipelineScopes.document(next));
        assertThat(orders.countDocuments(new Document("order_id", 101).append("customer_name", "Alice"))).isOne();
        assertThat(offset().get("_id", Document.class).get("chain")).isEqualTo(copy.get("_id", Document.class).get("chain"));
        execute(mysql, "UPDATE customers SET name='Ada' WHERE id=7");
        awaitIndependentCopy(0, "Ada");
        assertThat(ack("customers")).isEqualTo(-1);
        server.kill();
        server.close();
        launch();
        Await.until("the interrupted Join to wait for the replacement", WAIT,
                () -> control.failureCode(PIPELINE).isPresent(), () -> control.state(PIPELINE).toString());
        assertThat(control.failureCode(PIPELINE)).contains(IoError.JOIN_TARGET_UNPROVEN.code());
        stop();
        execute(mysql, "UPDATE customers SET name='Bea' WHERE id=8");
        awaitIndependentCopy(1, "Bea");
        assertThat(ack("customers")).isEqualTo(-1);
        assertThat(head()).isEqualTo(checkpoint);
        assertThat(offset("customer_copy")).containsEntry("stateGeneration", copy.get("stateGeneration"))
                .containsEntry("_id", copy.get("_id"));
        signTarget(control, keys, out);
        start();
        awaitJoinAck(control, cache, "customers", 1);
        Await.until("both consumers and replica to align", WAIT, () -> aligned("customers", 1)
                && aligned("orders", -1), () -> offset().toString());
        compareRows(1, -1, List.of(List.of(101, "Ada"), List.of(102, "Bea"), List.of(103, "Bea")), 2);
        awaitIndependentCopy(1, "Ada");
    }

    private void prepareMongo(String source, String query, String output) throws Exception {
        // Keep the SQL reference separate from any relational destination.
        reader.getDatabase(out).createCollection("orders");
        execute(mysql, "CREATE TABLE orders (id INT PRIMARY KEY, code VARCHAR(16), hub INT, amount INT)");
        execute(mysql, "CREATE TABLE customers (id INT PRIMARY KEY, code VARCHAR(16), hub INT, name VARCHAR(64))");
        copyFacts(reader.getDatabase(source).getCollection("orders"));
        launch();
        control.registerConnector("mongodb", ConnectorJars.signedJoinBytes("mongodb"));
        if (relationalTarget != null) control.registerConnector("mysql", ConnectorJars.signedJoinBytes("mysql"));
        sql = query;
        var definitions = new LinkedHashMap<>(workspace(sql, output));
        var sourceUri = SharedMongo.replicaSetUrl(source);
        definitions.put("shop_db.tap.yml", mongoSourceYaml(source, sourceUri));
        control.apply(Map.of("shop_db.tap.yml", definitions.get("shop_db.tap.yml"), "join_output.tap.yml", destination()));
        control.discoverSchema("shop_db", "mongodb", Map.of("uri", sourceUri, "database", source, "preImage", false));
        control.apply(definitions);
        capture = (String) control.srsDetails("shop_db", "").get("capture");
        signTarget(control, keys, out);
    }

    private static String mongoSourceYaml(String source, String sourceUri) {
        return """
                version: tapstate/v1
                kind: source
                id: shop_db
                connector: mongodb
                config: { uri: "%s", database: %s, preImage: false }
                mode: cdc
                tables: [orders, customers]
                """.formatted(sourceUri, source);
    }

    private void copyFacts(MongoCollection<Document> facts) throws Exception {
        execute(mysql, "DELETE FROM orders");
        try (var conn = SharedMySql.connect(mysql); var insert = conn.prepareStatement("INSERT INTO orders VALUES (?,?,?,?)")) {
            for (var row : facts.find()) {
                insert.setObject(1, row.get("id"));
                insert.setObject(2, row.get("code"));
                insert.setObject(3, row.get("hub"));
                insert.setObject(4, row.get("amount"));
                insert.executeUpdate();
            }
        }
    }

    void verifyMissing(boolean keyed, boolean reinsert) throws Exception {
        String source = out + "_input";
        var input = reader.getDatabase(source);
        var facts = input.getCollection("orders");
        var missing = new Document("_id", 41).append("id", 41).append("code", "C7").append("hub", 7).append("amount", 45);
        var remaining = new Document("_id", 42).append("id", 42).append("code", "B").append("hub", 8).append("amount", 45);
        facts.insertMany(List.of(missing, remaining));
        input.getCollection("customers").insertMany(List.of(
                new Document("_id", 7).append("id", 7).append("code", "C7").append("hub", 0).append("name", "Alice"),
                new Document("_id", 8).append("id", 8).append("code", "C7").append("hub", 7).append("name", "Bob"),
                new Document("_id", 9).append("id", 9).append("code", "B").append("hub", 8).append("name", "Carol")));
        prepareMongo(source, "SELECT " + (keyed ? "o.id AS order_id, c.id AS customer_id, " : "")
                + "o.amount AS amount FROM o JOIN c ON o.code=c.code",
                keyed ? ", match_fields: [order_id, customer_id]" : "");
        Await.until("the durable capture baseline", WAIT, () -> {
            var chain = SRS_CHAINS.on(cache).find(new Document("captureId", capture)).first();
            return chain != null && chain.get("checkpoint") != null;
        }, () -> capture);
        interruptCommit(keyed ? 2 : 1, this::requestStart);
        var interrupted = head();
        assertThat(interrupted).containsEntry("prefix", 0L).containsEntry("complete", false).containsKeys("pending", "fact");
        assertThat(orders.countDocuments()).isEqualTo(2);
        assertThat(CACHE_JOIN_FACTS.on(cache).countDocuments()).isZero();
        assertThat(ack("orders")).isEqualTo(-1);
        server.kill();
        server.close();
        assertThat(facts.deleteOne(new Document("_id", 41)).getDeletedCount()).isOne();
        if (reinsert) facts.insertOne(new Document(missing).append("code", "B").append("amount", 91));
        copyFacts(facts);
        launch();
        Await.until("the unresolved writer to prevent takeover", WAIT, () -> control.failureCode(PIPELINE).isPresent(),
                () -> control.state(PIPELINE).toString());
        assertThat(control.failureCode(PIPELINE)).contains(IoError.JOIN_TARGET_UNPROVEN.code());
        stop();
        long sequence = reinsert ? 1 : 0;
        Await.until("the key-only delete to land in the retained ring", WAIT, () -> tail("orders") == sequence,
                () -> "orders=" + tail("orders"));
        var ring = SrsRingbuffer.ringName(offset().get("_id", Document.class).getString("chain"), "orders");
        var deletion = SRS_EVENTS.on(cache).find(new Document("_id.ring", ring).append("_id.seq", 0L)).first();
        System.out.println("Join delete image " + deletion.get("before"));
        assertThat(deletion.get("before", Document.class).keySet()).containsExactly("_id");
        assertThat(head()).isEqualTo(interrupted);
        assertThat(orders.countDocuments()).isEqualTo(2);
        assertThat(ack("orders")).isEqualTo(-1);
        signTarget(control, keys, out);
        var held = hold("finishScan", 1, this::requestStart);
        var expected = new ArrayList<List<Object>>();
        expected.add(keyed ? List.of(42, 9, 45) : List.of(45));
        if (reinsert) expected.add(keyed ? List.of(41, 9, 91) : List.of(91));
        Document replacement;
        try {
            assertThat(ack("orders")).isEqualTo(-1);
            assertThat(head()).containsEntry("complete", false);
            compareRows(-1, -1, expected, 2);
            replacement = orders.find(new Document("amount", 91)).first();
            System.out.printf("Join before CDC keyed=%s reinsert=%s ACK=%d target=%d%n",
                    keyed, reinsert, ack("orders"), orders.countDocuments());
        } finally {
            held.resume();
        }
        awaitJoinAck(control, cache, "orders", sequence);
        Await.until("the original delete and any reinsert to settle", WAIT, () ->
                aligned("customers", -1) && aligned("orders", sequence), () -> offset().toString());
        compareRows(-1, sequence, expected, 2);
        assertThat(orders.find(new Document("amount", 91)).first()).isEqualTo(replacement);
    }

    void verifyTimeLoss() throws Exception {
        seed("(7,'C7',0,'Alice')");
        execute(mysql, "ALTER TABLE orders ADD created_at TIMESTAMP(6) NULL");
        execute(mysql, "UPDATE orders SET created_at='2026-12-15 10:22:33.123456'");
        prepare("SELECT o.id AS order_id, o.created_at AS created_at FROM o JOIN c ON o.code=c.code",
                false, ", match_fields: [order_id]");
        launch();
        requestStart();
        Await.until("the Join target to refuse a lossy timestamp", WAIT,
                () -> control.failureCode(PIPELINE).isPresent(), () -> "state=" + control.state(PIPELINE) + " head=" + head());
        var failure = control.failure(PIPELINE).orElseThrow();
        assertThat(failure.code()).isEqualTo("TS0440008");
        assertThat(failure.params().get("cause").toString()).contains("TS0060003", "loses timestamp precision");
        assertThat(orders.countDocuments()).isZero();
        assertThat(head()).containsEntry("prefix", 0L).containsEntry("complete", false);
        assertThat(ack("orders")).isEqualTo(-1);
    }

    void verifySpecialDoubles() throws Exception {
        var source = out + "_input";
        var input = reader.getDatabase(source);
        var facts = input.getCollection("orders");
        var fact = new Document("_id", 101).append("id", 101).append("code", "C7")
                .append("hub", 7).append("amount", 45).append("reading", 42.5);
        facts.insertOne(fact);
        input.getCollection("customers").insertOne(new Document("_id", 7).append("code", "C7"));
        prepareMongo(source, "SELECT o.id AS order_id, o.reading AS reading FROM o JOIN c ON o.code=c.code",
                ", match_fields: [order_id]");
        start();
        assertThat(orders.find().first().getDouble("reading")).isEqualTo(42.5);
        int seq = 0;
        for (double reading : new double[] {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 42.5}) {
            assertThat(facts.updateOne(new Document("_id", 101),
                    new Document("$set", new Document("reading", reading))).getModifiedCount()).isOne();
            awaitJoinAck(control, cache, "orders", seq++);
            assertThat(orders.find().map(row -> row.getDouble("reading")).into(new ArrayList<>()))
                    .containsExactly(reading);
        }
    }

    void verifyTimestamps(boolean keyed) throws Exception {
        String source = out + "_input";
        var input = reader.getDatabase(source);
        var facts = input.getCollection("orders");
        var created = java.util.Date.from(java.time.Instant.parse("2026-02-01T04:05:06.123Z"));
        var fact = new Document("_id", 101).append("id", 101).append("code", "C7")
                .append("hub", 7).append("amount", 45).append("created_at", created);
        facts.insertOne(fact);
        var customers = input.getCollection("customers");
        customers.insertOne(new Document("_id", 7).append("code", "C7"));
        if (!keyed) customers.insertOne(new Document("_id", 8).append("code", "C7"));
        prepareMongo(source, "SELECT o.id AS order_id, o.created_at AS created_at FROM o JOIN c ON o.code=c.code",
                keyed ? ", match_fields: [order_id]" : "");
        start();
        int copies = keyed ? 1 : 2;
        assertThat(orders.countDocuments(new Document("order_id", 101).append("created_at", created))).isEqualTo(copies);
        var later = new java.util.Date(created.getTime() + 1);
        facts.insertOne(new Document(fact).append("_id", 102).append("id", 102).append("created_at", later));
        awaitJoinAck(control, cache, "orders", 0);
        assertThat(orders.countDocuments(new Document("order_id", 102).append("created_at", later))).isEqualTo(copies);
        assertThat(orders.countDocuments()).isEqualTo(2L * copies);
        assertThat(customers.deleteOne(new Document("_id", 7)).getDeletedCount()).isOne();
        awaitJoinAck(control, cache, "customers", 0);
        assertThat(orders.countDocuments()).isEqualTo(2L * (copies - 1));
        if (!keyed) {
            assertThat(orders.find(new Document("order_id", 101)).first().getDate("created_at")).isEqualTo(created);
            assertThat(orders.find(new Document("order_id", 102)).first().getDate("created_at")).isEqualTo(later);
        }
    }

    void verifyBinaryProjection(boolean keyed) throws Exception {
        String source = out + "_input";
        var input = reader.getDatabase(source);
        var facts = input.getCollection("orders");
        var original = new org.bson.types.Binary((byte) 0x80, new byte[] {0, 1, 127, -1});
        var order = new Document("order_id", 101);
        facts.insertOne(new Document("_id", 101).append("id", 101).append("code", "C7")
                .append("hub", 7).append("amount", 45).append("payload", original));
        var customers = input.getCollection("customers");
        customers.insertOne(new Document("_id", 7).append("code", "C7"));
        if (!keyed) customers.insertOne(new Document("_id", 8).append("code", "C7"));
        prepareMongo(source, "SELECT o.id AS order_id, o.payload AS payload FROM o JOIN c ON o.code=c.code",
                keyed ? ", match_fields: [order_id]" : "");
        start();
        int copies = keyed ? 1 : 2;
        assertThat(orders.find(order).into(new ArrayList<>())).hasSize(copies)
                .allSatisfy(row -> assertThat(row.get("payload")).isEqualTo(original));
        var changed = new org.bson.types.Binary((byte) 0x81, original.getData());
        assertThat(facts.updateOne(new Document("_id", 101),
                new Document("$set", new Document("payload", changed))).getModifiedCount()).isOne();
        awaitJoinAck(control, cache, "orders", 0);
        assertThat(orders.find(order).into(new ArrayList<>())).hasSize(copies)
                .allSatisfy(row -> assertThat(row.get("payload")).isEqualTo(changed));
        assertThat(customers.deleteOne(new Document("_id", 7)).getDeletedCount()).isOne();
        awaitJoinAck(control, cache, "customers", 0);
        assertThat(orders.find().into(new ArrayList<>())).hasSize(copies - 1)
                .allSatisfy(row -> assertThat(row.get("payload")).isEqualTo(changed));
    }

    enum BinaryShape {
        SCALAR, DOCUMENT, ARRAY;

        Object payload(byte subtype) {
            var binary = new org.bson.types.Binary(subtype, new byte[] {0, 1, 127, -1});
            var items = List.of(binary, new Document("value", binary));
            return switch (this) {
                case SCALAR -> binary;
                case DOCUMENT -> new Document("inner", binary).append("items", items);
                case ARRAY -> items;
            };
        }
    }

    void verifyBinaryHistory(BinaryShape shape) throws Exception {
        verifyProjectedHistory(List.of(shape.payload((byte) 0x80), shape.payload((byte) 0x81)));
    }

    void verifyObjectIdHistory() throws Exception {
        var first = new org.bson.types.ObjectId();
        var next = new org.bson.types.ObjectId();
        var original = new Document("value", first).append("literal", first.toHexString());
        var changed = new Document("value", next).append("literal", next.toHexString());
        // Only the BSON type changes on the last update.
        var text = new Document(changed).append("value", next.toHexString());
        verifyProjectedHistory(List.of(original, changed, text));
    }

    private void verifyProjectedHistory(List<Object> values) throws Exception {
        var source = out + "_input";
        var input = reader.getDatabase(source);
        var facts = input.getCollection("orders");
        var order = new Document("order_id", 101);
        facts.insertOne(new Document("_id", 101).append("id", 101).append("code", "C7")
                .append("hub", 7).append("amount", 45).append("payload", values.getFirst()));
        input.getCollection("customers").insertOne(new Document("_id", 7).append("code", "C7"));
        prepareMongo(source, "SELECT o.id AS order_id, o.payload AS payload FROM o JOIN c ON o.code=c.code",
                ", match_fields: [order_id]");
        start();
        for (int i = 0; i < values.size(); i++) {
            var expected = values.get(i);
            if (i > 0) {
                assertThat(facts.updateOne(new Document("_id", 101),
                        new Document("$set", new Document("payload", expected))).getModifiedCount()).isOne();
                awaitJoinAck(control, cache, "orders", i - 1);
            }
            assertThat(orders.find(order).into(new ArrayList<>())).singleElement()
                    .satisfies(row -> assertThat(row.get("payload")).isEqualTo(expected));
        }
    }

    void verifyCandidatePages() throws Exception {
        var source = out + "_input";
        var input = reader.getDatabase(source);
        input.getCollection("orders").insertOne(new Document("_id", 101).append("id", 101).append("code", "C7")
                .append("hub", 7).append("amount", 45));
        var customers = input.getCollection("customers");
        var rows = new ArrayList<Document>();
        for (int i = 0; i < 258; i++) {
            rows.add(new Document("_id", i).append("code", "C7").append("name", "value-" + (i % 257)));
        }
        customers.insertMany(rows);
        prepareMongo(source, "SELECT c.name AS label FROM o JOIN c ON o.code=c.code", "");
        start();
        assertThat(orders.countDocuments()).isEqualTo(258);
        assertThat(orders.distinct("label", String.class).into(new ArrayList<>())).hasSize(257);
        assertThat(orders.countDocuments(new Document("label", "value-0"))).isEqualTo(2);
        assertThat(CACHE_JOIN_RESULTS.on(cache).countDocuments(new Document("active", false))).isZero();
        customers.deleteOne(new Document("_id", 257));
        awaitJoinAck(control, cache, "customers", 0);
        assertThat(orders.countDocuments()).isEqualTo(257);
        assertThat(orders.countDocuments(new Document("label", "value-0"))).isOne();
    }

    void verifyAppendRejected() throws Exception {
        var source = out + "_input";
        var input = reader.getDatabase(source);
        input.getCollection("orders").insertOne(new Document("_id", 101).append("id", 101).append("code", "C7")
                .append("hub", 7).append("amount", 45));
        input.getCollection("customers").insertOne(new Document("_id", 7).append("code", "C7"));
        prepareMongo(source, "SELECT o.id AS order_id FROM o JOIN c ON o.code=c.code",
                ", match_fields: [order_id] }, { id: history, source: join_output, write_mode: append, rename: { prefix: history_ }");
        var result = control.start(PIPELINE, List.of(), null);
        assertThat(result.status()).as(result.body().toString()).isEqualTo(409);
        assertThat(result.findings().toString()).contains("TS0360040");
        assertThat(orders.countDocuments()).isZero();
        assertThat(reader.getDatabase(out).getCollection("history_orders").countDocuments()).isZero();
        assertThat(offset()).isNull();
    }

    void verifyCountedBinary() throws Exception {
        var source = out + "_input";
        var input = reader.getDatabase(source);
        var facts = input.getCollection("orders");
        var binary = new org.bson.types.Binary((byte) 0x80, new byte[] {0, 1, 127, -1});
        var payload = List.of(binary);
        var fact = new Document("_id", 101).append("id", 101).append("code", "C7")
                .append("hub", 7).append("amount", 45).append("payload", payload);
        facts.insertOne(new Document(fact).append("sample", binary));
        input.getCollection("customers").insertOne(new Document("_id", 7).append("code", "C7"));
        prepareMongo(source, "SELECT o.payload AS payload FROM o JOIN c ON o.code=c.code", "");
        start();
        assertThat(projectedPayloads()).containsExactly(payload);
        facts.insertOne(new Document(fact).append("_id", 102).append("id", 102));
        awaitJoinAck(control, cache, "orders", 0);
        assertThat(projectedPayloads()).containsExactly(payload, payload);
        facts.insertOne(new Document(fact).append("_id", 103).append("id", 103).append("sample", binary));
        awaitJoinAck(control, cache, "orders", 1);
        assertThat(projectedPayloads()).containsExactly(payload, payload, payload);
        assertThat(facts.deleteOne(new Document("_id", 102)).getDeletedCount()).isOne();
        awaitJoinAck(control, cache, "orders", 2);
        assertThat(projectedPayloads()).containsExactly(payload, payload);

        stop();
        signTarget(control, keys, out);
        server.close();
        launch();
        start();
        assertThat(ack("orders")).isEqualTo(2);
        facts.insertOne(new Document(fact).append("_id", 104).append("id", 104));
        awaitJoinAck(control, cache, "orders", 3);
        assertThat(projectedPayloads()).containsExactly(payload, payload, payload);
        var other = List.of(new org.bson.types.Binary((byte) 0x81, binary.getData()));
        assertThat(facts.updateOne(new Document("_id", 104),
                new Document("$set", new Document("payload", other))).getModifiedCount()).isOne();
        awaitJoinAck(control, cache, "orders", 4);
        assertThat(projectedPayloads()).containsExactlyInAnyOrder(payload, payload, other);
    }

    private List<Object> projectedPayloads() {
        return orders.find().map(row -> row.get("payload")).into(new ArrayList<>());
    }

    void verifyArrayShapes(boolean nativeId) throws Exception {
        var id = new org.bson.types.ObjectId();
        var inner = List.of(nativeId ? id : id.toHexString());
        verifyContainingArray(id, inner, List.of(inner), nativeId);
    }

    void verifyMixedArray(boolean scalar) throws Exception {
        var id = new org.bson.types.ObjectId();
        Object inner = scalar ? id.toHexString() : List.of(id.toHexString());
        verifyContainingArray(id, inner, List.of(inner, id), !scalar);
    }

    private void verifyContainingArray(org.bson.types.ObjectId id, Object inner, List<?> outer,
            boolean restart) throws Exception {
        var source = out + "_input";
        var input = reader.getDatabase(source);
        var facts = input.getCollection("orders");
        var fact = new Document("_id", 101).append("id", 101).append("code", "C7")
                .append("hub", 7).append("amount", 45).append("sample", id).append("payload", outer);
        facts.insertOne(fact);
        input.getCollection("customers").insertOne(new Document("_id", 7).append("code", "C7"));
        prepareMongo(source, "SELECT o.payload AS payload FROM o JOIN c ON o.code=c.code", "");
        start();
        assertThat(orders.find().first().get("payload")).isEqualTo(outer);
        assertThat(orders.countDocuments(new Document("payload", inner))).isOne();
        facts.insertOne(new Document(fact).append("_id", 102).append("id", 102).append("payload", inner));
        awaitJoinAck(control, cache, "orders", 0);
        assertThat(orders.find().map(row -> row.get("payload")).into(new ArrayList<>()))
                .containsExactlyInAnyOrder(outer, inner);
        if (restart) {
            stop();
            signTarget(control, keys, out);
            server.close();
            launch();
            start();
            assertThat(ack("orders")).isZero();
        }
        assertThat(facts.deleteOne(new Document("_id", 102)).getDeletedCount()).isOne();
        awaitJoinAck(control, cache, "orders", 1);
        assertThat(orders.find().map(row -> row.get("payload")).into(new ArrayList<>()))
                .containsExactly(outer);
    }

    void verifyMongoSource() throws Exception {
        String source = out + "_input";
        var input = reader.getDatabase(source);
        var facts = input.getCollection("orders");
        var dimension = input.getCollection("customers");
        var fact = new Document("_id", 101).append("id", 101).append("code", "C7").append("hub", 7).append("amount", 45);
        facts.insertOne(fact);
        var alice = new Document("_id", 7).append("id", 7).append("code", "C7").append("hub", 0).append("name", "Alice");
        var bob = new Document("_id", 8).append("id", 8).append("code", "C7").append("hub", 7).append("name", "Bob");
        dimension.insertMany(List.of(alice, bob));
        prepareMongo(source, "SELECT o.id AS order_id, o.amount AS amount FROM o JOIN c ON o.code=c.code", "");
        start();
        compare(-1, equalRows(2));
        assertThat(dimension.deleteOne(new Document("_id", 8)).getDeletedCount()).isOne();
        compare(0, equalRows(1));
        stop();
        signTarget(control, keys, out);
        server.close();
        launch();
        start();
        dimension.insertOne(bob);
        compare(1, equalRows(2));
        assertThat(facts.find().into(new ArrayList<>())).containsExactly(fact);
    }

    void verifyMySqlTimestamps(boolean keyed) throws Exception {
        seed(keyed ? "(7,'C7',0,'Alice')" : "(7,'C7',0,'Alice'),(8,'C7',7,'Bob')");
        execute(mysql, "ALTER TABLE orders ADD created_at TIMESTAMP(6) NULL");
        execute(mysql, "UPDATE orders SET created_at='2026-12-15 10:22:33.123456'");
        relationalTarget = SharedMySql.settings(out);
        execute(relationalTarget, "CREATE TABLE orders (order_id INT " + (keyed ? "PRIMARY KEY" : "NOT NULL")
                + ", created_at TIMESTAMP(6) NULL)");
        prepare("SELECT o.id AS order_id, o.created_at AS created_at FROM o JOIN c ON o.code=c.code",
                false, keyed ? ", match_fields: [order_id]" : "");
        launch();
        start();
        int copies = keyed ? 1 : 2;
        compare(-1, java.util.Collections.nCopies(copies,
                List.of(101, java.sql.Timestamp.valueOf("2026-12-15 10:22:33.123456"))));
        execute(mysql, "UPDATE orders SET created_at='2026-12-15 10:22:33.123457'");
        awaitJoinAck(control, cache, "orders", 0);
        var changed = List.<Object>of(101, java.sql.Timestamp.valueOf("2026-12-15 10:22:33.123457"));
        compare(-1, 0, java.util.Collections.nCopies(copies, changed));
        execute(mysql, "DELETE FROM customers WHERE id=7");
        compare(0, 0, java.util.Collections.nCopies(copies - 1, changed));
    }

    void verifyFractionalOffsetsRefused() throws Exception {
        relationalTarget = SharedMySql.settings(out);
        execute(relationalTarget, "CREATE TABLE orders (order_id INT NOT NULL, created_at DATETIME(6) NULL)");
        launch();
        control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
        control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
        var source = out + "_input";
        var input = mongoSourceYaml(source, SharedMongo.replicaSetUrl(source));
        var query = "SELECT o.id AS order_id, o.created_at AS created_at FROM o JOIN c ON o.code=c.code";
        for (var zone : List.of("+05:30", "-03:30")) {
            relationalTarget.put("timezone", zone);
            for (var output : List.of(", match_fields: [order_id]", "")) {
                var definitions = new LinkedHashMap<>(workspace(query, output));
                definitions.put("shop_db.tap.yml", input);
                var refusal = control.applyExpectingRefusal(definitions);
                assertThat(refusal.status()).isEqualTo(400);
                assertThat(refusal.code()).isEqualTo("TS0010016");
                assertThat(refusal.params()).containsEntry("connector", "mysql")
                        .containsEntry("path", "config.timezone").containsEntry("value", zone);
                assertThat(control.artifactIds()).doesNotContain("shop_db", "join_output", PIPELINE);
                assertThat(head()).isNull();
                assertThat(offset()).isNull();
                assertThat(targetDateTimes()).isEmpty();
            }
        }
        relationalTarget.put("timezone", "+08:00");
        control.apply(Map.of("join_output.tap.yml", destination()));
        assertThat(control.artifactIds()).contains("join_output");
    }

    void verifyDateTimeTarget(boolean keyed, String zone) throws Exception {
        var source = out + "_input";
        var input = reader.getDatabase(source);
        var facts = input.getCollection("orders");
        var instant = java.time.Instant.parse("2026-12-15T10:22:33.123Z");
        facts.insertOne(new Document("_id", 101).append("id", 101).append("code", "C7")
                .append("hub", 7).append("amount", 45).append("created_at", java.util.Date.from(instant)));
        var customers = input.getCollection("customers");
        customers.insertOne(new Document("_id", 7).append("code", "C7"));
        if (!keyed) customers.insertOne(new Document("_id", 8).append("code", "C7"));
        relationalTarget = SharedMySql.settings(out);
        relationalTarget.put("timezone", zone);
        execute(relationalTarget, "CREATE TABLE orders (order_id INT " + (keyed ? "PRIMARY KEY" : "NOT NULL")
                + ", created_at DATETIME(6) NULL)");
        prepareMongo(source, "SELECT o.id AS order_id, o.created_at AS created_at FROM o JOIN c ON o.code=c.code",
                keyed ? ", match_fields: [order_id]" : "");
        start();
        int copies = keyed ? 1 : 2;
        var local = java.time.LocalDateTime.ofInstant(instant, java.time.ZoneOffset.of(zone));
        assertThat(targetDateTimes()).containsExactlyElementsOf(java.util.Collections.nCopies(copies, local));
        assertThat(facts.updateOne(new Document("_id", 101), new Document("$set",
                new Document("created_at", java.util.Date.from(instant.plusMillis(1))))).getModifiedCount()).isOne();
        awaitJoinAck(control, cache, "orders", 0);
        var changed = local.plusNanos(1_000_000);
        assertThat(targetDateTimes()).containsExactlyElementsOf(java.util.Collections.nCopies(copies, changed));
        assertThat(customers.deleteOne(new Document("_id", 7)).getDeletedCount()).isOne();
        awaitJoinAck(control, cache, "customers", 0);
        assertThat(targetDateTimes()).containsExactlyElementsOf(java.util.Collections.nCopies(copies - 1, changed));
    }

    private List<java.time.LocalDateTime> targetDateTimes() throws Exception {
        try (var connection = SharedMySql.connect(relationalTarget); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT order_id, created_at FROM orders")) {
            var times = new ArrayList<java.time.LocalDateTime>();
            while (rows.next()) {
                assertThat(rows.getInt(1)).isEqualTo(101);
                times.add(rows.getObject(2, java.time.LocalDateTime.class));
            }
            return times;
        }
    }

    void verifyRelationalTarget() throws Exception {
        seed("(7,'C7',0,'A001'),(8,'C7',7,'a001')");
        relationalTarget = SharedMySql.settings(out);
        prepare("SELECT c.name AS label, o.amount AS amount FROM o JOIN c ON o.code=c.code");
        launch();
        var absent = joinChecks(control);
        assertThat(absent.get("outcome")).isEqualTo("BLOCKED");
        assertThat(absent.get("findings").toString()).contains("TS0060003");
        execute(relationalTarget, "CREATE TABLE orders (label VARCHAR(64) COLLATE utf8mb4_0900_ai_ci, amount INT, UNIQUE KEY legacy (amount))");
        var conflicting = joinChecks(control);
        assertThat(conflicting.get("outcome")).isEqualTo("BLOCKED");
        assertThat(conflicting.get("findings").toString()).contains("TS0060003", "migrate");
        assertThat(head()).isNull();
        assertThat(offset()).isNull();
        execute(relationalTarget, "DROP INDEX legacy ON orders");
        start();
        compare(-1, List.of(List.of("A001", 45), List.of("a001", 45)));
        try (var connection = SharedMySql.connect(relationalTarget); var stmt = connection.createStatement();
                var matches = stmt.executeQuery("SELECT COUNT(*) FROM orders WHERE label='A001'")) {
            assertThat(matches.next()).isTrue();
            assertThat(matches.getInt(1)).isEqualTo(2);
        }
        // Send both changes without waiting for either to settle. They hit the same physical group.
        execute(mysql, "INSERT INTO customers VALUES (9,'C7',9,'A001')");
        execute(mysql, "DELETE FROM customers WHERE id=8");
        compare(1, List.of(List.of("A001", 45), List.of("A001", 45)));
        stop();
        signTarget(control, keys, out);
        server.close();
        launch();
        start();
        execute(mysql, "DELETE FROM customers WHERE id=9");
        compare(2, List.of(List.of("A001", 45)));
    }

    @Override public void close() {
        try {
            if (server != null) server.close();
        } finally {
            reader.close();
            storage.close();
        }
    }
}
