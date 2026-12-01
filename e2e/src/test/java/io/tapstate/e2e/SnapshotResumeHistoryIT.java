package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotResumeHistoryIT {
    private static final String SNAPSHOT = "snapshot_history";
    private static final String CDC = "parallel_cdc";
    private static final int ROWS = 524_288;
    private static final Duration SAMPLE_INTERVAL = Duration.ofSeconds(2);
    private static final Duration WAIT = Duration.ofMinutes(3);

    @BeforeAll
    static void requireRealConnectors() {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
    }

    @Test
    void rebuildingAPartialSnapshotKeepsItsOutboundCounterStart() throws Exception {
        var mysql = SharedMySql.settings("snapshot_resume_history");
        seed(mysql);
        try (var storage = PreparedNativeStore.create();
                var server = RealProcessServer.startPrepared(storage.configurationUri(), "127.0.0.1", port -> List.of(
                        "--tapstate.cluster.id=" + storage.clusterId(), "--tapstate.hz.member-port=0",
                        "--tapstate.hz.jet.cooperative-thread-count=2",
                        "--tapstate.metrics.history.sample-interval=" + SAMPLE_INTERVAL));
                var mongo = MongoClients.create(storage.cacheUri());
                var http = HttpClient.newHttpClient()) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            control.apply(Map.of("source.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: input
                    connector: mysql
                    mode: cdc
                    tables: [bulk_orders, fast_orders]
                    config: { host: "%s", port: %s, database: "%s", username: "%s", password: "%s" }
                    """.formatted(mysql.get("host"), mysql.get("port"), mysql.get("database"),
                            mysql.get("username"), mysql.get("password")),
                    "target.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: output
                    connector: mongodb
                    config: { uri: "%s" }
                    """.formatted(storage.masterUri()),
                    "bulk.tap.yml", pipeline(SNAPSHOT, "bulk_orders"),
                    "cdc.tap.yml", pipeline(CDC, "fast_orders")));
            control.discoverSchema("input", "mysql", mysql);

            var target = mongo.getDatabase(storage.masterDatabase());
            var bulk = target.getCollection("bulk_orders");
            var fast = target.getCollection("fast_orders");
            var history = SystemCollections.CACHE_PIPELINE_RATE_HISTORY.on(mongo.getDatabase(storage.cacheDatabase()));
            control.lifecycle(CDC, LifecycleVerb.START);
            awaitCdc(fast, "before");
            var from = Instant.now();
            control.lifecycle(SNAPSHOT, LifecycleVerb.START);
            var before = awaitIncreasingSamples(history, from);
            var original = control.executionGenerationOf(SNAPSHOT).orElseThrow();
            var beforeFacts = deliveryFacts(control);

            control.lifecycle(SNAPSHOT, LifecycleVerb.PAUSE);
            Await.until("the unfinished snapshot to pause", WAIT,
                    () -> control.state(SNAPSHOT).filter(PipelineState.PAUSED::equals).isPresent(),
                    () -> control.logs(SNAPSHOT));
            long pausedRows = bulk.countDocuments();
            assertThat(pausedRows).as("rows delivered before the snapshot was paused").isBetween(1L, ROWS - 1L);
            updateFast(mysql, "while_paused");
            awaitCdc(fast, "while_paused");
            var resuming = Instant.now();
            control.lifecycle(SNAPSHOT, LifecycleVerb.RESUME);
            long replacement = Await.answered("replacement execution", WAIT,
                    () -> control.executionGenerationOf(SNAPSHOT).filter(generation -> generation > original));
            assertThat(replacement).isEqualTo(original + 1);
            var resumed = awaitIncreasingSamples(history, resuming);
            assertThat(resumed.getDate("countingSince")).isEqualTo(before.getDate("countingSince"));
            assertThat(resumed.get("scope")).isEqualTo(before.get("scope"));
            assertThat(counter(resumed, "records.out")).isGreaterThan(counter(before, "records.out"));
            assertThat(counter(resumed, "bytes.out")).isGreaterThan(counter(before, "bytes.out"));
            var resumedFacts = deliveryFacts(control);
            assertThat(resumedFacts).hasSameSizeAs(beforeFacts);
            for (int i = 0; i < beforeFacts.size(); i++) {
                assertThat(resumedFacts.get(i).get("startTime")).isEqualTo(beforeFacts.get(i).get("startTime"));
                String count = beforeFacts.get(i).containsKey("count") ? "count" : "value";
                assertThat(((Number) resumedFacts.get(i).get(count)).longValue())
                        .isGreaterThan(((Number) beforeFacts.get(i).get(count)).longValue());
            }

            updateFast(mysql, "after_resume");
            awaitCdc(fast, "after_resume");
            Await.until("all snapshot rows at the real target", WAIT, () -> bulk.countDocuments() == ROWS,
                    () -> "target rows=" + bulk.countDocuments());

            Instant to = Instant.now();
            var raw = history(http, server.baseUrl(), control.credential(), from, to, "raw");
            var aggregate = history(http, server.baseUrl(), control.credential(), from, to, "PT5M");
            var retained = samples(history, from);
            var trace = retained.stream().map(Document::toJson).toList();
            System.out.println("snapshot-resume-history=" + JsonWriter.write(Map.of(
                    "pausedTargetRows", pausedRows, "executionFrom", original, "executionTo", replacement,
                    "rawSamples", trace, "rawResponse", raw, "aggregateResponse", aggregate)));
            assertHistory(raw);
            assertHistory(aggregate);

            var missing = consecutiveMissingSamples(retained, before, resumed);
            Instant missingFrom = missing.getFirst().getDate("observedAt").toInstant().plusMillis(1);
            Instant missingTo = missing.getLast().getDate("observedAt").toInstant().plusMillis(1);
            var missingRaw = history(http, server.baseUrl(), control.credential(), missingFrom, missingTo, "raw");
            var missingAggregate = history(http, server.baseUrl(), control.credential(), missingFrom, missingTo, "PT5M");
            System.out.println("snapshot-resume-missing-history=" + JsonWriter.write(Map.of(
                    "rawResponse", missingRaw, "aggregateResponse", missingAggregate)));
            for (var response : List.of(missingRaw, missingAggregate)) {
                assertThat(((List<?>) response.get("segments")).stream().map(Map.class::cast)
                        .map(segment -> segment.get("startReason"))).containsExactly("WINDOW_START");
                assertThat(points(response)).isNotEmpty().allSatisfy(point -> {
                    assertThat(point.get("recordsOut")).isNull();
                    assertThat(point.get("bytesOut")).isNull();
                });
            }
        }
    }

    private static List<Map<?, ?>> deliveryFacts(ControlPlane control) {
        var facts = new ArrayList<Map<?, ?>>();
        var observation = control.metricFacts(SNAPSHOT);
        for (String name : List.of("tapstate.pipeline.records", "tapstate.pipeline.bytes",
                "tapstate.pipeline.record.delivery.duration")) {
            var points = observation.stream().filter(fact -> name.equals(fact.get("name")))
                    .flatMap(fact -> ((List<?>) fact.get("points")).stream()).map(Map.class::cast)
                    .filter(point -> point.containsKey("count")
                            || "out".equals(((Map<?, ?>) point.get("attributes")).get("direction"))).toList();
            assertThat(points).as(name).singleElement().satisfies(point -> {
                assertThat(point.get("startTime")).isNotNull();
                facts.add(point);
            });
        }
        return facts;
    }

    private static List<Document> samples(MongoCollection<Document> history, Instant from) {
        var filter = new Document("pipelineId", SNAPSHOT).append("observedAt", new Document("$gte", Date.from(from)));
        return history.find(filter).sort(new Document("observedAt", 1).append("_id", 1))
                .limit(128).into(new ArrayList<>());
    }

    private static Document awaitIncreasingSamples(MongoCollection<Document> history, Instant from) {
        return Await.answered("two increasing real outbound history samples", WAIT, () -> {
            var positive = samples(history, from).stream().filter(row -> row.getDate("countingSince") != null
                    && counter(row, "records.out") > 0 && counter(row, "bytes.out") > 0).toList();
            if (positive.size() < 2) return Optional.empty();
            var first = positive.getFirst();
            var later = positive.getLast();
            return first.getDate("countingSince").equals(later.getDate("countingSince"))
                    && first.getDate("observedAt").before(later.getDate("observedAt"))
                    && counter(later, "records.out") > counter(first, "records.out")
                    && counter(later, "bytes.out") > counter(first, "bytes.out")
                    ? Optional.of(later) : Optional.empty();
        });
    }

    private static long counter(Document row, String name) {
        return row.get("counters", Document.class).get(name) instanceof Number value ? value.longValue() : 0L;
    }

    private static List<Document> consecutiveMissingSamples(List<Document> retained, Document before, Document resumed) {
        for (int i = 1; i < retained.size(); i++) {
            var left = retained.get(i - 1);
            var right = retained.get(i);
            var leftAt = left.getDate("observedAt");
            var rightAt = right.getDate("observedAt");
            if (leftAt.after(before.getDate("observedAt")) && rightAt.before(resumed.getDate("observedAt"))
                    && leftAt.before(rightAt)
                    && Duration.between(leftAt.toInstant(), rightAt.toInstant()).compareTo(SAMPLE_INTERVAL.multipliedBy(2)) < 0
                    && outboundUnavailable(left) && outboundUnavailable(right)) {
                return List.of(left, right);
            }
        }
        throw new AssertionError("The real recovery must retain consecutive unavailable outbound samples within the gap threshold");
    }

    private static boolean outboundUnavailable(Document row) {
        var counters = row.get("counters", Document.class);
        var evidence = row.get("startupEvidence", Document.class);
        return !row.containsKey("countingSince") && !counters.containsKey("records.out")
                && !counters.containsKey("bytes.out") && (evidence == null || !evidence.containsKey("zeroAt"));
    }

    private static Map<?, ?> history(HttpClient http, URI base, String token, Instant from, Instant to,
            String resolution) throws Exception {
        var path = "/api/pipelines/" + SNAPSHOT + "/metrics/history?from=" + from + "&to=" + to
                + "&resolution=" + resolution;
        var response = http.send(HttpRequest.newBuilder(base.resolve(path)).timeout(Duration.ofSeconds(20))
                .header("Authorization", "Bearer " + token).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return (Map<?, ?>) JsonReader.parse(response.body());
    }

    private static void assertHistory(Map<?, ?> response) {
        var segments = ((List<?>) response.get("segments")).stream().map(Map.class::cast).toList();
        assertThat(segments).isNotEmpty().noneMatch(segment -> "COUNTER_RESET".equals(segment.get("startReason")));
        assertThat(points(response)).anyMatch(point -> point.containsKey("recordsOut") && point.containsKey("bytesOut"));
    }

    private static List<? extends Map<?, ?>> points(Map<?, ?> response) {
        return ((List<?>) response.get("segments")).stream().map(Map.class::cast)
                .flatMap(segment -> ((List<?>) segment.get("points")).stream())
                .map(point -> (Map<?, ?>) point).toList();
    }

    private static void seed(Map<String, Object> mysql) throws Exception {
        try (var connection = SharedMySql.connect(mysql); var sql = connection.createStatement()) {
            sql.execute("CREATE TABLE bulk_orders (id BIGINT PRIMARY KEY, payload VARCHAR(64))");
            sql.execute("INSERT INTO bulk_orders VALUES (1, REPEAT('x', 64))");
            for (int count = 1; count < ROWS; count *= 2) {
                sql.execute("INSERT INTO bulk_orders SELECT id + " + count + ", payload FROM bulk_orders");
            }
            sql.execute("CREATE TABLE fast_orders (id BIGINT PRIMARY KEY, status VARCHAR(16))");
            sql.execute("INSERT INTO fast_orders VALUES (1, 'before')");
        }
    }

    private static void updateFast(Map<String, Object> mysql, String status) throws Exception {
        try (var connection = SharedMySql.connect(mysql);
                var statement = connection.prepareStatement("UPDATE fast_orders SET status=? WHERE id=1")) {
            statement.setString(1, status);
            assertThat(statement.executeUpdate()).isOne();
        }
    }

    private static void awaitCdc(MongoCollection<Document> target, String status) {
        Await.until("the parallel CDC target to contain " + status, WAIT,
                () -> target.countDocuments(new Document("status", status)) == 1, () -> String.valueOf(target.find().first()));
    }

    private static String pipeline(String id, String table) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: input
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: %s
                  sync:
                    - source: output
                """.formatted(id, table);
    }
}
