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
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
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
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotResumeHistoryIT {
    private static final String SNAPSHOT = "snapshot_history";
    private static final String CDC = "parallel_cdc";
    private static final String BULK_TABLE = "bulk_orders";
    private static final int ROWS = 128;
    private static final Duration SAMPLE_INTERVAL = Duration.ofSeconds(2);
    private static final Duration WAIT = Duration.ofMinutes(3);

    @BeforeAll
    static void requireRealConnectors() {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
    }

    @Test
    void rebuildingAPartialSnapshotKeepsItsOutboundCounterStart(@TempDir Path directory) throws Exception {
        var mysql = SharedMySql.settings("snapshot_resume_history");
        seed(mysql);
        var permit = Files.createDirectory(directory.resolve("snapshot-write-gate")).resolve(BULK_TABLE);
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
            control.registerConnector("mongodb", ObservedMongoConnectorJar.buildWriteGate(
                    ConnectorJars.bytesFor("mongodb"), permit));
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
                    "bulk.tap.yml", pipeline(SNAPSHOT, BULK_TABLE),
                    "cdc.tap.yml", pipeline(CDC, "fast_orders")));
            control.discoverSchema("input", "mysql", mysql);

            var target = mongo.getDatabase(storage.masterDatabase());
            var bulk = target.getCollection(BULK_TABLE);
            var fast = target.getCollection("fast_orders");
            var history = SystemCollections.CACHE_PIPELINE_RATE_HISTORY.on(mongo.getDatabase(storage.cacheDatabase()));
            control.lifecycle(CDC, LifecycleVerb.START);
            awaitCdc(fast, "before");
            var from = Instant.now();
            control.lifecycle(SNAPSHOT, LifecycleVerb.START);
            var before = observeTwoBatches(history, from, permit, 0).getLast();
            var original = control.executionGenerationOf(SNAPSHOT).orElseThrow();
            var beforeFacts = deliveryFacts(control);

            var pausing = Instant.now();
            control.lifecycle(SNAPSHOT, LifecycleVerb.PAUSE);
            Await.until("the unfinished snapshot to pause", WAIT,
                    () -> control.state(SNAPSHOT).filter(PipelineState.PAUSED::equals).isPresent(),
                    () -> control.logs(SNAPSHOT));
            long pausedRows = bulk.countDocuments();
            assertThat(pausedRows).as("rows delivered before the snapshot was paused").isBetween(1L, ROWS - 1L);
            updateFast(mysql, "while_paused");
            awaitCdc(fast, "while_paused");
            var missing = Await.answered("two consecutive unavailable outbound history samples while paused", WAIT,
                    () -> consecutiveMissingSamples(samples(history, pausing)));
            var resuming = Instant.now();
            control.lifecycle(SNAPSHOT, LifecycleVerb.RESUME);
            long replacement = Await.answered("replacement execution", WAIT,
                    () -> control.executionGenerationOf(SNAPSHOT).filter(generation -> generation > original));
            assertThat(replacement).isEqualTo(original + 1);
            var resumedSamples = observeTwoBatches(history, resuming, permit, counter(before, "records.out"));
            var resumed = resumedSamples.getLast();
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
            Files.delete(permit.getParent());
            Await.until("all snapshot rows at the real target", WAIT, () -> bulk.countDocuments() == ROWS,
                    () -> "target rows=" + bulk.countDocuments());

            Instant to = Instant.now();
            var token = control.credential();
            var raw = history(http, server.baseUrl(), token, historyPath(from, to, "raw"));
            var aggregate = history(http, server.baseUrl(), token, historyPath(from, to, "PT5M"));
            var retained = samples(history, from);
            var trace = retained.stream().map(Document::toJson).toList();
            System.out.println("snapshot-resume-history=" + JsonWriter.write(Map.of(
                    "pausedTargetRows", pausedRows, "executionFrom", original, "executionTo", replacement,
                    "rawSamples", trace, "rawResponse", raw, "aggregateResponse", aggregate)));
            assertNoCounterReset(raw);
            assertNoCounterReset(aggregate);

            Instant resumedFrom = resumedSamples.getFirst().getDate("observedAt").toInstant();
            Instant resumedTo = resumed.getDate("observedAt").toInstant().plusMillis(1);
            var resumedPoints = Map.of(
                    "RAW", pagedPoints(http, server.baseUrl(), token, historyPath(resumedFrom, resumedTo, "raw")),
                    "PT5M", pagedPoints(http, server.baseUrl(), token, historyPath(resumedFrom, resumedTo, "PT5M")));
            assertThat(resumedPoints).allSatisfy((resolution, points) -> assertThat(points)
                    .as("%s history from %s to %s with positive recordsOut and bytesOut deltas",
                            resolution, resumedFrom, resumedTo)
                    .anyMatch(point -> !Instant.parse((String) point.get("intervalStart")).isBefore(resumedFrom)
                            && hasPositiveDelta(point, "recordsOut") && hasPositiveDelta(point, "bytesOut")));

            Instant missingFrom = missing.getFirst().getDate("observedAt").toInstant().plusMillis(1);
            Instant missingTo = missing.getLast().getDate("observedAt").toInstant().plusMillis(1);
            var missingRaw = history(http, server.baseUrl(), token, historyPath(missingFrom, missingTo, "raw"));
            var missingAggregate = history(http, server.baseUrl(), token, historyPath(missingFrom, missingTo, "PT5M"));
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

    private static List<Document> observeTwoBatches(MongoCollection<Document> history, Instant from,
            Path permit, long previousRows) throws Exception {
        Files.createFile(permit);
        var first = Await.answered("history to retain the first permitted snapshot row", WAIT,
                () -> samples(history, from).stream().filter(sample -> sample.getDate("countingSince") != null
                        && counter(sample, "records.out") == previousRows + 1
                        && counter(sample, "bytes.out") > 0).findFirst());
        Files.createFile(permit);
        return awaitIncreasingSamples(history, first.getDate("observedAt").toInstant());
    }

    private static List<Document> awaitIncreasingSamples(MongoCollection<Document> history, Instant from) {
        return Await.answered("two increasing real outbound history samples", WAIT, () -> {
            var retained = samples(history, from);
            for (int i = 1; i < retained.size(); i++) {
                var left = retained.get(i - 1);
                var right = retained.get(i);
                var start = left.getDate("countingSince");
                var leftAt = left.getDate("observedAt").toInstant();
                var rightAt = right.getDate("observedAt").toInstant();
                if (start != null && start.equals(right.getDate("countingSince")) && leftAt.isBefore(rightAt)
                        && Duration.between(leftAt, rightAt).compareTo(SAMPLE_INTERVAL.multipliedBy(2)) < 0
                        && counter(left, "records.out") > 0 && counter(left, "bytes.out") > 0
                        && counter(right, "records.out") > counter(left, "records.out")
                        && counter(right, "bytes.out") > counter(left, "bytes.out")) {
                    return Optional.of(List.of(left, right));
                }
            }
            return Optional.empty();
        });
    }

    private static long counter(Document row, String name) {
        return row.get("counters", Document.class).get(name) instanceof Number value ? value.longValue() : 0L;
    }

    private static Optional<List<Document>> consecutiveMissingSamples(List<Document> retained) {
        for (int i = 1; i < retained.size(); i++) {
            var left = retained.get(i - 1);
            var right = retained.get(i);
            var leftAt = left.getDate("observedAt");
            var rightAt = right.getDate("observedAt");
            if (leftAt.before(rightAt)
                    && Duration.between(leftAt.toInstant(), rightAt.toInstant()).compareTo(SAMPLE_INTERVAL.multipliedBy(2)) < 0
                    && outboundUnavailable(left) && outboundUnavailable(right)) {
                return Optional.of(List.of(left, right));
            }
        }
        return Optional.empty();
    }

    private static boolean outboundUnavailable(Document row) {
        var counters = row.get("counters", Document.class);
        var evidence = row.get("startupEvidence", Document.class);
        return !row.containsKey("countingSince") && !counters.containsKey("records.out")
                && !counters.containsKey("bytes.out") && (evidence == null || !evidence.containsKey("zeroAt"));
    }

    private static String historyPath(Instant from, Instant to, String resolution) {
        return "/api/pipelines/" + SNAPSHOT + "/metrics/history?from=" + from + "&to=" + to
                + "&resolution=" + resolution;
    }

    private static Map<?, ?> history(HttpClient http, URI base, String token, String path) throws Exception {
        var response = http.send(HttpRequest.newBuilder(base.resolve(path)).timeout(Duration.ofSeconds(20))
                .header("Authorization", "Bearer " + token).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return (Map<?, ?>) JsonReader.parse(response.body());
    }

    private static List<Map<?, ?>> pagedPoints(HttpClient http, URI base, String token, String path) throws Exception {
        var points = new ArrayList<Map<?, ?>>();
        String cursor = null;
        do {
            var pagePath = path + "&limit=1";
            if (cursor != null) {
                pagePath += "&cursor=" + URLEncoder.encode(cursor, StandardCharsets.UTF_8);
            }
            var page = history(http, base, token, pagePath);
            points.addAll(points(page));
            cursor = (String) page.get("nextCursor");
        } while (cursor != null);
        return points;
    }

    private static boolean hasPositiveDelta(Map<?, ?> point, String metric) {
        return point.get(metric) instanceof Map<?, ?> rate
                && rate.get("delta") instanceof Number delta && delta.doubleValue() > 0;
    }

    private static void assertNoCounterReset(Map<?, ?> response) {
        var segments = ((List<?>) response.get("segments")).stream().map(Map.class::cast).toList();
        assertThat(segments).isNotEmpty().noneMatch(segment -> "COUNTER_RESET".equals(segment.get("startReason")));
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
                    - { source: output%s }
                """.formatted(id, table, SNAPSHOT.equals(id)
                        ? ", execution: { parallelism: 1, batch: { max_records: 1 } }" : "");
    }
}
