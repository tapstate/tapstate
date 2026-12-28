package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.A;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.pipeline;
import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.testsupport.DockerGate;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Date;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

@EnabledIfSystemProperty(named = "tapstate.e2e.srs-reader-window-cost", matches = "true")
class SrsReaderWindowCostIT {
    private static final Duration WAIT = Duration.ofSeconds(90);
    private static final int COUNT = 96;
    private static final int SOURCE_BATCH = 4;
    private static final Duration SOURCE_INTERVAL = Duration.ofMillis(40);
    private static final String BOUNDS = "srs_log_bounds";
    private static final String EVENTS = "srs_events";
    private static final String CONNECTOR_SHA256 =
            "7fbdbf1ef2965053c9c5e6d28c0c21c3aa2818938ab758b965cc278d61e0c7b4";

    @Test
    void fixedOriginalMongoLoadMeasuresLiveWindowChecksAndRestartReplay() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        var connector = MessageDigest.getInstance("SHA-256").digest(ConnectorJars.bytesFor("mongodb"));
        assertThat(HexFormat.of().formatHex(connector)).isEqualTo(CONNECTOR_SHA256);
        try (var fixture = new SrsLogJobRecoveryIT.Fixture()) {
            String chain;
            long liveAck;
            try (var cold = new Observers(fixture, "cold-sample");
                    var live = new Observers(fixture, "live-sample")) {
                try (var server = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                    var control = fixture.configure(server);
                    chain = fixture.warm(control);
                    String ring = SrsRingbuffer.ringName(chain, A);
                    long liveFirst = fixture.sequence(chain, A) + 1;
                    liveAck = liveFirst + COUNT - 1;
                    try (var profile = new ReaderProfile(fixture.cache, ring)) {
                        long started = System.nanoTime();
                        emit(fixture.source.getCollection(A), "live-sample", 1000);
                        awaitAck(fixture, control, chain, liveAck);
                        live.report("live", started, profile, liveFirst, false);
                    }

                    control.lifecycle(pipeline(A), LifecycleVerb.PAUSE);
                    Await.until("the sampled consumer to preserve its ACK in PAUSED", WAIT,
                            () -> control.state(pipeline(A)).filter(PipelineState.PAUSED::equals).isPresent(),
                            () -> control.state(pipeline(A)).toString());
                    emit(fixture.source.getCollection(A), "cold-sample", 2000);
                    long required = liveAck + COUNT;
                    Await.until("the cold sample to reach the source checkpoint before restart", WAIT,
                            () -> SrsLogJobRecoveryIT.frontier(fixture.checkpoint(chain), A) == required,
                            () -> "source sequence=" + SrsLogJobRecoveryIT.frontier(fixture.checkpoint(chain), A));
                    assertThat(fixture.sequence(chain, A)).isEqualTo(liveAck);
                    assertThat(fixture.target.getCollection(A).countDocuments(new Document("name", "cold-sample"))).isZero();
                }

                try (var server = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                    var control = new ControlPlane(server.baseUrl());
                    fixture.storage.loginAndAwaitBusiness(control);
                    assertThat(fixture.sequence(chain, A)).isEqualTo(liveAck);
                    assertThat(control.state(pipeline(A))).contains(PipelineState.PAUSED);
                    try (var profile = new ReaderProfile(fixture.cache, SrsRingbuffer.ringName(chain, A))) {
                        long started = System.nanoTime();
                        control.lifecycle(pipeline(A), LifecycleVerb.RESUME);
                        awaitAck(fixture, control, chain, liveAck + COUNT);
                        cold.report("cold-restart", started, profile, liveAck + 1, true);
                    }
                    var sourceRows = fixture.source.getCollection(A).find()
                            .map(SrsReaderWindowCostIT::businessRow).into(new ArrayList<>());
                    assertThat(fixture.target.getCollection(A).find()
                            .map(SrsReaderWindowCostIT::businessRow).into(new ArrayList<>()))
                            .containsExactlyInAnyOrderElementsOf(sourceRows);
                }
            }
        }
    }

    private static void emit(MongoCollection<Document> source, String label, int firstId) throws InterruptedException {
        long started = System.nanoTime();
        for (int offset = 0; offset < COUNT; offset += SOURCE_BATCH) {
            var rows = new ArrayList<Document>(SOURCE_BATCH);
            for (int i = 0; i < SOURCE_BATCH; i++) {
                int id = firstId + offset + i;
                rows.add(new Document("_id", id).append("oid", id).append("name", label));
            }
            source.insertMany(rows);
            SourceTrafficPacing.waitUntil(started + (offset / SOURCE_BATCH + 1) * SOURCE_INTERVAL.toNanos());
        }
    }

    private static void awaitAck(SrsLogJobRecoveryIT.Fixture fixture, ControlPlane control, String chain, long sequence) {
        Await.until("the sampled Copy to acknowledge sequence " + sequence, WAIT,
                () -> fixture.sequence(chain, A) == sequence,
                () -> "ACK=" + fixture.sequence(chain, A) + ", status=" + control.failure(pipeline(A)));
    }

    private static Document businessRow(Document row) {
        return new Document("oid", ((Number) row.get("oid")).longValue()).append("name", row.getString("name"));
    }

    private static final class Observers implements AutoCloseable {
        private final MongoChangeStreamCursor<ChangeStreamDocument<Document>> source;
        private final MongoChangeStreamCursor<ChangeStreamDocument<Document>> durable;
        private final MongoChangeStreamCursor<ChangeStreamDocument<Document>> target;

        Observers(SrsLogJobRecoveryIT.Fixture fixture, String label) {
            source = watch(fixture.source.getCollection(A), "fullDocument.name", label);
            durable = watch(fixture.events, "fullDocument.after.name", label);
            target = watch(fixture.target.getCollection(A), "fullDocument.name", label);
        }

        void report(String mode, long started, ReaderProfile profile, long firstSequence, boolean cold) {
            double acknowledgedSeconds = (System.nanoTime() - started) / 1_000_000_000.0;
            var written = wallTimes(source, false);
            var logged = wallTimes(durable, true);
            var delivered = wallTimes(target, false);
            assertThat(logged.keySet()).containsExactlyInAnyOrderElementsOf(written.keySet());
            assertThat(delivered.keySet()).containsExactlyInAnyOrderElementsOf(written.keySet());
            var logDelay = delays(written, logged);
            var targetDelay = delays(written, delivered);
            var cost = profile.verify(firstSequence, cold);
            System.out.printf(Locale.ROOT, "SRS reader window cost %s n=%d input-batch=%d interval-ms=%d "
                            + "source-rate=%.2f/s target-span=%dms window-rate=%.2f/s acknowledgement-window=%.3fs "
                            + "log-p99/max=%d/%dms target-p99/max=%d/%dms "
                            + "standalone-bounds=%d transaction-bounds=%d cold-ranges=%d projected-maintenance-ranges=%d "
                            + "reader-window-finds-per-event=%.4f%n",
                    mode, COUNT, SOURCE_BATCH, SOURCE_INTERVAL.toMillis(), (COUNT - 1) * 1000.0 / span(written),
                    span(delivered), COUNT / acknowledgedSeconds, acknowledgedSeconds,
                    p99(logDelay), logDelay.getLast(), p99(targetDelay), targetDelay.getLast(),
                    cost.standaloneBounds(), cost.transactionBounds(), cost.ranges(), cost.projectedRanges(),
                    (cost.standaloneBounds() + 2 * cost.ranges()) / (double) COUNT);
        }

        private static MongoChangeStreamCursor<ChangeStreamDocument<Document>> watch(
                MongoCollection<Document> collection, String path, String label) {
            return collection.watch(List.of(new Document("$match", new Document(path, label))))
                    .maxAwaitTime(200, TimeUnit.MILLISECONDS).cursor();
        }

        private static Map<Integer, Long> wallTimes(MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor,
                boolean logged) {
            var result = new HashMap<Integer, Long>();
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (result.size() < COUNT && System.nanoTime() < deadline) {
                var event = cursor.tryNext();
                if (event == null) continue;
                var row = logged ? event.getFullDocument().get("after", Document.class) : event.getFullDocument();
                int id = logged ? SrsLogJobRecoveryIT.readInt32(row, "oid") : ((Number) row.get("oid")).intValue();
                assertThat(result.put(id, event.getWallTime().getValue())).as("sample event %d", id).isNull();
            }
            assertThat(result).hasSize(COUNT);
            return result;
        }

        private static List<Long> delays(Map<Integer, Long> from, Map<Integer, Long> to) {
            var delays = from.keySet().stream().map(id -> to.get(id) - from.get(id)).sorted().toList();
            assertThat(delays.getFirst()).isNotNegative();
            return delays;
        }

        private static long p99(List<Long> delays) { return delays.get((int) Math.ceil(delays.size() * 0.99) - 1); }

        private static long span(Map<Integer, Long> times) {
            var values = times.values().stream().sorted().toList();
            return values.getLast() - values.getFirst();
        }

        @Override public void close() {
            try (source; durable; target) {
                // Close all three independent change stream observers.
            }
        }
    }

    private record Cost(long standaloneBounds, long transactionBounds, int ranges, int projectedRanges) {}

    private static final class ReaderProfile implements AutoCloseable {
        private final MongoDatabase cache;
        private final String ring;
        private final Date since;

        ReaderProfile(MongoDatabase cache, String ring) {
            this.cache = cache;
            this.ring = ring;
            since = cache.runCommand(new Document("hello", 1)).getDate("localTime");
            cache.runCommand(new Document("profile", 1)
                    .append("filter", new Document("command.find", new Document("$in", List.of(BOUNDS, EVENTS)))));
        }

        Cost verify(long first, boolean cold) {
            var profile = cache.getCollection("system.profile").find(new Document("ts", new Document("$gte", since)))
                    .into(new ArrayList<>());
            // A ring's bounds are a head and a tail document, read by id alone or together.
            var ids = Set.of("srs-log-bounds:" + ring, "srs-log-tail:" + ring);
            var bounds = profile.stream().filter(row -> BOUNDS.equals(command(row).getString("find")))
                    .filter(row -> ids.contains(filterId(row)) || filterId(row) instanceof Document filter
                            && filter.get("$in") instanceof List<?> selected && Set.copyOf(selected).equals(ids)).toList();
            // A point read of the head or the tail examines one document; only the paired $in read may examine two.
            assertThat(bounds).allSatisfy(row -> assertThat(examined(row))
                    .isLessThanOrEqualTo(filterId(row) instanceof Document ? 2 : 1));
            var standalone = bounds.stream().filter(row -> transaction(row) == null).count();
            var allRanges = profile.stream().filter(row -> EVENTS.equals(command(row).getString("find")))
                    .filter(row -> filterId(row) instanceof Document filter
                            && filter.get("$gte") instanceof Document start && ring.equals(start.getString("ring"))
                            && start.get("seq") instanceof Number sequence && sequence.longValue() >= first
                            && sequence.longValue() < first + COUNT)
                    .toList();
            // Prefix-retirement scans project timestamps; replay reads the event bodies in the same range.
            var ranges = allRanges.stream().filter(row -> !command(row).containsKey("projection")).toList();
            if (cold) {
                var covered = new BitSet(COUNT);
                var boundsPerBatch = new ArrayList<Long>(ranges.size());
                assertThat(ranges).isNotEmpty();
                for (var row : ranges) {
                    var filter = (Document) filterId(row);
                    var lower = filter.get("$gte", Document.class);
                    var upper = filter.get("$lte", Document.class);
                    assertThat(upper).isNotNull();
                    assertThat(upper.getString("ring")).isEqualTo(ring);
                    int lo = Math.toIntExact(lower.getLong("seq") - first);
                    int hi = Math.toIntExact(upper.getLong("seq") - first);
                    assertThat(hi).isBetween(lo, COUNT - 1);
                    assertThat(examined(row)).isLessThanOrEqualTo(hi - lo + 1);
                    assertThat(((Number) row.get("nreturned")).intValue()).isEqualTo(hi - lo + 1);
                    covered.set(lo, hi + 1);
                    var tx = transaction(row);
                    assertThat(tx).isNotNull();
                    boundsPerBatch.add(bounds.stream().filter(bound -> Objects.equals(transaction(bound), tx)).count());
                }
                System.out.printf(Locale.ROOT, "SRS cold replay profile covered=%d/%d bounds-finds-per-batch=%s%n",
                        covered.cardinality(), COUNT, boundsPerBatch);
                assertThat(covered.cardinality()).isEqualTo(COUNT);
                assertThat(boundsPerBatch).containsOnly(1L);
            } else {
                assertThat(standalone).isBetween(1L, (long) COUNT);
                assertThat(ranges).isEmpty();
            }
            return new Cost(standalone, bounds.size() - standalone, ranges.size(), allRanges.size() - ranges.size());
        }

        private static Document command(Document profileRow) { return profileRow.get("command", Document.class); }

        private static Object filterId(Document profileRow) {
            return command(profileRow).get("filter", new Document()).get("_id");
        }

        private static int examined(Document profileRow) {
            return ((Number) profileRow.get("docsExamined", 0)).intValue();
        }

        private static Document transaction(Document row) {
            var command = command(row);
            return Boolean.FALSE.equals(command.get("autocommit"))
                    ? new Document("lsid", command.get("lsid")).append("txn", command.get("txnNumber")) : null;
        }

        @Override public void close() { cache.runCommand(new Document("profile", 0).append("filter", "unset")); }
    }
}
