package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.A;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.B;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.SOURCE;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.TABLES;
import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.tapstate.testsupport.DockerGate;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

@EnabledIfSystemProperty(named = "tapstate.e2e.srs-expansion-capacity", matches = "true")
class SrsExpansionCapacityIT {
    private static final Duration WAIT = Duration.ofSeconds(120);
    private static final String C = "customers";
    private static final String D = "products";
    private static final String APP = "srs-expansion-capacity";
    private static final int BURST = 4800;
    private static final int PHASE_SECONDS = 32;
    private static final int SCAN_HOLD_MILLIS = 70_000;

    @Test
    void matchedLoadAndAnOverloadPulseDuringMixedExpansionUseTheOriginalConnector() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        var connector = ConnectorJars.bytesFor("mongodb");
        assertThat(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(connector)))
                .isEqualTo("7fbdbf1ef2965053c9c5e6d28c0c21c3aa2818938ab758b965cc278d61e0c7b4");
        try (var source = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withTmpFs(Map.of("/data/db", "rw,size=1g", "/data/configdb", "rw,size=16m"))
                .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--setParameter", "enableTestCommands=1")) {
            source.start();
            try (var f = new SrsLogJobRecoveryIT.Fixture(db -> tagged(source.getReplicaSetUrl(db)));
                    var process = Tiers.REAL_PROCESS.launch(f.storage);
                    var workers = Executors.newVirtualThreadPerTaskExecutor()) {
                var control = f.configure(process);
                String chain = f.warm(control);
                String capture = f.documents.chain(chain).getString("captureId");
                f.source.getCollection(C).insertOne(row(1, "initial"));
                f.source.getCollection(D).insertOne(row(1, "initial"));

                Phase calibration;
                try (var sample = new Observers(f, "calibration")) {
                    writePairs(f.source, 100, BURST / 2, "calibration");
                    calibration = sample.finish(BURST);
                }
                double oldCapacity = calibration.logRate();
                int rate = Integer.getInteger("tapstate.e2e.srs-expansion-rate",
                        Math.max(8, Math.min(12_000, (int) (oldCapacity * 0.70))));
                System.out.printf(java.util.Locale.ROOT, "SRS capacity calibration oldLog=%.1f/s oldTarget=%.1f/s matchedOffered=%d/s%n",
                        oldCapacity, calibration.targetRate(), rate);

                Phase baseline;
                try (var sample = new Observers(f, "baseline")) {
                    int produced = feed(f.source, 10_000, rate, PHASE_SECONDS, "baseline");
                    baseline = sample.finish(produced);
                    baseline.report("baseline", rate);
                }

                var previous = f.confirmed(chain);
                Phase expanded;
                long openedAt;
                long cAt;
                ReplicaReady replica;
                long requested;
                String replicaSuffix = "/replicas/" + D + "?capture=" + capture;
                var admin = f.sourceClient.getDatabase("admin");
                try (var sample = new Observers(f, "expansion")) {
                    var flow = workers.submit(() -> feed(f.source, 1_000_000, rate, PHASE_SECONDS, "expansion"));
                    Await.until("the matched A/B stream to start before expansion", WAIT, () -> sample.source.size() >= 16,
                            () -> "observed source events=" + sample.source.size());
                    requested = System.currentTimeMillis();
                    f.selection(List.of(A, B, C, D));
                    control.apply(f.workspace);
                    control.discoverSchema(SOURCE, "mongodb", Map.of("uri", f.inputUri, "database", f.source.getName(), "isUri", true));
                    Await.until("both new models on the original sharing chain", WAIT,
                            () -> f.cache.getCollection("srs_models").countDocuments(new Document("_id.chain", chain)
                                    .append("_id.table", new Document("$in", List.of(C, D)))) >= 2,
                            () -> control.srsDetails(SOURCE, "").toString());
                    openedAt = System.currentTimeMillis();
                    f.source.getCollection(C).insertOne(row(2, "log-only"));
                    Await.until("the first C event committed while D is still pending", WAIT,
                            () -> !f.marks(chain, C, 2).isEmpty(), () -> f.documents.chain(chain).toJson());
                    cAt = System.currentTimeMillis();

                    long before = armDScan(admin, f.source.getName());
                    java.util.concurrent.Future<ReplicaReady> ready;
                    try {
                        var response = control.sourceResponse("PUT", "/api/sources/" + SOURCE + "/srs" + replicaSuffix,
                                Map.of("enabled", true), null);
                        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
                        admin.runCommand(new Document("waitForFailPoint", "failCommand").append("timesEntered", before + 1)
                                .append("maxTimeMS", 30_000));
                        assertThat(control.srsDetails(SOURCE, replicaSuffix).get("state")).isNotEqualTo("READY");
                        f.source.getCollection(D).insertOne(row(2, "during-scan"));
                        ready = workers.submit(() -> awaitReplica(control, f.cache, replicaSuffix));
                        int produced = flow.get(45, TimeUnit.SECONDS);
                        expanded = sample.finish(produced);
                        expanded.report("mixed expansion", rate);
                        assertThat(sample.source.values()).anyMatch(value -> value < requested).anyMatch(value -> value > openedAt);
                        if (Boolean.getBoolean("tapstate.e2e.srs-expansion-overload")) {
                            // Keep offered A/B rates matched before probing the writer with a separate burst.
                            assertThat(control.srsDetails(SOURCE, replicaSuffix).get("state")).isNotEqualTo("READY");
                            try (var overload = new Observers(f, "overload")) {
                                writePairs(f.source, 2_000_000, BURST / 2, "overload");
                                var pulse = overload.finish(BURST);
                                assertThat(pulse.offeredRate()).isGreaterThan(pulse.logRate());
                                assertThat(pulse.peakLogBacklog()).isPositive();
                                pulse.report("overload during D scan", 0);
                            }
                        }
                    } finally {
                        admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                    }
                    replica = ready.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                }
                var expectedD = f.source.getCollection(D).find().map(SrsExpansionCapacityIT::identity).into(new ArrayList<>());
                assertThat(replica.rows().find().map(SrsExpansionCapacityIT::identity).into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(expectedD);
                for (String table : TABLES) {
                    assertThat(f.sequence(chain, table)).isGreaterThan(previous.get(table));
                    var expected = f.source.getCollection(table).find().map(SrsExpansionCapacityIT::identity).into(new ArrayList<>());
                    assertThat(f.target.getCollection(table).find().map(SrsExpansionCapacityIT::identity).into(new ArrayList<>()))
                            .containsExactlyInAnyOrderElementsOf(expected);
                }
                assertThat(f.documents.miningChainIds()).containsExactly(chain);
                assertThat(f.documents.chain(chain).getString("captureId")).isEqualTo(capture);
                System.out.printf(java.util.Locale.ROOT,
                        "SRS expansion timing reopen+publication=%dms firstC=%dms readyD=%dms%n",
                        openedAt - requested, cAt - requested, replica.at() - requested);
            }
        }
    }

    private record ReplicaReady(long at, com.mongodb.client.MongoCollection<Document> rows) {}

    private static ReplicaReady awaitReplica(ControlPlane control, MongoDatabase cache, String suffix) {
        return Await.answered("D to become READY and apply the held-scan write", WAIT, () -> {
            var status = control.srsDetails(SOURCE, suffix);
            if (!"READY".equals(status.get("state"))) return java.util.Optional.empty();
            var rows = cache.getCollection((String) status.get("collection"));
            return rows.countDocuments(new Document("_id", 2)) == 1
                    ? java.util.Optional.of(new ReplicaReady(System.currentTimeMillis(), rows)) : java.util.Optional.empty();
        });
    }

    private static String tagged(String uri) { return uri + (uri.contains("?") ? "&" : "?") + "appName=" + APP; }

    private static long armDScan(MongoDatabase admin, String db) {
        return ((Number) admin.runCommand(new Document("configureFailPoint", "failCommand")
                .append("mode", new Document("times", 1))
                .append("data", new Document("failCommands", List.of("find")).append("namespace", db + "." + D)
                        .append("appName", APP).append("blockConnection", true).append("blockTimeMS", SCAN_HOLD_MILLIS))).get("count")).longValue();
    }

    private static int feed(MongoDatabase source, int first, int rate, int seconds, String phase) throws InterruptedException {
        int sent = 0;
        long start = System.nanoTime();
        for (int slot = 1; slot <= seconds * 4; slot++) {
            int expected = slot * rate / 8;
            int each = expected - sent;
            if (each > 0) writePairs(source, first + sent, each, phase);
            sent = expected;
            long remaining = start + slot * 250_000_000L - System.nanoTime();
            if (remaining > 0) Thread.sleep(Duration.ofNanos(remaining));
        }
        return sent * 2;
    }

    private static void writePairs(MongoDatabase source, int first, int each, String phase) {
        for (int offset = 0; offset < each; offset += 128) {
            int start = first + offset;
            int count = Math.min(each - offset, 128);
            for (String table : List.of(A, B)) {
                int parity = table.equals(A) ? 0 : 1;
                var batch = new ArrayList<Document>(count);
                for (int i = start; i < start + count; i++) batch.add(row(i * 2 + parity, phase));
                source.getCollection(table).insertMany(batch);
            }
        }
    }

    private static Document row(int id, String phase) { return new Document("_id", id).append("oid", id).append("name", phase); }

    private static org.assertj.core.groups.Tuple identity(Document row) {
        return org.assertj.core.groups.Tuple.tuple(((Number) row.get("oid")).longValue(), row.getString("name"));
    }

    private static final class Observers implements AutoCloseable {
        final Map<Integer, Long> source = new ConcurrentHashMap<>();
        final Map<Integer, Long> log = new ConcurrentHashMap<>();
        final Map<Integer, Long> target = new ConcurrentHashMap<>();
        final java.util.concurrent.ExecutorService readers = Executors.newVirtualThreadPerTaskExecutor();
        final List<MongoChangeStreamCursor<ChangeStreamDocument<Document>>> cursors;
        final List<java.util.concurrent.Future<?>> reads;

        Observers(SrsLogJobRecoveryIT.Fixture f, String label) {
            var data = List.of(new Document("$match", new Document("fullDocument.name", label)));
            var durable = List.of(new Document("$match", new Document("fullDocument.after.name", label)));
            cursors = List.of(open(f.source.watch(data)), open(f.events.watch(durable)), open(f.target.watch(data)));
            reads = List.of(readers.submit(() -> read(cursors.get(0), source, false)),
                    readers.submit(() -> read(cursors.get(1), log, true)), readers.submit(() -> read(cursors.get(2), target, false)));
        }

        Phase finish(int count) {
            Await.until("the source, SRS log and target to account for " + count + " phase events", WAIT,
                    () -> source.size() == count && log.size() == count && target.size() == count,
                    () -> "counts=" + List.of(source.size(), log.size(), target.size()) + ", observers terminated="
                            + reads.stream().map(java.util.concurrent.Future::isDone).toList());
            assertThat(log.keySet()).containsExactlyInAnyOrderElementsOf(source.keySet());
            assertThat(target.keySet()).containsExactlyInAnyOrderElementsOf(source.keySet());
            return new Phase(Map.copyOf(source), Map.copyOf(log), Map.copyOf(target));
        }

        private static MongoChangeStreamCursor<ChangeStreamDocument<Document>> open(ChangeStreamIterable<Document> changes) {
            return changes.maxAwaitTime(200, TimeUnit.MILLISECONDS).cursor();
        }

        private static void read(MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor, Map<Integer, Long> times, boolean logged) {
            while (!Thread.currentThread().isInterrupted()) {
                var change = cursor.tryNext();
                if (change == null) continue;
                var full = change.getFullDocument();
                var row = logged ? full.get("after", Document.class) : full;
                Integer id = ((Number) row.get("oid")).intValue();
                times.putIfAbsent(id, change.getWallTime().getValue());
            }
        }

        @Override public void close() {
            reads.forEach(read -> read.cancel(true));
            cursors.forEach(MongoChangeStreamCursor::close);
            readers.close();
        }
    }

    private record Phase(Map<Integer, Long> source, Map<Integer, Long> log, Map<Integer, Long> target) {
        double offeredRate() { return rate(source); }
        double logRate() { return rate(log); }
        double targetRate() { return rate(target); }
        long peakLogBacklog() { return peakBacklog(log); }

        void report(String name, int offered) {
            System.out.printf(java.util.Locale.ROOT,
                    "SRS capacity %s n=%d requested=%d/s offered=%.1f/s log=%.1f/s target=%.1f/s peaks%s p99%s max%s drain%sms%n",
                    name, source.size(), offered, offeredRate(), logRate(), rate(target), List.of(peakLogBacklog(), peakBacklog(target)),
                    List.of(delay(log, .99), delay(target, .99)), List.of(delay(log, 1), delay(target, 1)),
                    List.of(java.util.Collections.max(log.values()) - java.util.Collections.max(source.values()),
                            java.util.Collections.max(target.values()) - java.util.Collections.max(source.values())));
        }

        private long delay(Map<Integer, Long> downstream, double percentile) {
            var delays = source.keySet().stream().map(id -> downstream.get(id) - source.get(id)).sorted().toList();
            return delays.get((int) Math.ceil(delays.size() * percentile) - 1);
        }

        private long peakBacklog(Map<Integer, Long> downstream) {
            var deltas = new java.util.TreeMap<Long, Long>();
            source.values().forEach(at -> deltas.merge(at, 1L, Long::sum));
            downstream.values().forEach(at -> deltas.merge(at, -1L, Long::sum));
            long current = 0;
            long peak = 0;
            for (long delta : deltas.values()) {
                current += delta;
                peak = Math.max(peak, current);
            }
            return peak;
        }

        private static double rate(Map<Integer, Long> times) {
            return (times.size() - 1) * 1000.0
                    / Math.max(1, java.util.Collections.max(times.values()) - java.util.Collections.min(times.values()));
        }
    }
}
