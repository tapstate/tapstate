package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.A;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.B;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.SOURCE;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.TABLES;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.frontier;
import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.FullDocument;
import io.tapstate.testsupport.DockerGate;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

@EnabledIfSystemProperty(named = "tapstate.e2e.srs-keyed-replica-cost", matches = "true")
class SrsKeyedReplicaCostIT {
    private static final Duration WAIT = Duration.ofSeconds(90);
    private static final String D = "products";
    private static final int SNAPSHOT_ROWS = 4096;
    private static final int SLOTS = 200;
    private static final int OLD_EVENTS_PER_TABLE = 2;
    private static final int KEYED_UPDATES_PER_SLOT = 4;
    private static final long SLOT_NANOS = Duration.ofMillis(100).toNanos();
    private static final String ORIGINAL_PDK = "7fbdbf1ef2965053c9c5e6d28c0c21c3aa2818938ab758b965cc278d61e0c7b4";

    @Test
    void keyedSnapshotAndMatchedCdcMeasureTheMarginalReplicaCost() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        assertThat(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(ConnectorJars.bytesFor("mongodb"))))
                .isEqualTo(ORIGINAL_PDK);
        try (var f = new SrsLogJobRecoveryIT.Fixture(); var server = Tiers.REAL_PROCESS.launch(f.storage)) {
            var input = f.source.getCollection(D);
            input.insertMany(IntStream.rangeClosed(1, SNAPSHOT_ROWS)
                    .mapToObj(id -> row(id, "seed").append("stable", "preserved")).toList());
            var control = f.configure(server);
            String chain = f.warm(control);
            String capture = f.documents.chain(chain).getString("captureId");
            f.selection(List.of(A, B, D));
            control.apply(f.workspace);
            Await.until("D to join the existing capture before either test phase", WAIT,
                    () -> f.documents.chain(chain).getList("servingTables", String.class).contains(D),
                    () -> f.documents.chain(chain).toJson());
            assertThat(input.updateOne(new Document("_id", SNAPSHOT_ROWS), setName("warm")).getModifiedCount()).isOne();
            Await.until("D's warm-up change to have a durable table position", WAIT,
                    () -> f.checkpoint(chain).getList("tables", Document.class).stream()
                            .anyMatch(table -> D.equals(table.getString("table")) && table.getLong("sequence") >= 0),
                    () -> f.checkpoint(chain).toJson());

            var controls = f.cache.getCollection("srs_replica_control");
            var replicaIdentity = new Document("_id.sourceId", SOURCE).append("_id.table", D);
            assertThat(controls.countDocuments(replicaIdentity)).isZero();
            measureCdc(f, chain, "replica-off", 10_000, null);
            assertThat(controls.countDocuments(replicaIdentity)).isZero();

            String suffix = "/replicas/" + D + "?capture=" + capture;
            MongoCollection<Document> replica;
            try (var phases = watch(controls.watch(List.of(new Document("$match", new Document("fullDocument._id.sourceId", SOURCE)
                    .append("fullDocument._id.table", D)))))) {
                long requestStarted = System.nanoTime();
                var response = control.sourceResponse("PUT", "/api/sources/" + SOURCE + "/srs" + suffix,
                        Map.of("enabled", true), null);
                assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
                long scanStart = phaseTime(phases, List.of("BUILDING"));
                long scanEnd = phaseTime(phases, List.of("CATCHING_UP", "READY"));
                var ready = Await.answered("the discovered-key replica to become ready", WAIT, () -> {
                    var state = control.srsDetails(SOURCE, suffix);
                    return "READY".equals(state.get("state")) ? Optional.of(state) : Optional.empty();
                });
                long readyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - requestStarted);
                assertThat(ready.get("rowKey")).isEqualTo(Map.of("kind", "DISCOVERED", "fields", List.of("_id")));
                replica = f.cache.getCollection((String) ready.get("collection"));
                assertThat(replica.countDocuments()).isEqualTo(SNAPSHOT_ROWS);
                assertKeyedRows(input, replica);
                long scanMs = scanEnd - scanStart;
                assertThat(scanMs).isPositive();
                System.out.printf(Locale.ROOT, "SRS keyed full load rows=%d scan=%dms rows/s=%.2f enable-to-ready=%dms%n",
                        SNAPSHOT_ROWS, scanMs, SNAPSHOT_ROWS * 1000.0 / scanMs, readyMs);
            }
            try (var profile = new PredecessorProfile(f.cache, replica.getNamespace().getCollectionName())) {
                var keyedIds = measureCdc(f, chain, "replica-yes", 20_000, replica);
                long required = frontier(f.checkpoint(chain), D);
                Await.until("the discovered-key replica to ACK the final durable position", WAIT,
                        () -> controls.find(replicaIdentity).first().getLong("acknowledgedThrough") == required,
                        () -> controls.find(replicaIdentity).first().toJson());
                profile.verify(keyedIds);
            }
            assertKeyedRows(input, replica);
            assertThat(f.documents.miningChainIds()).containsExactly(chain);
            assertThat(f.documents.chain(chain).getString("captureId")).isEqualTo(capture);
        }
    }

    private static List<Integer> measureCdc(SrsLogJobRecoveryIT.Fixture f, String chain, String label, int start,
            MongoCollection<Document> replica) throws InterruptedException {
        int oldCount = SLOTS * OLD_EVENTS_PER_TABLE;
        int keyedCount = SLOTS * KEYED_UPDATES_PER_SLOT;
        var before = f.checkpoint(chain);
        try (var source = watch(f.source.watch(byLabel("fullDocument.name", label)));
                var log = watch(f.events.watch(byLabel("fullDocument.after.name", label)));
                var target = watch(f.target.watch(byLabel("fullDocument.name", label)));
                var applied = replica == null ? null : watch(replica.watch(byLabel("fullDocument.name", label)))) {
            long started = System.nanoTime();
            for (int slot = 0; slot < SLOTS; slot++) {
                for (int table = 0; table < TABLES.size(); table++) {
                    int id = start + slot * OLD_EVENTS_PER_TABLE * TABLES.size() + table * OLD_EVENTS_PER_TABLE;
                    f.source.getCollection(TABLES.get(table)).insertMany(List.of(row(id, label), row(id + 1, label)));
                }
                int first = slot * KEYED_UPDATES_PER_SLOT + 1;
                var updates = IntStream.range(first, first + KEYED_UPDATES_PER_SLOT)
                        .mapToObj(id -> new UpdateOneModel<Document>(new Document("_id", id), setName(label))).toList();
                assertThat(f.source.getCollection(D).bulkWrite(updates).getModifiedCount()).isEqualTo(KEYED_UPDATES_PER_SLOT);
                long remaining = started + (slot + 1) * SLOT_NANOS - System.nanoTime();
                if (remaining > 0) Thread.sleep(Duration.ofNanos(remaining));
            }

            Await.until("exact A/B consumer and D capture advancement for " + label, WAIT, () -> {
                var checkpoint = f.checkpoint(chain);
                return TABLES.stream().allMatch(table -> f.sequence(chain, table) == frontier(before, table) + oldCount
                        && f.sequence(chain, table) == frontier(checkpoint, table))
                        && frontier(checkpoint, D) == frontier(before, D) + keyedCount;
            }, () -> f.confirmed(chain) + " " + f.checkpoint(chain).toJson());
            var written = times(source, oldCount * TABLES.size() + keyedCount, false, "oid");
            var committed = times(log, written.size(), true, "_id");
            var delivered = times(target, oldCount * TABLES.size(), false, "oid");
            var oldIds = written.keySet().stream().filter(id -> id >= start).toList();
            var keyedIds = written.keySet().stream().filter(id -> id <= SNAPSHOT_ROWS).toList();
            assertThat(oldIds).hasSize(oldCount * TABLES.size());
            assertThat(keyedIds).hasSize(keyedCount);
            assertThat(committed.keySet()).containsExactlyInAnyOrderElementsOf(written.keySet());
            assertThat(delivered.keySet()).containsExactlyInAnyOrderElementsOf(oldIds);
            for (String table : List.of(A, B)) {
                assertThat(f.target.getCollection(table).find().map(SrsKeyedReplicaCostIT::businessRow).into(new ArrayList<>()))
                        .containsExactlyInAnyOrderElementsOf(f.source.getCollection(table).find()
                                .map(SrsKeyedReplicaCostIT::businessRow).into(new ArrayList<>()));
            }
            double keyedRate = Double.NaN;
            if (applied != null) {
                var replicaWrites = times(applied, keyedCount, false, "_id");
                assertThat(replicaWrites.keySet()).containsExactlyInAnyOrderElementsOf(keyedIds);
                keyedRate = rate(replicaWrites);
            }
            System.out.printf(Locale.ROOT, "SRS keyed CDC %s old=%d keyed=%d source/s=%.2f log/s=%.2f "
                            + "old-target/s=%.2f D-applied/s=%.2f old-log-p99/max=%s old-target-p99/max=%s A/B ACK=%s D frontier=%d%n",
                    label, oldIds.size(), keyedIds.size(), rate(written), rate(committed), rate(delivered), keyedRate,
                    latency(oldIds, written, committed), latency(oldIds, written, delivered), f.confirmed(chain),
                    frontier(f.checkpoint(chain), D));
            return keyedIds;
        }
    }

    private static final class PredecessorProfile implements AutoCloseable {
        private final MongoDatabase cache;
        private final Date since;
        private final Document observedCommands;

        private PredecessorProfile(MongoDatabase cache, String replica) {
            assertThat(replica).startsWith("sr_");
            this.cache = cache;
            var find = new Document("command.find", replica).append("command.projection._id", 1);
            var continuation = new Document("command.collection", replica)
                    .append("command.getMore", new Document("$exists", true))
                    .append("originatingCommand.find", replica).append("originatingCommand.projection._id", 1);
            observedCommands = new Document("$or", List.of(find, continuation));
            since = cache.runCommand(new Document("hello", 1)).getDate("localTime");
            cache.runCommand(new Document("profile", 1).append("filter", observedCommands));
        }

        private void verify(List<Integer> keyedIds) {
            var commands = cache.getCollection("system.profile")
                    .find(new Document(observedCommands).append("ts", new Document("$gte", since))).into(new ArrayList<>());
            var covered = new HashSet<Integer>();
            var queried = new java.util.IntSummaryStatistics();
            var returned = new java.util.IntSummaryStatistics();
            long continuations = 0;
            for (var command : commands) {
                returned.accept(command.get("nreturned", Number.class).intValue());
                var wire = command.get("command", Document.class);
                if (wire.containsKey("getMore")) {
                    continuations++;
                    continue;
                }
                assertThat(wire.get("projection", Document.class)).isEqualTo(new Document("_id", 1));
                var filter = wire.get("filter", Document.class);
                assertThat(filter.keySet()).containsExactly("_id");
                var keys = filter.get("_id", Document.class).getList("$in", Number.class);
                assertThat(keys).isNotEmpty().doesNotHaveDuplicates();
                queried.accept(keys.size());
                keys.forEach(key -> covered.add(key.intValue()));
            }
            assertThat(covered).containsExactlyInAnyOrderElementsOf(keyedIds);
            assertThat(queried.getMax()).isGreaterThan(1);
            assertThat(returned.getMax()).isGreaterThan(1);
            assertThat(returned.getSum()).isEqualTo(queried.getSum());
            assertThat(commands.size()).isLessThan(keyedIds.size());
            System.out.printf(Locale.ROOT, "SRS replica predecessor wire proof events=%d covered=%d finds=%d getMore=%d "
                            + "queried=%d keys/find[min=%d,max=%d,mean=%.2f] returned=%d rows/command[min=%d,max=%d,mean=%.2f] "
                            + "commands/replica-event=%.4f%n", keyedIds.size(), covered.size(), queried.getCount(), continuations,
                    queried.getSum(), queried.getMin(), queried.getMax(), queried.getAverage(), returned.getSum(),
                    returned.getMin(), returned.getMax(), returned.getAverage(), (double) commands.size() / keyedIds.size());
        }

        @Override
        public void close() {
            cache.runCommand(new Document("profile", 0).append("filter", "unset"));
        }
    }

    private static List<Document> byLabel(String field, String label) {
        return List.of(new Document("$match", new Document(field, label)));
    }

    private static MongoChangeStreamCursor<ChangeStreamDocument<Document>> watch(ChangeStreamIterable<Document> stream) {
        return stream.fullDocument(FullDocument.UPDATE_LOOKUP).maxAwaitTime(200, TimeUnit.MILLISECONDS).cursor();
    }

    private static long phaseTime(MongoChangeStreamCursor<ChangeStreamDocument<Document>> stream, List<String> phases) {
        return Await.answered("durable replica phase " + phases, WAIT, () -> {
            var event = stream.tryNext();
            return event != null && phases.contains(event.getFullDocument().getString("phase"))
                    ? Optional.of(event.getWallTime().getValue()) : Optional.empty();
        });
    }

    private static Map<Integer, Long> times(MongoChangeStreamCursor<ChangeStreamDocument<Document>> stream,
            int expected, boolean log, String idField) {
        var result = new HashMap<Integer, Long>();
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (result.size() < expected && System.nanoTime() < deadline) {
            var event = stream.tryNext();
            if (event == null) continue;
            var image = log ? event.getFullDocument().get("after", Document.class) : event.getFullDocument();
            int id = image.get(idField, Number.class).intValue();
            assertThat(result.put(id, event.getWallTime().getValue())).as("measured event %s", id).isNull();
        }
        assertThat(result).hasSize(expected);
        return result;
    }

    private static List<Long> latency(List<Integer> ids, Map<Integer, Long> written, Map<Integer, Long> applied) {
        var values = ids.stream().map(id -> applied.get(id) - written.get(id)).sorted().toList();
        assertThat(values.getFirst()).isNotNegative();
        return List.of(values.get((int) Math.ceil(values.size() * 0.99) - 1), values.getLast());
    }

    private static double rate(Map<Integer, Long> times) {
        var bounds = times.values().stream().mapToLong(Long::longValue).summaryStatistics();
        return (bounds.getCount() - 1) * 1000.0 / Math.max(1, bounds.getMax() - bounds.getMin());
    }

    private static void assertKeyedRows(MongoCollection<Document> source, MongoCollection<Document> replica) {
        assertThat(replica.find().map(SrsKeyedReplicaCostIT::keyedRow).into(new ArrayList<>()))
                .containsExactlyInAnyOrderElementsOf(source.find().map(SrsKeyedReplicaCostIT::keyedRow).into(new ArrayList<>()));
    }

    private static Document keyedRow(Document row) {
        return businessRow(row).append("_id", row.get("_id", Number.class).longValue()).append("stable", row.getString("stable"));
    }

    private static Document businessRow(Document row) {
        return new Document("oid", row.get("oid", Number.class).longValue()).append("name", row.getString("name"));
    }

    private static Document row(int id, String name) { return new Document("_id", id).append("oid", id).append("name", name); }

    private static Document setName(String name) { return new Document("$set", new Document("name", name)); }
}
