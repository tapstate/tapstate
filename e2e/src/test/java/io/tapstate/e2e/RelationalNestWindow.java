package io.tapstate.e2e;

import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.Document;

import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_SRS_CONSUMER_OFFSETS;
import static io.tapstate.adapters.mongostore.SystemCollections.SRS_LOG_BOUNDS;
import static io.tapstate.e2e.BenchmarkRunIT.number;
import static io.tapstate.e2e.RelationalNestBenchmark.until;

final class RelationalNestWindow {
    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);
    private static final long MARKER_BASE = 1_000_000_000L;
    private static final int SLICES = 20;
    private static final String BARRIER = "nest_benchmark_barrier";
    private static final Set<String> TABLES = Set.of("cust_mst", "cust_addr", "acct_mst", "ln_acct",
            "ref_segment_cd", "CARD_MST");

    private RelationalNestWindow() {}

    static void run(BsonDocument entry, BenchmarkRunIT.Evidence evidence, PreparedNativeStore storage,
            TargetWatch watch, Connection pg, Connection mysql, long snapshotFinish) throws Exception {
        try (var client = MongoClients.create(storage.cacheUri()); var p = pg.createStatement();
                var m = mysql.createStatement()) {
            var cache = client.getDatabase(storage.cacheDatabase());
            long priming = System.nanoTime();
            marker(p, m, 1);
            until(entry, "initial CDC markers and persisted acknowledgements", () ->
                    watch.hasMarker(1) && frontiers(cache).caughtUp(2));
            evidence.phase("cdc_readiness", priming);
            pauseUntil(System.nanoTime() + number(entry, "warmup_seconds") * SECOND);

            int seconds = number(entry, "measurement_seconds");
            int rate = number(entry, "rate");
            var rng = new Random(1206);
            var baseline = frontiers(cache);
            var samples = new ArrayList<Map<String, Object>>();
            var markerStarts = new LinkedHashMap<Integer, Long>();
            var commits = new HashMap<String, Long>();
            var pressure = new BenchmarkCdcPressure(evidence, () -> frontiers(cache), rate, seconds);
            pressure.begin("measurement");
            long start = System.nanoTime();
            long startWrites = watch.writesThrough(start);
            long deadline = start + seconds * SECOND;
            int offered = seconds * rate;
            int committed = 0;
            for (int slot = 0; slot < seconds * SLICES; slot++) {
                long due = start + slot * SECOND / SLICES;
                long next = start + (slot + 1) * SECOND / SLICES;
                pauseUntil(due);
                if (System.nanoTime() >= next) continue;
                int second = slot / SLICES;
                if (slot % SLICES == 0) {
                    int stamp = second + 2;
                    markerStarts.put(stamp, System.nanoTime());
                    marker(p, m, stamp);
                }
                int count = (slot + 1) * rate / SLICES - slot * rate / SLICES;
                var batch = new ArrayList<Mutation>(count);
                for (int i = 0; i < count; i++) batch.add(change(rng, slot * (rate + 1) + i));
                writeBatch(pg, p, mysql, m, batch, commits);
                committed += count;
                if (slot % (SLICES * 5) == 0) {
                    watch.assertHealthy();
                    var sample = frontiers(cache);
                    long total = committed + 2L * markerStarts.size();
                    var inputs = new HashMap<>(commits);
                    inputs.merge("cust_mst", (long) markerStarts.size(), Long::sum);
                    inputs.merge("CARD_MST", (long) markerStarts.size(), Long::sum);
                    pressure.record(System.nanoTime() - start, inputs, committed, sample);
                    samples.add(sampled(start, watch, startWrites, baseline, sample, total, committed));
                }
            }
            pauseUntil(deadline);
            long stop = System.nanoTime();
            var stopFrontier = frontiers(cache);
            var finalInputs = new HashMap<>(commits);
            finalInputs.merge("cust_mst", (long) markerStarts.size(), Long::sum);
            finalInputs.merge("CARD_MST", (long) markerStarts.size(), Long::sum);
            pressure.record(deadline - start, finalInputs, committed, stopFrontier);
            long stopWrites = watch.writesThrough(deadline) - startWrites;
            long measuredInputs = committed + 2L * markerStarts.size();
            evidence.result.put("window_business_offered", offered);
            evidence.result.put("window_business_committed", committed);
            evidence.result.put("window_business_commits_per_second", (double) committed / seconds);
            evidence.result.put("pressure_within_tolerance", committed * 100L >= offered * 98L);
            evidence.result.put("window_source_events", committed);
            evidence.result.put("business_commits_by_table", commits);
            evidence.result.put("window_seconds", seconds);
            evidence.result.put("window_target_writes", stopWrites);
            evidence.result.put("window_target_writes_per_second", (double) stopWrites / seconds);
            evidence.result.put("window_samples", samples);
            evidence.result.put("stop_frontiers", sampled(start, watch, startWrites, baseline,
                    stopFrontier, measuredInputs, committed));

            int fence = seconds + 2;
            marker(p, m, fence);
            long expected = baseline.heads() + measuredInputs + 2;
            until(entry, "the exact persisted CDC frontier and both stop markers", () ->
                    watch.hasMarker(fence) && frontiers(cache).caughtUp(expected));
            watch.barrier(entry);
            var drained = frontiers(cache);
            evidence.phase("drain", stop);
            evidence.measure(start, committed, watch.writesThrough(System.nanoTime()) - startWrites);
            evidence.result.put("initial_snapshot_to_window_nanos", start - snapshotFinish);
            evidence.result.put("final_frontiers", drained);
            evidence.result.put("marker_observation", Map.of(
                    "clock", "SQL submission to majority MongoDB change-stream observation on the fixture host",
                    "postgres", latency(markerStarts, watch.postgres),
                    "mysql", latency(markerStarts, watch.mysql)));
        }
    }

    private static Map<String, Object> sampled(long start, TargetWatch watch, long firstWrites, Frontiers baseline,
            Frontiers sample, long committed, long business) {
        long persisted = sample.heads() - baseline.heads();
        long read = sample.read() - baseline.read();
        long confirmed = sample.confirmed() - baseline.confirmed();
        return Map.of("elapsed_nanos", System.nanoTime() - start, "business_committed", business,
                "target_writes", watch.writesThrough(System.nanoTime()) - firstWrites,
                "source_to_srs", committed - persisted, "srs_to_read", persisted - read,
                "read_to_target_confirmation", read - confirmed, "source_to_target_confirmation", committed - confirmed);
    }

    private static Map<String, Number> latency(Map<Integer, Long> starts, Map<Integer, Long> arrivals) {
        var times = starts.entrySet().stream().filter(e -> arrivals.containsKey(e.getKey()))
                .map(e -> arrivals.get(e.getKey()) - e.getValue()).sorted().toList();
        if (times.isEmpty()) return Map.of("committed", starts.size(), "observed", 0);
        return Map.of("committed", starts.size(), "observed", times.size(),
                "p50_nanos", times.get((times.size() - 1) / 2),
                "p95_nanos", times.get((int) Math.ceil(times.size() * 0.95) - 1));
    }

    private static void pauseUntil(long due) throws InterruptedException {
        // Every warm-up and load deadline belongs to the declared workload clock.
        long remaining;
        while ((remaining = due - System.nanoTime()) > 0) {
            long millis = Math.ceilDiv(remaining, TimeUnit.MILLISECONDS.toNanos(1));
            Await.pauseBeforeNextPoll(Duration.ofMillis(millis));
        }
    }

    private static void marker(Statement pg, Statement mysql, int marker) throws SQLException {
        long value = MARKER_BASE + marker;
        pg.executeUpdate("UPDATE bank.cust_mst SET amount=" + value + " WHERE row_id=1");
        mysql.executeUpdate("UPDATE CARD_MST SET amount=" + value + " WHERE row_id=1");
    }

    private static Mutation change(Random rng, int index) {
        int choice = rng.nextInt(98);
        long value = 10_000L + index;
        if (choice < 52) return update("acct_mst", 1 + rng.nextInt(18_188), value, false);
        if (choice < 58) return update("ln_acct", 1 + rng.nextInt(2_998), value, false);
        if (choice < 62) return update("cust_addr", 1 + rng.nextInt(12_463), value, false);
        if (choice < 66) return update("cust_mst", 2 + rng.nextInt(9_999), value, false);
        if (choice < 68) {
            return new Mutation("acct_mst", "INSERT INTO bank.acct_mst VALUES (" + (20_000L + index) + ","
                    + (2 + rng.nextInt(9_999)) + ",'new account'," + value + ")", false);
        }
        return update("CARD_MST", 2 + rng.nextInt(7_548), value, true);
    }

    private static Mutation update(String table, int key, long value, boolean mysql) {
        return new Mutation(table, "UPDATE " + (mysql ? "" : "bank.") + table
                + " SET amount=" + value + " WHERE row_id=" + key, mysql);
    }

    private static void writeBatch(Connection pg, Statement p, Connection mysql, Statement m, List<Mutation> work,
            Map<String, Long> committed) throws SQLException {
        List<Mutation> postgres = work.stream().filter(change -> !change.mysql()).toList();
        List<Mutation> cards = work.stream().filter(Mutation::mysql).toList();
        apply(pg, p, postgres, committed);
        apply(mysql, m, cards, committed);
    }

    private static void apply(Connection db, Statement statement, List<Mutation> work, Map<String, Long> committed)
            throws SQLException {
        if (work.isEmpty()) return;
        db.setAutoCommit(false);
        try {
            for (var mutation : work) statement.addBatch(mutation.sql());
            int[] counts = statement.executeBatch();
            if (counts.length != work.size() ||
                    java.util.Arrays.stream(counts).anyMatch(n -> n != 1 && n != Statement.SUCCESS_NO_INFO)) {
                throw new AssertionError("Source receipt does not cover each requested business mutation");
            }
            db.commit();
            work.forEach(item -> committed.merge(item.table(), 1L, Long::sum));
        } catch (SQLException | RuntimeException | AssertionError error) {
            db.rollback();
            throw error;
        } finally {
            db.setAutoCommit(true);
        }
    }

    private record Mutation(String table, String sql, boolean mysql) {}

    private static Frontiers frontiers(MongoDatabase cache) {
        return frontiers(cache, TABLES);
    }

    static Frontiers frontiers(MongoDatabase cache, Set<String> tables) {
        var heads = new HashMap<String, Long>();
        var reads = new HashMap<String, Long>();
        var confirmations = new HashMap<String, Long>();
        for (var row : SRS_LOG_BOUNDS.on(cache).find().projection(new Document("largestSequence", 1))) {
            if (!(row.get("_id") instanceof String id) || !id.startsWith("srs-log-bounds:")) continue;
            String table = id.substring(id.lastIndexOf('.') + 1);
            if (tables.contains(table)) heads.put(table, seq(row, "largestSequence"));
        }
        for (var row : CACHE_SRS_CONSUMER_OFFSETS.on(cache).find()) {
            var progress = row.get("progress", Document.class);
            if (progress == null) continue;
            readProgress(progress, "perTableSeq", reads, false, tables);
            readProgress(progress, "sinkAckedByTable", confirmations, true, tables);
            readProgress(row, "ringDoneThrough", confirmations, false, tables);
        }
        return new Frontiers(heads, reads, confirmations);
    }

    private static void readProgress(Document doc, String field, Map<String, Long> target, boolean nested, Set<String> tables) {
        for (var entry : doc.getList(field, Document.class, List.of())) {
            String name = entry.getString("table");
            if (tables.contains(name)) {
                Document place = nested ? entry.get("position", Document.class) : entry;
                if (place != null) target.merge(name, seq(place, "sequence"), Math::max);
            }
        }
    }

    private static long seq(Document doc, String field) {
        Number value = doc.get(field, Number.class);
        return value == null || value.longValue() < 0 ? 0 : value.longValue() + 1;
    }

    record Frontiers(Map<String, Long> persistedByTable, Map<String, Long> readByTable,
            Map<String, Long> confirmedByTable) {
        long heads() { return total(persistedByTable); }
        long read() { return total(readByTable); }
        long confirmed() { return total(confirmedByTable); }
        boolean caughtUp(long expected) {
            return heads() == expected && confirmedThroughHeads();
        }
        /**
         * Every table has persisted at least its expected changes, and every persisted change is read and confirmed.
         * The check is per table, so extra events on one table cannot stand in for a change missing on another.
         */
        boolean settled(Map<String, Long> expectedByTable) {
            return expectedByTable.entrySet().stream().allMatch(e ->
                    persistedByTable.getOrDefault(e.getKey(), 0L) >= e.getValue()) && confirmedThroughHeads();
        }
        private boolean confirmedThroughHeads() {
            return persistedByTable.entrySet().stream().allMatch(e ->
                    readByTable.getOrDefault(e.getKey(), 0L) >= e.getValue()
                            && confirmedByTable.getOrDefault(e.getKey(), 0L) >= e.getValue());
        }
        private static long total(Map<String, Long> values) { return values.values().stream().mapToLong(Long::longValue).sum(); }
    }

    static final class TargetWatch implements AutoCloseable {
        private final MongoDatabase db;
        private final String target;
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final Set<String> barriers = ConcurrentHashMap.newKeySet();
        private final Map<Integer, Long> postgres = new ConcurrentHashMap<>();
        private final Map<Integer, Long> mysql = new ConcurrentHashMap<>();
        private final List<Long> writes = new ArrayList<>();
        private final com.mongodb.client.MongoChangeStreamCursor<ChangeStreamDocument<BsonDocument>> cursor;
        private final java.util.function.ObjLongConsumer<BsonDocument> fieldsObserver;
        private final Thread worker;
        private volatile boolean closing;
        private int fence;

        TargetWatch(MongoDatabase db, String target) {
            this(db, target, (fields, at) -> {});
        }

        /** Also hands the written or updated fields of each target write to the observer, with its arrival time. */
        TargetWatch(MongoDatabase db, String target, java.util.function.ObjLongConsumer<BsonDocument> fieldsObserver) {
            this.fieldsObserver = fieldsObserver;
            this.db = db;
            this.target = target;
            cursor = db.watch(List.of(com.mongodb.client.model.Aggregates.match(
                    com.mongodb.client.model.Filters.in("ns.coll", List.of(target, BARRIER)))), BsonDocument.class)
                    .maxAwaitTime(150, TimeUnit.MILLISECONDS).cursor();
            worker = Thread.ofPlatform().daemon().name("nest-target-watch").start(this::observe);
        }

        private void observe() {
            try {
                while (!closing) {
                    var change = cursor.tryNext();
                    if (change != null && change.getNamespace() != null) accept(change);
                }
            } catch (RuntimeException | AssertionError error) {
                if (!closing) failure.set(error);
            }
        }

        private void accept(ChangeStreamDocument<BsonDocument> change) {
            String name = change.getNamespace().getCollectionName();
            if (BARRIER.equals(name) && change.getDocumentKey() != null) {
                barriers.add(change.getDocumentKey().getString("_id").getValue());
                return;
            }
            if (!target.equals(name) || !Set.of("insert", "replace", "update").contains(change.getOperationType().getValue())) return;
            long now = System.nanoTime();
            synchronized (writes) { writes.add(now); }
            var fields = change.getFullDocument();
            var updates = change.getUpdateDescription();
            if (fields == null && updates != null) fields = updates.getUpdatedFields();
            if (fields == null) return;
            fieldsObserver.accept(fields, now);
            remember(fields.get("amount"), postgres, now);
            for (var card : fields.getArray("cards", new org.bson.BsonArray())) {
                if (card.isDocument() && card.asDocument().getNumber("row_id").longValue() == 1) {
                    remember(card.asDocument().get("amount"), mysql, now);
                }
            }
            fields.forEach((path, value) -> {
                if (path.startsWith("cards.") && path.endsWith(".amount")) remember(value, mysql, now);
            });
        }

        private static void remember(BsonValue value, Map<Integer, Long> markers, long now) {
            if (value != null && value.isNumber()) {
                long stamp = value.asNumber().longValue() - MARKER_BASE;
                if (stamp > 0 && stamp <= Integer.MAX_VALUE) markers.putIfAbsent((int) stamp, now);
            }
        }

        boolean hasMarker(int marker) {
            assertHealthy();
            return postgres.containsKey(marker) && mysql.containsKey(marker);
        }

        void barrier(BsonDocument entry) {
            String id = "barrier_" + ++fence;
            db.getCollection(BARRIER).withWriteConcern(WriteConcern.MAJORITY).insertOne(new Document("_id", id));
            until(entry, "the target change stream to reach the measurement barrier", () -> {
                assertHealthy();
                return barriers.contains(id);
            });
        }

        long firstWrite() {
            synchronized (writes) { return writes.getFirst(); }
        }

        long writesThrough(long end) {
            synchronized (writes) {
                int index = java.util.Collections.binarySearch(writes, end);
                return index < 0 ? -index - 1 : index + 1L;
            }
        }

        void assertHealthy() {
            if (failure.get() != null) throw new AssertionError("Majority target observer failed", failure.get());
        }

        @Override public void close() throws InterruptedException {
            closing = true;
            worker.join(3000);
            cursor.close();
            assertHealthy();
        }
    }
}
