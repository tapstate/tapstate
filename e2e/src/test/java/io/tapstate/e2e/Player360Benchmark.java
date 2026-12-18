package io.tapstate.e2e;

import com.mongodb.ReadConcern;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import io.tapstate.core.lifecycle.LifecycleVerb;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.Document;

import static io.tapstate.e2e.BenchmarkRunIT.digest;
import static io.tapstate.e2e.BenchmarkRunIT.number;
import static io.tapstate.e2e.BenchmarkRunIT.text;
import static io.tapstate.e2e.RelationalNestBenchmark.until;

/**
 * Stepped CDC load through a filtered, nested and rolled-up player document, followed by a fixed burst and a
 * complete readback against the source databases.
 *
 * <p>Each step offers a fixed business mutation rate. Latency comes from probes on both source paths: a player
 * name update in PostgreSQL and a newest bet in MySQL that reaches the document through the rollup. A step is
 * held when its probe p99 stays within the declared bound and the unconfirmed backlog does not grow. The ladder
 * stops after the first step that is not held. The burst then measures how long a fixed backlog takes to drain.
 */
final class Player360Benchmark {
    static final String SPEC = "specs/nest-player360-step.json";
    static final String PIPELINE = "perf_player_360";
    private static final String TARGET = "player_360";
    static final int NAME_PROBE = 900_001;
    static final int BET_PROBE = 900_002;
    private static final int PROBE_BET_BASE = 50_000_000;
    private static final Set<String> TABLES = Set.of("players", "contacts", "bets");
    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);
    private static final int SLICES = 20;
    private static final String PROBE_SOURCE =
            "player360 probe statement completion to majority MongoDB change-stream or poll observation";

    private Player360Benchmark() {}

    static boolean applies(BsonDocument definition) {
        return SPEC.equals(text(definition, "spec"));
    }

    static void run(BsonDocument entry, Map<String, Path> artifacts, Path folder, BenchmarkRunIT.Evidence evidence)
            throws Exception {
        var scenario = entry.getDocument("case").getDocument("workload_spec").getDocument("scenario");
        var parameters = scenario.getDocument("parameters");
        int rows = number(entry, "rows");
        int players = Player360Workload.playersFor(rows);
        if (text(entry, "scale").equals("formal") && rows != players * Player360Workload.ROWS_PER_PLAYER) {
            throw new IllegalArgumentException("The player recipe row count must be fourteen rows per player");
        }
        if (players >= NAME_PROBE) {
            throw new IllegalArgumentException("The player recipe supports fewer than " + NAME_PROBE + " players");
        }
        var workload = new Player360Workload(players, number(parameters, "seed"));
        var counts = new LinkedHashMap<String, Integer>();
        counts.put("players", players + 2);
        counts.put("contacts", workload.seededContacts().size());
        counts.put("bets", workload.seededBets().size());
        evidence.result.put("effective_input_rows", counts);
        long prepare = System.nanoTime();
        String isolated = "bp_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        var pg = new LinkedHashMap<>(SharedPostgres.settings(isolated));
        pg.put("user", pg.get("username"));
        pg.put("logPluginName", "pgoutput");
        pg.put("autoClearSlot", true);
        pg.put("schema", "crm");
        var mysql = new LinkedHashMap<>(SharedMySql.settings(isolated));
        // Nest state lives in a database shared by every run and keyed by pipeline and node, which every repeat
        // reuses; state a previous repeat left behind would otherwise seed this repeat's documents.
        SharedMongo.discardNestState();
        try (Connection postgres = SharedPostgres.connect(pg); Connection wagers = SharedMySql.connect(mysql);
                var storage = PreparedNativeStore.create()) {
            var conditions = new LinkedHashMap<String, Object>();
            conditions.put("postgres_version", postgres.getMetaData().getDatabaseProductVersion());
            conditions.put("mysql_version", wagers.getMetaData().getDatabaseProductVersion());
            conditions.put("op_heap_limit_mib", 1200);
            conditions.put("op_active_processor_count", 2);
            evidence.result.put("database_conditions", conditions);
            seed(postgres, wagers, workload);
            evidence.phase("prepare", prepare);
            execute(entry, parameters, artifacts, folder, evidence, workload, pg, mysql, postgres, wagers, storage);
        }
    }

    private static void execute(BsonDocument entry, BsonDocument parameters, Map<String, Path> artifacts, Path folder,
            BenchmarkRunIT.Evidence evidence, Player360Workload workload, Map<String, Object> pg,
            Map<String, Object> mysql, Connection postgres, Connection wagers, PreparedNativeStore storage)
            throws Exception {
        Path seeds = Files.createDirectory(folder.resolve("runtime-input"));
        var connectorHashes = new LinkedHashMap<String, String>();
        for (String id : List.of("postgres", "mysql", "mongodb")) {
            var artifact = artifacts.get(id);
            Files.copy(artifact, seeds.resolve(id + "-connector.jar"));
            connectorHashes.put(id, digest(artifact));
        }
        evidence.result.put("connector_sha256_by_id", connectorHashes);
        long startup = System.nanoTime();
        evidence.stage = "startup";
        var probes = new Probes();
        try (var mongo = MongoClients.create(storage.masterUri());
                var cacheClient = MongoClients.create(storage.cacheUri())) {
            var database = mongo.getDatabase(new com.mongodb.ConnectionString(storage.masterUri()).getDatabase());
            var target = database.getCollection(TARGET).withReadConcern(ReadConcern.MAJORITY);
            var cache = cacheClient.getDatabase(storage.cacheDatabase());
            var server = RealProcessServer.startPreparedInJvm(storage.configurationUri(),
                    List.of("-Xmx1200m", "-XX:ActiveProcessorCount=2"),
                    ignored -> List.of("--tapstate.connectors.seed-dir=" + seeds));
            try (server;
                    var resources = new BenchmarkResources(server.pid())) {
                server.awaitReady();
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                var workspace = workspace(pg, mysql);
                // The pipeline's filter reads row fields, so the sources are discovered before it is applied.
                var sourcesOnly = new LinkedHashMap<>(workspace);
                sourcesOnly.remove("pipeline.tap.yml");
                control.apply(sourcesOnly);
                control.discoverSchema("crm", "postgres", configOf(pg, true));
                control.discoverSchema("wagers", "mysql", configOf(mysql, false));
                control.apply(workspace);
                evidence.phase("startup", startup);
                evidence.stage = "snapshot";
                try (var watch = new RelationalNestWindow.TargetWatch(database, TARGET, probes::observe);
                        var poller = new ProbePoller(target, probes)) {
                    long started = System.nanoTime();
                    control.lifecycle(PIPELINE, LifecycleVerb.START);
                    until(entry, "all snapshot tables to land", () -> {
                        var landed = new HashSet<String>();
                        control.snapshotTables(PIPELINE).forEach((name, status) -> {
                            if (status.landed()) landed.add(name.substring(name.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT));
                        });
                        evidence.result.put("landed_snapshot_axes", landed.stream().sorted().toList());
                        // A one-table source can be represented by its source ID in the runtime DAG.
                        return landed.contains("players") && landed.contains("contacts")
                                && (landed.contains("bets") || landed.contains("wagers"));
                    });
                    evidence.phases.put("initial_snapshot_landed", System.nanoTime() - started);
                    watch.assertHealthy();
                    var load = new Load(postgres, wagers, pg, mysql, workload, probes, cache, watch);
                    evidence.stage = "cdc-readiness";
                    long readiness = System.nanoTime();
                    load.drain(entry, "the initial probes and persisted acknowledgements");
                    evidence.phase("cdc_readiness", readiness);
                    evidence.stage = "steps";
                    runSteps(entry, parameters, evidence, load);
                    evidence.stage = "burst";
                    runBurst(entry, parameters, evidence, load);
                    evidence.stage = "readback";
                    long readback = System.nanoTime();
                    watch.barrier(entry);
                    evidence.result.put("target_readback_rows", verify(target, postgres, wagers));
                    evidence.result.put("target_readback", "verified");
                    evidence.phase("readback", readback);
                    evidence.result.put("committed_changes_by_table", load.committedByTable());
                    evidence.result.put("committed_changes_by_kind", load.committedByKind());
                    evidence.result.put("op_rss_peak_kib", resources.peakKiB());
                    evidence.diagnostic("runtime_metrics", () -> control.metrics(PIPELINE));
                }
            } finally {
                Files.copy(server.output(), folder.resolve("op.log"));
            }
        }
    }

    private static void runSteps(BsonDocument entry, BsonDocument parameters, BenchmarkRunIT.Evidence evidence,
            Load load) throws Exception {
        var steps = parameters.getDocument("steps");
        var held = parameters.getDocument("held");
        int seconds = number(entry, "measurement_seconds");
        int settle = number(entry, "warmup_seconds");
        if (settle >= seconds) throw new IllegalArgumentException("The step settle time must be shorter than the step");
        long bound = Math.round(held.getNumber("probe_p99_seconds").doubleValue() * SECOND);
        long grace = Math.round(held.getNumber("probe_grace_seconds").doubleValue() * SECOND);
        double growthSeconds = held.getNumber("backlog_growth_seconds_of_input").doubleValue();
        int probeRate = number(parameters.getDocument("probes"), "events_per_second");
        boolean formal = text(entry, "scale").equals("formal");
        var results = new ArrayList<Map<String, Object>>();
        evidence.result.put("steps", results);
        int maxHeld = 0;
        for (var multiplier : steps.getArray("rate_multipliers")) {
            int rate = Math.multiplyExact(number(entry, "rate"), multiplier.asNumber().intValue());
            // The first step is the case's fixed CDC tier, so it also records the fixed-pressure window.
            var step = load.step(rate, seconds, settle, probeRate, grace,
                    results.isEmpty() ? new BenchmarkCdcPressure(evidence, load::frontiers, rate, seconds) : null);
            var outcome = new LinkedHashMap<String, Object>(step.evidence());
            var latency = Probes.summary(step.latencies(), bound);
            outcome.put("probe_latency", latency);
            long growth = step.backlogAtEnd() - step.backlogAtScoreStart();
            boolean latencyHeld = Boolean.TRUE.equals(latency.get("within_bound"));
            boolean backlogHeld = growth <= Math.round(rate * growthSeconds);
            outcome.put("backlog_growth", growth);
            outcome.put("latency_held", latencyHeld);
            outcome.put("backlog_held", backlogHeld);
            // A step that did not offer its rate says nothing about whether that rate is held.
            boolean driven = Boolean.TRUE.equals(outcome.get("pressure_within_tolerance"));
            outcome.put("held", driven && latencyHeld && backlogHeld);
            results.add(outcome);
            if (results.size() == 1) recordFloorLatency(evidence, step, latency, driven);
            if (formal && !driven && results.size() == 1) {
                // Only the first step anchors the fixed-rate latency comparison; a later underdriven step just ends the ladder.
                throw new BenchmarkRunIT.Unverified("Source pressure did not reach 98% of the step rate " + rate);
            }
            if (!driven || !latencyHeld || !backlogHeld) break;
            maxHeld = rate;
        }
        evidence.result.put("max_held_events_per_second", maxHeld);
        long drain = System.nanoTime();
        load.drain(entry, "the ladder backlog");
        evidence.phase("ladder_drain", drain);
    }

    private static void recordFloorLatency(BenchmarkRunIT.Evidence evidence, Load.Step step,
            Map<String, Object> latency, boolean driven) {
        // The first step is offered at a rate every supported build holds, so its tail is comparable across runs.
        var reading = new LinkedHashMap<String, Object>();
        reading.put("rate", step.evidence().get("rate"));
        reading.put("source", PROBE_SOURCE);
        reading.put("samples", latency.get("samples"));
        reading.put("unobserved", latency.get("unobserved"));
        Object p95 = latency.get("p95_nanos");
        if (!driven) {
            reading.put("status", "insufficient");
            reading.put("reason", "The first step did not reach 98% of its offered rate");
        } else if (Objects.equals(latency.get("unobserved"), 0) && p95 instanceof Long nanos) {
            reading.put("status", "eligible");
            reading.put("p50Nanos", latency.get("p50_nanos"));
            reading.put("p95Nanos", nanos);
            reading.put("p99Nanos", latency.get("p99_nanos"));
        } else {
            reading.put("status", "insufficient");
            reading.put("reason", "Some first-step probes were not observed within the grace period");
        }
        evidence.result.put("live_latency", reading);
        evidence.result.put("latency_probe", Map.of("protocol", "player360-two-path-probe-v1"));
        evidence.result.put("latency_source_clock_resolution_ms", 1);
    }

    private static void runBurst(BsonDocument entry, BsonDocument parameters, BenchmarkRunIT.Evidence evidence,
            Load load) throws Exception {
        var burst = parameters.getDocument("burst");
        int events = number(entry, "backlog_events");
        int cap = number(burst, "max_submission_events_per_second");
        long start = System.nanoTime();
        long writesBefore = load.watch.writesThrough(start);
        var submitted = load.burst(events, cap);
        long submittedAt = System.nanoTime();
        long completed = load.drain(entry, "the burst backlog");
        long elapsed = completed - start;
        long writes = load.watch.writesThrough(System.nanoTime()) - writesBefore;
        evidence.measure(start, events, writes);
        evidence.phases.put("completion_observed", elapsed);
        var reading = new LinkedHashMap<String, Object>(submitted);
        reading.put("submission_nanos", submittedAt - start);
        reading.put("submission_events_per_second", events * 1e9 / (submittedAt - start));
        reading.put("completion_nanos", elapsed);
        reading.put("drain_events_per_second", events * 1e9 / elapsed);
        reading.put("target_writes", writes);
        evidence.result.put("burst", reading);
        evidence.result.put("completion_clock",
                "monotonic fixture clock from the first burst statement to the later of the final probe observations"
                        + " and the persisted, read and confirmed frontier of every burst change");
        evidence.result.put("measurement_status", "eligible");
    }

    /** Drives source changes and probes, and observes per-table frontiers. */
    static final class Load {
        private final Map<String, Object> pgSettings;
        private final Map<String, Object> mysqlSettings;
        private final Statement pgStatement;
        private final Statement mysqlStatement;
        private final Player360Workload workload;
        private final Probes probes;
        private final MongoDatabase cache;
        final RelationalNestWindow.TargetWatch watch;
        private final Map<String, AtomicLong> byTable = new ConcurrentHashMap<>();
        private final Map<String, Long> byKind = new TreeMap<>();
        private final Map<String, Long> headsOffsets = new HashMap<>();
        private long confirmedOffset;

        Load(Connection pg, Connection mysql, Map<String, Object> pgSettings, Map<String, Object> mysqlSettings,
                Player360Workload workload, Probes probes, MongoDatabase cache, RelationalNestWindow.TargetWatch watch)
                throws SQLException {
            this.pgSettings = pgSettings;
            this.mysqlSettings = mysqlSettings;
            this.pgStatement = pg.createStatement();
            this.mysqlStatement = mysql.createStatement();
            this.workload = workload;
            this.probes = probes;
            this.cache = cache;
            this.watch = watch;
            rebase();
        }

        /** Aligns the frontier totals with the changes this load has committed so far. */
        private void rebase() {
            var frontier = RelationalNestWindow.frontiers(cache, TABLES);
            headsOffsets.clear();
            for (String table : TABLES) {
                long committed = byTable.getOrDefault(table, new AtomicLong()).get();
                headsOffsets.put(table, frontier.persistedByTable().getOrDefault(table, 0L) - committed);
            }
            confirmedOffset = frontier.confirmed() - committedTotal();
        }

        record Step(Map<String, Object> evidence, Map<String, List<Long>> latencies, long backlogAtScoreStart,
                long backlogAtEnd) {}

        RelationalNestWindow.Frontiers frontiers() {
            return RelationalNestWindow.frontiers(cache, TABLES);
        }

        Step step(int rate, int seconds, int settle, int probeRate, long grace, BenchmarkCdcPressure pressure)
                throws Exception {
            var prober = new Prober(probeRate);
            var tablesBefore = committedByTable();
            if (pressure != null) pressure.begin("measurement");
            var persistedBefore = pressure == null ? Map.<String, Long>of() : frontiers().persistedByTable();
            long start = System.nanoTime();
            long scoreStart = start + settle * SECOND;
            long deadline = start + seconds * SECOND;
            long committedBefore = committedBusiness();
            var samples = new ArrayList<Map<String, Object>>();
            long backlogAtScoreStart = -1;
            long backlogAtEnd;
            prober.start();
            try {
                for (int slot = 0; slot < seconds * SLICES; slot++) {
                    long due = start + slot * SECOND / SLICES;
                    long next = start + (slot + 1) * SECOND / SLICES;
                    pauseUntil(due);
                    if (backlogAtScoreStart < 0 && System.nanoTime() >= scoreStart) {
                        backlogAtScoreStart = backlog();
                        samples.add(sample(start, backlogAtScoreStart));
                    }
                    if (System.nanoTime() >= next) continue;
                    int count = (int) ((slot + 1L) * rate / SLICES - (long) slot * rate / SLICES);
                    for (int i = 0; i < count; i++) apply(workload.next());
                    if (slot % (SLICES * 10) == 0) {
                        watch.assertHealthy();
                        samples.add(sample(start, backlog()));
                    }
                    if (pressure != null && slot % (SLICES * 5) == 0) {
                        recordPressure(pressure, System.nanoTime() - start, tablesBefore, persistedBefore,
                                committedBefore);
                    }
                }
                pauseUntil(deadline);
                // Sampled at the deadline, so confirmations while the sender stops cannot lower it.
                backlogAtEnd = backlog();
                if (pressure != null) {
                    recordPressure(pressure, deadline - start, tablesBefore, persistedBefore, committedBefore);
                }
            } finally {
                prober.stop();
            }
            samples.add(sample(start, backlogAtEnd));
            if (backlogAtScoreStart < 0) backlogAtScoreStart = backlogAtEnd;
            pauseUntil(System.nanoTime() + grace);
            long committed = committedBusiness() - committedBefore;
            long offered = (long) rate * seconds;
            var evidence = new LinkedHashMap<String, Object>();
            evidence.put("rate", rate);
            evidence.put("seconds", seconds);
            evidence.put("settle_seconds", settle);
            evidence.put("business_offered", offered);
            evidence.put("business_committed", committed);
            evidence.put("business_commits_per_second", (double) committed / seconds);
            evidence.put("pressure_within_tolerance", committed * 100L >= offered * 98L);
            evidence.put("probes_sent", prober.sent());
            evidence.put("backlog_samples", samples);
            evidence.put("backlog_at_score_start", backlogAtScoreStart);
            evidence.put("backlog_at_end", backlogAtEnd);
            return new Step(evidence, probes.latencies(scoreStart, deadline), backlogAtScoreStart, backlogAtEnd);
        }

        /**
         * Records the source changes each table has taken since the window began against its target-confirmed
         * frontier. A change the source captures as more than one event counts as the events it persisted, so a
         * confirmed frontier never runs ahead of the changes counted for it.
         */
        private void recordPressure(BenchmarkCdcPressure pressure, long elapsed, Map<String, Long> before,
                Map<String, Long> persistedBefore, long businessBefore) {
            synchronized (probes) {
                var progress = frontiers();
                var since = new HashMap<String, Long>();
                for (String table : TABLES) {
                    long committed = byTable.getOrDefault(table, new AtomicLong()).get() - before.getOrDefault(table, 0L);
                    long persisted = progress.persistedByTable().getOrDefault(table, 0L)
                            - persistedBefore.getOrDefault(table, 0L);
                    since.put(table, Math.max(committed, persisted));
                }
                pressure.record(elapsed, since, committedBusiness() - businessBefore, progress);
            }
        }

        Map<String, Object> burst(int events, int cap) throws SQLException, InterruptedException {
            long start = System.nanoTime();
            int perSlice = Math.max(1, cap / SLICES);
            int done = 0;
            long due = start;
            // Submission times of the last cap mutations: no one-second window may hold more than cap of them.
            var window = new ArrayDeque<Long>(cap);
            while (done < events) {
                // A slice starts a full slice after the previous one, so a stall is never caught up above the cap.
                pauseUntil(due);
                due = Math.max(due, System.nanoTime()) + SECOND / SLICES;
                int count = Math.min(perSlice, events - done);
                for (int i = 0; i < count; i++) {
                    if (window.size() == cap) pauseUntil(window.removeFirst() + SECOND);
                    apply(workload.next());
                    window.addLast(System.nanoTime());
                }
                done += count;
            }
            return new LinkedHashMap<>(Map.of("events", events, "max_submission_events_per_second", cap));
        }

        /**
         * Sends a final probe on each path and waits for both, and for every table to persist and confirm all the
         * changes committed to it, so a probe admitted ahead of another table's change cannot end the drain early.
         */
        long drain(BsonDocument entry, String stage) throws SQLException {
            int name = probes.sendName(pgStatement, byTable);
            int bet = probes.sendBet(mysqlStatement, byTable);
            long[] observedAt = new long[1];
            until(entry, stage, () -> {
                watch.assertHealthy();
                if (!probes.observed("name", name) || !probes.observed("bet", bet)) return false;
                var frontier = RelationalNestWindow.frontiers(cache, TABLES);
                if (!frontier.settled(expectedHeads())) return false;
                observedAt[0] = Math.max(System.nanoTime(),
                        Math.max(probes.arrival("name", name), probes.arrival("bet", bet)));
                return true;
            });
            // Changes that the source records in more than one captured event must not count as backlog later.
            rebase();
            return observedAt[0];
        }

        private void apply(Player360Workload.Mutation mutation) throws SQLException {
            int changed = (mutation.mysql() ? mysqlStatement : pgStatement).executeUpdate(mutation.sql());
            if (changed != 1) {
                throw new AssertionError("A " + mutation.kind() + " statement changed " + changed + " rows");
            }
            byTable.computeIfAbsent(mutation.table(), ignored -> new AtomicLong()).incrementAndGet();
            synchronized (byKind) { byKind.merge(mutation.kind(), 1L, Long::sum); }
        }

        /** The persisted change count each table must reach to include every change committed so far. */
        private Map<String, Long> expectedHeads() {
            var expected = new HashMap<String, Long>();
            for (String table : TABLES) {
                expected.put(table, headsOffsets.get(table) + byTable.getOrDefault(table, new AtomicLong()).get());
            }
            return expected;
        }

        private long committedTotal() {
            return byTable.values().stream().mapToLong(AtomicLong::get).sum();
        }

        private long committedBusiness() {
            synchronized (byKind) { return byKind.values().stream().mapToLong(Long::longValue).sum(); }
        }

        /**
         * Committed source changes, probes included, that the pipeline has not yet confirmed. Business changes are
         * applied by this thread, and a probe commits and is counted while holding the probe monitor, so holding
         * that monitor across both reads leaves no change committed but uncounted while the frontier is read.
         */
        private long backlog() {
            synchronized (probes) {
                long committed = committedTotal();
                long confirmed = RelationalNestWindow.frontiers(cache, TABLES).confirmed() - confirmedOffset;
                return committed - confirmed;
            }
        }

        private static Map<String, Object> sample(long start, long backlog) {
            return Map.of("elapsed_nanos", System.nanoTime() - start, "unconfirmed_changes", backlog);
        }

        Map<String, Long> committedByTable() {
            var result = new TreeMap<String, Long>();
            byTable.forEach((table, count) -> result.put(table, count.get()));
            return result;
        }

        Map<String, Long> committedByKind() {
            synchronized (byKind) { return new TreeMap<>(byKind); }
        }

        /** Sends probes on its own connections at a fixed rate, alternating between the two source paths. */
        private final class Prober {
            private final int rate;
            private final AtomicReference<Throwable> failure = new AtomicReference<>();
            private volatile boolean stopping;
            private Thread thread;
            private int sent;

            Prober(int rate) { this.rate = rate; }

            void start() {
                thread = Thread.ofPlatform().daemon().name("player360-probes").start(() -> {
                    try (var pgProbe = SharedPostgres.connect(pgSettings);
                            var mysqlProbe = SharedMySql.connect(mysqlSettings);
                            var p = pgProbe.createStatement(); var m = mysqlProbe.createStatement()) {
                        p.execute("SET search_path TO crm");
                        p.setQueryTimeout(10);
                        m.setQueryTimeout(10);
                        long begin = System.nanoTime();
                        for (int k = 0; !stopping; k++) {
                            pauseUntil(begin + k * SECOND / rate);
                            if (stopping) break;
                            if (k % 2 == 0) probes.sendName(p, byTable); else probes.sendBet(m, byTable);
                            sent++;
                        }
                    } catch (Throwable error) {
                        failure.set(error);
                    }
                });
            }

            void stop() throws InterruptedException {
                stopping = true;
                thread.join(15_000);
                if (failure.get() != null) throw new AssertionError("Probe sender failed", failure.get());
                if (thread.isAlive()) throw new AssertionError("Probe sender did not stop within 15 seconds");
            }

            int sent() { return sent; }
        }
    }

    /** Probe send and arrival times. An observation of probe k also covers every earlier probe on that path. */
    static final class Probes {
        private final Map<String, Map<Integer, Long>> sent = Map.of(
                "name", new ConcurrentHashMap<>(), "bet", new ConcurrentHashMap<>());
        private final Map<String, Map<Integer, Long>> arrived = Map.of(
                "name", new ConcurrentHashMap<>(), "bet", new ConcurrentHashMap<>());
        private final Map<String, AtomicLong> highest = Map.of("name", new AtomicLong(), "bet", new AtomicLong());
        private final Map<String, AtomicLong> sequence = Map.of("name", new AtomicLong(), "bet", new AtomicLong());

        // Statements on one path are serialized so that probe numbers reach the source in order.
        synchronized int sendName(Statement pg, Map<String, AtomicLong> byTable) throws SQLException {
            int k = (int) sequence.get("name").incrementAndGet();
            if (pg.executeUpdate("UPDATE players SET name='probe-" + k + "' WHERE id=" + NAME_PROBE) != 1) {
                throw new AssertionError("The name probe player is missing");
            }
            sent.get("name").put(k, System.nanoTime());
            byTable.computeIfAbsent("players", ignored -> new AtomicLong()).incrementAndGet();
            return k;
        }

        synchronized int sendBet(Statement mysql, Map<String, AtomicLong> byTable) throws SQLException {
            int k = (int) sequence.get("bet").incrementAndGet();
            var placed = Player360Workload.NORMAL_BASE.plusYears(5).plusSeconds(k);
            mysql.executeUpdate("INSERT INTO bets VALUES (" + (PROBE_BET_BASE + k) + "," + BET_PROBE + ",'p-" + k
                    + "',1,'" + Player360Workload.time(placed) + "')");
            sent.get("bet").put(k, System.nanoTime());
            byTable.computeIfAbsent("bets", ignored -> new AtomicLong()).incrementAndGet();
            return k;
        }

        void observe(BsonDocument fields, long at) {
            mark("name", fields.get("name"), "probe-", at);
            mark("bet", fields.get("last_game"), "p-", at);
        }

        void observe(Document document, long at) {
            mark("name", document.get("name"), "probe-", at);
            mark("bet", document.get("last_game"), "p-", at);
        }

        private void mark(String path, Object value, String prefix, long at) {
            String text = value instanceof BsonValue bson && bson.isString() ? bson.asString().getValue()
                    : value instanceof String plain ? plain : null;
            if (text == null || !text.startsWith(prefix)) return;
            int k;
            try {
                k = Integer.parseInt(text.substring(prefix.length()));
            } catch (NumberFormatException ignored) {
                return;
            }
            var arrivals = arrived.get(path);
            long previous = highest.get(path).getAndAccumulate(k, Math::max);
            for (long i = previous + 1; i <= k; i++) arrivals.putIfAbsent((int) i, at);
            arrivals.merge(k, at, Math::min);
        }

        boolean observed(String path, int k) {
            return arrived.get(path).containsKey(k);
        }

        long arrival(String path, int k) {
            return arrived.get(path).get(k);
        }

        /** Latency of each probe sent in the window; a probe not yet observed is recorded as -1. */
        Map<String, List<Long>> latencies(long from, long to) {
            var result = new LinkedHashMap<String, List<Long>>();
            for (String path : List.of("name", "bet")) {
                var values = new ArrayList<Long>();
                sent.get(path).forEach((k, at) -> {
                    if (at >= from && at < to) {
                        Long arrival = arrived.get(path).get(k);
                        values.add(arrival == null ? -1L : Math.max(0, arrival - at));
                    }
                });
                result.put(path, values);
            }
            return result;
        }

        /** Percentiles over both paths with unobserved probes ranked above every observed one. */
        static Map<String, Object> summary(Map<String, List<Long>> latencies, long boundNanos) {
            var result = new LinkedHashMap<String, Object>();
            var all = new ArrayList<Long>();
            latencies.forEach((path, values) -> {
                result.put(path, percentiles(values));
                all.addAll(values);
            });
            var combined = percentiles(all);
            result.putAll(combined);
            Object p99 = combined.get("p99_nanos");
            result.put("bound_nanos", boundNanos);
            result.put("within_bound", p99 instanceof Long value && value <= boundNanos);
            return result;
        }

        static Map<String, Object> percentiles(List<Long> values) {
            var result = new LinkedHashMap<String, Object>();
            var observed = values.stream().filter(v -> v >= 0).sorted().toList();
            int unobserved = values.size() - observed.size();
            result.put("samples", values.size());
            result.put("unobserved", unobserved);
            if (values.isEmpty()) return result;
            for (var entry : Map.of("p50_nanos", 0.50, "p95_nanos", 0.95, "p99_nanos", 0.99).entrySet()) {
                int rank = (int) Math.ceil(values.size() * entry.getValue()) - 1;
                // Unobserved probes rank last, so a percentile that falls on one has no finite value.
                result.put(entry.getKey(), rank < observed.size() ? observed.get(Math.max(0, rank)) : "unbounded");
            }
            result.put("max_observed_nanos", observed.isEmpty() ? null : observed.getLast());
            return result;
        }
    }

    /** Reads the two probe documents directly as well, in case a write is not visible as a field change. */
    private static final class ProbePoller implements AutoCloseable {
        private final Thread thread;
        private volatile boolean closing;

        ProbePoller(MongoCollection<Document> target, Probes probes) {
            thread = Thread.ofPlatform().daemon().name("player360-probe-poll").start(() -> {
                while (!closing) {
                    try {
                        for (var doc : target.find(Filters.or(Filters.in("id", NAME_PROBE, BET_PROBE),
                                Filters.in("_id", NAME_PROBE, BET_PROBE)))) {
                            probes.observe(doc, System.nanoTime());
                        }
                    } catch (RuntimeException transientRead) {
                        // The change stream remains the primary observer; a failed poll is retried.
                    }
                    try {
                        Await.pauseBeforeNextPoll(Duration.ofMillis(100));
                    } catch (InterruptedException interrupted) {
                        return;
                    }
                }
            });
        }

        @Override public void close() throws InterruptedException {
            closing = true;
            thread.interrupt();
            thread.join(3000);
        }
    }

    private static void pauseUntil(long due) throws InterruptedException {
        // Every step and burst deadline belongs to the declared workload clock.
        long remaining;
        while ((remaining = due - System.nanoTime()) > 0) {
            long millis = Math.ceilDiv(remaining, TimeUnit.MILLISECONDS.toNanos(1));
            Await.pauseBeforeNextPoll(Duration.ofMillis(millis));
        }
    }

    private static Map<String, Object> configOf(Map<String, Object> settings, boolean postgres) {
        var config = new LinkedHashMap<>(settings);
        if (!postgres) config.remove("schema");
        return config;
    }

    private static Map<String, String> workspace(Map<String, Object> pg, Map<String, Object> mysql) throws Exception {
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var files = new LinkedHashMap<String, String>();
        files.put("crm.tap.yml", """
                version: tapstate/v1
                kind: source
                id: crm
                connector: postgres
                mode: cdc
                tables: [players, contacts]
                config: %s
                """.formatted(json.writeValueAsString(pg)));
        files.put("wagers.tap.yml", """
                version: tapstate/v1
                kind: source
                id: wagers
                connector: mysql
                mode: cdc
                tables: [bets]
                config: %s
                """.formatted(json.writeValueAsString(mysql)));
        files.put("pipeline.tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [crm, wagers]
                settings: {read_mode: snapshot_and_cdc}
                transforms:
                  - id: live_contacts
                    type: filter
                    from: contacts
                    expr: "op == 'd' ? before.deleted_at == null : after.deleted_at == null"
                  - id: contact_fields
                    type: map
                    from: live_contacts
                    fields: {deleted_at: false}
                  - id: player
                    type: nest
                    from: {p: players, c: contact_fields, b: bets}
                    root:
                      from: p
                      key: [id]
                      embed:
                        - {from: c, on: {player_id: id}, as: array, path: contacts, arrayKey: [id], trackKeyChanges: true}
                        - from: b
                          on: {player_id: id}
                          as: rollup
                          arrayKey: [id]
                          trackKeyChanges: true
                          rollup:
                            bets: {count: true}
                            total_wagered: {sum: $amount, default: 0}
                            last_game: {last: {value: $game, by: $placed_at}}
                view:
                  id: %s
                  from: player
                  primary_key: id
                """.formatted(PIPELINE, TARGET));
        return files;
    }

    private static void seed(Connection pg, Connection mysql, Player360Workload workload) throws SQLException {
        try (var sql = pg.createStatement()) {
            sql.execute("CREATE SCHEMA crm");
            sql.execute("SET search_path TO crm");
            sql.execute("CREATE TABLE players (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL, tier VARCHAR(16) NOT NULL)");
            sql.execute("CREATE TABLE contacts (id INT PRIMARY KEY, player_id INT NOT NULL, kind VARCHAR(16) NOT NULL,"
                    + " value VARCHAR(128) NOT NULL, deleted_at TIMESTAMP)");
            sql.execute("CREATE INDEX ON contacts (player_id)");
            sql.execute("ALTER TABLE players REPLICA IDENTITY FULL");
            sql.execute("ALTER TABLE contacts REPLICA IDENTITY FULL");
        }
        pg.setAutoCommit(false);
        try (var insert = pg.prepareStatement("INSERT INTO players VALUES (?, ?, ?)")) {
            for (int id = 1; id <= workload.players; id++) {
                insert.setInt(1, id);
                insert.setString(2, "Player " + id);
                insert.setString(3, workload.tier(id));
                insert.addBatch();
            }
            for (int probe : List.of(NAME_PROBE, BET_PROBE)) {
                insert.setInt(1, probe);
                insert.setString(2, probe == NAME_PROBE ? "probe-0" : "probe bets");
                insert.setString(3, "Gold");
                insert.addBatch();
            }
            insert.executeBatch();
        }
        try (var insert = pg.prepareStatement("INSERT INTO contacts VALUES (?, ?, ?, ?, ?)")) {
            int pending = 0;
            for (var contact : workload.seededContacts()) {
                insert.setInt(1, contact.id());
                insert.setInt(2, contact.player());
                insert.setString(3, contact.kind());
                insert.setString(4, contact.value());
                insert.setTimestamp(5, contact.deleted() ? java.sql.Timestamp.valueOf("2026-01-01 00:00:00") : null);
                insert.addBatch();
                if (++pending % 1000 == 0) insert.executeBatch();
            }
            insert.executeBatch();
        }
        pg.commit();
        pg.setAutoCommit(true);
        try (var sql = mysql.createStatement()) {
            sql.execute("CREATE TABLE bets (id INT PRIMARY KEY, player_id INT NOT NULL, game VARCHAR(32) NOT NULL,"
                    + " amount INT NOT NULL, placed_at DATETIME NOT NULL, KEY (player_id))");
        }
        mysql.setAutoCommit(false);
        try (var insert = mysql.prepareStatement("INSERT INTO bets VALUES (?, ?, ?, ?, ?)")) {
            int pending = 0;
            for (var bet : workload.seededBets()) {
                insert.setInt(1, bet.id());
                insert.setInt(2, bet.player());
                insert.setString(3, bet.game());
                insert.setInt(4, bet.amount());
                insert.setTimestamp(5, java.sql.Timestamp.valueOf(bet.placedAt()));
                insert.addBatch();
                if (++pending % 1000 == 0) insert.executeBatch();
            }
            insert.executeBatch();
        }
        mysql.commit();
        mysql.setAutoCommit(true);
    }

    record Expected(String name, String tier, Set<List<Object>> contacts, long bets, BigDecimal total, String lastGame) {}

    /** Compares every target document with an answer computed by the source databases themselves. */
    private static Map<String, Integer> verify(MongoCollection<Document> target, Connection pg, Connection mysql)
            throws SQLException, InterruptedException {
        Map<String, Object> last = Map.of();
        for (int attempt = 1; attempt <= 3; attempt++) {
            var expected = expected(pg, mysql);
            var mismatches = compare(target, expected);
            if (mismatches.isEmpty()) {
                var counts = new LinkedHashMap<String, Integer>();
                counts.put("players", expected.size());
                counts.put("contacts", expected.values().stream().mapToInt(e -> e.contacts().size()).sum());
                return counts;
            }
            last = mismatches;
            if (attempt < 3) Await.pauseBeforeNextPoll(Duration.ofSeconds(5));
        }
        throw new AssertionError("Player documents differ from the sources: " + last);
    }

    private static Map<Integer, Expected> expected(Connection pg, Connection mysql) throws SQLException {
        var names = new HashMap<Integer, String[]>();
        var contacts = new HashMap<Integer, Set<List<Object>>>();
        try (var sql = pg.createStatement()) {
            try (var rs = sql.executeQuery("SELECT id, name, tier FROM crm.players")) {
                while (rs.next()) names.put(rs.getInt(1), new String[] {rs.getString(2), rs.getString(3)});
            }
            try (var rs = sql.executeQuery(
                    "SELECT id, player_id, kind, value FROM crm.contacts WHERE deleted_at IS NULL")) {
                while (rs.next()) {
                    contacts.computeIfAbsent(rs.getInt(2), ignored -> new HashSet<>())
                            .add(List.of(rs.getLong(1), rs.getLong(2), rs.getString(3), rs.getString(4)));
                }
            }
        }
        var counts = new HashMap<Integer, long[]>();
        var totals = new HashMap<Integer, BigDecimal>();
        var latest = new HashMap<Integer, String>();
        try (var sql = mysql.createStatement()) {
            try (var rs = sql.executeQuery("SELECT player_id, count(*), sum(amount) FROM bets GROUP BY player_id")) {
                while (rs.next()) {
                    counts.put(rs.getInt(1), new long[] {rs.getLong(2)});
                    totals.put(rs.getInt(1), rs.getBigDecimal(3));
                }
            }
            try (var rs = sql.executeQuery("SELECT b.player_id, b.game FROM bets b JOIN (SELECT player_id,"
                    + " max(placed_at) latest FROM bets GROUP BY player_id) x ON b.player_id = x.player_id"
                    + " AND b.placed_at = x.latest")) {
                while (rs.next()) latest.put(rs.getInt(1), rs.getString(2));
            }
        }
        var result = new HashMap<Integer, Expected>();
        names.forEach((id, row) -> result.put(id, new Expected(row[0], row[1],
                contacts.getOrDefault(id, Set.of()), counts.getOrDefault(id, new long[] {0})[0],
                totals.getOrDefault(id, BigDecimal.ZERO), latest.get(id))));
        return result;
    }

    /** An integral id widened to long; any other value is kept as is so it compares unequal instead of truncating. */
    private static Object exactId(Object value) {
        return value instanceof Integer || value instanceof Long || value instanceof Short ? ((Number) value).longValue() : value;
    }

    /** The key as an int when it is an integral number in range, otherwise null so it is reported, not truncated. */
    private static Integer exactInt(Object key) {
        if (!(key instanceof Integer || key instanceof Long || key instanceof Short)) return null;
        long value = ((Number) key).longValue();
        return value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE ? (int) value : null;
    }

    private static Map<String, Object> compare(MongoCollection<Document> target, Map<Integer, Expected> expected) {
        var bad = new TreeMap<String, Integer>();
        var samples = new ArrayList<String>();
        var seen = new HashSet<Integer>();
        try (var cursor = target.find().batchSize(256).iterator()) {
            while (cursor.hasNext()) {
                var doc = cursor.next();
                Object key = doc.containsKey("id") ? doc.get("id") : doc.get("_id");
                Integer exact = exactInt(key);
                if (exact == null) {
                    count(bad, samples, "document_key", -1, String.valueOf(key));
                    continue;
                }
                int id = exact;
                if (!seen.add(id)) {
                    count(bad, samples, "duplicate_document", id);
                    continue;
                }
                var want = expected.get(id);
                if (want == null) {
                    count(bad, samples, "extra_document", id);
                    continue;
                }
                if (!want.name().equals(doc.getString("name")) || !want.tier().equals(doc.getString("tier"))) {
                    count(bad, samples, "name_tier", id);
                }
                var got = new HashSet<List<Object>>();
                for (var contact : doc.getList("contacts", Document.class, List.of())) {
                    if (contact.containsKey("deleted_at")) count(bad, samples, "contact_field", id, "deleted_at");
                    Object contactId = exactId(contact.get("id"));
                    Object owner = exactId(contact.get("player_id"));
                    Object kind = contact.get("kind");
                    Object value = contact.get("value");
                    if (contactId == null || owner == null || kind == null || value == null) {
                        count(bad, samples, "contact_field", id, "missing");
                        continue;
                    }
                    var member = List.<Object>of(contactId, owner, kind, value);
                    if (!got.add(member)) count(bad, samples, "duplicate_contact", id, member.toString());
                }
                if (!got.equals(want.contacts())) {
                    var extra = new HashSet<>(got);
                    extra.removeAll(want.contacts());
                    var missing = new HashSet<>(want.contacts());
                    missing.removeAll(got);
                    count(bad, samples, "contacts", id, "extra " + extra + " missing " + missing);
                }
                Object bets = doc.get("bets");
                long betCount = bets == null ? 0 : RelationalNestBenchmark.amount(bets).longValueExact();
                if (betCount != want.bets()) {
                    count(bad, samples, "bets_count", id, "expected " + want.bets() + " observed " + betCount);
                }
                Object total = doc.get("total_wagered");
                var sum = total == null ? BigDecimal.ZERO : RelationalNestBenchmark.amount(total);
                if (sum.compareTo(want.total()) != 0) {
                    count(bad, samples, "total_wagered", id, "expected " + want.total() + " observed " + sum);
                }
                if (!Objects.equals(want.lastGame(), doc.getString("last_game"))) {
                    count(bad, samples, "last_game", id,
                            "expected " + want.lastGame() + " observed " + doc.getString("last_game"));
                }
            }
        }
        for (int id : expected.keySet()) if (!seen.contains(id)) count(bad, samples, "missing_document", id);
        if (bad.isEmpty()) return Map.of();
        return Map.of("by_field", bad, "samples", samples);
    }

    private static void count(Map<String, Integer> bad, List<String> samples, String field, int id) {
        count(bad, samples, field, id, "");
    }

    private static void count(Map<String, Integer> bad, List<String> samples, String field, int id, String detail) {
        bad.merge(field, 1, Integer::sum);
        if (samples.size() < 20) samples.add(field + ":" + id + (detail.isEmpty() ? "" : " " + detail));
    }
}
