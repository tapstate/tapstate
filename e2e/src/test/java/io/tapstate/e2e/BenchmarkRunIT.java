package io.tapstate.e2e;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.mongodb.ReadConcern;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Sorts;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator;
import io.tapstate.e2e.benchmark.WorkloadRecipe;
import io.tapstate.testsupport.RequiresDocker;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.bson.BsonDocument;
import org.bson.BsonInt64;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/** Executes an explicit, version-bound benchmark request with real OP processes and locked connectors. */
@RequiresDocker
@EnabledIfSystemProperty(named = "tapstate.benchmarks.request", matches = ".+")
class BenchmarkRunIT {
    private static final String PIPELINE = "perf_copy";
    private static final String RECORDS = "records";
    private static final String HANDOFF = "copy.live.handoff.standard";
    private static final String SLOW_TARGET = "copy.live.slow-target.large";
    private static final int HANDOFF_WRITE_HOLD_MILLIS = 30_000;
    private static final String DUMMY = "dummy_orders";
    private static final java.util.Set<String> PACED_BULK_CASES = java.util.Set.of(
            HANDOFF, SLOW_TARGET, "aggregate.live.basic.standard",
            "copy.backlog.fixed-iud.standard", "copy.live.basic.standard",
            "join.backlog.basic.standard", "join.live.basic.standard", "unwind.live.basic.standard",
            "filter.backlog.basic.standard", "filter.live.basic.standard",
            "join.backlog.composite-key.standard", "join.backlog.rekey.standard", "join.lifecycle.release.standard",
            "join.live.steady-state.standard", "js.backlog.basic.standard", "js.live.basic.standard",
            "map.live.basic.standard", "nest.backlog.basic.standard", "nest.live.basic.standard",
            "union.backlog.basic.standard", "union.live.basic.standard",
            "aggregate.backlog.basic.standard", "join.live.basic.standard", "join.live.late-dimension.standard",
            "map.backlog.basic.standard", "nest.live.child-update.standard", "unwind.backlog.basic.standard");
    private static final java.util.Set<String> LARGE_SOURCE_BATCH_CASES = java.util.Set.of(
            HANDOFF, SLOW_TARGET, "aggregate.live.basic.standard",
            "copy.backlog.fixed-iud.standard", "copy.live.basic.standard",
            "join.backlog.basic.standard", "join.live.basic.standard", "unwind.live.basic.standard",
            "filter.backlog.basic.standard", "filter.live.basic.standard", "join.backlog.composite-key.standard",
            "js.live.basic.standard", "nest.backlog.basic.standard", "nest.live.basic.standard",
            "union.backlog.basic.standard", "aggregate.backlog.basic.standard", "join.live.basic.standard",
            "map.backlog.basic.standard", "unwind.backlog.basic.standard");
    private static final String NODE_CALIBRATION_PROPERTY = "tapstate.e2e.node-calibration-evidence";
    private static final java.util.Set<String> NODE_CALIBRATION_CASES = java.util.Set.of(
            "map.live.basic.standard", "mixed.snapshot.double-map.standard",
            "copy.snapshot.basic.standard", "copy.live.slow-target.large",
            "join.snapshot.basic.standard", "nest.snapshot.basic.standard");
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void executeRequestedBatch() throws Exception {
        var request = BsonDocument.parse(Files.readString(Path.of(System.getProperty("tapstate.benchmarks.request"))));
        Path output = Path.of(text(request, "output"));
        Files.createFile(output.resolve("fixture-started"));
        Path connectors = Path.of(text(request, "connector_dir"));
        Path stagedConnectors = Files.createDirectory(output.resolve("verified-connectors"));
        var lockPath = checkout().resolve("deploy/cloud/connectors.lock.json");
        var lock = BsonDocument.parse(Files.readString(lockPath));
        Map<String, Path> artifacts = new HashMap<>();
        var failures = new ArrayList<String>();
        for (var value : request.getArray("entries")) {
            var entry = value.asDocument();
            var definition = entry.getDocument("case");
            var required = new java.util.LinkedHashSet<>(List.of(text(definition, "source")));
            if (RelationalNestBenchmark.applies(definition) || Player360Benchmark.applies(definition)) {
                required.add("mongodb");
                var scenario = definition.getDocument("workload_spec").getDocument("scenario");
                scenario.getArray("additional_source_connectors").forEach(
                        id -> required.add(id.asString().getValue()));
            }
            for (String connector : required) {
                if (!artifacts.containsKey(connector)) {
                    artifacts.put(connector, stageConnector(lock, connectors, stagedConnectors, connector));
                }
            }
        }
        for (var value : request.getArray("entries")) {
            var entry = value.asDocument();
            var definition = entry.getDocument("case");
            String id = text(definition, "id");
            for (int repeat = 1; repeat <= number(entry, "repeats"); repeat++) {
                Path folder = Files.createDirectories(output.resolve(id).resolve(Integer.toString(repeat)));
                var result = run(request, entry, artifacts, repeat, folder);
                Path pending = folder.resolve("result.pending.json");
                JSON.writerWithDefaultPrettyPrinter().writeValue(pending.toFile(), result);
                Files.move(pending, folder.resolve("result.json"), StandardCopyOption.ATOMIC_MOVE);
                if (!"completed".equals(result.get("status"))) {
                    failures.add(id + " repeat " + repeat + " " + result.get("reason"));
                }
            }
        }
        if (!failures.isEmpty()) {
            throw new AssertionError(String.join(System.lineSeparator(), failures));
        }
    }

    private static Map<String, Object> run(BsonDocument request, BsonDocument entry, Map<String, Path> artifacts,
            int repeat, Path folder)
            throws Exception {
        var definition = entry.getDocument("case");
        String mode = text(definition, "mode");
        String connector = text(definition, "source");
        Path artifact = artifacts.get(connector);
        var evidence = new Evidence(request, definition, repeat, mode, artifact, entry);
        long start = System.nanoTime();
        evidence.result.put("started_epoch_ms", System.currentTimeMillis());
        try {
            String scenario = definition.getString("spec").getValue();
            boolean slowTarget = scenario.equals("specs/copy-slow-target.json");
            boolean relational = RelationalNestBenchmark.applies(definition);
            boolean player360 = Player360Benchmark.applies(definition);
            BenchmarkOperators operators = relational || player360 || text(definition, "group").equals("copy")
                    ? null : new BenchmarkOperators(definition, number(entry, "rows"), false);
            if (relational) {
                RelationalNestBenchmark.run(entry, artifacts, folder, evidence);
            } else if (player360) {
                Player360Benchmark.run(entry, artifacts, folder, evidence);
            } else if (connector.equals("dummy")) {
                evidence.stage = "snapshot";
                runDummy(entry, artifact, folder, evidence, false);
                evidence.stage = "content-witness";
                runDummy(entry, artifact, folder, evidence, true);
            } else if (slowTarget || operators != null && operators.paired()) {
                var arms = new LinkedHashMap<String, Map<String, Object>>();
                evidence.result.put("paired_arms", arms);
                evidence.stage = "paired-operator";
                var failures = new ArrayList<String>();
                boolean fanout = operators != null && operators.fanout != null;
                var names = slowTarget ? List.of("unlimited", "limited")
                        : fanout ? List.of("ordinary", "high-fanout") : List.of("uniform", "hot");
                var baseLengths = new LinkedHashMap<String, Integer>();
                for (String arm : names) {
                    var armEvidence = new Evidence(request, definition, repeat, mode, artifact, entry);
                    arms.put(arm, armEvidence.result);
                    long armStart = System.nanoTime();
                    armEvidence.result.put("started_epoch_ms", System.currentTimeMillis());
                    try {
                        runMongo(entry, definition, artifact, Files.createDirectory(folder.resolve(arm)), armEvidence,
                                arm.equals("high-fanout")
                                        ? new BenchmarkOperators(definition, number(entry, "rows"), true) : operators,
                                arm.equals("hot") ? new MongoWorkloadGenerator.HotKeys(25, 70) : null,
                                baseLengths, slowTarget, arm.equals("limited"));
                        armEvidence.result.put("status", "completed");
                    } catch (RuntimeException | AssertionError | IOException failure) {
                        recordFailure(armEvidence, failure);
                        failures.add(arm + " at " + armEvidence.stage + " " + failure.getMessage());
                    }
                    armEvidence.result.put("last_stage", armEvidence.stage);
                    armEvidence.result.put("total_nanos", System.nanoTime() - armStart);
                    armEvidence.result.put("finished_epoch_ms", System.currentTimeMillis());
                }
                if (!failures.isEmpty()) {
                    throw new Unverified(String.join(System.lineSeparator(), failures));
                }
                if (slowTarget) {
                    recordBackpressure(arms.get("unlimited"), arms.get("limited"), evidence);
                }
            } else {
                runMongo(entry, definition, artifact, folder, evidence, operators, null, new LinkedHashMap<>(), false, false);
            }
            evidence.result.put("status", "completed");
        } catch (RuntimeException | AssertionError | IOException | URISyntaxException | java.sql.SQLException failure) {
            recordFailure(evidence, failure);
        }
        evidence.result.put("last_stage", evidence.stage);
        evidence.result.put("total_nanos", System.nanoTime() - start);
        evidence.result.put("finished_epoch_ms", System.currentTimeMillis());
        return evidence.result;
    }

    private static void recordBackpressure(Map<String, Object> unlimited, Map<String, Object> limited, Evidence evidence) {
        long unrestricted = (long) unlimited.get("target_majority_visible_before_drain");
        long restricted = (long) limited.get("target_majority_visible_before_drain");
        var sourceUnlimited = JSON.valueToTree(unlimited.get("source_window"));
        var sourceLimited = JSON.valueToTree(limited.get("source_window"));
        boolean sourceMatches = sameSourceWrites(sourceUnlimited, sourceLimited)
                && sameSourceWrites(JSON.valueToTree(unlimited.get("warmup")), JSON.valueToTree(limited.get("warmup")));
        // Each timed run independently proves its actual delivery and target contents.
        evidence.result.put("backpressure_pair", Map.of("same_source_sequence", sourceMatches,
                "unlimited_target_majority_visible_at_drain", unrestricted, "limited_target_majority_visible_at_drain", restricted,
                "source_events_unlimited", sourceUnlimited.path(RECORDS).path("submitted").longValue(),
                "source_events_limited", sourceLimited.path(RECORDS).path("submitted").longValue(),
                "source_rate_unlimited", sourceUnlimited.path("acknowledged_per_second"),
                "source_rate_limited", sourceLimited.path("acknowledged_per_second")));
    }

    private static boolean sameSourceWrites(JsonNode firstPhase, JsonNode secondPhase) {
        var first = firstPhase.path(RECORDS);
        var second = secondPhase.path(RECORDS);
        return first.path("sequence_sha256").equals(second.path("sequence_sha256"))
                && first.path("acknowledged").equals(second.path("acknowledged"));
    }

    private static void recordFailure(Evidence evidence, Throwable failure) {
        if (failure instanceof Limit) {
            evidence.result.put("status", "timed-out");
        } else if (failure instanceof Unverified) {
            evidence.result.put("status", "measurement-incomplete");
        } else {
            evidence.result.put("status", "failed");
        }
        evidence.result.put("reason", failure.toString());
        if (failure.getSuppressed().length > 0) {
            evidence.result.put("secondary_failures", java.util.Arrays.stream(failure.getSuppressed())
                    .map(Throwable::toString).toList());
        }
    }

    private static void runDummy(BsonDocument entry, Path artifact, Path folder, Evidence evidence, boolean diagnostic)
            throws IOException, URISyntaxException {
        Path seeds = Files.createDirectory(folder.resolve(diagnostic ? "witness-input" : "runtime-input"));
        Path witness = folder.resolve(diagnostic ? "dummy-content.tsv" : "dummy-acknowledgements.tsv");
        Path jar = seeds.resolve("dummy-connector.jar");
        Files.write(jar, ObservedDummyConnectorJar.build(Files.readAllBytes(artifact), witness, !diagnostic));
        int rows = number(entry, "rows");
        long startup = System.nanoTime();
        try (var storage = PreparedNativeStore.create();
                var server = RealProcessServer.startPrepared(storage.configurationUri(), "127.0.0.1",
                        ignored -> List.of("--tapstate.connectors.seed-dir=" + seeds))) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            try (var peaks = new BenchmarkResources(server.pid())) {
                var src = dummyConfig(rows);
                var tgt = dummyConfig(1);
                var workspace = new LinkedHashMap<>(Map.of("source.tap.yml", resource("src_perf", "dummy", src, DUMMY),
                        "target.tap.yml", resource("tgt_perf", "dummy", tgt, null)));
                control.apply(workspace);
                discover(control, "src_perf", "dummy", src);
                discover(control, "tgt_perf", "dummy", tgt);
                workspace.put("pipeline.tap.yml", pipeline("snapshot_only", "clear"));
                control.apply(workspace);
                if (!diagnostic) {
                    evidence.phase("startup", startup);
                }
                var clock = BenchmarkClock.sample();
                long measurement = System.nanoTime();
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                waitFor(entry, "Dummy snapshot completion",
                        () -> snapshotLanded(control, DUMMY, rows));
                if (diagnostic) {
                    verifyDummy(witness, rows);
                    evidence.result.put("content_witness", Map.of("rows", rows, "file", witness.getFileName().toString(),
                            "scope", "separate-observer-run"));
                    evidence.phase("content_witness", startup);
                } else {
                    recordDummyCompletion(evidence, witness, clock, measurement, rows);
                    evidence.result.put("snapshot_landed", control.initialLoad(PIPELINE).orElseThrow());
                    evidence.result.put("runtime_metrics", control.metrics(PIPELINE));
                    evidence.result.put("op_rss_peak_kib", peaks.peakKiB());
                }
            } finally {
                saveProcess(server, folder.resolve(diagnostic ? "dummy-witness.log" : "op.log"));
            }
        }
    }

    static void recordDummyCompletion(Evidence evidence, Path witness, BenchmarkClock.Sample start,
            long measurement, int expectedRows) throws IOException {
        long confirmed = 0;
        long lastAcknowledgement = 0;
        var observed = BenchmarkClock.sample();
        try (var reader = Files.newBufferedReader(witness)) {
            for (String line; (line = reader.readLine()) != null;) {
                String[] fields = line.split("\t", -1);
                if (fields.length != 4 || fields[0].equals("error")) {
                    throw new Unverified("Dummy target did not record a qualified batch acknowledgement");
                }
                long stamp = Long.parseLong(fields[1]);
                var acknowledgement = new BenchmarkClock.Sample(Long.parseLong(fields[2]), stamp,
                        Long.parseLong(fields[3]));
                if (!start.admitsAcknowledgement(acknowledgement, observed)) {
                    throw new Unverified("Dummy target acknowledgement clock could not be verified");
                }
                confirmed += Long.parseLong(fields[0]);
                lastAcknowledgement = Math.max(lastAcknowledgement, stamp);
            }
        }
        if (confirmed != expectedRows || lastAcknowledgement <= start.epochMillis()
                || !observed.consistentWith(start)) {
            throw new Unverified("Dummy target acknowledged " + confirmed + " of " + expectedRows
                    + " expected rows or its completion clock could not be verified");
        }
        evidence.measure(measurement, expectedRows, confirmed);
        evidence.result.put("snapshot_probe", Map.of("protocol", "dummy-snapshot-pdk-ack-count-v1",
                "ack_file", witness.getFileName().toString()));
        evidence.result.put("snapshot_completion", Map.of("status", "eligible", "clock_resolution_ms", 1,
                "started_epoch_ms", start.epochMillis(), "final_target_ack_epoch_ms", lastAcknowledgement,
                "confirmed_target_writes", confirmed, "completion_ms", lastAcknowledgement - start.epochMillis()));
        evidence.result.put("measurement_status", "eligible");
    }

    private static void verifyDummy(Path witness, int count) throws IOException {
        var contents = new ArrayList<String>();
        long confirmed = 0;
        for (String line : Files.readAllLines(witness)) {
            String[] row = line.split("\\t", -1);
            if (row[0].equals("WRITE") && row[3].equals("I")) {
                contents.add(row[5]);
            } else if (row[0].equals("ACK")) {
                confirmed += Long.parseLong(row[1]);
            }
        }
        var expected = IntStream.rangeClosed(1, count)
                .mapToObj(key -> "{id=" + key + ", payload=fixed123}").sorted().toList();
        if (!contents.stream().sorted().toList().equals(expected) || confirmed != count) {
            throw new AssertionError("Dummy content or independent consumption acknowledgement differed");
        }
    }

    private static Map<String, Object> dummyConfig(int rows) {
        return Map.ofEntries(Map.entry("table_name", DUMMY),
                Map.entry("table_fields", List.of(Map.of("name", "id", "type", "serial(1,1)", "pri", true),
                        Map.of("name", "payload", "type", "string(8)", "def", "fixed123"))),
                Map.entry("initial_totals", rows), Map.entry("write_interval_totals", 0),
                Map.entry("write_log", false));
    }

    private static void runMongo(BsonDocument entry, BsonDocument definition, Path artifact, Path folder,
            Evidence evidence, BenchmarkOperators operators, MongoWorkloadGenerator.HotKeys hot,
            Map<String, Integer> baseLengths, boolean slowTarget, boolean limited) throws Exception {
        String namespace = "perf_" + UUID.randomUUID().toString().replace("-", "");
        String sourceName = namespace + "_src";
        String targetName = namespace + "_tgt";
        Path seeds = Files.createDirectory(folder.resolve("runtime-input"));
        String caseId = text(definition, "id");
        boolean mapLatency = caseId.equals("map.live.basic.standard");
        boolean jsLatency = caseId.equals("js.live.basic.standard");
        boolean filteredLatency = caseId.equals("filter.live.basic.standard");
        boolean unionLatency = caseId.equals("union.live.basic.standard");
        boolean unwindLatency = caseId.equals("unwind.live.basic.standard");
        boolean joinWideLatency = caseId.equals("join.live.hot-update.wide")
                && evidence.request.getBoolean("join_wide_latency_probe", org.bson.BsonBoolean.FALSE).getValue();
        boolean joinLateDimension = caseId.equals("join.live.late-dimension.standard");
        boolean joinDimensionLatency = caseId.equals("join.live.hot-update.standard") || joinWideLatency || joinLateDimension;
        boolean aggregateLatency = caseId.equals("aggregate.live.basic.standard");
        boolean nestLatency = caseId.equals("nest.live.basic.standard") || caseId.equals("nest.live.child-update.standard");
        boolean copyLatency = operators == null
                && (caseId.equals(HANDOFF) || text(definition, "spec").equals("specs/copy-basic.json"));
        boolean latencyProbe = (evidence.request.getBoolean("endpoint_latency_probe", org.bson.BsonBoolean.FALSE).getValue()
                || joinWideLatency)
                && text(definition, "mode").equals("live-latency")
                && (mapLatency || jsLatency || filteredLatency || copyLatency || unionLatency || unwindLatency
                        || aggregateLatency || nestLatency || joinDimensionLatency);
        BenchmarkBacklogProbe.Mode backlogProof = switch (caseId) {
            case "join.backlog.basic.standard", "join.backlog.composite-key.standard" -> BenchmarkBacklogProbe.Mode.JOIN;
            case "join.backlog.rekey.standard" -> BenchmarkBacklogProbe.Mode.JOIN_REKEY;
            case "unwind.backlog.basic.standard" -> BenchmarkBacklogProbe.Mode.UNWIND;
            case "aggregate.backlog.basic.standard" -> BenchmarkBacklogProbe.Mode.AGGREGATE;
            case "nest.backlog.basic.standard" -> BenchmarkBacklogProbe.Mode.NEST;
            default -> BenchmarkBacklogProbe.Mode.DIRECT;
        };
        boolean backlogProbe = evidence.request.getBoolean("backlog_completion_probe", org.bson.BsonBoolean.FALSE).getValue()
                && List.of("copy.backlog.fixed-iud.standard", "filter.backlog.basic.standard",
                        "union.backlog.basic.standard", "map.backlog.basic.standard", "js.backlog.basic.standard",
                        "join.backlog.basic.standard", "join.backlog.rekey.standard", "join.backlog.composite-key.standard",
                        "unwind.backlog.basic.standard",
                        "aggregate.backlog.basic.standard", "nest.backlog.basic.standard").contains(caseId);
        boolean snapshotMode = text(definition, "mode").equals("snapshot");
        String spec = text(definition, "spec");
        boolean operatorSnapshot = operators != null && snapshotMode
                && List.of("specs/filter-basic.json", "specs/map-basic.json", "specs/js-basic.json",
                        "specs/mixed-double-map.json", "specs/union-basic.json", "specs/unwind-basic.json",
                        "specs/aggregate-basic.json", "specs/nest-basic.json", "specs/nest-fanout.json",
                        "specs/join-basic.json").contains(spec);
        boolean unionSnapshot = operatorSnapshot && spec.equals("specs/union-basic.json");
        BenchmarkSnapshotProbe.Mode snapshotProof = switch (spec) {
            case "specs/unwind-basic.json" -> BenchmarkSnapshotProbe.Mode.UNWIND;
            case "specs/aggregate-basic.json" -> BenchmarkSnapshotProbe.Mode.AGGREGATE;
            case "specs/nest-basic.json", "specs/nest-fanout.json" -> BenchmarkSnapshotProbe.Mode.NEST;
            case "specs/join-basic.json" -> BenchmarkSnapshotProbe.Mode.JOIN;
            case "specs/filter-basic.json", "specs/mixed-double-map.json" -> BenchmarkSnapshotProbe.Mode.FILTERED;
            default -> BenchmarkSnapshotProbe.Mode.DIRECT;
        };
        boolean copySnapshot = operators == null && snapshotMode && spec.equals("specs/copy-basic.json");
        boolean snapshotProbe = evidence.request.getBoolean("snapshot_completion_probe", org.bson.BsonBoolean.FALSE).getValue()
                && (copySnapshot || operatorSnapshot);
        Path connector = seeds.resolve("mongodb-connector.jar");
        Path witness = folder.resolve(snapshotProbe ? "snapshot-writes.tsv"
                : backlogProbe ? "source-backlog.tsv" : "source-latency.tsv");
        if (snapshotProbe) {
            Path delegate = folder.resolve("verified-snapshot-delegate").resolve("mongodb.jar");
            Files.createDirectory(delegate.getParent());
            Files.write(connector, ObservedMongoConnectorJar.buildSnapshotProbe(
                    Files.readAllBytes(artifact), witness, delegate, snapshotProof));
            String protocol = operatorSnapshot ? BenchmarkSnapshotProbe.KEY_PRESERVING_PROTOCOL : BenchmarkSnapshotProbe.PROTOCOL;
            var snapshotIdentity = new LinkedHashMap<>(Map.of(
                    "protocol", protocol, "original_connector_sha256", digest(artifact),
                    "probe_connector_sha256", digest(connector), "ack_file", witness.getFileName() + ".ack"));
            if (snapshotProof != BenchmarkSnapshotProbe.Mode.DIRECT) {
                String readAndAckProtocol = switch (snapshotProof) {
                    case UNWIND -> BenchmarkSnapshotProbe.UNWIND_PROTOCOL;
                    case AGGREGATE -> BenchmarkSnapshotProbe.AGGREGATE_PROTOCOL;
                    case NEST -> BenchmarkSnapshotProbe.NEST_PROTOCOL;
                    case JOIN -> BenchmarkSnapshotProbe.JOIN_PROTOCOL;
                    default -> BenchmarkSnapshotProbe.FILTER_PROTOCOL;
                };
                snapshotIdentity.put("protocol", readAndAckProtocol);
                snapshotIdentity.put("source_file", witness.getFileName().toString());
            } else if (unionSnapshot) {
                snapshotIdentity.put("protocol", BenchmarkSnapshotProbe.UNION_PROTOCOL);
            }
            evidence.result.put("snapshot_probe", snapshotIdentity);
        } else if (latencyProbe || backlogProbe) {
            String delegateFolder = backlogProbe ? "verified-backlog-delegate" : "verified-latency-delegate";
            Path delegate = folder.resolve(delegateFolder).resolve("mongodb.jar");
            Files.createDirectory(delegate.getParent());
            byte[] original = Files.readAllBytes(artifact);
            Files.write(connector, backlogProbe ? ObservedMongoConnectorJar.buildBacklogProbe(original, witness, delegate, backlogProof)
                    : ObservedMongoConnectorJar.buildLatencyProbe(original, witness, delegate, unionLatency, unwindLatency,
                            aggregateLatency, nestLatency, joinDimensionLatency));
            String latencyProtocol = switch (caseId) {
                case "map.live.basic.standard" -> BenchmarkLatencyProbe.MAP_PROTOCOL;
                case "js.live.basic.standard" -> BenchmarkLatencyProbe.JS_PROTOCOL;
                case "filter.live.basic.standard" -> BenchmarkLatencyProbe.FILTER_PROTOCOL;
                case HANDOFF -> BenchmarkLatencyProbe.HANDOFF_PROTOCOL;
                case "union.live.basic.standard" -> BenchmarkLatencyProbe.UNION_PROTOCOL;
                case "unwind.live.basic.standard" -> BenchmarkLatencyProbe.UNWIND_PROTOCOL;
                case "join.live.hot-update.standard", "join.live.hot-update.wide" -> BenchmarkJoinDimensionLatency.PROTOCOL;
                case "join.live.late-dimension.standard" -> BenchmarkJoinDimensionLatency.LATE_PROTOCOL;
                case "aggregate.live.basic.standard" -> BenchmarkAggregateLiveLatency.PROTOCOL;
                case "nest.live.basic.standard", "nest.live.child-update.standard" -> BenchmarkNestLiveLatency.PROTOCOL;
                default -> BenchmarkLatencyProbe.PROTOCOL;
            };
            var identity = new LinkedHashMap<>(Map.of("protocol", backlogProbe ? backlogProof.protocol : latencyProtocol,
                    "original_connector_sha256", digest(artifact), "probe_connector_sha256", digest(connector),
                    "source_file", witness.getFileName().toString(), "ack_file", witness.getFileName() + ".ack"));
            if (backlogProof == BenchmarkBacklogProbe.Mode.NEST) {
                identity.put("expected_roots_file", BenchmarkBacklogProbe.NEST_EXPECTED_ROOTS_FILE);
            }
            evidence.result.put(backlogProbe ? "backlog_probe" : "latency_probe", identity);
        } else {
            Files.copy(artifact, connector);
        }
        int expandedElements = unwindLatency || backlogProof == BenchmarkBacklogProbe.Mode.UNWIND
                ? number(definition.getDocument("workload_spec").getDocument("scenario")
                        .getDocument("inputs").getDocument("parents"), "element_count") : 0;
        int backlogOutputWidth = switch (backlogProof) {
            case UNWIND -> expandedElements;
            case AGGREGATE -> operators.aggregateGroupCount();
            default -> 1;
        };
        boolean requiresTestCommands = slowTarget || text(definition, "id").equals(HANDOFF);
        try (var owned = requiresTestCommands ? BenchmarkTargetLimit.newReplicaSet() : null) {
            if (owned != null) {
                owned.start();
            }
            String sourceUri = owned == null ? SharedMongo.replicaSetUrl(sourceName) : owned.getReplicaSetUrl(sourceName);
            String targetUri = owned == null ? SharedMongo.replicaSetUrl(targetName) : owned.getReplicaSetUrl(targetName);
            evidence.result.put("mongo_topology", requiresTestCommands ? "owned shared replica set with test commands"
                    : "shared replica set");
            try (var client = MongoClients.create(sourceUri)) {
                var sourceDb = client.getDatabase(sourceName).withWriteConcern(WriteConcern.MAJORITY);
                var targetDb = client.getDatabase(targetName).withReadConcern(ReadConcern.MAJORITY);
                try (var latency = latencyProbe ? new BenchmarkLatencyProbe(witness, sourceDb, filteredLatency, expandedElements) : null;
                        var backlog = backlogProbe ? new BenchmarkBacklogProbe(witness, backlogProof, backlogOutputWidth) : null;
                        var snapshot = snapshotProbe ? new BenchmarkSnapshotProbe(witness, snapshotProof) : null) {
                    runMongo(entry, definition, evidence, folder, operators, hot, baseLengths, seeds, sourceUri, targetUri,
                            sourceDb, targetDb, client.getDatabase("admin"), limited, latency, backlog, snapshot);
                }
            }
        }
    }

    private static void runMongo(BsonDocument entry, BsonDocument definition, Evidence evidence, Path folder,
            BenchmarkOperators operators, MongoWorkloadGenerator.HotKeys hot, Map<String, Integer> baseLengths,
            Path seeds, String sourceUri, String targetUri, MongoDatabase sourceDb, MongoDatabase targetDb,
            MongoDatabase admin, boolean limited, BenchmarkLatencyProbe latencyProbe,
            BenchmarkBacklogProbe backlogProbe, BenchmarkSnapshotProbe snapshotProbe) throws Exception {
        var memoryProfile = definition.getDocument("workload_spec").getDocument("memory_profile", null);
        boolean memory = memoryProfile != null;
        boolean steady = operators != null && operators.scenario.equals("join-steady-state");
        boolean lifecycle = operators != null && operators.scenario.equals("join-lifecycle-release");
        try (java.io.Closeable cleanup = () -> dropBenchmarkDatabases(sourceDb, targetDb, evidence)) {
            evidence.stage = "prepare";
            long preparing = System.nanoTime();
            var rowCounts = operators == null ? Map.of(RECORDS, number(entry, "rows")) : operators.rows;
            var recipe = WorkloadRecipe.fromCatalog(definition, rowCounts, operators == null ? null : operators.fanout);
            evidence.result.put("effective_input_rows", rowCounts);
            String caseId = text(definition, "id");
            boolean pacedBulk = text(entry, "scale").equals("formal") && PACED_BULK_CASES.contains(caseId);
            boolean catchUp = pacedBulk && SLOW_TARGET.equals(caseId);
            int batchSize = pacedBulk && LARGE_SOURCE_BATCH_CASES.contains(caseId) ? 96 : 32;
            var generator = new MongoWorkloadGenerator(sourceDb, recipe, text(evidence.request, "run_id"), batchSize);
            if (catchUp) generator.enablePacedBulkCatchUp();
            else if (pacedBulk) generator.enablePacedBulkWrites();
            if (Boolean.getBoolean("tapstate.benchmarks.cdc-pacing-trace")) {
                evidence.result.put("source_pacing_trace", generator.pacingTrace());
            }
            if (baseLengths.isEmpty()) {
                baseLengths.putAll(generator.calibrateStringLengths());
            }
            var prepared = generator.prepare(baseLengths);
            evidence.result.put("source_data", prepared.preparation());
            var settings = prepared.preparation().source();
            var databaseConditions = new LinkedHashMap<String, Object>(Map.of("mongo_version", settings.mongoVersion(),
                    "replica_set", settings.replicaSet(), "write_concern", settings.writeConcern(),
                    "pre_images", settings.preImages(), "batch_size", settings.batchSize(),
                    "string_base_lengths", settings.stringBaseLengths()));
            if (pacedBulk) {
                databaseConditions.put("source_pacing_protocol", catchUp
                        ? MongoWorkloadGenerator.PACED_BULK_CATCH_UP_PROTOCOL : MongoWorkloadGenerator.PACED_BULK_PROTOCOL);
            }
            evidence.result.put("database_conditions", databaseConditions);
            evidence.phase("prepare", preparing);
            var source = sourceDb.getCollection(RECORDS, BsonDocument.class);
            var target = targetDb.getCollection(RECORDS, BsonDocument.class);
            long startup = System.nanoTime();
            evidence.stage = "startup";
            int defaultHeapLimit = memory ? number(memoryProfile, "op_heap_limit_mib") : 768;
            int heapLimit = entry.containsKey("op_heap_limit_mib") ? number(entry, "op_heap_limit_mib") : defaultHeapLimit;
            evidence.result.put("op_heap_limit_mib", heapLimit);
            boolean nodeCalibration = Boolean.getBoolean(NODE_CALIBRATION_PROPERTY)
                    && NODE_CALIBRATION_CASES.contains(text(definition, "id"));
            var jvmOptions = new ArrayList<>(List.of("-Xmx" + heapLimit + "m", "-XX:ActiveProcessorCount=2"));
            if (memory || nodeCalibration) {
                jvmOptions.add("-Xlog:gc:file=" + folder.resolve("gc.log") + ":timemillis,uptime,level,tags");
            }
            try (var storage = PreparedNativeStore.create();
                    var pressureClient = text(entry, "scale").equals("formal") && !text(definition, "phase").equals("snapshot")
                            ? MongoClients.create(storage.cacheUri()) : null) {
                if (pressureClient != null) {
                    var cache = pressureClient.getDatabase(storage.cacheDatabase());
                    var tables = java.util.Set.copyOf(rowCounts.keySet());
                    evidence.pressure = new BenchmarkCdcPressure(evidence,
                            () -> RelationalNestWindow.frontiers(cache, tables),
                            number(entry, "rate"), number(entry, "measurement_seconds"));
                    generator.observePressure(evidence.pressure);
                }
                var server = RealProcessServer.startPreparedInJvm(storage.configurationUri(), jvmOptions,
                        ignored -> List.of("--tapstate.connectors.seed-dir=" + seeds));
                var log = folder.resolve("op.log");
                try (java.io.Closeable observeExit = () -> observeTeardown(server, log, memory, evidence);
                        java.io.Closeable copyLog = () -> saveProcess(server, log);
                        server) {
                    server.awaitReady();
                    var control = new ControlPlane(server.baseUrl());
                    storage.loginAndAwaitBusiness(control);
                    try (var peaks = memory ? new BenchmarkResources(server.pid(), folder.resolve("op-resource.jsonl"),
                            number(memoryProfile, "op_rss_sample_interval_ms"), number(memoryProfile, "minimum_samples_per_window"),
                            memoryProfile.getNumber("minimum_coverage_fraction").doubleValue())
                            : new BenchmarkResources(server.pid())) {
                        if (memory) {
                            evidence.resources = peaks;
                        }
                        var src = Map.<String, Object>of("uri", sourceUri, "preImage", true);
                        String targetApplication = targetDb.getName() + "_writer";
                        var tgt = Map.<String, Object>of("uri", targetUri + (targetUri.contains("?") ? "&" : "?")
                                + "w=majority&appName=" + targetApplication);
                        String input = operators == null ? RECORDS : String.join(", ", operators.sources());
                        var workspace = new LinkedHashMap<>(Map.of(
                                "source.tap.yml", resource("src_perf", "mongodb", src, input),
                                "target.tap.yml", resource("tgt_perf", "mongodb", tgt, null)));
                        control.apply(workspace);
                        discover(control, "src_perf", "mongodb", src);
                        boolean snapshot = text(definition, "mode").equals("snapshot") && !lifecycle;
                        String yaml = operators == null ? pipeline(snapshot ? "snapshot_only" : "snapshot_and_cdc", "clear")
                                .replace("source: src_perf", "source: { id: src_perf, nodeConfig: { preImage: true } }")
                                : JSON.writerWithDefaultPrettyPrinter().writeValueAsString(operators.pipeline(PIPELINE, snapshot, sourceDb));
                        Files.writeString(folder.resolve("pipeline.tap.yml"), yaml);
                        workspace.put("pipeline.tap.yml", yaml);
                        control.apply(workspace);
                        evidence.phase("startup", startup);
                        ProcessCpu nodeCalibrationCpuBefore = nodeCalibration ? processCpu(server.pid()) : null;
                        try {
                            if (operators != null) {
                                operatorRun(entry, prepared, control, sourceDb, targetDb, operators, evidence, hot,
                                        backlogProbe, latencyProbe, snapshotProbe, storage);
                            } else {
                                if (snapshot) {
                                    mongoSnapshot(entry, control, source, evidence, snapshotProbe);
                                } else {
                                    int delay = limited ? number(definition.getDocument("workload_spec")
                                            .getDocument("scenario").getDocument("parameters"),
                                            "trial_target_command_delay_ms") : 0;
                                    boolean slowTarget = definition.getString("spec").getValue().equals("specs/copy-slow-target.json");
                                    var handoff = text(definition, "id").equals(HANDOFF)
                                            ? new BenchmarkTargetLimit(admin, targetApplication,
                                                    target.getNamespace().getFullName(), HANDOFF_WRITE_HOLD_MILLIS)
                                            : null;
                                    try (handoff; var limit = limited ? new BenchmarkTargetLimit(admin, targetApplication,
                                            target.getNamespace().getFullName(), delay) : null;
                                            var window = slowTarget ? new BenchmarkTargetLimit.TargetWindow(targetDb, target) : null) {
                                        mongoCdc(entry, prepared, control, source, target, evidence, text(definition, "mode"),
                                                limit, delay, window, handoff, latencyProbe, backlogProbe);
                                    }
                                }
                                evidence.stage = "readback";
                                long verify = System.nanoTime();
                                evidence.result.put("readback_bson_type_differences", verifySame(source, target));
                                evidence.phase("readback", verify);
                                evidence.result.put("target_readback_rows", target.countDocuments());
                            }
                            if (memory && !lifecycle) {
                                evidence.window("idle");
                                observeIdleWindow(server, number(memoryProfile, "idle_seconds"));
                            }
                        } finally {
                            if (memory) {
                                var resourceReport = peaks.report(steady ? number(memoryProfile, "steady_windows") : 0);
                                resourceReport.put("op_heap_limit_mib", heapLimit);
                                evidence.result.put("resources", resourceReport);
                                evidence.diagnostic("target_bson_storage", () -> {
                                    var collections = operators == null ? List.of(RECORDS) : operators.targets();
                                    var sizes = new LinkedHashMap<String, Object>();
                                    for (var collection : collections) {
                                        var reading = targetDb.runCommand(new Document("collStats", collection));
                                        sizes.put(collection, Map.of("documents", reading.get("count", Number.class),
                                                "logical_bson_bytes", reading.get("size", Number.class)));
                                    }
                                    return sizes;
                                });
                            }
                            evidence.diagnostic("runtime_metrics", () -> control.metrics(PIPELINE));
                            evidence.diagnostic("runtime_position", () -> control.positionReading(PIPELINE));
                            evidence.result.put("op_rss_peak_kib", peaks.peakKiB());
                            evidence.diagnostic("mongo_shared_instance_resident_mib", () ->
                                    sourceDb.runCommand(new org.bson.Document("serverStatus", 1))
                                            .get("mem", org.bson.Document.class).getInteger("resident"));
                        }
                        if (nodeCalibration) {
                            evidence.diagnostic("node_calibration_evidence", () -> {
                                try {
                                    return readNodeHistoryEvidence(server, control, evidence, nodeCalibrationCpuBefore);
                                } catch (Exception unavailable) {
                                    throw new IllegalStateException("node-history-read-"
                                            + unavailable.getClass().getSimpleName());
                                }
                            });
                        }
                    }
                }
            }
        }
    }

    private static void observeTeardown(RealProcessServer server, Path log, boolean memory, Evidence evidence)
            throws IOException {
        boolean unexpected = server.exitedBeforeCloseRequest();
        evidence.result.put("op_alive_before_teardown", !unexpected);
        evidence.diagnostic("op_exit_code", server::exitValue);
        if (memory && Files.isRegularFile(log)) {
            try (var lines = Files.lines(log)) {
                if (lines.anyMatch(line -> line.stripLeading().startsWith("java.lang.OutOfMemoryError:")
                        || line.contains("Caused by: java.lang.OutOfMemoryError:"))) {
                    evidence.result.put("exit_attribution", "observed-java-out-of-memory");
                    throw new AssertionError("OP reported OutOfMemoryError");
                }
            }
        }
        if (unexpected) {
            evidence.result.put("exit_attribution", "unattributed-process-exit");
            throw new Unverified("OP exited before teardown");
        }
    }

    private static Map<String, Object> readNodeHistoryEvidence(RealProcessServer server,
            ControlPlane control, Evidence evidence, ProcessCpu before) throws Exception {
        Instant from = Instant.ofEpochMilli(((Number) evidence.result.get("started_epoch_ms")).longValue());
        Instant to = Instant.now();
        String pipeline = URLEncoder.encode(PIPELINE, StandardCharsets.UTF_8);
        String fromQuery = URLEncoder.encode(from.toString(), StandardCharsets.UTF_8);
        String toQuery = URLEncoder.encode(to.toString(), StandardCharsets.UTF_8);
        URI endpoint = server.baseUrl().resolve("/api/pipelines/" + pipeline
                + "/metrics/node-history?from=" + fromQuery + "&to=" + toQuery);

        ProcessCpu after = processCpu(server.pid());
        var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        var request = HttpRequest.newBuilder(endpoint)
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer " + control.credential())
                .GET()
                .build();
        long httpStarted = System.nanoTime();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        long firstRequestNanos = System.nanoTime() - httpStarted;
        long lastRequestNanos = firstRequestNanos;
        int reads = 1;
        if ("snapshot".equals(evidence.result.get("mode"))) {
            // Snapshot completion need not wait for optional history publication.
            while (response.statusCode() == 200 && JSON.readTree(response.body()).path("points").isEmpty()
                    && System.nanoTime() - httpStarted < Duration.ofSeconds(5).toNanos()) {
                Await.pauseBeforeNextPoll(Duration.ofMillis(150));
                long nextRead = System.nanoTime();
                response = client.send(request, HttpResponse.BodyHandlers.ofString());
                lastRequestNanos = System.nanoTime() - nextRead;
                reads++;
            }
        }

        var scope = new LinkedHashMap<String, Object>();
        scope.put("pipeline", PIPELINE);
        scope.put("from", from.toString());
        scope.put("to", to.toString());
        scope.put("execution", null);

        var result = new LinkedHashMap<String, Object>();
        result.put("http_status", response.statusCode());
        result.put("http_reads", reads);
        result.put("http_first_request_nanos", firstRequestNanos);
        result.put("http_last_request_nanos", lastRequestNanos);
        result.put("http_probe_elapsed_nanos", System.nanoTime() - httpStarted);
        result.put("http_response_bytes", response.body().getBytes(StandardCharsets.UTF_8).length);
        result.put("scope", scope);
        if (response.statusCode() >= 200 && response.statusCode() < 300) {
            result.put("response", nodeHistoryResponse(response.body(), control.credential()));
        }
        boolean comparable = before != null && after != null && before.source().equals(after.source())
                && after.nanos() >= before.nanos();
        result.put("op_cpu_before_workload_nanos", before == null ? null : before.nanos());
        result.put("op_cpu_after_workload_nanos", after == null ? null : after.nanos());
        result.put("op_cpu_delta_nanos", comparable ? after.nanos() - before.nanos() : null);
        result.put("op_cpu_source", comparable ? before.source() : null);
        result.put("op_cpu_scope", "workload through target readback and existing post-run diagnostics, sampled before node-history GET");
        return result;
    }

    private record ProcessCpu(long nanos, String source) {}

    private static ProcessCpu processCpu(long pid) {
        try {
            var observed = ProcessHandle.of(pid).flatMap(process -> process.info().totalCpuDuration());
            if (observed.isPresent()) return new ProcessCpu(observed.orElseThrow().toNanos(), "ProcessHandle.Info.totalCpuDuration");
        } catch (SecurityException | UnsupportedOperationException unavailable) {
            // Try the local system process listing when the JVM cannot expose these timings.
        }

        try {
            var ps = new ProcessBuilder("/bin/ps", "-p", Long.toString(pid), "-o", "time=")
                    .redirectError(ProcessBuilder.Redirect.DISCARD).start();
            if (!ps.waitFor(2, java.util.concurrent.TimeUnit.SECONDS)) {
                ps.destroyForcibly();
                return null;
            }
            if (ps.exitValue() != 0) return null;
            try (var output = ps.getInputStream()) {
                String elapsed = new String(output.readNBytes(64), StandardCharsets.US_ASCII).strip();
                return elapsed.isBlank() ? null : new ProcessCpu(psCpuNanos(elapsed), "/bin/ps time");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return null;
        } catch (IOException | IllegalArgumentException | ArithmeticException | SecurityException unavailable) {
            return null;
        }
    }

    /** Parse the CPU counter emitted by the system for a single known OP PID. */
    private static long psCpuNanos(String elapsed) {
        String[] daysAndClock = elapsed.split("-", -1);
        long days = daysAndClock.length == 2 ? Long.parseLong(daysAndClock[0]) : 0;
        String[] clock = daysAndClock[daysAndClock.length - 1].split(":", -1);
        long wholeSeconds = days * 86_400;
        if (clock.length == 3) wholeSeconds += Long.parseLong(clock[0]) * 3_600;
        if (clock.length >= 2) wholeSeconds += Long.parseLong(clock[clock.length - 2]) * 60;
        return Duration.ofSeconds(wholeSeconds).toNanos()
                + new java.math.BigDecimal(clock[clock.length - 1]).movePointRight(9).longValueExact();
    }

    private static String nodeHistoryResponse(String body, String token) throws IOException {
        JsonNode parsed = JSON.readTree(body);
        if (parsed == null || !parsed.isObject()) {
            throw new IOException("node-history-response-not-an-object");
        }
        var selected = JSON.createObjectNode();
        for (String field : List.of("status", "from", "to", "retentionCutoff", "resolution", "executions",
                "selectedExecution", "points", "truncated")) {
            if (parsed.has(field)) selected.set(field, parsed.get(field));
        }
        redactCredentialFields(selected);
        return redactKnownCredentials(JSON.writeValueAsString(selected), token);
    }

    private static void redactCredentialFields(JsonNode value) {
        if (value == null) return;
        if (value.isObject()) {
            ObjectNode object = (ObjectNode) value;
            Iterator<Map.Entry<String, JsonNode>> fields = object.fields();
            var redact = new ArrayList<String>();
            while (fields.hasNext()) {
                var field = fields.next();
                String name = field.getKey().toLowerCase(java.util.Locale.ROOT);
                if (name.contains("token") || name.contains("password") || name.contains("credential")
                        || name.contains("authorization") || name.contains("secret")) {
                    redact.add(field.getKey());
                } else {
                    redactCredentialFields(field.getValue());
                }
            }
            redact.forEach(name -> object.put(name, "[redacted]"));
        } else if (value.isArray()) {
            value.forEach(BenchmarkRunIT::redactCredentialFields);
        }
    }

    private static String redactKnownCredentials(String body, String token) {
        return body.replace(token, "[redacted]");
    }

    private static void dropBenchmarkDatabases(MongoDatabase source, MongoDatabase target, Evidence evidence)
            throws IOException {
        evidence.stageBeforeCleanup();
        long cleanup = System.nanoTime();
        try (java.io.Closeable dropTarget = () -> target.withTimeout(10, java.util.concurrent.TimeUnit.SECONDS).drop()) {
            source.withTimeout(10, java.util.concurrent.TimeUnit.SECONDS).drop();
        } finally {
            evidence.phase("cleanup", cleanup);
        }
    }

    private static void mongoSnapshot(BsonDocument entry, ControlPlane control, MongoCollection<BsonDocument> source,
            Evidence evidence, BenchmarkSnapshotProbe probe) {
        evidence.stage = "snapshot";
        evidence.window("snapshot");
        int rows = number(entry, "rows");
        if (probe != null) probe.start();
        var clockStart = BenchmarkClock.sample();
        long start = clockStart.beforeNanos();
        control.lifecycle(PIPELINE, LifecycleVerb.START);
        waitFor(entry, "the MongoDB snapshot and settled writes",
                () -> snapshotLanded(control, RECORDS, rows));
        evidence.measure(start, rows, rows);
        evidence.result.put("snapshot_landed", control.initialLoad(PIPELINE).orElseThrow());
        evidence.window("readback");
        if (probe != null) {
            recordSnapshotCompletion(probe, List.of(source), Map.of(), 0, clockStart, evidence);
        }
    }

    private static void recordSnapshotCompletion(BenchmarkSnapshotProbe probe, List<MongoCollection<BsonDocument>> sources,
            Map<String, BsonDocument> expectedTarget, int aggregateGroupCount,
            BenchmarkClock.Sample start, Evidence evidence) {
        try {
            var reading = probe.finish(sources, expectedTarget, aggregateGroupCount, start);
            var completion = new LinkedHashMap<String, Object>(Map.of(
                    "status", "eligible", "started_epoch_ms", start.epochMillis(),
                    "final_target_ack_epoch_ms", reading.finalAckEpochMillis(), "confirmed_target_writes", reading.confirmed(),
                    "completion_ms", reading.durationMillis(), "clock_resolution_ms", 1));
            if (reading.finalReadEpochMillis() != null) {
                completion.put("final_source_read_epoch_ms", reading.finalReadEpochMillis());
            }
            if (reading.confirmedGroups() != null) {
                String unit = probe.mode() == BenchmarkSnapshotProbe.Mode.NEST
                        ? "confirmed_target_roots" : "confirmed_target_groups";
                completion.put(unit, reading.confirmedGroups());
            }
            evidence.result.put("snapshot_completion", completion);
            evidence.result.put("measurement_status", "eligible");
        } catch (IOException | IllegalArgumentException unavailable) {
            evidence.result.put("snapshot_completion", Map.of("status", "insufficient", "reason", unavailable.toString()));
        }
    }

    private static boolean snapshotLanded(ControlPlane control, String table, int rows) {
        return control.state(PIPELINE).filter(PipelineState.COMPLETED::equals).isPresent()
                && control.snapshotRowsRead(PIPELINE).getOrDefault(table, 0L) == rows
                && control.initialLoad(PIPELINE).filter(load -> "COMPLETED".equals(load.get("phase"))
                        && load.get("landedTables") instanceof Number landed && landed.longValue() == 1).isPresent();
    }

    private static void mongoCdc(BsonDocument entry, MongoWorkloadGenerator.Prepared prepared, ControlPlane control,
            MongoCollection<BsonDocument> source, MongoCollection<BsonDocument> target, Evidence evidence, String mode,
            BenchmarkTargetLimit limit, int delay, BenchmarkTargetLimit.TargetWindow targetWindow,
            BenchmarkTargetLimit handoffLimit, BenchmarkLatencyProbe latencyProbe, BenchmarkBacklogProbe backlogProbe) {
        evidence.stage = "initial-state";
        evidence.window("load");
        int initial = number(entry, "rows");
        long prepareState = System.nanoTime();
        boolean handoff = handoffLimit != null;
        String preAnchorToken;
        long preAnchorSettled;
        var anchorValue = new BsonString(handoff ? "perf-handoff" : "perf-anchor");
        var key = new BsonDocument("_id", new BsonInt64(1));
        if (handoff) {
            changeAtSnapshotHandoff(entry, source, target, control, handoffLimit, initial, key, anchorValue, evidence);
            preAnchorToken = null;
            preAnchorSettled = initial;
        } else {
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            waitFor(entry, "settled snapshot state at the target", () -> target.countDocuments() == initial
                    && control.snapshotRowsRead(PIPELINE).getOrDefault(RECORDS, 0L) == initial
                    && settled(control) >= initial && control.state(PIPELINE).filter(PipelineState.RUNNING::equals).isPresent());
            verifySame(source, target);
            preAnchorToken = control.resumePoint(PIPELINE).get("token");
            preAnchorSettled = settled(control);
            writeAnchor(source, key, anchorValue);
        }
        waitFor(entry, "confirmed initial-state anchor", () -> {
            var row = target.find(key).first();
            String current = control.resumePoint(PIPELINE).get("token");
            if (handoff) {
                var facts = control.metricFacts(PIPELINE);
                return row != null && anchorValue.equals(row.get("s0"))
                        && handoffCountsMatch(initial, operationCount(facts, "in", "read"),
                                operationCount(facts, "out", "read"), operationCount(facts, "in", "update"),
                                operationCount(facts, "out", "update"))
                        && control.state(PIPELINE).filter(PipelineState.RUNNING::equals).isPresent()
                        && current != null;
            }
            long changes = capturedChanges(control).getOrDefault(RECORDS, 0L);
            long acknowledged = settled(control);
            return row != null && anchorValue.equals(row.get("s0"))
                    && acknowledged > preAnchorSettled && changes > 0 && acknowledged == initial + changes
                    && current != null && !current.equals(preAnchorToken);
        });
        verifySame(source, target);
        evidence.result.put("initial_settled_target_writes", settled(control));
        evidence.result.put("initial_captured_changes_including_anchor", capturedChanges(control).getOrDefault(RECORDS, 0L));
        evidence.phase("initial_state", prepareState);
        var mix = mix(entry);
        if (mode.equals("backlog-throughput")) {
            var resume = control.resumePoint(PIPELINE);
            control.stop(PIPELINE, false);
            waitFor(entry, "pipeline stopped before prewrite",
                    () -> control.state(PIPELINE).filter(PipelineState.STOPPED::equals).isPresent());
            var retained = target.find().sort(Sorts.ascending("_id")).into(new ArrayList<>());
            evidence.stage = "prewrite";
            var replay = replayBacklog(entry, prepared, control, mix, evidence, backlogProbe, () -> {
                if (!retained.equals(target.find().sort(Sorts.ascending("_id")).into(new ArrayList<>()))) {
                    throw new AssertionError("Stopped pipeline changed target state during backlog prewrite");
                }
                if (!resume.equals(control.resumePoint(PIPELINE))) {
                    control.writeBackPosition(PIPELINE, resume.get("chainId"), resume.get("token"));
                }
                if (!resume.equals(control.resumePoint(PIPELINE))) {
                    throw new Unverified("The confirmed pre-batch position was not restored");
                }
                evidence.result.put("resumed_from_retained_position", true);
            });
            var backlog = replay.backlog();
            int events = backlog.batch().streams().get(RECORDS).observed().total();
            var clockStart = replay.start();
            long catchup = clockStart.beforeNanos();
            settleExpected(entry, control, events);
            waitFor(entry, "zero snapshot rows in the catch-up run",
                    () -> Long.valueOf(0).equals(control.snapshotRowsRead(PIPELINE).get(RECORDS)));
            evidence.measure(catchup, events, events);
            evidence.result.put("source_tail_token_directly_comparable", false);
            evidence.result.put("measurement_status", "insufficient-source-end-evidence");
            evidence.result.put("retained_initial_state", true);
            evidence.backlogCompletion(backlogProbe, backlog.batch(), clockStart, ignored -> true, Map.of(), Map.of());
        } else {
            evidence.stage = "live";
            long baseline = settled(control);
            long[] observedWarm = new long[1];
            long[] observedBeforeDrain = new long[1];
            int rate = number(entry, "rate");
            int warmup = number(entry, "warmup_seconds");
            int measure = number(entry, "measurement_seconds");
            evidence.window("warmup");
            if (latencyProbe != null) {
                evidence.result.put("latency_probe_error", "Probe window or drain did not complete");
                latencyProbe.start();
            }
            try (var frontierExecutor = java.util.concurrent.Executors.newSingleThreadExecutor()) {
                java.util.function.IntConsumer markFrontier = submitted ->
                        markCopyTargetFrontier(submitted, targetWindow, limit, delay, evidence);
                boolean recoveryWindow = evidence.pressure != null && targetWindow != null;
                if (recoveryWindow) evidence.pressure.atTargetFrontier(markFrontier, limit != null, frontierExecutor);
                var result = prepared.injectWithWarmupReport(
                        new MongoWorkloadGenerator.LiveWindow(rate, Duration.ofSeconds(warmup), Duration.ofSeconds(measure)),
                        mix, null, report -> {
                            long warmWrites = report.streams().get(RECORDS).observed().total();
                            settleExpected(entry, control, baseline + warmWrites);
                            observedWarm[0] = settled(control);
                            if (latencyProbe != null) latencyProbe.awaitScoringBoundary();
                            if (targetWindow != null) {
                                targetWindow.begin();
                            }
                            if (limit != null) {
                                limit.arm();
                            }
                            evidence.window("measurement");
                        }, () -> {
                            observedBeforeDrain[0] = settled(control) - observedWarm[0];
                            if (recoveryWindow) {
                                evidence.pressure.awaitTargetFrontier();
                                if (!evidence.result.containsKey("source_at_frontier")) {
                                    throw new Unverified("The target frontier was not observed during injection");
                                }
                            } else {
                                markFrontier.accept(-1);
                            }
                            evidence.window("drain");
                        });
                recordLiveSource(evidence, result);
                if (!result.measured().complete()) {
                    throw new Unverified("Live source window was incomplete");
                }
                long measured = result.measured().streams().get(RECORDS).observed().total();
                long drain = System.nanoTime();
                long acknowledged = observedBeforeDrain[0];
                if (limit != null) {
                    long delayed = (long) evidence.result.get("target_commands_delayed");
                    long majorityVisible = (long) evidence.result.get("target_majority_visible_before_drain");
                    long sourceAtMarker = ((Number) evidence.result.getOrDefault("source_at_frontier", measured)).longValue();
                    evidence.result.put("source_minus_target_at_frontier_marker", sourceAtMarker - majorityVisible);
                    if (delayed <= 0 || majorityVisible >= sourceAtMarker) {
                        throw new Unverified("The target-only delay did not prove an acknowledgement deficit");
                    }
                }
                evidence.result.put("target_settled_before_drain", acknowledged);
                settleExpected(entry, control, observedWarm[0] + measured);
                evidence.phase("ack_wait", drain);
                recordLiveLatency(entry, result, evidence, latencyProbe);
                evidence.result.put("diagnostic_delivery", "The aggregate histogram includes events outside the measured window.");
                evidence.result.put("window_source_events", measured);
                evidence.result.put("window_settled_delta", settled(control) - observedWarm[0]);
            }
        }
    }

    private static void markCopyTargetFrontier(int submitted, BenchmarkTargetLimit.TargetWindow targetWindow,
            BenchmarkTargetLimit limit, int delay, Evidence evidence) {
        if (submitted >= 0) evidence.result.put("source_at_frontier", submitted);
        evidence.window(targetWindow == null ? "drain" : "target-frontier");
        try (BenchmarkTargetLimit cleanup = limit) {
            if (targetWindow != null) {
                evidence.result.put("target_frontier_requested_epoch_ms", System.currentTimeMillis());
                var frontier = targetWindow.countThroughBoundary();
                evidence.result.put("target_frontier_marker_write_nanos", frontier.markerWriteNanos());
                evidence.result.put("target_frontier_cursor_read_nanos", frontier.cursorReadNanos());
                evidence.result.put("target_frontier_events_read", frontier.eventsRead());
                if (frontier.error() != null) {
                    throw new Unverified(frontier.error());
                }
                evidence.result.put("target_majority_visible_before_drain", frontier.eventsRead());
            }
            if (limit != null) {
                evidence.result.put("target_delay_millis", delay);
                evidence.result.put("target_commands_delayed", limit.release());
                evidence.result.put("target_limit_released_epoch_ms", System.currentTimeMillis());
            }
        }
        if (submitted >= 0) evidence.window("recovery");
    }

    private static void recordLiveLatency(BsonDocument entry, MongoWorkloadGenerator.Live run, Evidence evidence,
            BenchmarkLatencyProbe probe) {
        recordLiveLatency(entry, run, evidence, probe, null, null, null);
    }

    private static void recordLiveLatency(BsonDocument entry, MongoWorkloadGenerator.Live run, Evidence evidence,
            BenchmarkLatencyProbe probe, BenchmarkAggregateLiveLatency.Input aggregate,
            BenchmarkNestLiveLatency.Input nest, BenchmarkJoinDimensionLatency.Input join) {
        var trial = entry.getDocument("case").getDocument("workload_spec").getDocument("measurements")
                .getDocument("live-latency").getDocument("trial");
        var threshold = trial.getDocument("p99");
        int minimumP99 = number(threshold, "minimum_valid_samples");
        var smoke = trial.getDocument("smoke");
        int minimumP95 = Math.multiplyExact(number(smoke, "events_per_second"), number(smoke, "measurement_seconds"));
        double coverage = threshold.getNumber("minimum_confirmation_coverage_percent").doubleValue() / 100;
        var latency = probe == null
                ? LiveLatencyEligibility.assess(run.measured().streams().get(RECORDS).observed().total(),
                        List.of(), false, minimumP95, minimumP99, coverage)
                : latencyReading(probe, run, minimumP95, minimumP99, coverage,
                        Duration.ofSeconds(number(trial.getDocument("candidate"), "max_drain_seconds")), evidence, aggregate, nest, join);
        evidence.result.put("live_latency", latency);
        evidence.result.put("measurement_status", latency.status().equals("eligible")
                ? "endpoint-latency-observed" : "insufficient-event-correlation");
    }

    private static LiveLatencyEligibility.Reading latencyReading(BenchmarkLatencyProbe probe,
            MongoWorkloadGenerator.Live run, int minimumP95, int minimumP99, double coverage, Duration drain, Evidence evidence,
            BenchmarkAggregateLiveLatency.Input aggregate, BenchmarkNestLiveLatency.Input nest,
            BenchmarkJoinDimensionLatency.Input join) {
        String stream = run.measured().streams().keySet().iterator().next();
        BenchmarkLatencyProbe.Result measured;
        if (aggregate != null) {
            measured = probe.finishAggregate(run, aggregate, minimumP95, minimumP99, coverage, drain);
        } else if (nest != null) {
            measured = probe.finishNest(run, nest, minimumP95, minimumP99, coverage, drain);
        } else if (join != null) {
            measured = probe.finishJoinDimension(run, join, minimumP95, minimumP99, coverage, drain);
        } else {
            measured = probe.finish(run, stream, minimumP95, minimumP99, coverage, drain);
        }
        if (measured.nestGroups() != null) {
            evidence.result.put("nest_live_groups", measured.nestGroups());
        }
        if (measured.aggregateGroups() != null) {
            evidence.result.put("aggregate_live_groups", measured.aggregateGroups());
        }
        evidence.result.put("latency_source_clock_resolution_ms", 1000);
        evidence.result.put("latency_minimum_p95_samples", minimumP95);
        evidence.result.put("latency_minimum_p99_samples", minimumP99);
        evidence.result.put("latency_required_confirmation_coverage", coverage);
        if (measured.startEpochMillis() != null) {
            evidence.result.put("latency_source_window_start_epoch_ms", measured.startEpochMillis());
            evidence.result.put("latency_source_window_end_exclusive_epoch_ms", measured.endExclusiveEpochMillis());
        }
        if (measured.excludedEvents() != null) {
            evidence.result.put("latency_filtered_source_events", measured.excludedEvents());
        }
        if (!measured.inputs().isEmpty()) {
            evidence.result.put("latency_input_windows", measured.inputs());
        }
        evidence.result.remove("latency_probe_error");
        if (measured.reason() != null) evidence.result.put("latency_probe_error", measured.reason());
        return measured.reading();
    }

    private static void changeAtSnapshotHandoff(BsonDocument entry,
            MongoCollection<BsonDocument> source, MongoCollection<BsonDocument> target, ControlPlane control,
            BenchmarkTargetLimit hold, int initial, BsonDocument key, BsonString anchorValue, Evidence evidence) {
        evidence.stage = "snapshot-handoff";
        BsonDocument original = source.find(key).first();
        var match = new BsonDocument("$match", new BsonDocument("documentKey._id", key.get("_id")));
        var boundedTarget = target.withTimeout(2, java.util.concurrent.TimeUnit.SECONDS);
        var witness = new LinkedHashMap<String, Object>();
        witness.put("repeated_key", key.toJson());
        witness.put("expected_snapshot_rows", initial);
        evidence.result.put("snapshot_handoff", witness);
        try (var history = boundedTarget.watch(List.of(match))
                .fullDocument(com.mongodb.client.model.changestream.FullDocument.UPDATE_LOOKUP)
                .maxAwaitTime(100, java.util.concurrent.TimeUnit.MILLISECONDS).cursor()) {
            hold.holdSnapshotWrites();
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            hold.awaitHeldWrite(Duration.ofSeconds(number(entry, "timeout_seconds")));
            var heldOperations = hold.heldSnapshotWrites();
            if (hold.overlappingWrites(heldOperations).isEmpty()) {
                throw new Unverified("The snapshot write was no longer held before the source update");
            }
            witness.put("initial_target_write_held", true);
            writeAnchor(source, key, anchorValue);
            var overlap = hold.overlappingWrites(heldOperations);
            if (overlap.isEmpty()) {
                throw new Unverified("The source update acknowledgement did not overlap the same held snapshot write");
            }
            witness.put("overlapping_target_operation_ids", overlap);
            witness.put("held_command_overlap_verified", true);
            witness.put("source_update_acknowledged", true);
            long visible = boundedTarget.countDocuments();
            witness.put("target_snapshot_rows_visible_after_update", visible);
            long held = hold.release();
            witness.put("target_snapshot_commands_held", held);
            if (visible >= initial || held < 1) {
                throw new Unverified("A target snapshot write was not held across the handoff update");
            }
            waitFor(entry, "the handoff update to land", () -> {
                var row = boundedTarget.find(key).first();
                return row != null && anchorValue.equals(row.get("s0"));
            });
            var writes = new ArrayList<com.mongodb.client.model.changestream.ChangeStreamDocument<BsonDocument>>();
            waitFor(entry, "the repeated key's snapshot and CDC writes", () -> {
                var change = history.tryNext();
                if (change != null) writes.add(change);
                return writes.size() == 2;
            });
            if (!BenchmarkOperatorOracle.equivalent(original, writes.getFirst().getFullDocument())) {
                throw new Unverified("The first target write of the handoff key did not carry its snapshot value");
            }
            if (writes.getLast().getFullDocument() == null
                    || !anchorValue.equals(writes.getLast().getFullDocument().get("s0"))) {
                throw new Unverified("The subsequent target write of the handoff key did not carry its updated value");
            }
            witness.put("repeated_key_target_writes", writes.size());
        }
    }

    private static void writeAnchor(MongoCollection<BsonDocument> source, BsonDocument key, BsonString value) {
        if (source.updateOne(key, new BsonDocument("$set", new BsonDocument("s0", value))).getModifiedCount() != 1) {
            throw new Unverified("The readiness key did not change: " + key);
        }
    }

    private static void operatorRun(BsonDocument entry, MongoWorkloadGenerator.Prepared prepared, ControlPlane control,
            MongoDatabase source, MongoDatabase target, BenchmarkOperators operators, Evidence evidence,
            MongoWorkloadGenerator.HotKeys hot, BenchmarkBacklogProbe backlogProbe, BenchmarkLatencyProbe latencyProbe,
            BenchmarkSnapshotProbe snapshotProbe, PreparedNativeStore storage) {
        boolean lifecycle = operators.scenario.equals("join-lifecycle-release");
        String mode = lifecycle ? "live-latency" : text(entry.getDocument("case"), "mode");
        evidence.stage = "initial-state";
        evidence.window(mode.equals("snapshot") ? "snapshot" : "load");
        boolean streamingSnapshot = mode.equals("snapshot") && BenchmarkOperatorOracle.streamsSnapshot(operators.scenario);
        var initial = streamingSnapshot ? Map.<String, BsonDocument>of() : operators.expected(source);
        if (snapshotProbe != null) snapshotProbe.start();
        var initialClockStart = BenchmarkClock.sample();
        long initialStart = initialClockStart.beforeNanos();
        control.lifecycle(PIPELINE, LifecycleVerb.START);
        waitFor(entry, "operator snapshot input and landing", () -> operatorInitialLanded(control, operators, mode));
        if (mode.equals("snapshot")) {
            long input = operators.rows.values().stream().mapToLong(Integer::longValue).sum();
            long output = streamingSnapshot
                    ? BenchmarkOperatorOracle.snapshotOutputCount(operators, prepared.preparation().tables())
                    : initial.size();
            evidence.measure(initialStart, input, output);
            evidence.window("readback");
            if (snapshotProbe != null) {
                var inputs = operators.sources().stream().map(table -> source.getCollection(table, BsonDocument.class)).toList();
                int aggregateGroupCount = operators.scenario.equals("aggregate-basic") ? operators.aggregateGroupCount() : 0;
                recordSnapshotCompletion(snapshotProbe, inputs, initial, aggregateGroupCount,
                        initialClockStart, evidence);
            }
            if (streamingSnapshot) {
                verifyOperator(operators, target, output,
                        () -> BenchmarkOperatorOracle.difference(operators, source, target), evidence);
            } else {
                verifyOperator(operators, target, initial, evidence);
            }
            return;
        }

        awaitContent(entry, operators, target, initial, "operator initial state");
        waitFor(entry, "target writer settled the initial state", () -> settled(control) >= initial.size());
        var previousAcks = operatorPositions(control, operators.mutableInputs(), "targetAcked");
        var inputBeforeAnchor = capturedChanges(control);
        long targetBeforeAnchor = settled(control);
        for (String name : operators.mutableInputs()) {
            anchor(source, operators.scenario, name);
        }
        var anchor = operators.expected(source);
        if (anchor.equals(initial)) {
            throw new Unverified("The readiness change does not reach the expected target projection");
        }
        try {
            waitFor(entry, "confirmed operator readiness changes", () -> {
                var captured = capturedChanges(control);
                return operators.mutableInputs().stream().allMatch(name -> captured.getOrDefault(name, 0L)
                                >= inputBeforeAnchor.getOrDefault(name, 0L) + 1)
                        && settled(control) > targetBeforeAnchor
                        && BenchmarkOperatorOracle.difference(operators, target, anchor) == null;
            });
        } catch (Limit failure) {
            var current = operatorPositions(control, operators.mutableInputs(), "targetAcked");
            throw new Limit(failure.getMessage() + ": captured " + capturedChanges(control) + ", settled "
                    + targetBeforeAnchor + " -> " + settled(control) + ", target position advanced "
                    + (!current.isEmpty() && !current.equals(previousAcks)) + ": "
                    + BenchmarkOperatorOracle.difference(operators, target, anchor));
        }
        var confirmedAcks = operatorPositions(control, operators.mutableInputs(), "targetAcked");
        evidence.result.put("initial_target_position_advanced", !confirmedAcks.isEmpty() && !confirmedAcks.equals(previousAcks));
        evidence.phase("initial_state", initialStart);
        if (lifecycle) {
            lifecycleCycles(entry, prepared, control, source, target, operators, evidence);
            return;
        }
        var mix = operators.paired() ? new WorkloadRecipe.Mix(0, 70, 30) : mix(entry);
        if (mode.equals("backlog-throughput")) {
            operatorBacklog(entry, prepared, control, source, target, operators, evidence, anchor, mix, backlogProbe);
        } else {
            if (operators.scenario.equals("join-hot-update")) {
                // Both profiles can exhaust the login session across initial load and the live window.
                long loginStarted = System.nanoTime();
                storage.loginAndAwaitBusiness(control);
                evidence.phase("live_fixture_login", loginStarted);
            }
            operatorLive(entry, prepared, control, source, target, operators, evidence, mix, hot, latencyProbe, anchor);
        }
    }

    private static void lifecycleCycles(BsonDocument entry, MongoWorkloadGenerator.Prepared prepared, ControlPlane control,
            MongoDatabase source, MongoDatabase target, BenchmarkOperators operators, Evidence evidence) {
        int cycles = number(entry.getDocument("case").getDocument("workload_spec").getDocument("scenario")
                .getDocument("parameters"), "same_jvm_cycles_per_repeat");
        int idle = number(entry.getDocument("case").getDocument("workload_spec").getDocument("memory_profile"),
                "idle_seconds");
        var observations = new ArrayList<Map<String, Object>>();
        evidence.result.put("lifecycle_cycles", observations);
        Map<String, String> previousPositions = Map.of();
        for (int cycle = 1; cycle <= cycles; cycle++) {
            evidence.stage = "lifecycle-cycle-" + cycle;
            evidence.windowPrefix = evidence.stage + "/";
            if (cycle > 1) {
                evidence.window("start");
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                waitFor(entry, "Join resumed", () -> control.state(PIPELINE).filter(PipelineState.RUNNING::equals).isPresent());
                recordLifecycleResume(control, operators, observations.getLast(), previousPositions);
                if (evidence.pressure != null) evidence.pressure.observeRestart(number(entry, "warmup_seconds"));
            }
            operatorLive(entry, prepared, control, source, target, operators, evidence, null, null, null, Map.of());
            var warmup = evidence.result.get("warmup");
            var measurement = evidence.result.get("source_window");
            evidence.window("stop");
            previousPositions = readDurablePositions(control, operators.mutableInputs());
            control.stop(PIPELINE, false);
            waitFor(entry, "Join stopped", () -> control.state(PIPELINE).filter(PipelineState.STOPPED::equals).isPresent());
            var output = target.getCollection("facts", BsonDocument.class);
            try (var activity = output.watch().maxAwaitTime(200, java.util.concurrent.TimeUnit.MILLISECONDS).cursor()) {
                evidence.window("idle");
                long until = System.nanoTime() + Duration.ofSeconds(idle).toNanos();
                while (System.nanoTime() < until) {
                    if (activity.tryNext() != null) {
                        throw new Unverified("The target collection changed in the stopped window");
                    }
                }
            }
            verifyOperator(operators, target, operators.expected(source), evidence);
            observations.add(new LinkedHashMap<>(Map.of("cycle", cycle, "state", "STOPPED", "target_changes_while_idle", 0,
                    "idle_seconds", idle, "target_readback", "verified", "durable_state", "restart-not-observed",
                    "durable_positions_before_stop", previousPositions,
                    "queue_release", "unavailable from runtime read face",
                    "warmup", warmup, "measurement", measurement)));
        }
        evidence.windowPrefix = "";
    }

    private static void recordLifecycleResume(ControlPlane control, BenchmarkOperators operators,
            Map<String, Object> observation, Map<String, String> before) {
        Map<String, Long> snapshot;
        try {
            snapshot = control.awaitSnapshotRowsRead(PIPELINE, java.util.Set.copyOf(operators.sources()));
        } catch (AssertionError missing) {
            observation.put("durable_state", "snapshot-observation-unavailable");
            observation.put("snapshot_observation_error", missing.toString());
            return;
        }
        observation.put("snapshot_rows_after_restart", snapshot);
        var after = readDurablePositions(control, operators.mutableInputs());
        observation.put("durable_positions_after_restart", after);
        if (operators.sources().stream().anyMatch(name -> snapshot.get(name) != 0)) {
            observation.put("durable_state", "snapshot-read-observed");
        } else if (!before.keySet().containsAll(operators.mutableInputs())
                || !after.keySet().containsAll(operators.mutableInputs())) {
            observation.put("durable_state", "position-unavailable");
        } else {
            observation.put("durable_state", before.equals(after) ? "retained" : "position-changed");
        }
    }

    private static Map<String, String> readDurablePositions(ControlPlane control, List<String> inputs) {
        var positions = new LinkedHashMap<String, String>();
        for (String input : inputs) {
            control.durablePosition(PIPELINE, input).ifPresent(position -> positions.put(input, position));
        }
        return positions;
    }

    private static void observeIdleWindow(RealProcessServer server, int seconds) {
        try {
            if (server.exitsWithin(Duration.ofSeconds(seconds))) {
                throw new Unverified("OP exited before teardown");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new Unverified("Interrupted in the idle window");
        }
    }

    private static boolean operatorInitialLanded(ControlPlane control, BenchmarkOperators operators, String mode) {
        var state = control.state(PIPELINE);
        if (state.filter(PipelineState.FAILED::equals).isPresent()) {
            throw new AssertionError("Operator pipeline failed during initial load: " + control.logs(PIPELINE));
        }
        boolean snapshot = mode.equals("snapshot");
        var readyState = snapshot ? PipelineState.COMPLETED : PipelineState.RUNNING;
        if (state.filter(readyState::equals).isEmpty()) {
            return false;
        }
        var counts = control.snapshotRowsRead(PIPELINE);
        boolean inputsRead = operators.rows.entrySet().stream().allMatch(row ->
                counts.getOrDefault(row.getKey(), 0L) == row.getValue().longValue());
        return inputsRead && (!snapshot || control.initialLoad(PIPELINE)
                .filter(load -> "COMPLETED".equals(load.get("phase"))).isPresent());
    }

    private static void anchor(MongoDatabase source, String scenario, String name) {
        var rows = source.getCollection(name, BsonDocument.class);
        BsonDocument chosen = null;
        if (scenario.equals("join-hot-update") && name.equals("dimensions")) {
            var fact = source.getCollection("facts", BsonDocument.class)
                    .find(com.mongodb.client.model.Filters.gt("dimension_id", 0)).first();
            if (fact != null) {
                chosen = rows.find(new BsonDocument("_id", fact.get("dimension_id"))).first();
            }
        } else {
            try (var cursor = rows.find().sort(Sorts.ascending("_id")).cursor()) {
                while (cursor.hasNext()) {
                    var candidate = cursor.next();
                    if (scenario.equals("filter-basic") && candidate.getNumber("_id").longValue() % 2 != 0
                            || name.equals("facts") && candidate.getNumber("dimension_id").longValue() < 0) {
                        continue;
                    }
                    chosen = candidate;
                    break;
                }
            }
        }
        if (chosen == null) {
            throw new Unverified("No target-visible readiness key in " + name);
        }
        String numeric = name.equals("dimensions") ? "score" : "value";
        BsonDocument changes = chosen.containsKey(numeric)
                ? new BsonDocument(numeric, new BsonInt32(chosen.getNumber(numeric).intValue() + 1))
                : new BsonDocument(name.equals("facts") ? "payload" : "s0", new BsonString("benchmark-ready"));
        if (rows.updateOne(new BsonDocument("_id", chosen.get("_id")), new BsonDocument("$set", changes))
                .getModifiedCount() != 1) {
            throw new AssertionError("The readiness key did not change in " + name);
        }
    }

    private record BacklogReplay(MongoWorkloadGenerator.Backlog backlog, BenchmarkClock.Sample start) {}

    private static BacklogReplay replayBacklog(BsonDocument entry, MongoWorkloadGenerator.Prepared prepared,
            ControlPlane control, WorkloadRecipe.Mix mix, Evidence evidence, BenchmarkBacklogProbe probe,
            Runnable verifyStopped) {
        long prewrite = System.nanoTime();
        var start = new java.util.concurrent.atomic.AtomicReference<BenchmarkClock.Sample>();
        Runnable resume = () -> {
            evidence.phase("prewrite", prewrite);
            verifyStopped.run();
            evidence.stage = "catch-up";
            if (probe != null) probe.start();
            start.set(BenchmarkClock.sample());
            control.lifecycle(PIPELINE, LifecycleVerb.START);
        };
        MongoWorkloadGenerator.Backlog backlog;
        if (number(entry, "backlog_events") == 0) {
            var window = new MongoWorkloadGenerator.LiveWindow(number(entry, "rate"),
                    Duration.ofSeconds(number(entry, "warmup_seconds")), Duration.ofSeconds(number(entry, "measurement_seconds")));
            backlog = prepared.pacedBacklog(window, mix, resume);
        } else {
            backlog = prepared.prewrite(number(entry, "backlog_events"), mix, null);
            if (backlog.batch().complete()) resume.run();
        }
        evidence.result.put("source_batch", phase(backlog.batch()));
        if (!backlog.batch().complete() || start.get() == null) {
            throw new Unverified("Source history for the backlog or resume boundary was incomplete");
        }
        return new BacklogReplay(backlog, start.get());
    }

    private static void operatorBacklog(BsonDocument entry, MongoWorkloadGenerator.Prepared prepared, ControlPlane control,
            MongoDatabase source, MongoDatabase target, BenchmarkOperators operators, Evidence evidence,
            Map<String, BsonDocument> initial, WorkloadRecipe.Mix mix, BenchmarkBacklogProbe backlogProbe) {
        control.stop(PIPELINE, false);
        waitFor(entry, "operator stopped before prewrite",
                () -> control.state(PIPELINE).filter(PipelineState.STOPPED::equals).isPresent());
        var resume = operatorPositions(control, operators.mutableInputs(), "resumeFrom");
        if (resume.isEmpty()) {
            throw new Unverified("The stopped operator has no persisted pre-batch position");
        }
        evidence.stage = "prewrite";
        var replay = replayBacklog(entry, prepared, control, mix, evidence, backlogProbe, () -> {
            if (BenchmarkOperatorOracle.difference(operators, target, initial) != null) {
                throw new AssertionError("Stopped operator changed the pre-batch target state");
            }
            var retained = operatorPositions(control, operators.mutableInputs(), "resumeFrom");
            for (var chain : resume.entrySet()) {
                if (!chain.getValue().equals(retained.get(chain.getKey()))) {
                    control.writeBackPosition(PIPELINE, chain.getKey(), chain.getValue());
                }
            }
            if (!resume.equals(operatorPositions(control, operators.mutableInputs(), "resumeFrom"))) {
                throw new Unverified("The operator did not retain the confirmed pre-batch position");
            }
        });
        var backlog = replay.backlog();
        var clockStart = replay.start();
        long start = clockStart.beforeNanos();
        var expected = operators.expected(source);
        awaitOperatorPhase(entry, control, target, operators, expected, Map.of(), backlog.batch(),
                initial.equals(expected) ? -1 : 0);
        evidence.phase("catch_up_observed", start);
        var snapshot = control.awaitSnapshotRowsRead(PIPELINE, java.util.Set.copyOf(operators.sources()));
        if (operators.sources().stream().anyMatch(name -> snapshot.get(name) != 0)) {
            throw new Unverified("A resumed operator input read a snapshot: " + snapshot);
        }
        evidence.result.put("retained_initial_state", true);
        evidence.result.put("measurement_status", "insufficient-source-end-evidence");
        evidence.result.put("target_settled_units", settled(control));
        evidence.result.put("source_captured_changes", capturedChanges(control));
        verifyOperator(operators, target, expected, evidence);
        Predicate<BenchmarkLatencyProbe.Event> expectsWrite = switch (operators.scenario) {
            case "filter-basic" -> event -> BenchmarkOperatorOracle.evenKey(event.key());
            // Dimensions and fact join keys stay fixed. Prewrite deletes only existing facts.
            // Join emits deletes for unmatched facts as well as writes for matched facts.
            case "join-basic" -> event -> {
                String id = Long.toString(event.key());
                return event.operation() == 2 || initial.containsKey(id) || expected.containsKey(id);
            };
            default -> key -> true;
        };
        if (backlogProbe != null && operators.scenario.equals("aggregate-basic")) {
            var groups = new LinkedHashMap<String, List<Long>>();
            expected.forEach((id, row) -> groups.put(id, List.of(row.getNumber("row_count").longValue(),
                    row.getNumber("total_value").longValue())));
            evidence.result.put("expected_final_groups", groups);
        }
        evidence.backlogCompletion(backlogProbe, backlog.batch(), clockStart, expectsWrite, initial, expected);
    }

    private static void operatorLive(BsonDocument entry, MongoWorkloadGenerator.Prepared prepared, ControlPlane control,
            MongoDatabase source, MongoDatabase target, BenchmarkOperators operators, Evidence evidence,
            WorkloadRecipe.Mix mix, MongoWorkloadGenerator.HotKeys hot, BenchmarkLatencyProbe latencyProbe,
            Map<String, BsonDocument> readyState) {
        evidence.stage = "live";
        int rate = number(entry, "rate");
        int warmup = number(entry, "warmup_seconds");
        int measurement = number(entry, "measurement_seconds");
        var baseline = capturedChanges(control);
        var warm = new LinkedHashMap<String, Long>();
        var warmRows = new LinkedHashMap<String, BsonDocument>();
        long[] warmOutput = new long[1];
        evidence.window("warmup");
        boolean aggregateLatency = latencyProbe != null && operators.scenario.equals("aggregate-basic");
        boolean nestLatency = latencyProbe != null && List.of("nest-basic", "nest-child-update").contains(operators.scenario);
        boolean joinLateDimension = operators.scenario.equals("join-late-dimension");
        boolean joinDimensionLatency = latencyProbe != null
                && (operators.scenario.equals("join-hot-update") || joinLateDimension);
        Map<Long, BenchmarkJoinDimensionLatency.JoinedFact> joinInitial = joinDimensionLatency
                ? BenchmarkJoinDimensionLatency.Input.facts(readyState) : Map.of();
        var unmatchedJoinFacts = new LinkedHashMap<Long, Long>();
        if (joinDimensionLatency && joinLateDimension) {
            source.getCollection("facts", BsonDocument.class).find()
                    .projection(new BsonDocument("dimension_id", new BsonInt32(1))).forEach(row -> {
                        long key = row.getNumber("_id").longValue();
                        if (!joinInitial.containsKey(key)) {
                            unmatchedJoinFacts.put(key, row.getNumber("dimension_id").longValue());
                        }
                    });
        }
        Map<String, BsonDocument> nestInitial = nestLatency ? operators.expected(source) : Map.of();
        var nestCounterStart = nestLatency
                ? awaitInitialNestCounter(entry, Instant.now(), () -> BenchmarkNestLiveLatency.counter(control, PIPELINE))
                : null;
        var nestWarmBoundary = new BenchmarkNestLiveLatency.CountBoundary[1];
        if (nestLatency) {
            evidence.result.put("nest_live_initial_roots",
                    nestInitial.values().stream().map(BsonDocument::toJson).toList());
            evidence.result.put("nest_live_initial_counter", nestCounterFacts(nestCounterStart));
        }
        var initialRows = new LinkedHashMap<Long, Long>();
        if (aggregateLatency) {
            var collection = source.getCollection("records", BsonDocument.class);
            var fields = new BsonDocument("_id", new BsonInt32(1)).append("value", new BsonInt32(1));
            collection.find().projection(fields).forEach(row -> initialRows.put(
                    row.getNumber("_id").longValue(), row.getNumber("value").longValue()));
            evidence.result.put("aggregate_live_initial_values", initialRows);
        }
        if (latencyProbe != null) {
            evidence.result.put("latency_probe_error", "Probe window or drain did not complete");
            latencyProbe.start();
        }
        var windowSize = new MongoWorkloadGenerator.LiveWindow(rate, Duration.ofSeconds(warmup),
                Duration.ofSeconds(measurement));
        java.util.function.Consumer<MongoWorkloadGenerator.PhaseReport> afterWarmup = verifiedWarmup -> {
            var expected = operators.expected(source);
            var expectedInputs = expectedCapturedInputs(baseline, verifiedWarmup);
            waitFor(entry, "operator warm-up seen at both endpoints",
                    () -> capturedInputsMatch(expectedInputs, capturedChanges(control))
                            && BenchmarkOperatorOracle.difference(operators, target, expected) == null);
            warmRows.putAll(expected);
            warm.putAll(expectedInputs);
            if (nestLatency) {
                nestWarmBoundary[0] = reconcileNestCount(entry, control, latencyProbe, nestCounterStart, "warmup");
                evidence.result.put("nest_live_warm_counter", nestCounterFacts(nestWarmBoundary[0].counter()));
                warmOutput[0] = nestWarmBoundary[0].counter().rows();
            } else {
                warmOutput[0] = settled(control);
            }
            if (latencyProbe != null) latencyProbe.awaitScoringBoundary();
            evidence.window("measurement");
        };
        Runnable afterWrites = () -> evidence.window("drain");
        var run = operators.scenario.equals("join-lifecycle-release")
                ? prepared.injectSteadyCycleWithWarmupReport(windowSize, afterWarmup, afterWrites)
                : prepared.injectWithWarmupReport(windowSize, mix, hot, afterWarmup, afterWrites);
        recordLiveSource(evidence, run);
        if (!run.measured().complete()) {
            throw new Unverified("The operator live source window was incomplete");
        }
        long drained = System.nanoTime();
        var expected = operators.expected(source);
        awaitOperatorPhase(entry, control, target, operators, expected, warm, run.measured(),
                warmRows.equals(expected) ? -1 : warmOutput[0]);
        evidence.phase("ack_wait_with_readback", drained);
        long settledWrites = settled(control) - warmOutput[0];
        evidence.result.put("target_settled_delta", settledWrites);
        var actual = capturedChanges(control);
        var window = new LinkedHashMap<String, Long>();
        run.measured().streams().keySet().forEach(name ->
                window.put(name, actual.getOrDefault(name, 0L) - warm.getOrDefault(name, 0L)));
        evidence.result.put("source_captured_changes", window);
        evidence.result.put("measurement_status", "insufficient-event-correlation");
        evidence.window("readback");
        verifyOperator(operators, target, expected, evidence);
        if (aggregateLatency) {
            var groups = new LinkedHashMap<String, List<Long>>();
            expected.forEach((key,row) -> groups.put(key, List.of(row.getNumber("row_count").longValue(),
                    row.getNumber("total_value").longValue())));
            evidence.result.put("aggregate_live_verified_final_groups", groups);
            var input = new BenchmarkAggregateLiveLatency.Input(initialRows, groups, operators.aggregateGroupCount(), settledWrites);
            recordLiveLatency(entry, run, evidence, latencyProbe, input, null, null);
        } else if (nestLatency) {
            evidence.result.put("nest_live_verified_final_roots", expected.values().stream().map(BsonDocument::toJson).toList());
            evidence.result.put("nest_live_immediate_settled_delta", settledWrites);
            var drain = reconcileNestCount(entry, control, latencyProbe, nestCounterStart, "drain");
            evidence.result.put("nest_live_drain_counter", nestCounterFacts(drain.counter()));
            evidence.result.put("target_settled_delta", drain.counter().rows() - warmOutput[0]);
            var input = new BenchmarkNestLiveLatency.Input(nestInitial, expected, nestCounterStart, nestWarmBoundary[0], drain);
            recordLiveLatency(entry, run, evidence, latencyProbe, null, input, null);
        } else if (joinDimensionLatency) {
            var verifiedFinal = BenchmarkJoinDimensionLatency.Input.facts(expected);
            evidence.result.put("join_live_initial_facts", joinInitial);
            evidence.result.put("join_live_verified_final_facts", verifiedFinal);
            if (joinLateDimension) {
                evidence.result.put("join_live_initial_unmatched_facts", unmatchedJoinFacts);
            }
            var input = new BenchmarkJoinDimensionLatency.Input(joinInitial, verifiedFinal, unmatchedJoinFacts);
            recordLiveLatency(entry, run, evidence, latencyProbe, null, null, input);
        } else if (latencyProbe != null) {
            recordLiveLatency(entry, run, evidence, latencyProbe);
        }
        if (operators.scenario.equals("join-steady-state")) {
            var factRows = source.getCollection("facts").countDocuments();
            var dimensionRows = source.getCollection("dimensions").countDocuments();
            if (factRows != operators.rows.get("facts") || dimensionRows != operators.rows.get("dimensions")
                    || expected.size() != warmRows.size() || !expected.keySet().equals(warmRows.keySet())) {
                throw new AssertionError("Steady-state workload changed the logical key space");
            }
            evidence.result.put("steady_state_logical_rows", Map.of("facts", factRows, "dimensions", dimensionRows,
                    "joined", expected.size()));
        }
    }

    private static void awaitOperatorPhase(BsonDocument entry, ControlPlane control, MongoDatabase target,
            BenchmarkOperators operators, Map<String, BsonDocument> expected, Map<String, Long> before,
            MongoWorkloadGenerator.PhaseReport phase, long minimumTargetExclusive) {
        var expectedInputs = expectedCapturedInputs(before, phase);
        try {
            waitFor(entry, "per-input operator phase and independent target rows", () ->
                    capturedInputsMatch(expectedInputs, capturedChanges(control))
                    && (minimumTargetExclusive < 0 || settled(control) > minimumTargetExclusive)
                    && BenchmarkOperatorOracle.difference(operators, target, expected) == null);
        } catch (Limit failure) {
            throw new Limit(failure.getMessage() + ": input " + capturedChanges(control)
                    + ": " + BenchmarkOperatorOracle.difference(operators, target, expected));
        }
    }

    static Map<String, Long> expectedCapturedInputs(Map<String, Long> before,
            MongoWorkloadGenerator.PhaseReport phase) {
        if (!phase.complete()) throw new Unverified("The source phase is incomplete");
        var expected = new LinkedHashMap<String, Long>();
        phase.streams().forEach((name, stream) -> expected.put(name,
                Math.addExact(before.getOrDefault(name, 0L), stream.observed().total())));
        return expected;
    }

    static boolean handoffCountsMatch(long initial, long sourceReads, long targetReads,
            long sourceUpdates, long targetUpdates) {
        if (sourceReads > initial || targetReads > initial || sourceUpdates > 1 || targetUpdates > 1) {
            throw new Unverified("The handoff captured or acknowledged extra snapshot or update events");
        }
        return sourceReads == initial && targetReads == initial && sourceUpdates == 1 && targetUpdates == 1;
    }

    static boolean capturedInputsMatch(Map<String, Long> expected, Map<String, Long> current) {
        boolean matched = true;
        for (var input : expected.entrySet()) {
            long expectedCount = input.getValue();
            long actualCount = current.getOrDefault(input.getKey(), 0L);
            if (actualCount > expectedCount) {
                throw new Unverified("Captured extra changes for " + input.getKey() + ": expected "
                        + expectedCount + " and observed " + actualCount);
            }
            matched &= actualCount == expectedCount;
        }
        return matched;
    }

    private static Map<String, String> operatorPositions(ControlPlane control, List<String> inputs, String field) {
        String reading = control.positionReading(PIPELINE);
        if (!reading.startsWith("200 ")) {
            throw new AssertionError("Cannot read the operator positions: " + reading);
        }
        var result = new LinkedHashMap<String, String>();
        var covered = new java.util.HashSet<String>();
        for (var item : BsonDocument.parse(reading.substring(4)).getArray("chains")) {
            var chain = item.asDocument();
            var selected = chain.getArray("tables").stream().map(value -> value.asString().getValue())
                    .filter(inputs::contains).toList();
            var point = chain.get(field);
            if (!selected.isEmpty() && point != null && point.isDocument()
                    && point.asDocument().get("token") instanceof BsonString token) {
                covered.addAll(selected);
                result.put(text(chain, "chainId"), token.getValue());
            }
        }
        return covered.containsAll(inputs) ? result : Map.of();
    }

    private static Map<String, Long> capturedChanges(ControlPlane control) {
        var result = new LinkedHashMap<String, Long>();
        for (var fact : control.metricFacts(PIPELINE)) {
            if (!"tapstate.pipeline.records".equals(fact.get("name"))) {
                continue;
            }
            for (var value : (List<?>) fact.get("points")) {
                var point = (Map<?, ?>) value;
                var attributes = (Map<?, ?>) point.get("attributes");
                if ("in".equals(attributes.get("direction")) && !"read".equals(attributes.get("op"))
                        && point.get("value") instanceof Number count) {
                    result.merge(String.valueOf(attributes.get("tapstate.table.id")), count.longValue(), Long::sum);
                }
            }
        }
        return result;
    }

    private static long operationCount(List<Map<String, Object>> facts, String direction, String operation) {
        long total = 0;
        for (var fact : facts) {
            if (!"tapstate.pipeline.records".equals(fact.get("name"))) continue;
            for (var value : (List<?>) fact.get("points")) {
                var point = (Map<?, ?>) value;
                var attributes = (Map<?, ?>) point.get("attributes");
                if (direction.equals(attributes.get("direction")) && operation.equals(attributes.get("op"))
                        && RECORDS.equals(attributes.get("tapstate.table.id")) && point.get("value") instanceof Number count) {
                    total = Math.addExact(total, count.longValue());
                }
            }
        }
        return total;
    }

    private static void awaitContent(BsonDocument entry, BenchmarkOperators operators, MongoDatabase target,
            Map<String, BsonDocument> expected, String stage) {
        try {
            waitFor(entry, stage, () -> BenchmarkOperatorOracle.difference(operators, target, expected) == null);
        } catch (Limit failure) {
            throw new Limit(failure.getMessage() + ": " + BenchmarkOperatorOracle.difference(operators, target, expected));
        }
    }

    private static void verifyOperator(BenchmarkOperators operators, MongoDatabase target, Map<String, BsonDocument> expected,
            Evidence evidence) {
        verifyOperator(operators, target, expected.size(), () -> BenchmarkOperatorOracle.difference(operators, target, expected),
                evidence);
    }

    private static void verifyOperator(BenchmarkOperators operators, MongoDatabase target, long expectedRows,
            Supplier<String> check, Evidence evidence) {
        evidence.stage = "readback";
        long started = System.nanoTime();
        String difference = check.get();
        if (difference != null) {
            throw new AssertionError(difference);
        }
        evidence.phase("readback", started);
        evidence.result.put("target_readback_rows", expectedRows);
        evidence.result.put("target_collections_expected", operators.targets());
        evidence.result.put("target_collections", target.listCollectionNames().into(new ArrayList<>()));
    }

    private static void recordLiveSource(Evidence evidence, MongoWorkloadGenerator.Live run) {
        evidence.result.put("source_window_protocol", "deadline-actual-events-v1");
        evidence.result.put("warmup", phase(run.warmup()));
        evidence.result.put("source_window", phase(run.measured()));
    }

    private static Map<String, Object> phase(MongoWorkloadGenerator.PhaseReport report) {
        var result = new LinkedHashMap<String, Object>();
        result.put("complete", report.complete());
        result.put("started_at", report.startedAt() == null ? null : report.startedAt().toString());
        result.put("writes_finished_at", report.writesFinishedAt() == null ? null : report.writesFinishedAt().toString());
        result.put("generator_process_cpu_nanos", report.generatorProcessCpuNanos());
        result.put("source_request_latency", report.sourceRequestLatency());
        result.put("write_nanos", report.writeNanos());
        result.put("history_nanos", report.historyNanos());
        if (report.requestedEventsPerSecond() != null) {
            result.put("requested_events_per_second", report.requestedEventsPerSecond());
            result.put("scheduled_window_nanos", report.scheduledWindowNanos());
            result.put("acknowledged_after_window", report.acknowledgedAfterWindow());
        }
        result.put("submitted_per_second", report.actualSubmittedEventsPerSecond());
        result.put("acknowledged_per_second", report.actualAcknowledgedEventsPerSecond());
        report.streams().forEach((name, stream) -> {
            var reading = new LinkedHashMap<String, Object>();
            reading.put("planned", stream.planned());
            reading.put("submitted", stream.submittedOperations());
            reading.put("observed", stream.observed());
            reading.put("acknowledged", stream.acknowledged());
            reading.put("start_exclusive", token(stream.startExclusive()));
            reading.put("first", token(stream.first()));
            reading.put("last", token(stream.last()));
            reading.put("history_boundary", token(stream.historyBoundary()));
            reading.put("sequence_sha256", stream.sourceSequenceSha256());
            reading.put("clock_sequence_sha256", stream.sourceClockSequenceSha256());
            reading.put("hot_key_selections", stream.hotKeySelections());
            reading.put("error", stream.error());
            result.put(name, reading);
        });
        return result;
    }

    private static String token(MongoWorkloadGenerator.Position position) {
        return position == null ? null : position.resumeToken().toJson();
    }

    private static void settleExpected(BsonDocument entry, ControlPlane control, long count) {
        waitFor(entry, "settled target writes through " + count,
                () -> settled(control) >= count && control.durablePosition(PIPELINE, RECORDS).isPresent());
        if (settled(control) != count) {
            throw new Unverified("Unexpected target writes beyond the declared boundary " + count);
        }
    }

    private static Map<String, Long> verifySame(MongoCollection<BsonDocument> source, MongoCollection<BsonDocument> target) {
        var typeDifferences = new java.util.TreeMap<String, Long>();
        try (var left = source.find().sort(Sorts.ascending("_id")).cursor();
                var right = target.find().sort(Sorts.ascending("_id")).cursor()) {
            while (left.hasNext() && right.hasNext()) {
                var expected = left.next();
                var actual = right.next();
                if (!sameDocument(expected, actual)) {
                    throw new AssertionError("Target readback differed at " + expected.get("_id")
                            + " expected " + expected.toJson() + " actual " + actual.toJson());
                }
                for (String field : expected.keySet()) {
                    var expectedType = expected.get(field).getBsonType();
                    var actualType = actual.get(field).getBsonType();
                    if (expectedType != actualType) {
                        typeDifferences.merge(field + " " + expectedType + " to " + actualType, 1L, Long::sum);
                    }
                }
            }
            if (left.hasNext() || right.hasNext()) {
                throw new AssertionError("Target readback had a different key cardinality");
            }
        }
        return typeDifferences;
    }

    private static boolean sameDocument(BsonDocument expected, BsonDocument actual) {
        if (!expected.keySet().equals(actual.keySet())) {
            return false;
        }
        for (String field : expected.keySet()) {
            BsonValue left = expected.get(field);
            BsonValue right = actual.get(field);
            if (left.isNumber() && right.isNumber()) {
                if (left.asNumber().decimal128Value().bigDecimalValue()
                        .compareTo(right.asNumber().decimal128Value().bigDecimalValue()) != 0) {
                    return false;
                }
            } else if (!left.equals(right)) {
                return false;
            }
        }
        return true;
    }

    private static String resource(String id, String connector, Map<String, Object> config, String table)
            throws IOException {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                %sconfig: %s
                """.formatted(id, connector, table == null ? "" : "mode: cdc\ntables: [" + table + "]\n",
                JSON.writeValueAsString(config));
    }

    private static String pipeline(String mode, String onLoad) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: perf_copy
                source: src_perf
                settings: {read_mode: %s}
                serve:
                  from: /.*/
                  sync:
                    - {id: output, source: tgt_perf, write_mode: upsert, on_full_load: %s}
                """.formatted(mode, onLoad);
    }

    private static void discover(ControlPlane control, String id, String connector, Map<String, Object> config) {
        control.discoverSchema(id, connector, config);
    }

    private static void waitFor(BsonDocument entry, String stage, BooleanSupplier condition) {
        waitFor(Duration.ofSeconds(number(entry, "timeout_seconds")), stage, condition, System::nanoTime);
    }

    static void waitFor(Duration timeout, String stage, BooleanSupplier condition, LongSupplier clock) {
        long end = clock.getAsLong() + timeout.toNanos();
        while (clock.getAsLong() - end < 0) {
            boolean matched = condition.getAsBoolean();
            if (clock.getAsLong() - end >= 0) {
                break;
            }
            if (matched) {
                return;
            }
            try {
                Await.pauseBeforeNextPoll(Duration.ofMillis(200));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new Limit("Interrupted waiting for " + stage);
            }
        }
        throw new Limit("Timed out waiting for " + stage);
    }

    private static WorkloadRecipe.Mix mix(BsonDocument entry) {
        if (entry.get("mix").isNull()) {
            return null;
        }
        var values = entry.getArray("mix");
        return new WorkloadRecipe.Mix(values.get(0).asInt32().getValue(), values.get(1).asInt32().getValue(),
                values.get(2).asInt32().getValue());
    }

    static BenchmarkNestLiveLatency.Counter awaitInitialNestCounter(BsonDocument entry, Instant readyAt,
            Supplier<BenchmarkNestLiveLatency.Counter> sample) {
        var initial = new BenchmarkNestLiveLatency.Counter[1];
        // A stored sample from before the confirmed readiness readback can omit its last target write.
        waitFor(entry, "timestamped Nest counter after readiness", () -> {
            initial[0] = sample.get();
            return !initial[0].observedAt().isBefore(readyAt);
        });
        return initial[0];
    }

    private static BenchmarkNestLiveLatency.CountBoundary reconcileNestCount(BsonDocument entry, ControlPlane control,
            BenchmarkLatencyProbe probe, BenchmarkNestLiveLatency.Counter initial, String phase) {
        var boundary = new BenchmarkNestLiveLatency.CountBoundary[1];
        try {
            waitFor(entry, "timestamped Nest " + phase + " counter at the confirmed root count", () -> {
                var counter = BenchmarkNestLiveLatency.counter(control, PIPELINE);
                var trace = probe.nestTraceBoundary();
                boundary[0] = new BenchmarkNestLiveLatency.CountBoundary(counter, trace);
                return trace != null && trace.rows() > 0 && counter.matches(initial, trace);
            });
            return boundary[0];
        } catch (Limit timeout) {
            throw new Limit(timeout.getMessage() + ". Initial counter " + initial
                    + ", last observed boundary " + boundary[0]);
        }
    }

    private static Map<String, Object> nestCounterFacts(BenchmarkNestLiveLatency.Counter counter) {
        return Map.of("counting_since", counter.countingSince().toString(),
                "observed_at", counter.observedAt().toString(), "records_out", counter.rows());
    }

    private static long settled(ControlPlane control) {
        return control.metricsNamed(PIPELINE, "records.out").getOrDefault("records.out", 0L);
    }

    private static void saveProcess(RealProcessServer server, Path destination) throws IOException {
        Files.copy(server.output(), destination);
    }

    private static Path checkout() {
        Path root = Path.of("").toAbsolutePath();
        while (!Files.isRegularFile(root.resolve("deploy/cloud/connectors.lock.json"))) {
            root = root.getParent();
            if (root == null) {
                throw new IllegalStateException("Could not find the connector lock");
            }
        }
        return root;
    }

    static Path stageConnector(BsonDocument lock, Path source, Path staging, String id) throws Exception {
        var entry = lock.getArray("connectors").stream().map(BsonValue::asDocument)
                .filter(row -> id.equals(text(row, "id"))).findFirst().orElseThrow();
        String fileName = id + "-connector.jar";
        Path artifact = Files.copy(source.resolve(fileName), staging.resolve(fileName));
        if (Files.size(artifact) != number(entry, "bytes") || !digest(artifact).equals(text(entry, "sha256"))) {
            throw new IllegalArgumentException("Connector does not match the lock: " + id);
        }
        return artifact;
    }

    static String digest(Path file) throws Exception {
        var digest = MessageDigest.getInstance("SHA-256");
        try (var stream = Files.newInputStream(file)) {
            var bytes = new byte[65536];
            for (int length; (length = stream.read(bytes)) != -1;) {
                digest.update(bytes, 0, length);
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    static String text(BsonDocument doc, String name) {
        return doc.getString(name).getValue();
    }

    static int number(BsonDocument doc, String name) {
        var value = doc.get(name);
        if (value == null || !(value.isInt32() || value.isInt64())) {
            throw new IllegalArgumentException(name + " must be a BSON integer");
        }
        return Math.toIntExact(value.asNumber().longValue());
    }

    private static final class Limit extends RuntimeException {
        Limit(String message) { super(message); }
    }

    static final class Unverified extends RuntimeException {
        Unverified(String message) { super(message); }
    }

    static final class Evidence {
        private BenchmarkCdcPressure pressure;
        final BsonDocument request;
        final Map<String, Object> result = new LinkedHashMap<>();
        final Map<String, Long> phases = new LinkedHashMap<>();
        String stage = "prepare";
        BenchmarkResources resources;
        String windowPrefix = "";

        Evidence(BsonDocument request, BsonDocument definition, int repeat, String mode, Path artifact, BsonDocument entry)
                throws Exception {
            this.request = request;
            result.put("run_id", text(request, "run_id"));
            result.put("case_id", text(definition, "id"));
            result.put("case_version", number(definition, "case_version"));
            result.put("definition_sha256", text(definition, "definition_sha256"));
            result.put("code_sha", text(request.getDocument("identity"), "code_sha"));
            result.put("repeat", repeat);
            result.put("mode", mode);
            result.put("scale", text(entry, "scale"));
            var effective = entry.clone();
            effective.remove("case");
            effective.remove("repeats");
            result.put("effective_load", JSON.readTree(effective.toJson()));
            result.put("connector_sha256", digest(artifact));
            result.put("op_boot_sha256", digest(Path.of(System.getProperty("tapstate.e2e.boot-jar"))));
            BsonValue environmentProfile = request.get("environment");
            if (environmentProfile != null && environmentProfile.isString()) {
                result.put("environment_profile", environmentProfile.asString().getValue());
            }
            result.put("environment", Map.of("os", System.getProperty("os.name"), "arch", System.getProperty("os.arch"),
                    "jdk", System.getProperty("java.runtime.version"), "cpu_count", Runtime.getRuntime().availableProcessors()));
            result.put("phase_nanos", phases);
        }

        void measure(long start, long input, long confirmed) {
            phase("completion_observed", start);
            result.put("input_units", input);
            result.put("confirmed_output_units", confirmed);
            result.put("completion_clock", "monotonic observed upper bound including telemetry publication and polling");
            result.put("measurement_status", "bounded-observation");
        }

        void backlogCompletion(BenchmarkBacklogProbe probe, MongoWorkloadGenerator.PhaseReport batch,
                BenchmarkClock.Sample start,
                Predicate<BenchmarkLatencyProbe.Event> expectsWrite, Map<String, BsonDocument> initialTarget,
                Map<String, BsonDocument> expectedTarget) {
            if (probe == null) return;
            try {
                var reading = probe.finish(batch, start, expectsWrite, initialTarget, expectedTarget);
                var tails = new LinkedHashMap<String, Object>();
                reading.sourceTails().forEach((stream, tail) -> tails.put(stream, Map.of(
                        "events", tail.events(), "resume_token", tail.token().toJson(),
                        "observed_epoch_ms", tail.readEpochMillis())));
                result.put("backlog_completion", Map.of(
                        "status", "eligible",
                        "source_tails", tails,
                        "started_epoch_ms", reading.startEpochMillis(),
                        "final_target_ack_epoch_ms", reading.targetAckEpochMillis(),
                        "source_events", reading.sourceEvents(),
                        "confirmed_target_writes", reading.confirmedWrites(),
                        "completion_ms", reading.durationMillis(),
                        "clock_resolution_ms", 1,
                        "input_events_per_second", reading.sourceEvents() * 1000.0 / reading.durationMillis(),
                        "output_writes_per_second", reading.confirmedWrites() * 1000.0 / reading.durationMillis()));
                result.put("measurement_status", "eligible");
            } catch (IOException | IllegalArgumentException | org.bson.json.JsonParseException unavailable) {
                result.put("backlog_completion", Map.of("status", "insufficient", "reason", unavailable.toString()));
            }
        }

        void diagnostic(String name, Supplier<?> reading) {
            try {
                result.put(name, reading.get());
            } catch (RuntimeException | AssertionError error) {
                result.put(name + "_error", error.toString());
            }
        }

        void phase(String name, long start) {
            phases.put(windowPrefix + name, System.nanoTime() - start);
        }

        void window(String name) {
            if (resources != null) {
                resources.phase(windowPrefix + name);
            }
        }

        void stageBeforeCleanup() {
            result.put("stage_before_cleanup", stage);
        }
    }
}
