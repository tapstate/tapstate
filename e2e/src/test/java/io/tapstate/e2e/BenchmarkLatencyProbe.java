package io.tapstate.e2e;

import com.mongodb.MongoException;
import com.mongodb.client.MongoDatabase;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.Live;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.StreamReport;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Predicate;
import org.bson.Document;

/** Reconciles source events and their required target acknowledgements with independent MongoDB history. */
final class BenchmarkLatencyProbe implements AutoCloseable {
    static final String PROTOCOL = "mongo-copy-pdk-ack-v1";
    static final String MAP_PROTOCOL = "mongo-map-pdk-ack-v1";
    static final String JS_PROTOCOL = "mongo-js-pdk-ack-v1";
    static final String FILTER_PROTOCOL = "mongo-filter-pdk-ack-v1";
    static final String HANDOFF_PROTOCOL = "mongo-copy-handoff-pdk-ack-v1";
    static final String UNION_PROTOCOL = "mongo-union-pdk-ack-v1";
    static final String UNWIND_PROTOCOL = "mongo-unwind-live-pdk-member-ack-v1";
    private static final long CLOCK_ALLOWANCE_MILLIS = 100;
    private final Path source;
    private final MongoDatabase mongo;
    private final boolean filtered;
    private final int outputElements;
    private boolean initialClock;

    BenchmarkLatencyProbe(Path source, MongoDatabase mongo, boolean filtered, int outputElements) {
        this.source = source;
        this.mongo = mongo;
        this.filtered = filtered;
        this.outputElements = outputElements;
    }

    void start() {
        initialClock = clockMatches();
        try {
            Files.createFile(path(".active"));
        } catch (IOException unavailable) {
            initialClock = false;
        }
    }

    @Override
    public void close() {
        try {
            Files.deleteIfExists(path(".active"));
        } catch (IOException unavailable) {
            // The fixture directory is isolated and its OP process is already stopping.
        }
    }

    // The unchanged MongoDB connector stamps the event's cluster-time second. Leave an
    // short gap to reduce ambiguous repetitions of the same operation and key.
    void awaitScoringBoundary() {
        long wait = 1000 - System.currentTimeMillis() % 1000;
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(wait);
        long remaining;
        while ((remaining = end - System.nanoTime()) > 0 && !Thread.currentThread().isInterrupted()) {
            LockSupport.parkNanos(remaining);
        }
    }

    record Result(LiveLatencyEligibility.Reading reading, String reason, Long startEpochMillis,
                  Long endExclusiveEpochMillis, Integer excludedEvents, Map<String, InputWindow> inputs,
                  BenchmarkAggregateLiveLatency.Evidence aggregateGroups,
                  BenchmarkNestLiveLatency.Evidence nestGroups) {}

    record InputWindow(long startEpochMillis, long endExclusiveEpochMillis, int sourceEvents, int confirmedEvents) {}

    Result finish(Live live, String stream, int minimumP95, int minimumP99, double coverage, Duration drain) {
        int expected = live.measured().streams().values().stream()
                .mapToInt(report -> report.observed().total()).sum();
        try {
            Files.deleteIfExists(path(".active"));
            if (!initialClock || !clockMatches()) {
                return insufficient(expected, minimumP95, coverage, "MongoDB and fixture clocks did not agree");
            }
            if (live.measured().streams().size() > 1) {
                return finishByInput(live, expected, minimumP95, minimumP99, coverage, drain);
            }
            var measured = live.measured().streams().get(stream);
            var warmup = live.warmup().streams().get(stream);
            if (measured.first() == null || measured.last() == null) {
                return insufficient(expected, minimumP95, coverage, "The measured source history has no event timestamps");
            }
            long start = measured.first().clusterTime().getTime() * 1000L;
            long finish = (measured.last().clusterTime().getTime() + 1L) * 1000;
            long end = live.measured().writesFinishedAt().plus(drain).toEpochMilli();
            List<Confirmation> observed = read(source, false);
            List<Confirmation> confirmed = outputElements == 0
                    ? read(path(".ack"), true)
                    : completeMemberAcknowledgements(observed, readMembers(path(".ack")), outputElements);
            var correlation = correlate(observed, confirmed, warmup, measured, start, finish, end,
                    event -> !filtered || BenchmarkOperatorOracle.evenKey(event.key()));
            var reading = LiveLatencyEligibility.assess(correlation.expected(), correlation.samples(),
                    true, minimumP95, minimumP99, coverage);
            return new Result(reading, null, start, finish, filtered ? expected - correlation.expected() : null, Map.of(), null, null);
        } catch (IOException | IllegalArgumentException unavailable) {
            return insufficient(expected, minimumP95, coverage, unavailable.getMessage());
        }
    }

    Result finishAggregate(Live live, BenchmarkAggregateLiveLatency.Input input,
            int minimumP95, int minimumP99, double requiredCoverage, Duration drain) {
        var measured = live.measured().streams().get("records");
        int expectedEvents = measured.observed().total();
        try {
            Files.deleteIfExists(path(".active"));
            if (!initialClock || !clockMatches() || measured.first() == null || measured.last() == null) {
                return insufficient(expectedEvents, minimumP95, requiredCoverage,
                        "Aggregate latency requires comparable clocks and independent source boundaries");
            }
            long start = measured.first().clusterTime().getTime() * 1000L;
            long end = (measured.last().clusterTime().getTime() + 1L) * 1000;
            long drainEnd = live.measured().writesFinishedAt().plus(drain).toEpochMilli();
            var samples = BenchmarkAggregateLiveLatency.replay(input, Files.readAllLines(source),
                    Files.readAllLines(path(".ack")), live.warmup().streams().get("records"), measured, start, end, drainEnd);
            var proof = samples.evidence();
            var reading = LiveLatencyEligibility.assess(proof.scoringGroups(), samples.latencies(),
                    true, minimumP95, minimumP99, requiredCoverage);
            if ((double) proof.sourceEventsInSampledGroups() / expectedEvents < requiredCoverage) {
                reading = new LiveLatencyEligibility.Reading("insufficient-evidence", reading.expected(), reading.valid(),
                        reading.coverage(), null, null, null, null, "Aggregate sampled groups cover too few source events");
            } else if (reading.status().equals("eligible")) {
                reading = new LiveLatencyEligibility.Reading(reading.status(), reading.expected(), reading.valid(),
                        reading.coverage(), "correlated-aggregate-group-to-target-v1",
                        reading.p50Nanos(), reading.p95Nanos(), reading.p99Nanos(), null);
            }
            return new Result(reading, null, start, end, null, Map.of(), proof, null);
        } catch (IOException | IllegalArgumentException | org.bson.json.JsonParseException unavailable) {
            return insufficient(expectedEvents, minimumP95, requiredCoverage, unavailable.getMessage());
        }
    }

    BenchmarkNestLiveLatency.TraceBoundary nestTraceBoundary() {
        try {
            return BenchmarkNestLiveLatency.traceBoundary(path(".ack"));
        } catch (IOException | NumberFormatException pending) {
            return null;
        }
    }

    Result finishNest(Live live, BenchmarkNestLiveLatency.Input input,
            int minimumP95, int minimumP99, double requiredCoverage, Duration drain) {
        var measured = live.measured().streams().get("children");
        int expectedEvents = measured.observed().total();
        try {
            Files.deleteIfExists(path(".active"));
            if (!initialClock || !clockMatches() || measured.first() == null || measured.last() == null) {
                return insufficient(expectedEvents, minimumP95, requiredCoverage,
                        "Nest latency requires comparable clocks and independent source boundaries");
            }
            long start = measured.first().clusterTime().getTime() * 1000L;
            long end = (measured.last().clusterTime().getTime() + 1L) * 1000;
            long drainEnd = live.measured().writesFinishedAt().plus(drain).toEpochMilli();
            try (var target = Files.newBufferedReader(path(".ack"))) {
                var samples = BenchmarkNestLiveLatency.replay(input, Files.readAllLines(source), target,
                        live.warmup().streams().get("children"), measured, start, end, drainEnd);
                var proof = samples.evidence();
                var reading = LiveLatencyEligibility.assess(proof.scoringGroups(), samples.latencies(),
                        true, minimumP95, minimumP99, requiredCoverage);
                if ((double) proof.confirmedSourceEvents() / expectedEvents < requiredCoverage) {
                    reading = new LiveLatencyEligibility.Reading("insufficient-evidence", reading.expected(), reading.valid(),
                            reading.coverage(), null, null, null, null, "Nest source coverage below threshold");
                } else if (reading.status().equals("eligible")) {
                    reading = new LiveLatencyEligibility.Reading(reading.status(), reading.expected(), reading.valid(),
                            reading.coverage(), "correlated-nest-root-group-to-target-v1",
                            reading.p50Nanos(), reading.p95Nanos(), reading.p99Nanos(), null);
                }
                return new Result(reading, null, start, end, null, Map.of(), null, proof);
            }
        } catch (IOException | IllegalArgumentException | org.bson.json.JsonParseException unavailable) {
            return insufficient(expectedEvents, minimumP95, requiredCoverage, unavailable.getMessage());
        }
    }

    Result finishJoinDimension(Live live, BenchmarkJoinDimensionLatency.Input input,
            int minimumP95, int minimumP99, double coverage, Duration drain) {
        var scored = live.measured().streams().get("dimensions");
        int expected = scored.observed().total();
        try {
            Files.deleteIfExists(path(".active"));
            if (!initialClock || !clockMatches() || scored.first() == null || scored.last() == null) {
                return insufficient(expected, minimumP95, coverage,
                        "Join dimension latency requires comparable clocks and independent source boundaries");
            }
            long start = scored.first().clusterTime().getTime() * 1000L;
            long end = (scored.last().clusterTime().getTime() + 1L) * 1000;
            long drainEnd = live.measured().writesFinishedAt().plus(drain).toEpochMilli();
            var correlation = BenchmarkJoinDimensionLatency.correlate(input, Files.readAllLines(source),
                    Files.readAllLines(path(".ack")), live.warmup().streams().get("dimensions"), scored, start, end, drainEnd);
            var reading = LiveLatencyEligibility.assess(correlation.expected(), correlation.samples(),
                    true, minimumP95, minimumP99, coverage);
            if (reading.status().equals("eligible")) {
                reading = new LiveLatencyEligibility.Reading(reading.status(), reading.expected(), reading.valid(),
                        reading.coverage(), "correlated-join-dimension-group-to-target-v1",
                        reading.p50Nanos(), reading.p95Nanos(), reading.p99Nanos(), null);
            }
            return new Result(reading, null, start, end, expected - correlation.expected(), Map.of(), null, null);
        } catch (IOException | IllegalArgumentException | org.bson.json.JsonParseException unavailable) {
            return insufficient(expected, minimumP95, coverage, unavailable.getMessage());
        }
    }

    private Result finishByInput(Live live, int expected, int minimumP95, int minimumP99,
            double coverage, Duration drain) throws IOException {
        var inputByEvent = new HashMap<Event, String>();
        var sourceByInput = new HashMap<String, List<Confirmation>>();
        for (String line : Files.readAllLines(source)) {
            String[] fields = line.split("\t", -1);
            if (fields.length != 6 || !live.measured().streams().containsKey(fields[3])) {
                throw new IllegalArgumentException("Unrecognized live source input in probe evidence");
            }
            Event event = event(fields);
            if (inputByEvent.putIfAbsent(event, fields[3]) != null) {
                throw new IllegalArgumentException("A source identity is ambiguous or replayed across inputs");
            }
            sourceByInput.computeIfAbsent(fields[3], ignored -> new ArrayList<>()).add(new Confirmation(event, 0));
        }
        if (!sourceByInput.keySet().equals(live.measured().streams().keySet())
                || !sourceByInput.keySet().equals(live.warmup().streams().keySet())) {
            throw new IllegalArgumentException("The witness is missing a declared source input");
        }
        var targetByInput = new HashMap<String, List<Confirmation>>();
        for (Confirmation ack : read(path(".ack"), true)) {
            String input = inputByEvent.get(ack.event());
            if (input == null) {
                throw new IllegalArgumentException("A target acknowledgement has no observed source input");
            }
            targetByInput.computeIfAbsent(input, ignored -> new ArrayList<>()).add(ack);
        }
        long drainEnd = live.measured().writesFinishedAt().plus(drain).toEpochMilli();
        var samples = new ArrayList<LiveLatencyEligibility.Sample>();
        var windows = new LinkedHashMap<String, InputWindow>();
        for (var entry : live.measured().streams().entrySet()) {
            String input = entry.getKey();
            StreamReport measured = entry.getValue();
            if (measured.first() == null || measured.last() == null) {
                throw new IllegalArgumentException("Source input lacks measured event bounds: " + input);
            }
            long start = measured.first().clusterTime().getTime() * 1000L;
            long end = (measured.last().clusterTime().getTime() + 1L) * 1000;
            var correlation = correlate(sourceByInput.get(input), targetByInput.getOrDefault(input, List.of()),
                    live.warmup().streams().get(input), measured, start, end, drainEnd, event -> true);
            if ((double) correlation.samples().size() / correlation.expected() < coverage) {
                throw new IllegalArgumentException("Confirmation coverage below threshold for input " + input);
            }
            windows.put(input, new InputWindow(start, end, correlation.expected(), correlation.samples().size()));
            for (var sample : correlation.samples()) {
                samples.add(new LiveLatencyEligibility.Sample(input + "/" + sample.sourceEvent(), sample.latencyNanos()));
            }
        }
        long start = windows.values().stream().mapToLong(InputWindow::startEpochMillis).min().orElseThrow();
        long end = windows.values().stream().mapToLong(InputWindow::endExclusiveEpochMillis).max().orElseThrow();
        var reading = LiveLatencyEligibility.assess(expected, samples, true, minimumP95, minimumP99, coverage);
        return new Result(reading, null, start, end, null, windows, null, null);
    }

    private boolean clockMatches() {
        long before = System.currentTimeMillis();
        try {
            var localTime = mongo.withTimeout(2, TimeUnit.SECONDS).runCommand(new Document("hello", 1)).getDate("localTime");
            long after = System.currentTimeMillis();
            return localTime != null && localTime.getTime() >= before - CLOCK_ALLOWANCE_MILLIS
                    && localTime.getTime() <= after + CLOCK_ALLOWANCE_MILLIS;
        } catch (MongoException unavailable) {
            return false;
        }
    }

    private static Result insufficient(int expected, int minimum, double coverage, String reason) {
        return new Result(LiveLatencyEligibility.assess(expected, List.of(), false, minimum, coverage), reason, null, null, null, Map.of(), null, null);
    }

    record Event(int operation, long key, long epochMillis) {}
    record Confirmation(Event event, long ackMillis) {}

    static List<Confirmation> read(Path path, boolean ack) throws IOException {
        var parsed = new ArrayList<Confirmation>();
        for (String line : Files.readAllLines(path)) {
            String[] fields = line.split("\t", -1);
            if (fields.length != (ack ? 4 : 3)) throw new IllegalArgumentException("Unrecognized probe evidence");
            parsed.add(new Confirmation(event(fields), ack ? Long.parseLong(fields[3]) : 0));
        }
        return parsed;
    }

    record MemberAcknowledgement(Event event, int element, long ackMillis) {}

    static List<MemberAcknowledgement> readMembers(Path path) throws IOException {
        var members = new ArrayList<MemberAcknowledgement>();
        for (String line : Files.readAllLines(path)) {
            String[] fields = line.split("\t", -1);
            if (fields.length != 5) {
                throw new IllegalArgumentException("Unrecognized expanded target acknowledgement");
            }
            members.add(new MemberAcknowledgement(event(fields), Integer.parseInt(fields[3]), Long.parseLong(fields[4])));
        }
        return members;
    }

    static List<Confirmation> completeMemberAcknowledgements(List<Confirmation> source, List<MemberAcknowledgement> target,
            int outputElements) {
        var observed = new HashSet<Event>();
        source.forEach(record -> observed.add(record.event()));
        var acknowledgements = new HashMap<Event, long[]>();
        for (var ack : target) {
            if (!observed.contains(ack.event()) || ack.element() < 0 || ack.element() >= outputElements
                    || ack.ackMillis() < ack.event().epochMillis()) {
                throw new IllegalArgumentException("An expanded acknowledgement did not match a source member");
            }
            long[] times = acknowledgements.computeIfAbsent(ack.event(), ignored -> new long[outputElements]);
            if (times[ack.element()] != 0) {
                throw new IllegalArgumentException("An expanded member acknowledgement was repeated");
            }
            times[ack.element()] = ack.ackMillis();
        }
        var completed = new ArrayList<Confirmation>();
        acknowledgements.forEach((event, times) -> {
            long latest = 0;
            for (long time : times) {
                if (time == 0) return;
                latest = Math.max(latest, time);
            }
            completed.add(new Confirmation(event, latest));
        });
        return completed;
    }

    static Event event(String[] fields) {
        int operation = Integer.parseInt(fields[0]);
        long epochMillis = Long.parseLong(fields[2]);
        if (operation < 0 || operation > 2 || epochMillis <= 0 || epochMillis % 1000 != 0) {
            throw new IllegalArgumentException("Unexpected MongoDB connector event time or operation");
        }
        return new Event(operation, Long.parseLong(fields[1]), epochMillis);
    }

    static List<LiveLatencyEligibility.Sample> correlate(List<Confirmation> source, List<Confirmation> target,
            StreamReport warmup, StreamReport measured, long scoringStart, long scoringEnd, long drainEnd) {
        return correlate(source, target, warmup, measured, scoringStart, scoringEnd, drainEnd, event -> true).samples();
    }

    record Correlation(List<LiveLatencyEligibility.Sample> samples, int expected) {}

    static Correlation correlate(List<Confirmation> source, List<Confirmation> target,
            StreamReport warmup, StreamReport measured, long scoringStart, long scoringEnd, long drainEnd,
            Predicate<Event> expectsWrite) {
        int warmEvents = warmup == null ? 0 : warmup.observed().total();
        var distinct = validateSourceCohorts(source, warmup, measured, scoringStart, scoringEnd);
        Map<Event, Long> acknowledgements = new HashMap<>();
        for (var targetAck : target) {
            Event event = targetAck.event();
            if (!distinct.contains(event) || acknowledgements.putIfAbsent(event, targetAck.ackMillis()) != null) {
                throw new IllegalArgumentException("A target acknowledgement has no unique source event");
            }
            if (!expectsWrite.test(event)) {
                throw new IllegalArgumentException("A filtered source event produced a target acknowledgement");
            }
            if (targetAck.ackMillis() < event.epochMillis()) {
                throw new IllegalArgumentException("A target acknowledgement preceded its source timestamp");
            }
        }
        var samples = new ArrayList<LiveLatencyEligibility.Sample>();
        int expected = 0;
        for (int index = warmEvents; index < source.size(); index++) {
            Event event = source.get(index).event();
            if (!expectsWrite.test(event)) continue;
            expected++;
            Long ack = acknowledgements.get(event);
            if (ack != null && ack <= drainEnd) {
                samples.add(new LiveLatencyEligibility.Sample(Integer.toString(index),
                        TimeUnit.MILLISECONDS.toNanos(ack - event.epochMillis())));
            }
        }
        return new Correlation(samples, expected);
    }

    static HashSet<Event> validateSourceCohorts(List<Confirmation> source, StreamReport warmup,
            StreamReport measured, long scoringStart, long scoringEnd) {
        int warmEvents = warmup == null ? 0 : warmup.observed().total();
        int scoredEvents = measured.observed().total();
        if (source.size() != warmEvents + scoredEvents
                || (warmEvents > 0 && !digest(source.subList(0, warmEvents)).equals(warmup.sourceClockSequenceSha256()))
                || !digest(source.subList(warmEvents, source.size())).equals(measured.sourceClockSequenceSha256())) {
            throw new IllegalArgumentException("Connector events did not match independently observed source windows");
        }
        var distinct = new HashSet<Event>();
        for (int index = 0; index < source.size(); index++) {
            Event event = source.get(index).event();
            // Independent sequence digests disambiguate cohorts sharing the boundary second.
            boolean invalidTime = index < warmEvents
                    ? event.epochMillis() > scoringStart
                    : event.epochMillis() < scoringStart || event.epochMillis() >= scoringEnd;
            if (invalidTime) {
                throw new IllegalArgumentException("The independent source cohort did not match the connector's time window");
            }
            if (!distinct.add(event)) {
                throw new IllegalArgumentException("A source identity is ambiguous or replayed");
            }
        }
        return distinct;
    }

    static String digest(List<Confirmation> events) {
        MessageDigest sha;
        try {
            sha = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
        var bytes = ByteBuffer.allocate(17);
        for (var event : events) {
            bytes.clear().put((byte) event.event().operation()).putLong(event.event().key())
                    .putLong(event.event().epochMillis());
            sha.update(bytes.array());
        }
        return HexFormat.of().formatHex(sha.digest());
    }

    private Path path(String suffix) {
        return source.resolveSibling(source.getFileName() + suffix);
    }
}
