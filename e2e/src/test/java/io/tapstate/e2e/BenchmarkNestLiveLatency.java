package io.tapstate.e2e;

import io.tapstate.e2e.BenchmarkLatencyProbe.Confirmation;
import io.tapstate.e2e.BenchmarkLatencyProbe.Event;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.StreamReport;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonValue;

/** Replays complete root versions from the observed child stream and checks the published count separately. */
final class BenchmarkNestLiveLatency {
    static final String PROTOCOL = "mongo-nest-live-pdk-first-child-root-ack-v1";

    private BenchmarkNestLiveLatency() {
    }

    record Counter(Instant countingSince, Instant observedAt, long rows) {
        boolean matches(Counter initial, TraceBoundary trace) {
            return countingSince.equals(initial.countingSince()) && rows - initial.rows() == trace.rows()
                    && observedAt.toEpochMilli() >= trace.lastAckMillis();
        }
    }

    record TraceBoundary(int rows, long lastAckMillis) {}

    record CountBoundary(Counter counter, TraceBoundary trace) {}

    record Input(Map<String, BsonDocument> initial, Map<String, BsonDocument> finalRoots,
                 Counter initialCounter, CountBoundary warmup, CountBoundary drain) {}

    record Evidence(int scoringSourceEvents, int confirmedSourceEvents, int scoringGroups,
                    int confirmedGroups, int multiEventGroups, int crossWindowGroups, int lateGroups) {}

    record Samples(List<LiveLatencyEligibility.Sample> latencies, Evidence evidence) {}

    private record Observed(Event event, BsonDocument before, BsonDocument after, BsonDocument token, long readMillis) {}

    private record Version(int sourceIndex, long sourceMillis, long readMillis, BsonDocument document) {}

    static final class RootTimeline {
        private final BsonDocument initial;
        private final BsonDocument fields = new BsonDocument();
        private final Map<Long, BsonDocument> children = new TreeMap<>();
        private final List<Version> versions = new ArrayList<>();
        private final Map<Integer, List<Integer>> versionsByValue = new HashMap<>();
        private int confirmed = -1;
        private long acknowledgement;

        RootTimeline(BsonDocument initial) {
            this.initial = initial;
            initial.forEach((key, value) -> {
                if (!key.equals("children")) fields.put(key, value);
            });
            initial.getArray("children").forEach(value -> {
                var child = value.asDocument();
                children.put(key(child, "_id"), child);
            });
        }

        void addVersion(int sourceIndex, long sourceMillis, long readMillis, BsonDocument document) {
            versionsByValue.computeIfAbsent(valueHash(document), ignored -> new ArrayList<>()).add(versions.size());
            versions.add(new Version(sourceIndex, sourceMillis, readMillis, document));
        }

        private BsonDocument document() {
            var row = new BsonDocument();
            row.putAll(fields);
            return row.append("children", new BsonArray(new ArrayList<>(children.values())));
        }

        int acknowledge(BsonDocument row, long ack) {
            if (ack < acknowledgement || BenchmarkOperatorOracle.equivalent(initial, row)) {
                throw new IllegalArgumentException("A Nest root acknowledgement was out of order or also matched the initial state");
            }
            int matched = -1;
            for (int i : versionsByValue.getOrDefault(valueHash(row), List.of())) {
                var version = versions.get(i);
                if (version.readMillis() > ack) break;
                if (BenchmarkOperatorOracle.equivalent(version.document(), row)) {
                    if (matched != -1) {
                        throw new IllegalArgumentException("A Nest acknowledgement matched multiple source root versions");
                    }
                    matched = i;
                }
            }
            if (matched <= confirmed) {
                throw new IllegalArgumentException("A Nest acknowledgement did not advance a unique source root");
            }
            acknowledgement = ack;
            return matched;
        }
    }

    private static int valueHash(BsonValue value) {
        if (value.isNumber()) {
            int normalized = value.asNumber().decimal128Value().bigDecimalValue().stripTrailingZeros().hashCode();
            return 31 * normalized + (value.isDecimal128() ? 1 : 0);
        }
        if (value.isDocument()) {
            int hash = 0;
            for (var field : value.asDocument().entrySet()) {
                hash += field.getKey().hashCode() ^ valueHash(field.getValue());
            }
            return hash;
        }
        if (value.isArray()) {
            int hash = 1;
            for (var item : value.asArray()) {
                hash = 31 * hash + valueHash(item);
            }
            return hash;
        }
        return value.hashCode();
    }

    static Counter counter(ControlPlane control, String pipeline) {
        String response = control.metrics(pipeline);
        int separator = response.indexOf(' ');
        if (!response.substring(0, separator).equals("200")) {
            throw new IllegalArgumentException("Nest counter observation was unavailable");
        }
        return readCounter(BsonDocument.parse(response.substring(separator + 1)));
    }

    static Counter readCounter(BsonDocument body) {
        Counter observation = null;
        long total = 0;
        for (var factValue : body.getArray("facts", new BsonArray())) {
            var fact = factValue.asDocument();
            if (!fact.getString("name").getValue().equals("tapstate.pipeline.records")) continue;
            for (var pointValue : fact.getArray("points")) {
                var point = pointValue.asDocument();
                if (!point.getDocument("attributes").getString("direction").getValue().equals("out")) continue;
                var start = Instant.parse(point.getString("startTime").getValue());
                var observed = Instant.parse(point.getString("observedAt").getValue());
                if (observation != null && (!observation.countingSince().equals(start) || !observation.observedAt().equals(observed))) {
                    throw new IllegalArgumentException("Nest counter points did not share one observation and counting start");
                }
                total += point.getNumber("value").longValue();
                observation = new Counter(start, observed, total);
            }
        }
        if (observation == null || body.getDocument("metrics").getNumber("records.out").longValue() != observation.rows()) {
            throw new IllegalArgumentException("Nest outbound summary did not match the timestamped counter points");
        }
        return observation;
    }

    static TraceBoundary traceBoundary(Path path) throws IOException {
        // The writer can be appending a batch while the fixture polls its published count.
        long size;
        try (var tail = new RandomAccessFile(path.toFile(), "r")) {
            size = tail.length();
            if (size > 0) {
                tail.seek(size - 1);
                if (tail.read() != '\n') {
                    throw new IOException("Nest acknowledgement trace is still being written");
                }
            }
        }
        int rows = 0;
        long lastAck = 0;
        try (var trace = Files.newBufferedReader(path)) {
            for (String line; (line = trace.readLine()) != null;) {
                int tab = line.lastIndexOf('\t');
                if (tab < 0) {
                    requireStableSize(path, size);
                    throw new IllegalArgumentException("A Nest target write did not have a complete acknowledgement");
                }
                lastAck = Math.max(lastAck, Long.parseLong(line.substring(tab + 1)));
                rows++;
            }
        }
        requireStableSize(path, size);
        return new TraceBoundary(rows, lastAck);
    }

    private static void requireStableSize(Path path, long size) throws IOException {
        if (Files.size(path) != size) {
            throw new IOException("Nest acknowledgement trace grew during the count read");
        }
    }

    static Samples replay(Input input, List<String> sourceLines, BufferedReader target, StreamReport warmup,
            StreamReport measured, long start, long end, long drainEnd) throws IOException {
        int warmEvents = warmup.observed().total();
        int scoringEvents = measured.observed().total();
        var observed = readSource(sourceLines);
        BenchmarkLatencyProbe.validateSourceCohorts(
                observed.stream().map(row -> new Confirmation(row.event(), 0)).toList(), warmup, measured, start, end);
        verifyTokens(observed, 0, warmEvents, warmup);
        verifyTokens(observed, warmEvents, observed.size(), measured);

        var roots = new HashMap<Long, RootTimeline>();
        input.initial().values().forEach(root -> roots.put(key(root, "_id"), new RootTimeline(root)));
        for (int index = 0; index < observed.size(); index++) {
            var row = observed.get(index);
            BsonDocument image = row.before() == null ? row.after() : row.before();
            long parent = key(image, "root_id");
            long child = row.event().key();
            var root = roots.get(parent);
            if (root == null || key(image, "_id") != child
                    || (row.event().operation() == 0) != (row.before() == null)
                    || (row.event().operation() == 2) != (row.after() == null)
                    || !BenchmarkOperatorOracle.equivalent(root.children.get(child), row.before())
                    || row.after() != null && (key(row.after(), "_id") != child || key(row.after(), "root_id") != parent)) {
                throw new IllegalArgumentException("A Nest change did not match the independent child state");
            }
            if (row.after() == null) {
                root.children.remove(child);
            } else {
                root.children.put(child, row.after());
            }
            root.addVersion(index, row.event().epochMillis(), row.readMillis(), root.document());
        }
        if (roots.size() != input.finalRoots().size() || roots.entrySet().stream().anyMatch(entry ->
                !BenchmarkOperatorOracle.equivalent(input.finalRoots().get(entry.getKey().toString()), entry.getValue().document()))) {
            throw new IllegalArgumentException("Nest child replay did not match independently read final roots");
        }

        int warmGroups = 0;
        int scoredGroups = 0;
        int confirmedEvents = 0;
        int multiEvent = 0;
        int crossed = 0;
        int late = 0;
        long warmLastAck = 0;
        long lastAck = 0;
        var samples = new ArrayList<LiveLatencyEligibility.Sample>();
        for (String line; (line = target.readLine()) != null;) {
            int tab = line.lastIndexOf('\t');
            if (tab < 0) {
                throw new IllegalArgumentException("A Nest target write did not have a complete acknowledgement");
            }
            var document = BsonDocument.parse(line.substring(0, tab));
            long ack = Long.parseLong(line.substring(tab + 1));
            long rootId = key(document, "_id");
            var root = roots.get(rootId);
            if (root == null) {
                throw new IllegalArgumentException("A Nest acknowledgement referenced an unexpected root");
            }
            int previous = root.confirmed;
            int position = root.acknowledge(document, ack);
            root.confirmed = position;
            lastAck = Math.max(lastAck, ack);
            if (root.versions.get(position).sourceIndex() < warmEvents) {
                warmGroups++;
                warmLastAck = Math.max(warmLastAck, ack);
                continue;
            }
            scoredGroups++;
            var first = root.versions.get(previous + 1);
            if (first.sourceIndex() < warmEvents) {
                crossed++;
            } else if (ack > drainEnd) {
                late++;
            } else {
                int members = position - previous;
                confirmedEvents += members;
                if (members > 1) multiEvent++;
                samples.add(new LiveLatencyEligibility.Sample(rootId + "/" + first.sourceIndex(),
                        TimeUnit.MILLISECONDS.toNanos(ack - first.sourceMillis())));
            }
        }
        if (!input.warmup().trace().equals(new TraceBoundary(warmGroups, warmLastAck))
                || !input.drain().trace().equals(new TraceBoundary(warmGroups + scoredGroups, lastAck))
                || !input.warmup().counter().matches(input.initialCounter(), input.warmup().trace())
                || !input.drain().counter().matches(input.initialCounter(), input.drain().trace())
                || roots.values().stream().anyMatch(root -> root.confirmed != root.versions.size() - 1)) {
            throw new IllegalArgumentException("The Nest trace did not reconcile both counter observations and final root states");
        }
        return new Samples(samples, new Evidence(scoringEvents, confirmedEvents, scoredGroups, samples.size(),
                multiEvent, crossed, late));
    }

    private static List<Observed> readSource(List<String> lines) {
        var rows = new ArrayList<Observed>();
        var tokens = new HashSet<BsonDocument>();
        long previousRead = 0;
        for (String line : lines) {
            String[] fields = line.split("\t", -1);
            if (fields.length != 8 || !fields[5].equals("children")) {
                throw new IllegalArgumentException("Unrecognized Nest live source evidence");
            }
            Event event = BenchmarkLatencyProbe.event(fields);
            var token = BsonDocument.parse(fields[6]);
            long stamp = Long.parseLong(fields[7]);
            if (!tokens.add(token) || stamp < event.epochMillis() || stamp < previousRead) {
                throw new IllegalArgumentException("A Nest source token was repeated or read out of time order");
            }
            rows.add(new Observed(event, document(fields[3]), document(fields[4]), token, stamp));
            previousRead = stamp;
        }
        return rows;
    }

    private static void verifyTokens(List<Observed> rows, int start, int end, StreamReport independent) {
        if (start < end && (independent.first() == null || independent.last() == null
                || !rows.get(start).token().equals(independent.first().resumeToken())
                || !rows.get(end - 1).token().equals(independent.last().resumeToken()))) {
            throw new IllegalArgumentException("Nest probe tokens did not match independent source boundaries");
        }
    }

    private static BsonDocument document(String field) {
        return field.equals("-") ? null : BsonDocument.parse(field);
    }

    private static long key(BsonDocument value, String field) {
        if (value == null || !value.containsKey(field) || !value.get(field).isNumber()) {
            throw new IllegalArgumentException("A Nest group version lacked its required numeric key");
        }
        return value.getNumber(field).longValue();
    }
}
