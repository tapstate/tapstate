package io.tapstate.e2e;

import com.mongodb.client.MongoCollection;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;

/** Measures snapshot completion from confirmation of all independently read source keys. */
final class BenchmarkSnapshotProbe implements AutoCloseable {
    static final String PROTOCOL = "mongo-copy-snapshot-pdk-ack-v1";
    static final String KEY_PRESERVING_PROTOCOL = "mongo-key-preserving-snapshot-pdk-ack-v1";
    static final String FILTER_PROTOCOL = "mongo-filter-snapshot-pdk-read-ack-v1";
    static final String UNION_PROTOCOL = "mongo-union-snapshot-pdk-ack-v1";
    static final String UNWIND_PROTOCOL = "mongo-unwind-snapshot-pdk-read-ack-v1";

    static final String AGGREGATE_PROTOCOL = "mongo-aggregate-snapshot-pdk-read-ack-v1";

    static final String NEST_PROTOCOL = "mongo-nest-snapshot-pdk-read-ack-v1";

    static final String JOIN_PROTOCOL = "mongo-join-snapshot-pdk-read-ack-v1";

    enum Mode { DIRECT, FILTERED, UNWIND, AGGREGATE, NEST, JOIN }

    private final Mode mode;
    private final Path sourceTrace;
    private final Path active;
    private final Path acknowledgements;
    private boolean started;

    BenchmarkSnapshotProbe(Path witness, Mode mode) {
        this.mode = mode;
        sourceTrace = witness;
        active = witness.resolveSibling(witness.getFileName() + ".active");
        acknowledgements = witness.resolveSibling(witness.getFileName() + ".ack");
    }

    void start() {
        try {
            Files.createFile(active);
            started = true;
        } catch (IOException unavailable) {
            started = false;
        }
    }

    @Override
    public void close() {
        try {
            Files.deleteIfExists(active);
        } catch (IOException unavailable) {
            // The isolated fixture directory and OP process are cleaned up by the caller.
        }
    }

    Reading finish(List<MongoCollection<BsonDocument>> sources, Map<String, BsonDocument> expectedTarget,
            int aggregateGroupCount, BenchmarkClock.Sample start) throws IOException {
        close();
        var observed = BenchmarkClock.sample();
        long startEpochMillis = start.epochMillis();
        long limit = observed.epochMillis();
        if (!started || !observed.consistentWith(start)) {
            throw new IllegalArgumentException("The witness did not start or the fixture clock changed during the snapshot");
        }
        var expected = new HashSet<Long>();
        var expanded = new HashSet<String>();
        var projection = new BsonDocument("_id", new BsonInt32(1));
        if (mode == Mode.UNWIND) projection.put("items.k", new BsonInt32(1));
        for (var source : sources) {
            try (var rows = source.find().projection(projection).cursor()) {
                while (rows.hasNext()) {
                    var row = rows.next();
                    long key = row.getNumber("_id").longValue();
                    if (!expected.add(key)) {
                        throw new IllegalArgumentException("The snapshot sources have overlapping keys");
                    }
                    if (mode == Mode.UNWIND) {
                        var items = row.get("items");
                        if (items instanceof BsonArray elements) {
                            for (var member : elements) {
                                long element = member.asDocument().getNumber("k").longValue();
                                if (!expanded.add(key + "/" + element)) {
                                    throw new IllegalArgumentException("The Unwind source has repeated element keys");
                                }
                            }
                        }
                    }
                }
            }
        }
        if (mode == Mode.UNWIND) {
            try (var reads = Files.lines(sourceTrace); var writes = Files.lines(acknowledgements)) {
                return verifyUnwind(expected, expanded, reads::iterator, writes::iterator, startEpochMillis, limit);
            } catch (UncheckedIOException unreadable) {
                throw unreadable.getCause();
            }
        }
        var writes = Files.readAllLines(acknowledgements);
        return switch (mode) {
            case DIRECT -> verify(expected, writes, startEpochMillis, limit);
            case FILTERED -> verifyFiltered(expected, Files.readAllLines(sourceTrace), writes, startEpochMillis, limit);
            case UNWIND -> throw new AssertionError(mode);
            case AGGREGATE -> verifyAggregate(expected, expectedTarget, aggregateGroupCount,
                    Files.readAllLines(sourceTrace), writes, startEpochMillis, limit);
            case JOIN -> verifyJoin(expected, expectedTarget, Files.readAllLines(sourceTrace), writes,
                    startEpochMillis, limit);
            case NEST -> verifyNest(expected, expectedTarget, Files.readAllLines(sourceTrace), writes,
                    startEpochMillis, limit);
        };
    }

    record Reading(long durationMillis, long finalAckEpochMillis, int confirmed, Long finalReadEpochMillis,
                   Integer confirmedGroups) {}

    static Reading verify(Set<Long> expected, List<String> acknowledgements, long startEpochMillis, long limitEpochMillis) {
        var confirmed = readTrace(expected, acknowledgements, startEpochMillis, limitEpochMillis, "target write", Long::parseLong);
        long lastAck = lastTimestamp(confirmed, startEpochMillis);
        return new Reading(lastAck - startEpochMillis, lastAck, confirmed.size(), null, null);
    }

    static Reading verifyFiltered(Set<Long> expected, List<String> reads, List<String> writes,
            long startEpochMillis, long limitEpochMillis) {
        var source = readTrace(expected, reads, startEpochMillis, limitEpochMillis, "source read", Long::parseLong);
        var outputKeys = expected.stream().filter(BenchmarkOperatorOracle::evenKey)
                .collect(java.util.stream.Collectors.toSet());
        var target = readTrace(outputKeys, writes, startEpochMillis, limitEpochMillis, "target write", Long::parseLong);
        target.forEach((key, time) -> {
            if (time < source.get(key)) {
                throw new IllegalArgumentException("A target acknowledgement preceded its source read");
            }
        });
        long lastRead = lastTimestamp(source, startEpochMillis);
        long lastAck = lastTimestamp(target, startEpochMillis);
        return new Reading(Math.max(lastRead, lastAck) - startEpochMillis, lastAck, target.size(), lastRead, null);
    }

    static Reading verifyUnwind(Set<Long> expectedParents, Set<String> expectedOutputs,
            Iterable<String> reads, Iterable<String> writes, long startEpochMillis, long limitEpochMillis) {
        var source = readTrace(expectedParents, reads, startEpochMillis, limitEpochMillis, "source read", Long::parseLong);
        var target = readTrace(expectedOutputs, writes, startEpochMillis, limitEpochMillis, "target write", Function.identity());
        target.forEach((key, time) -> {
            long parent = Long.parseLong(key.substring(0, key.indexOf('/')));
            Long read = source.get(parent);
            if (read == null || time < read) {
                throw new IllegalArgumentException("An element acknowledgement lacks a preceding parent read");
            }
        });
        long lastRead = lastTimestamp(source, startEpochMillis);
        long lastAck = lastTimestamp(target, startEpochMillis);
        return new Reading(Math.max(lastRead, lastAck) - startEpochMillis, lastAck, target.size(), lastRead, null);
    }

    static Reading verifyAggregate(Set<Long> expectedSources, Map<String, BsonDocument> expectedGroups,
            int groupCount, List<String> reads, List<String> writes, long startEpochMillis, long limitEpochMillis) {
        var source = readTrace(expectedSources, reads, startEpochMillis, limitEpochMillis, "source read",
                BenchmarkSnapshotProbe::aggregateSourceKey);
        var groupReads = new HashMap<String, GroupRead>();
        for (String line : reads) {
            String identity = line.split("\t", -1)[0];
            int split = identity.indexOf('/');
            long key = aggregateSourceKey(identity);
            long value = Long.parseLong(identity.substring(split + 1));
            String group = Integer.toString(Math.floorMod(key, groupCount));
            groupReads.merge(group, new GroupRead(1, value, source.get(key)), GroupRead::merge);
        }
        if (!groupReads.keySet().equals(expectedGroups.keySet())) {
            throw new IllegalArgumentException("The aggregate source trace does not contain the expected groups");
        }
        expectedGroups.forEach((id, group) -> {
            GroupRead read = groupReads.get(id);
            if (read.count() != group.getNumber("row_count").longValue()
                    || read.total() != group.getNumber("total_value").longValue()) {
                throw new IllegalArgumentException("The aggregate source trace has the wrong group values");
            }
        });
        var finalGroups = new HashSet<String>();
        long lastAck = startEpochMillis;
        for (String line : writes) {
            String[] fields = line.split("\t", -1);
            String[] version = fields[0].split("/", -1);
            if (fields.length != 2 || version.length != 3) {
                throw new IllegalArgumentException("Unrecognized aggregate acknowledgement evidence");
            }
            BsonDocument group = expectedGroups.get(version[0]);
            long count = Long.parseLong(version[1]);
            long total = Long.parseLong(version[2]);
            long time = Long.parseLong(fields[1]);
            if (group == null || count < 1 || count > group.getNumber("row_count").longValue()
                    || time < startEpochMillis || time > limitEpochMillis) {
                throw new IllegalArgumentException("Unexpected aggregate acknowledgement");
            }
            if (count == group.getNumber("row_count").longValue()) {
                if (total != group.getNumber("total_value").longValue()) {
                    throw new IllegalArgumentException("A final aggregate acknowledgement has the wrong total");
                }
                if (time < groupReads.get(version[0]).lastRead()) {
                    throw new IllegalArgumentException("A final aggregate acknowledgement preceded its last input read");
                }
                finalGroups.add(version[0]);
            }
            lastAck = Math.max(lastAck, time);
        }
        if (!finalGroups.equals(expectedGroups.keySet()) || lastAck <= startEpochMillis) {
            throw new IllegalArgumentException("The aggregate trace did not confirm every final group");
        }
        long lastRead = lastTimestamp(source, startEpochMillis);
        return new Reading(Math.max(lastRead, lastAck) - startEpochMillis, lastAck, writes.size(), lastRead, finalGroups.size());
    }

    static Reading verifyNest(Set<Long> expectedSources, Map<String, BsonDocument> expectedRoots,
            List<String> reads, List<String> writes, long startEpochMillis, long limitEpochMillis) {
        var source = readTrace(expectedSources, reads, startEpochMillis, limitEpochMillis, "source read", Long::parseLong);
        var membersByRoot = new HashMap<String, List<Long>>();
        var lastReadByRoot = new HashMap<String, Long>();
        expectedRoots.forEach((root, document) -> {
            List<Long> children = document.getArray("children").stream()
                    .map(child -> child.asDocument().getNumber("_id").longValue()).toList();
            membersByRoot.put(root, children);
            long lastRead = source.get(Long.parseLong(root));
            for (long child : children) lastRead = Math.max(lastRead, source.get(child));
            lastReadByRoot.put(root, lastRead);
        });
        var finished = new HashSet<String>();
        long lastAck = startEpochMillis;
        for (String line : writes) {
            String[] fields = line.split("\t", -1);
            String[] version = fields[0].split("/", -1);
            if (fields.length != 2 || version.length != 2) {
                throw new IllegalArgumentException("Unrecognized Nest acknowledgement evidence");
            }
            List<Long> expected = membersByRoot.get(version[0]);
            List<Long> actual = version[1].isEmpty() ? List.of()
                    : java.util.Arrays.stream(version[1].split(",", -1)).map(Long::parseLong).toList();
            long time = Long.parseLong(fields[1]);
            if (expected == null || !expected.containsAll(actual) || new HashSet<>(actual).size() != actual.size()
                    || time < startEpochMillis || time > limitEpochMillis) {
                throw new IllegalArgumentException("Unexpected Nest acknowledgement");
            }
            if (actual.equals(expected)) {
                if (time < lastReadByRoot.get(version[0])) {
                    throw new IllegalArgumentException("A complete Nest acknowledgement preceded its last input read");
                }
                finished.add(version[0]);
            }
            lastAck = Math.max(lastAck, time);
        }
        if (!finished.equals(expectedRoots.keySet()) || lastAck <= startEpochMillis) {
            throw new IllegalArgumentException("The Nest trace did not confirm every complete root document");
        }
        long lastRead = lastTimestamp(source, startEpochMillis);
        return new Reading(Math.max(lastRead, lastAck) - startEpochMillis, lastAck, writes.size(), lastRead, finished.size());
    }

    static Reading verifyJoin(Set<Long> expectedSources, Map<String, BsonDocument> expectedRows,
            List<String> reads, List<String> writes, long startEpochMillis, long limitEpochMillis) {
        var source = readTrace(expectedSources, reads, startEpochMillis, limitEpochMillis, "source read", Long::parseLong);
        var dimensionByFact = new HashMap<Long, Long>();
        expectedRows.forEach((key, row) -> dimensionByFact.put(Long.parseLong(key),
                row.getNumber("dimension_id").longValue()));
        var target = readTrace(dimensionByFact.keySet(), writes, startEpochMillis, limitEpochMillis,
                "target write", Long::parseLong);
        target.forEach((fact, time) -> {
            Long factRead = source.get(fact);
            Long dimensionRead = source.get(dimensionByFact.get(fact));
            if (factRead == null || dimensionRead == null || time < Math.max(factRead, dimensionRead)) {
                throw new IllegalArgumentException("A Join acknowledgement lacks the preceding fact or dimension read");
            }
        });
        long lastRead = lastTimestamp(source, startEpochMillis);
        long lastAck = lastTimestamp(target, startEpochMillis);
        return new Reading(Math.max(lastRead, lastAck) - startEpochMillis, lastAck, target.size(), lastRead, null);
    }

    Mode mode() {
        return mode;
    }

    private static long aggregateSourceKey(String identity) {
        int split = identity.indexOf('/');
        if (split < 0) {
            throw new IllegalArgumentException("Unrecognized aggregate source identity");
        }
        return Long.parseLong(identity.substring(0, split));
    }

    private record GroupRead(long count, long total, long lastRead) {
        GroupRead merge(GroupRead other) {
            return new GroupRead(count + other.count, total + other.total, Math.max(lastRead, other.lastRead));
        }
    }

    private static <K> Map<K, Long> readTrace(Set<K> expected, Iterable<String> lines, long startEpochMillis,
            long limitEpochMillis, String boundary, Function<String, K> decode) {
        var timestamps = new HashMap<K, Long>();
        for (String line : lines) {
            String[] parts = line.split("\t", -1);
            if (parts.length != 2) {
                throw new IllegalArgumentException("Unrecognized snapshot " + boundary + " evidence");
            }
            K key = decode.apply(parts[0]);
            long time = Long.parseLong(parts[1]);
            if (!expected.contains(key) || timestamps.putIfAbsent(key, time) != null
                    || time < startEpochMillis || time > limitEpochMillis) {
                throw new IllegalArgumentException("A snapshot " + boundary + " was unexpected, repeated or out of window");
            }
        }
        if (timestamps.size() != expected.size()) {
            throw new IllegalArgumentException("The snapshot " + boundary + " trace did not cover every expected key");
        }
        return timestamps;
    }

    private static long lastTimestamp(Map<?, Long> timestamps, long startEpochMillis) {
        return timestamps.values().stream().mapToLong(Long::longValue).filter(time -> time > startEpochMillis).max()
                .orElseThrow(() -> new IllegalArgumentException("The snapshot trace has no completion timestamp"));
    }
}
