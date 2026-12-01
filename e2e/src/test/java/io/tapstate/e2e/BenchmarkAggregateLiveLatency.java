package io.tapstate.e2e;

import io.tapstate.e2e.BenchmarkLatencyProbe.Confirmation;
import io.tapstate.e2e.BenchmarkLatencyProbe.Event;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.StreamReport;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.bson.BsonDocument;

/** Attributes each confirmed Aggregate state to a consecutive group of observed inputs. */
final class BenchmarkAggregateLiveLatency {
    static final String PROTOCOL = "mongo-aggregate-live-pdk-first-input-group-ack-v1";

    private BenchmarkAggregateLiveLatency() {
    }

    record Input(Map<Long, Long> initialValues, Map<String, List<Long>> finalGroups, int groups, long settledWrites) {}

    record Evidence(int scoringSourceEvents, int sourceEventsInSampledGroups, int scoringGroups,
                    int confirmedGroups, int groupedSourceChanges, int crossWindowGroups, int lateGroups) {}

    record Samples(List<LiveLatencyEligibility.Sample> latencies, Evidence evidence) {}

    private record Observed(Event event, Long before, Long after, BsonDocument token, long readMillis) {}

    private record Boundary(int index, long sourceMillis, long readMillis) {}

    private record Version(int group, long count, long total) {}

    static Samples replay(Input input, List<String> sourceLines, List<String> targetLines,
            StreamReport warmup, StreamReport measured, long start, long end, long drainEnd) {
        int warmEvents = warmup.observed().total();
        int scoringEvents = measured.observed().total();
        var observed = readSource(sourceLines);
        var original = observed.stream().map(row -> new Confirmation(row.event(), 0)).toList();
        BenchmarkLatencyProbe.validateSourceCohorts(original, warmup, measured, start, end);
        verifyTokens(observed, 0, warmEvents, warmup);
        verifyTokens(observed, warmEvents, observed.size(), measured);

        var values = new HashMap<>(input.initialValues());
        long[] counts = new long[input.groups()];
        long[] totals = new long[input.groups()];
        values.forEach((key, value) -> {
            int group = Math.floorMod(key, input.groups());
            counts[group]++;
            totals[group] += value;
        });
        var initialVersions = new HashSet<Version>();
        for (int group = 0; group < counts.length; group++) {
            if (counts[group] > 0) initialVersions.add(new Version(group, counts[group], totals[group]));
        }
        var positions = new HashMap<Version, List<Integer>>();
        var timelines = new HashMap<Integer, List<Boundary>>();
        for (int index = 0; index < observed.size(); index++) {
            var row = observed.get(index);
            long key = row.event().key();
            int group = Math.floorMod(key, input.groups());
            if (!Objects.equals(values.get(key), row.before())
                    || (row.event().operation() == 0) != (row.before() == null)
                    || (row.event().operation() == 2) != (row.after() == null)) {
                throw new IllegalArgumentException("An Aggregate source value did not match its preceding state");
            }
            if (row.before() != null) {
                counts[group]--;
                totals[group] -= row.before();
            }
            if (row.after() == null) {
                values.remove(key);
            } else {
                values.put(key, row.after());
                counts[group]++;
                totals[group] += row.after();
            }
            var trajectory = timelines.computeIfAbsent(group, unused -> new ArrayList<>());
            var version = new Version(group, counts[group], totals[group]);
            positions.computeIfAbsent(version, unused -> new ArrayList<>()).add(trajectory.size());
            trajectory.add(new Boundary(index, row.event().epochMillis(), row.readMillis()));
        }
        var finalGroups = new HashMap<String, List<Long>>();
        for (int group = 0; group < counts.length; group++) {
            if (counts[group] > 0) {
                finalGroups.put(Integer.toString(group), List.of(counts[group], totals[group]));
            }
        }
        if (!finalGroups.equals(input.finalGroups())) {
            throw new IllegalArgumentException("Aggregate source replay did not match independently read final groups");
        }

        var lastPositions = new HashMap<Integer, Integer>();
        var lastAcknowledgements = new HashMap<Integer, Long>();
        var samples = new ArrayList<LiveLatencyEligibility.Sample>();
        int scoredGroups = 0;
        int eventsInSampledGroups = 0;
        int multiInputGroups = 0;
        int crossed = 0;
        int late = 0;
        for (String line : targetLines) {
            String[] fields = line.split("\t", -1);
            String[] parts = fields[0].split("/", -1);
            if (fields.length != 3 || parts.length != 3) {
                throw new IllegalArgumentException("Unrecognized Aggregate live target evidence");
            }
            var version = new Version(Integer.parseInt(parts[0]), Long.parseLong(parts[1]), Long.parseLong(parts[2]));
            if (initialVersions.contains(version)) {
                throw new IllegalArgumentException("An Aggregate acknowledgement also matched the initial state");
            }
            long ack = Long.parseLong(fields[2]);
            int group = version.group();
            int previous = lastPositions.getOrDefault(group, -1);
            var trajectory = timelines.get(group);
            if (trajectory == null || ack < lastAcknowledgements.getOrDefault(group, 0L)) {
                throw new IllegalArgumentException("An Aggregate acknowledgement lacked an ordered source group");
            }
            int position = -1;
            for (int candidate : positions.getOrDefault(version, List.of())) {
                if (trajectory.get(candidate).readMillis() <= ack) {
                    if (position >= 0) {
                        throw new IllegalArgumentException("An Aggregate acknowledgement matched multiple source group versions");
                    }
                    position = candidate;
                }
            }
            if (position <= previous) {
                throw new IllegalArgumentException("An Aggregate acknowledgement did not advance a unique source group");
            }
            lastPositions.put(group, position);
            lastAcknowledgements.put(group, ack);
            if (trajectory.get(position).index() < warmEvents) continue;
            scoredGroups++;
            var first = trajectory.get(previous + 1);
            if (first.index() < warmEvents) {
                crossed++;
                continue;
            }
            if (ack > drainEnd) {
                late++;
                continue;
            }
            int members = position - previous;
            // The count and sum identify a replayed group state. The source range describes its latency sample.
            eventsInSampledGroups += members;
            if (members > 1) multiInputGroups++;
            samples.add(new LiveLatencyEligibility.Sample(group + "/" + first.index(),
                    TimeUnit.MILLISECONDS.toNanos(ack - first.sourceMillis())));
        }
        if (scoredGroups != input.settledWrites() || timelines.entrySet().stream().anyMatch(entry ->
                lastPositions.getOrDefault(entry.getKey(), -1) != entry.getValue().size() - 1)) {
            throw new IllegalArgumentException("The Aggregate trace did not reconcile settled writes and final source groups");
        }
        return new Samples(samples, new Evidence(scoringEvents, eventsInSampledGroups, scoredGroups, samples.size(),
                multiInputGroups, crossed, late));
    }

    private static List<Observed> readSource(List<String> lines) {
        var rows = new ArrayList<Observed>();
        var tokens = new HashSet<BsonDocument>();
        long previousRead = 0;
        for (String line : lines) {
            String[] fields = line.split("\t", -1);
            if (fields.length != 8 || !fields[5].equals("records")) {
                throw new IllegalArgumentException("Unrecognized Aggregate live source evidence");
            }
            Event event = BenchmarkLatencyProbe.event(fields);
            var token = BsonDocument.parse(fields[6]);
            long stamp = Long.parseLong(fields[7]);
            if (!tokens.add(token) || stamp < event.epochMillis() || stamp < previousRead) {
                throw new IllegalArgumentException("An Aggregate source token was repeated or read before its event");
            }
            rows.add(new Observed(event, value(fields[3]), value(fields[4]), token, stamp));
            previousRead = stamp;
        }
        return rows;
    }

    private static Long value(String text) {
        return text.equals("-") ? null : Long.valueOf(text);
    }

    private static void verifyTokens(List<Observed> rows, int start, int end, StreamReport independent) {
        if (start < end && (independent.first() == null || independent.last() == null
                || !rows.get(start).token().equals(independent.first().resumeToken())
                || !rows.get(end - 1).token().equals(independent.last().resumeToken()))) {
            throw new IllegalArgumentException("Aggregate probe tokens did not match independent source boundaries");
        }
    }
}
