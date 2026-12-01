package io.tapstate.e2e;

import io.tapstate.e2e.BenchmarkLatencyProbe.Confirmation;
import io.tapstate.e2e.BenchmarkLatencyProbe.Correlation;
import io.tapstate.e2e.BenchmarkLatencyProbe.Event;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.StreamReport;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.bson.BsonDocument;

/** A dimension change completes when every joined fact that it affects is acknowledged. */
final class BenchmarkJoinDimensionLatency {
    static final String PROTOCOL = "mongo-join-live-pdk-dimension-member-ack-v1";
    static final String LATE_PROTOCOL = "mongo-join-live-pdk-late-dimension-member-ack-v1";

    record JoinedFact(long dimension, long score) {}

    record Input(Map<Long, JoinedFact> initial, Map<Long, JoinedFact> verifiedFinal, Map<Long, Long> unmatched) {
        Input(Map<Long, JoinedFact> initial, Map<Long, JoinedFact> verifiedFinal) {
            this(initial, verifiedFinal, Map.of());
        }

        static Map<Long, JoinedFact> facts(Map<String, BsonDocument> joined) {
            var facts = new HashMap<Long, JoinedFact>();
            joined.values().forEach(row -> facts.put(row.getNumber("_id").longValue(),
                    new JoinedFact(row.getNumber("dimension_id").longValue(),
                            row.getNumber("dimension_value").longValue())));
            return facts;
        }
    }

    private record DimensionChange(Event event, Long score, BsonDocument token, long readMillis) {}

    private BenchmarkJoinDimensionLatency() {}

    static Correlation correlate(Input input, List<String> sourceLines, List<String> targetLines,
            StreamReport warm, StreamReport scored, long start, long end, long drainEnd) {
        var observed = new ArrayList<Confirmation>();
        var changes = new ArrayList<DimensionChange>();
        var tokenSet = new HashSet<BsonDocument>();
        var changedDimensions = new HashSet<Long>();
        for (String line : sourceLines) {
            String[] fields = line.split("\t", -1);
            if (fields.length != 7 || !fields[4].equals("dimensions")) {
                throw new IllegalArgumentException("Unrecognized Join dimension evidence");
            }
            var event = BenchmarkLatencyProbe.event(fields);
            var score = number(fields[3]);
            var token = BsonDocument.parse(fields[5]);
            long readMillis = Long.parseLong(fields[6]);
            if (event.operation() < 0 || event.operation() > 2 || (event.operation() == 2) != (score == null)
                    || readMillis < event.epochMillis() || !tokenSet.add(token) || !changedDimensions.add(event.key())) {
                throw new IllegalArgumentException("Join dimension changes must have distinct keys and source positions");
            }
            changes.add(new DimensionChange(event, score, token, readMillis));
            observed.add(new Confirmation(event, 0));
        }

        BenchmarkLatencyProbe.validateSourceCohorts(observed, warm, scored, start, end);
        checkPositions(changes.subList(0, warm.observed().total()), warm);
        checkPositions(changes.subList(warm.observed().total(), changes.size()), scored);
        var changesByDimension = new HashMap<Long, DimensionChange>();
        changes.forEach(change -> changesByDimension.put(change.event().key(), change));
        var required = new HashMap<Long, DimensionChange>();
        var producingGroups = new HashSet<Event>();
        var expected = new HashMap<>(input.initial());
        input.initial().forEach((key, joined) -> {
            var change = changesByDimension.get(joined.dimension());
            if (change == null) return;
            required.put(key, change);
            producingGroups.add(change.event());
            if (change.score() == null) {
                expected.remove(key);
            } else {
                expected.put(key, new JoinedFact(joined.dimension(), change.score()));
            }
        });
        input.unmatched().forEach((key, dimension) -> {
            var change = changesByDimension.get(dimension);
            if (change == null) return;
            if (change.event().operation() != 0 || input.initial().containsKey(key)) {
                throw new IllegalArgumentException("A pending fact must be matched by a new dimension");
            }
            required.put(key, change);
            producingGroups.add(change.event());
            expected.put(key, new JoinedFact(dimension, change.score()));
        });
        if (!input.unmatched().isEmpty() && producingGroups.size() != changes.size()) {
            throw new IllegalArgumentException("Every inserted late dimension must match preloaded facts");
        }
        if (!expected.equals(input.verifiedFinal())) {
            throw new IllegalArgumentException("Join dimension replay did not match independently verified joined rows");
        }

        var times = new HashMap<Event, Long>();
        for (String line : targetLines) {
            String[] fields = line.split("\t", -1);
            if (fields.length != 6) {
                throw new IllegalArgumentException("Unrecognized joined fact acknowledgement");
            }
            var target = BenchmarkLatencyProbe.event(fields);
            var wanted = required.remove(target.key());
            var dimension = number(fields[3]);
            var score = number(fields[4]);
            long ack = Long.parseLong(fields[5]);
            if (wanted == null || target.epochMillis() != wanted.event().epochMillis()
                    || ack < wanted.readMillis() || (target.operation() == 2) != (wanted.score() == null)
                    || !Objects.equals(score, wanted.score())
                    || (target.operation() != 2 || dimension != null)
                            && !Objects.equals(dimension, wanted.event().key())) {
                throw new IllegalArgumentException("A joined fact acknowledgement did not match its source change");
            }
            times.merge(wanted.event(), ack, Math::max);
        }
        required.values().forEach(writing -> times.remove(writing.event()));
        var confirmed = times.entrySet().stream().map(entry -> new Confirmation(entry.getKey(), entry.getValue())).toList();
        return BenchmarkLatencyProbe.correlate(observed, confirmed, warm, scored, start, end, drainEnd, producingGroups::contains);
    }

    private static Long number(String field) {
        return field.equals("-") ? null : Long.parseLong(field);
    }

    private static void checkPositions(List<DimensionChange> changes, StreamReport report) {
        if (!changes.isEmpty() && (!changes.getFirst().token().equals(report.first().resumeToken())
                || !changes.getLast().token().equals(report.last().resumeToken()))) {
            throw new IllegalArgumentException("Join dimension positions did not match independent source history");
        }
    }
}
