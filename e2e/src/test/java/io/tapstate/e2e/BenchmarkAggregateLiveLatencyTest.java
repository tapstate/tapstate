package io.tapstate.e2e;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.tapstate.e2e.BenchmarkAggregateLiveLatency.Input;
import io.tapstate.e2e.BenchmarkLatencyProbe.Confirmation;
import io.tapstate.e2e.BenchmarkLatencyProbe.Event;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.Operations;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.Position;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.StreamReport;
import java.util.List;
import java.util.Map;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.junit.jupiter.api.Test;

class BenchmarkAggregateLiveLatencyTest {
    private static final List<String> SOURCE = List.of(
            "0\t2\t1000\t-\t3\trecords\t{\"_data\":\"warm\"}\t1020",
            "0\t4\t2000\t-\t5\trecords\t{\"_data\":\"one\"}\t2030",
            "1\t4\t3000\t5\t7\trecords\t{\"_data\":\"two\"}\t3010");
    private static final StreamReport WARMUP = history(new Operations(1, 0, 0),
            position("warm", 1), position("warm", 1), new Event(0, 2, 1000));
    private static final StreamReport SCORED = history(new Operations(1, 1, 0),
            position("one", 2), position("two", 3), new Event(0, 4, 2000), new Event(1, 4, 3000));
    private static final Input INPUT = new Input(Map.of(1L, 2L), Map.of("0", List.of(2L, 10L),
            "1", List.of(1L, 2L)), 2, 1);

    @Test
    void measuresOneGroupFromItsFirstInputEvenWhenTheSinkCarriesTheLaterTime() {
        var result = replay(List.of("0/1/3\t1000\t1100", "0/2/10\t3000\t3500"), 4_000);
        assertEquals(List.of(new LiveLatencyEligibility.Sample("0/1", 1_500_000_000)), result.latencies());
        assertEquals(new BenchmarkAggregateLiveLatency.Evidence(2, 2, 1, 1, 1, 0, 0), result.evidence());
    }

    @Test
    void excludesCrossWindowAndLateGroupsFromSourceCoverageAndSamples() {
        var crossed = replay(List.of("0/2/10\t3000\t3500"), 4_000);
        assertEquals(new BenchmarkAggregateLiveLatency.Evidence(2, 0, 1, 0, 0, 1, 0), crossed.evidence());
        var late = replay(List.of("0/1/3\t1000\t1100", "0/2/10\t3000\t4100"), 4_000);
        assertEquals(new BenchmarkAggregateLiveLatency.Evidence(2, 0, 1, 0, 0, 0, 1), late.evidence());
    }

    @Test
    void rejectsRepeatedEarlyOrMissingConfirmations() {
        assertThrows(IllegalArgumentException.class, () -> replay(
                List.of("0/1/3\t1000\t1100", "0/2/10\t3000\t3500", "0/2/10\t3000\t3510"), 4_000));
        assertThrows(IllegalArgumentException.class, () -> replay(
                List.of("0/1/3\t1000\t1100", "0/2/10\t3000\t3005"), 4_000));
        assertThrows(IllegalArgumentException.class, () -> replay(List.of("0/1/3\t1000\t1100"), 4_000));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkAggregateLiveLatency.replay(
                new Input(INPUT.initialValues(), INPUT.finalGroups(), 2, 2), SOURCE,
                List.of("0/1/3\t1000\t1100", "0/2/10\t3000\t3500"),
                WARMUP, SCORED, 2_000, 4_000, 4_000));
    }

    @Test
    void rejectsAnOldAcknowledgedValueThatCanAlsoDescribeANewerGroup() {
        var events = List.of(
                "1\t2\t2000\t1\t2\trecords\t{\"_data\":\"a1\"}\t2010",
                "1\t2\t3000\t2\t3\trecords\t{\"_data\":\"b\"}\t3010",
                "1\t2\t4000\t3\t2\trecords\t{\"_data\":\"a2\"}\t4010",
                "1\t2\t5000\t2\t4\trecords\t{\"_data\":\"c\"}\t5010");
        var acknowledgements = List.of("0/1/2\t2000\t2050", "0/1/3\t3000\t3050",
                "0/1/2\t2000\t4050", "0/1/4\t5000\t5050");
        var warmup = history(new Operations(0, 0, 0), null, null);
        var measured = history(new Operations(0, 4, 0), position("a1", 2), position("c", 5),
                new Event(1, 2, 2000), new Event(1, 2, 3000), new Event(1, 2, 4000), new Event(1, 2, 5000));
        var input = new Input(Map.of(2L, 1L), Map.of("0", List.of(1L, 4L)), 2, 4);
        assertThrows(IllegalArgumentException.class, () -> BenchmarkAggregateLiveLatency.replay(
                input, events, acknowledgements, warmup, measured, 2_000, 6_000, 6_000));
    }

    private static BenchmarkAggregateLiveLatency.Samples replay(List<String> target, long drain) {
        return BenchmarkAggregateLiveLatency.replay(INPUT, SOURCE, target, WARMUP, SCORED, 2_000, 4_000, drain);
    }

    private static StreamReport history(Operations operations, Position first, Position last, Event... events) {
        var trace = java.util.Arrays.stream(events).map(e -> new Confirmation(e, 0)).toList();
        return new StreamReport(operations, operations, operations, null, first, last, null, events.length, 0,
                null, BenchmarkLatencyProbe.digest(trace), null);
    }

    private static Position position(String token, int second) {
        return new Position(BsonDocument.parse("{\"_data\":\"" + token + "\"}"), new BsonTimestamp(second, 1));
    }
}
