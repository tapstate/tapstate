package io.tapstate.e2e;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.tapstate.e2e.BenchmarkJoinDimensionLatency.Input;
import io.tapstate.e2e.BenchmarkJoinDimensionLatency.JoinedFact;
import io.tapstate.e2e.BenchmarkLatencyProbe.Confirmation;
import io.tapstate.e2e.BenchmarkLatencyProbe.Event;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.Operations;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.Position;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.StreamReport;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.junit.jupiter.api.Test;

class BenchmarkJoinDimensionLatencyTest {
    private static final Event WARM_DELETE = new Event(2, 8, 1_000);
    private static final Event UPDATE = new Event(1, 9, 2_000);
    private static final Event EMPTY = new Event(1, 11, 2_000);
    private static final Input FACTS = new Input(Map.of(
            30L, new JoinedFact(8, 100), 31L, new JoinedFact(9, 50), 32L, new JoinedFact(9, 50),
            33L, new JoinedFact(10, 60)), Map.of(
            31L, new JoinedFact(9, 75), 32L, new JoinedFact(9, 75), 33L, new JoinedFact(10, 60)));
    private static final List<String> SOURCE = List.of(
            "2\t8\t1000\t-\tdimensions\t{\"i\":1}\t1015",
            "1\t9\t2000\t75\tdimensions\t{\"i\":2}\t2030",
            "1\t11\t2000\t10\tdimensions\t{\"i\":3}\t2040");
    private static final String DELETE_ACK = "2\t30\t1000\t-\t-\t1100";
    private static final String FIRST_ACK = "0\t31\t2000\t9\t75\t2200";
    private static final String LAST_ACK = "0\t32\t2000\t9\t75\t2300";

    @Test
    void measuresFromTheDimensionSourceToItsLastRequiredFactConfirmation() {
        var result = correlate(List.of(DELETE_ACK, LAST_ACK, FIRST_ACK));
        assertEquals(1, result.expected());
        assertEquals(List.of(new LiveLatencyEligibility.Sample("1", 300_000_000)), result.samples());
        assertEquals(List.of(), correlate(List.of(DELETE_ACK, FIRST_ACK)).samples());
    }

    @Test
    void rejectsWrongMembersVersionsAndConfirmationsBeforeTheSourceRead() {
        assertThrows(IllegalArgumentException.class,
                () -> correlate(List.of(DELETE_ACK, FIRST_ACK, "0\t33\t2000\t9\t75\t2300")));
        assertThrows(IllegalArgumentException.class,
                () -> correlate(List.of(DELETE_ACK, FIRST_ACK, "0\t32\t2000\t9\t74\t2300")));
        assertThrows(IllegalArgumentException.class,
                () -> correlate(List.of(DELETE_ACK, FIRST_ACK, "0\t32\t2000\t9\t75\t2029")));
    }

    @Test
    void requiresEveryFactOfAnInsertedDimensionBeforeScoringItsGroup() {
        var warm = new Event(0, 8, 1_000);
        var late = new Event(0, 9, 2_000);
        var input = new Input(Map.of(), Map.of(
                30L, new JoinedFact(8, 100), 31L, new JoinedFact(9, 75), 32L, new JoinedFact(9, 75)),
                Map.of(30L, 8L, 31L, 9L, 32L, 9L, 33L, 10L));
        var source = List.of(
                "0\t8\t1000\t100\tdimensions\t{\"i\":1}\t1015",
                "0\t9\t2000\t75\tdimensions\t{\"i\":2}\t2030");
        var warmAck = "0\t30\t1000\t8\t100\t1100";
        var verified = BenchmarkJoinDimensionLatency.correlate(input, source, List.of(warmAck, FIRST_ACK, LAST_ACK),
                stream(1, warm), stream(2, late), 2_000, 3_000, 4_000);
        assertEquals(1, verified.expected());
        assertEquals(List.of(new LiveLatencyEligibility.Sample("1", 300_000_000)), verified.samples());
        var incomplete = BenchmarkJoinDimensionLatency.correlate(input, source, List.of(warmAck, FIRST_ACK),
                stream(1, warm), stream(2, late), 2_000, 3_000, 4_000);
        assertEquals(1, incomplete.expected());
        assertEquals(List.of(), incomplete.samples());
    }

    private static BenchmarkLatencyProbe.Correlation correlate(List<String> target) {
        return BenchmarkJoinDimensionLatency.correlate(FACTS, SOURCE, target,
                stream(1, WARM_DELETE), stream(2, UPDATE, EMPTY), 2_000, 3_000, 4_000);
    }

    private static StreamReport stream(int firstIndex, Event... events) {
        var entries = Arrays.stream(events).map(event -> new Confirmation(event, 0)).toList();
        int inserts = (int) entries.stream().filter(event -> event.event().operation() == 0).count();
        int updates = (int) entries.stream().filter(event -> event.event().operation() == 1).count();
        var counts = new Operations(inserts, updates, entries.size() - inserts - updates);
        int lastIndex = firstIndex + events.length - 1;
        var first = position(firstIndex, events[0]);
        var last = position(lastIndex, events[events.length - 1]);
        return new StreamReport(counts, counts, counts, null, first, last, null, events.length, 0, null,
                BenchmarkLatencyProbe.digest(entries), null);
    }

    private static Position position(int index, Event event) {
        return new Position(BsonDocument.parse("{\"i\":" + index + "}"),
                new BsonTimestamp((int) (event.epochMillis() / 1_000), index));
    }
}
