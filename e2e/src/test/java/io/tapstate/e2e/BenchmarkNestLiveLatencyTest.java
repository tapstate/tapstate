package io.tapstate.e2e;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.tapstate.e2e.BenchmarkLatencyProbe.Confirmation;
import io.tapstate.e2e.BenchmarkLatencyProbe.Event;
import io.tapstate.e2e.BenchmarkNestLiveLatency.CountBoundary;
import io.tapstate.e2e.BenchmarkNestLiveLatency.Counter;
import io.tapstate.e2e.BenchmarkNestLiveLatency.Input;
import io.tapstate.e2e.BenchmarkNestLiveLatency.TraceBoundary;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.Operations;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.Position;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.StreamReport;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonTimestamp;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BenchmarkNestLiveLatencyTest {
    private static final BsonDocument INITIAL = BsonDocument.parse(
            "{_id: 1, label: 'root', children: [{_id: 10, root_id: 1, value: 1}]}");
    private static final BsonDocument WARM = BsonDocument.parse(
            "{_id: 1, label: 'root', children: [{_id: 10, root_id: 1, value: 1}, {_id: 11, root_id: 1, value: 0}]}");
    private static final BsonDocument FINAL = BsonDocument.parse("""
            {_id: 1, label: 'root', children: [{_id: 10, root_id: 1, value: 2},
             {_id: 11, root_id: 1, value: 0}, {_id: 12, root_id: 1, value: 5}]}
            """);
    private static final List<String> SOURCE = List.of(
            "0\t11\t1000\t-\t{\"_id\":11,\"root_id\":1,\"value\":0}\tchildren\t{\"_data\":\"warm\"}\t1020",
            "1\t10\t2000\t{\"_id\":10,\"root_id\":1,\"value\":1}\t{\"_id\":10,\"root_id\":1,\"value\":2}"
                    + "\tchildren\t{\"_data\":\"one\"}\t2030",
            "0\t12\t3000\t-\t{\"_id\":12,\"root_id\":1,\"value\":5}\tchildren\t{\"_data\":\"two\"}\t3010");
    private static final StreamReport WARMUP = history(new Operations(1, 0, 0),
            position("warm", 1), position("warm", 1), new Event(0, 11, 1000));
    private static final StreamReport SCORED = history(new Operations(1, 1, 0),
            position("one", 2), position("two", 3), new Event(1, 10, 2000), new Event(0, 12, 3000));
    private static final Counter START = counter(500, 250);
    private static final Input INPUT = new Input(Map.of("1", INITIAL), Map.of("1", FINAL), START,
            new CountBoundary(counter(1120, 251), new TraceBoundary(1, 1100)),
            new CountBoundary(counter(3800, 252), new TraceBoundary(2, 3500)));

    @Test
    void countsOneCompleteRootFromItsFirstScoringChild() throws Exception {
        var samples = replay(INPUT, FINAL, 4_000);
        assertEquals(List.of(new LiveLatencyEligibility.Sample("1/1", 1_500_000_000)), samples.latencies());
        assertEquals(new BenchmarkNestLiveLatency.Evidence(2, 2, 1, 1, 1, 0, 0), samples.evidence());
    }

    @Test
    void indexesDistinctRootVersionsBeforeMatchingAcknowledgements() {
        var root = new BenchmarkNestLiveLatency.RootTimeline(INITIAL);
        int versions = 1_000;
        for (int index = 0; index < versions; index++) {
            root.addVersion(index, index, index, new CountedDocument(index));
        }
        CountedDocument.comparisons = 0;
        for (int index = 0; index < versions; index++) {
            var row = BsonDocument.parse("{_id:1,value:" + index + ",children:[]}");
            assertEquals(index, root.acknowledge(row, 2_000L + index));
        }
        assertEquals(versions, CountedDocument.comparisons);
    }

    @Test
    void matchesEquivalentBsonWidthsAndFieldOrderButPreservesArrayOrderAndDecimalType() {
        var root = new BenchmarkNestLiveLatency.RootTimeline(INITIAL);
        root.addVersion(0, 1_000, 1_010, BsonDocument.parse(
                "{_id:NumberLong(1),children:[{_id:10,root_id:1,value:NumberLong(2)}],label:'root'}"));
        var reordered = BsonDocument.parse("{label:'root',children:[{value:2.0,root_id:1,_id:10}],_id:1}");
        assertEquals(0, root.acknowledge(reordered, 1_020));
        var decimal = BsonDocument.parse("{label:'root',children:[{value:NumberDecimal('2'),root_id:1,_id:10}],_id:1}");
        assertThrows(IllegalArgumentException.class, () -> root.acknowledge(decimal, 1_030));
        root.addVersion(1, 2_000, 2_010, BsonDocument.parse("{_id:1,children:[1,2],label:'root'}"));
        assertThrows(IllegalArgumentException.class, () ->
                root.acknowledge(BsonDocument.parse("{_id:1,children:[2,1],label:'root'}"), 2_020));
    }

    @Test
    void keepsHistoricalCandidatesAndChecksReadTimeAndHashCollisions() {
        var root = new BenchmarkNestLiveLatency.RootTimeline(INITIAL);
        var first = BsonDocument.parse("{_id:1,children:[],label:'Aa'}");
        var collision = BsonDocument.parse("{_id:1,children:[],label:'BB'}");
        assertEquals(first.get("label").hashCode(), collision.get("label").hashCode());
        root.addVersion(0, 1_000, 1_010, first);
        root.addVersion(1, 2_000, 2_010, collision);
        root.addVersion(2, 3_000, 3_010, first);
        assertEquals(0, root.acknowledge(first, 1_020));
        assertThrows(IllegalArgumentException.class, () -> root.acknowledge(collision, 2_000));
        assertEquals(1, root.acknowledge(collision, 2_020));
        assertThrows(IllegalArgumentException.class, () -> root.acknowledge(first, 3_020));
    }

    private static final class CountedDocument extends BsonDocument {
        private static int comparisons;

        private CountedDocument(int version) {
            super("_id", new BsonInt32(1));
            put("value", new BsonInt32(version));
            put("children", new BsonArray());
        }

        @Override
        public Set<String> keySet() {
            comparisons++;
            return super.keySet();
        }
    }

    @Test
    void waitsForTheReadinessWriteBeforeTakingTheWarmupCounterBaseline() {
        var older = counter(900, 7645);
        var fresh = counter(1050, 7646);
        var observations = List.of(older, fresh).iterator();
        var entry = new BsonDocument("timeout_seconds", new BsonInt32(5));
        var initial = BenchmarkRunIT.awaitInitialNestCounter(entry, Instant.ofEpochMilli(1000), observations::next);
        var warmup = counter(32_000, 8246);
        var trace = new TraceBoundary(600, 31_900);
        assertEquals(fresh, initial);
        assertFalse(warmup.matches(older, trace));
        assertTrue(warmup.matches(initial, trace));
    }

    @Test
    void requiresFreshMatchingCountsInTheSameGenerationAtBothBoundaries() {
        var trace = new TraceBoundary(2, 3500);
        assertFalse(counter(3450, 252).matches(START, trace));
        assertFalse(counter(3750, 251).matches(START, trace));
        assertFalse(new Counter(Instant.ofEpochMilli(10), Instant.ofEpochMilli(3800), 252).matches(START, trace));
        assertTrue(counter(3800, 252).matches(START, trace));
        var staleWarm = new Input(INPUT.initial(), INPUT.finalRoots(), START,
                new CountBoundary(counter(1099, 251), new TraceBoundary(1, 1100)), INPUT.drain());
        assertThrows(IllegalArgumentException.class, () -> replay(staleWarm, FINAL, 4_000));
    }

    @Test
    void rejectsAStaleRootWithTheSameChildKeysAndExcludesLateGroups() throws Exception {
        var stale = FINAL.clone();
        stale.getArray("children").get(0).asDocument().put("value", new org.bson.BsonInt32(1));
        assertThrows(IllegalArgumentException.class, () -> replay(INPUT, stale, 4_000));
        var late = replay(INPUT, FINAL, 3400);
        assertEquals(new BenchmarkNestLiveLatency.Evidence(2, 0, 1, 0, 0, 0, 1), late.evidence());
    }

    @Test
    void excludesAGroupThatStartsInWarmupAndFinishesInTheScoringWindow() throws Exception {
        var crossed = new Input(INPUT.initial(), INPUT.finalRoots(), START,
                new CountBoundary(counter(1200, 250), new TraceBoundary(0, 0)),
                new CountBoundary(counter(3800, 251), new TraceBoundary(1, 3500)));
        try (var target = new BufferedReader(new StringReader(FINAL.toJson() + "\t3500\n"))) {
            var result = BenchmarkNestLiveLatency.replay(crossed, SOURCE, target, WARMUP, SCORED, 2_000, 4_000, 4_000);
            assertEquals(new BenchmarkNestLiveLatency.Evidence(2, 0, 1, 0, 0, 1, 0), result.evidence());
            assertTrue(result.latencies().isEmpty());
        }
    }

    @Test
    void waitsForACompleteLastLineWhenTheTargetIsStillAppending(@TempDir Path folder) throws Exception {
        Path trace = folder.resolve("roots.tsv");
        Files.writeString(trace, WARM.toJson() + "\t1100\n{");
        assertThrows(IOException.class, () -> BenchmarkNestLiveLatency.traceBoundary(trace));
        Files.writeString(trace, WARM.toJson() + "\t1100\n" + FINAL.toJson() + "\t350");
        assertThrows(IOException.class, () -> BenchmarkNestLiveLatency.traceBoundary(trace));
        Files.writeString(trace, WARM.toJson() + "\t1100\n" + FINAL.toJson() + "\t3500\n");
        assertEquals(new TraceBoundary(2, 3500), BenchmarkNestLiveLatency.traceBoundary(trace));
    }

    private static BenchmarkNestLiveLatency.Samples replay(Input input, BsonDocument row, long drain) throws Exception {
        String rawTarget = WARM.toJson() + "\t1100\n" + row.toJson() + "\t3500\n";
        try (var target = new BufferedReader(new StringReader(rawTarget))) {
            return BenchmarkNestLiveLatency.replay(input, SOURCE, target, WARMUP, SCORED, 2_000, 4_000, drain);
        }
    }

    private static Counter counter(long time, long rows) {
        return new Counter(Instant.EPOCH, Instant.ofEpochMilli(time), rows);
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
