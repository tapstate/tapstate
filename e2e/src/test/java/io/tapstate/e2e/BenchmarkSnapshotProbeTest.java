package io.tapstate.e2e;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.bson.BsonDocument;
import org.junit.jupiter.api.Test;

class BenchmarkSnapshotProbeTest {
    private static final Set<Long> SOURCE_KEYS = Set.of(10L, 11L);

    @Test
    void takesTheLastConfirmedSourceKeyRegardlessOfCallbackOrder() {
        var reading = BenchmarkSnapshotProbe.verify(SOURCE_KEYS, List.of("10\t1020", "11\t1010"), 1000, 1100);
        assertEquals(20, reading.durationMillis());
        assertEquals(1020, reading.finalAckEpochMillis());
        assertEquals(2, reading.confirmed());
    }

    @Test
    void requiresEveryExpectedKeyExactlyOnceWithinTheWindow() {
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verify(
                SOURCE_KEYS, List.of("10\t1020"), 1000, 1100));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verify(
                SOURCE_KEYS, List.of("10\t1020", "10\t1020"), 1000, 1100));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verify(
                SOURCE_KEYS, List.of("10\t1020", "100\t1020"), 1000, 1100));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verify(
                SOURCE_KEYS, List.of("10\t999", "11\t1020"), 1000, 1100));
    }

    @Test
    void filteredTailCanFinishAfterTheFinalWrite() {
        var reading = BenchmarkSnapshotProbe.verifyFiltered(
                SOURCE_KEYS, List.of("10\t1010", "11\t1050"), List.of("10\t1030"), 1000, 1100);
        assertEquals(50, reading.durationMillis());
        assertEquals(1050, reading.finalReadEpochMillis());
        assertEquals(1030, reading.finalAckEpochMillis());
        assertEquals(1, reading.confirmed());
    }

    @Test
    void rejectsFilteredSnapshotWithMissingInputOrInvalidOutput() {
        var reads = List.of("10\t1010", "11\t1050");
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyFiltered(
                SOURCE_KEYS, List.of("10\t1010"), List.of("10\t1030"), 1000, 1100));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyFiltered(
                SOURCE_KEYS, reads, List.of("10\t1030", "11\t1060"), 1000, 1100));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyFiltered(
                SOURCE_KEYS, reads, List.of("10\t1005"), 1000, 1100));
    }

    @Test
    void identifiesExpandedWritesByParentAndElement() {
        var sources = List.of("10\t1010", "11\t1050");
        var outputs = Set.of("10/0", "10/1", "11/0");
        var reading = BenchmarkSnapshotProbe.verifyUnwind(SOURCE_KEYS, outputs, sources,
                List.of("10/0\t1020", "10/1\t1030", "11/0\t1065"), 1000, 1100);
        assertEquals(65, reading.durationMillis());
        assertEquals(1050, reading.finalReadEpochMillis());
        assertEquals(1065, reading.finalAckEpochMillis());
        assertEquals(3, reading.confirmed());
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyUnwind(
                SOURCE_KEYS, outputs, sources, List.of("10/0\t1020", "10/1\t1030", "11/2\t1065"), 1000, 1100));
    }

    @Test
    void requiresEachFinalAggregateValueAfterItsLastInput() {
        var sources = Set.of(10L, 11L, 12L);
        var groups = Map.of("0", BsonDocument.parse("{row_count: 2, total_value: 5}"),
                "1", BsonDocument.parse("{row_count: 1, total_value: 7}"));
        var reads = List.of("10/3\t1010", "11/7\t1020", "12/2\t1040");
        var writes = List.of("0/1/3\t1015", "1/1/7\t1030", "0/2/5\t1065");
        var reading = BenchmarkSnapshotProbe.verifyAggregate(sources, groups, 2, reads, writes, 1000, 1100);
        assertEquals(65, reading.durationMillis());
        assertEquals(3, reading.confirmed());
        assertEquals(2, reading.confirmedGroups());
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyAggregate(
                sources, groups, 2, reads, writes.subList(0, 2), 1000, 1100));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyAggregate(
                sources, groups, 2, reads, List.of("1/1/7\t1030", "0/2/5\t1039"), 1000, 1100));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyAggregate(
                sources, groups, 2, List.of("10/4\t1010", "11/7\t1020", "12/2\t1040"), writes, 1000, 1100));
    }

    @Test
    void joinConfirmsMatchedFactsAfterBothInputsAndCountsTheUnmatchedTail() {
        var sources = Set.of(1L, 10L, 11L);
        var rows = Map.of("10", BsonDocument.parse("{dimension_id: 1}"));
        var reads = List.of("10\t1010", "1\t1030", "11\t1050");
        var reading = BenchmarkSnapshotProbe.verifyJoin(sources, rows, reads, List.of("10\t1040"), 1000, 1100);
        assertEquals(50, reading.durationMillis());
        assertEquals(1040, reading.finalAckEpochMillis());
        assertEquals(1, reading.confirmed());
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyJoin(
                sources, rows, reads, List.of("10\t1020"), 1000, 1100));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyJoin(
                sources, rows, reads.subList(0, 2), List.of("10\t1040"), 1000, 1100));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyJoin(
                sources, rows, reads, List.of("11\t1060"), 1000, 1100));
    }

    @Test
    void requiresCompleteNestMembershipAfterEveryChildRead() {
        var sources = Set.of(10L, 11L, 12L);
        var roots = Map.of("10", BsonDocument.parse("{children: [{_id: 11}, {_id: 12}]}"));
        var reads = List.of("10\t1010", "11\t1020", "12\t1030");
        var writes = List.of("10/11\t1025", "10/11,12\t1040");
        var reading = BenchmarkSnapshotProbe.verifyNest(sources, roots, reads, writes, 1000, 1100);
        assertEquals(40, reading.durationMillis());
        assertEquals(2, reading.confirmed());
        assertEquals(1, reading.confirmedGroups());
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyNest(
                sources, roots, reads, List.of("10/11\t1025"), 1000, 1100));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyNest(
                sources, roots, reads, List.of("10/11,13\t1040"), 1000, 1100));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkSnapshotProbe.verifyNest(
                sources, roots, reads, List.of("10/11,12\t1029"), 1000, 1100));
    }
}
