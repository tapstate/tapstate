package io.tapstate.e2e;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.tapstate.e2e.BenchmarkBacklogProbe.OutputConfirmation;
import io.tapstate.e2e.BenchmarkBacklogProbe.OutputIdentity;
import io.tapstate.e2e.BenchmarkBacklogProbe.SourceRecord;
import io.tapstate.e2e.BenchmarkLatencyProbe.Confirmation;
import io.tapstate.e2e.BenchmarkLatencyProbe.Event;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.Operations;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.PhaseReport;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.Position;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.StreamReport;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.junit.jupiter.api.Test;

class BenchmarkBacklogProbeTest {
    private static final SourceRecord LEFT = record("left", 5, "left-tail", 2_003);
    private static final SourceRecord RIGHT = record("right", 9, "right-tail", 2_010);
    private static final Confirmation LEFT_ACK = new Confirmation(LEFT.event(), 2_018);
    private static final Confirmation RIGHT_ACK = new Confirmation(RIGHT.event(), 2_015);

    @Test
    void stopsAtTheLastAcknowledgementEvenWhenItsSourceTailWasReadFirst() {
        var result = BenchmarkBacklogProbe.verify(batch(), List.of(LEFT, RIGHT), List.of(RIGHT_ACK, LEFT_ACK),
                2_000, 2_100, event -> true);
        assertEquals(18, result.durationMillis());
        assertEquals(2, result.confirmedWrites());
        assertEquals(LEFT.token(), result.sourceTails().get("left").token());
        assertEquals(2_010, result.sourceTails().get("right").readEpochMillis());
    }

    @Test
    void rejectsASameTimestampOutsideTokenAndAnyMissingInputOrAcknowledgement() {
        var outside = record("right", 9, "outside-batch", 2_010);
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verify(batch(),
                List.of(LEFT, outside), List.of(LEFT_ACK, RIGHT_ACK), 2_000, 2_100, event -> true));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verify(batch(),
                List.of(LEFT), List.of(LEFT_ACK), 2_000, 2_100, event -> true));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verify(batch(),
                List.of(LEFT, RIGHT), List.of(LEFT_ACK), 2_000, 2_100, event -> true));
        var early = new Confirmation(RIGHT.event(), 2_009);
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verify(batch(),
                List.of(LEFT, RIGHT), List.of(LEFT_ACK, early), 2_000, 2_100, event -> true));
    }

    @Test
    void usesALaterFilteredSourceTailAndRejectsUnexpectedOutput() {
        var filtered = new SourceRecord(LEFT.stream(), LEFT.event(), LEFT.token(), 2_020);
        var result = BenchmarkBacklogProbe.verify(batch(), List.of(RIGHT, filtered), List.of(RIGHT_ACK),
                2_000, 2_100, RIGHT.event()::equals);
        assertEquals(20, result.durationMillis());
        assertEquals(2, result.sourceEvents());
        assertEquals(1, result.confirmedWrites());
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verify(batch(),
                List.of(RIGHT, filtered), List.of(RIGHT_ACK, new Confirmation(LEFT.event(), 2_025)),
                2_000, 2_100, RIGHT.event()::equals));
    }

    @Test
    void joinRequiresBothUpsertsWhenInsertAndUpdateShareOneSourceClockTick() {
        var update = new SourceRecord(LEFT.stream(), new Event(1, LEFT.event().key(), LEFT.event().epochMillis()),
                new BsonDocument("_data", new BsonString("update-tail")), 2_010);
        var operations = new Operations(1, 1, 0);
        var first = new Position(LEFT.token(), new BsonTimestamp(1, 1));
        var last = new Position(update.token(), new BsonTimestamp(1, 2));
        var clockSequence = BenchmarkLatencyProbe.digest(List.of(new Confirmation(LEFT.event(), 0),
                new Confirmation(update.event(), 0)));
        var stream = new StreamReport(operations, operations, operations, null, first, last, null, 2, 0,
                null, clockSequence, null);
        var batch = new PhaseReport("fixed", null, null, 0, 0, null, null, null, false, 0, 0, null,
                Map.of(LEFT.stream(), stream), true);
        var reads = List.of(LEFT, update);
        var secondAck = new Confirmation(LEFT.event(), 2_019);
        var result = BenchmarkBacklogProbe.verify(batch, reads, List.of(secondAck, LEFT_ACK), 2_000, 2_100,
                event -> true, BenchmarkBacklogProbe::joinOutputIdentity);
        assertEquals(19, result.durationMillis());
        assertEquals(2, result.confirmedWrites());
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verify(batch, reads,
                List.of(secondAck), 2_000, 2_100, event -> true, BenchmarkBacklogProbe::joinOutputIdentity));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verify(batch, reads,
                List.of(new Confirmation(LEFT.event(), 2_008), new Confirmation(LEFT.event(), 2_009)),
                2_000, 2_100, event -> true, BenchmarkBacklogProbe::joinOutputIdentity));
    }

    @Test
    void joinRekeyRequiresBothUpsertDeliveriesForEachFact() {
        var records = List.of(LEFT, RIGHT);
        var secondLeft = new Confirmation(LEFT.event(), 2_023);
        var secondRight = new Confirmation(RIGHT.event(), 2_025);
        var confirmed = BenchmarkBacklogProbe.rekeyConfirmations(List.of(LEFT_ACK, RIGHT_ACK, secondLeft, secondRight));
        var result = BenchmarkBacklogProbe.verifyOutputs(batch(), records, confirmed, 2_000, 2_100,
                event -> true, BenchmarkBacklogProbe::joinOutputIdentity, 2);
        assertEquals(25, result.durationMillis());
        assertEquals(4, result.confirmedWrites());
        var wrong = BenchmarkBacklogProbe.rekeyConfirmations(List.of(LEFT_ACK, RIGHT_ACK, secondLeft, secondLeft));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verifyOutputs(batch(), records,
                wrong, 2_000, 2_100, event -> true, BenchmarkBacklogProbe::joinOutputIdentity, 2));
    }

    @Test
    void unwindRequiresEachExpandedMemberEvenWhenTheConfirmationCountMatches() {
        var acknowledgements = new ArrayList<OutputConfirmation>();
        for (SourceRecord record : List.of(LEFT, RIGHT)) {
            for (int element = 0; element < 4; element++) {
                acknowledgements.add(new OutputConfirmation(new OutputIdentity(record.event(), element), 2_020 + element));
            }
        }
        var reading = BenchmarkBacklogProbe.verifyOutputs(batch(), List.of(LEFT, RIGHT), acknowledgements,
                2_000, 2_100, event -> true, event -> event, 4);
        assertEquals(8, reading.confirmedWrites());
        assertEquals(23, reading.durationMillis());
        acknowledgements.set(1, acknowledgements.getFirst());
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verifyOutputs(
                batch(), List.of(LEFT, RIGHT), acknowledgements, 2_000, 2_100, event -> true, event -> event, 4));
    }

    @Test
    void aggregateRequiresItsFinalGroupValueAfterTheGroupSourceTail() {
        var expected = Map.of("5", BsonDocument.parse("{row_count: 2, total_value: 15}"),
                "1", BsonDocument.parse("{row_count: 1, total_value: 8}"));
        var records = List.of(LEFT, RIGHT);
        var reading = BenchmarkBacklogProbe.verifyAggregate(batch(), records,
                List.of("5/1/9\t2004", "1/1/8\t2011", "5/2/15\t2019"), 2_000, 2_100, 8, expected);
        assertEquals(19, reading.durationMillis());
        assertEquals(3, reading.confirmedWrites());
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verifyAggregate(
                batch(), records, List.of("5/2/15\t2019", "1/1/8\t2009"), 2_000, 2_100, 8, expected));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verifyAggregate(
                batch(), records, List.of("5/2/15\t2019", "1/1/8\t2011", "1/1/7\t2020"), 2_000, 2_100, 8, expected));
    }

    @Test
    void nestRequiresUpdatedChildValuesInTheLastAcknowledgedRoot() {
        BsonDocument old = BsonDocument.parse("{_id: 10, children: [{_id: 5, value: 1}, {_id: 9, value: 2}]}");
        BsonDocument expected = BsonDocument.parse("{_id: 10, children: [{_id: 5, value: 3}, {_id: 9, value: 4}]}");
        var initial = Map.of("10", old);
        var drained = Map.of("10", expected);
        var reads = List.of(LEFT, RIGHT);
        var reading = BenchmarkBacklogProbe.verifyNest(batch(), reads,
                List.of(old.toJson() + "\t2007", expected.toJson() + "\t2020"), 2_000, 2_100, initial, drained);
        assertEquals(20, reading.durationMillis());
        assertEquals(2, reading.confirmedWrites());
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verifyNest(batch(), reads,
                List.of(expected.toJson() + "\t2009"), 2_000, 2_100, initial, drained));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkBacklogProbe.verifyNest(batch(), reads,
                List.of(expected.toJson() + "\t2020", old.toJson() + "\t2021"), 2_000, 2_100, initial, drained));
    }

    private static SourceRecord record(String stream, long key, String token, long readMillis) {
        return new SourceRecord(stream, new Event(0, key, 1_000),
                new BsonDocument("_data", new BsonString(token)), readMillis);
    }

    private static PhaseReport batch() {
        return new PhaseReport("fixed", null, null, 0, 0, null, null, null, false, 0, 0, null,
                Map.of("left", stream(LEFT), "right", stream(RIGHT)), true);
    }

    private static StreamReport stream(SourceRecord record) {
        var count = new Operations(1, 0, 0);
        var endpoint = new Position(record.token(), new BsonTimestamp(1, 1));
        return new StreamReport(count, count, count, null, endpoint, endpoint, null, 1, 0,
                null, BenchmarkLatencyProbe.digest(List.of(new Confirmation(record.event(), 0))), null);
    }
}
