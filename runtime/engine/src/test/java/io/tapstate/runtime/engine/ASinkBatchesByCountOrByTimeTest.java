package io.tapstate.runtime.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A sink writes a stream's rows in batches that close on count or on time: at most {@code max_records} rows,
 * gone as soon as they can be written when the wait is nothing, gone once the oldest has waited {@code
 * max_wait} otherwise - and never by sleeping. A batch holds one stream's rows, the streams take turns, and at
 * most one batch's worth waits in the sink across all of them.
 *
 * <p>A bound, and word that a chain got past positions with nothing to deliver, each wait for the rows taken in
 * before them to land - and only those: they neither cut a batch short, which would leave a wait that never
 * elapses in a pipeline whose source bounds every read, nor wait on rows taken in after them.
 */
class ASinkBatchesByCountOrByTimeTest {

    private static final ChainAxes AXES = ChainAxes.assign(List.of("orders", "lines"));
    private static final long WAIT_MILLIS = 50;

    private final AtomicLong nanos = new AtomicLong();

    @Test
    void withNoWaitEveryRowAlreadyThereGoesInOneBatch() throws Exception {
        RecordingWriter writer = new RecordingWriter();
        SinkProcessor sink = sink(writer, null, null, 1024, 0);

        sink.process(0, inbox(row("orders", 1), row("orders", 2), row("orders", 3)));

        assertThat(writer.batches).as("one call for the rows that were there, not one per row")
                .containsExactly(List.of(1, 2, 3));
    }

    @Test
    void withNoWaitTheRowsArrivingDuringAWriteGoTogetherAfterIt() throws Exception {
        ManualWriter writer = new ManualWriter();
        SinkProcessor sink = sink(writer, null, null, 1024, 0);

        sink.process(0, inbox(row("orders", 1)));
        sink.process(0, inbox(row("orders", 2), row("orders", 3), row("orders", 4)));
        assertThat(writer.batches).as("one write out at a time").containsExactly(List.of(1));

        writer.completeAll();
        sink.tryProcess();

        assertThat(writer.batches).containsExactly(List.of(1), List.of(2, 3, 4));
    }

    @Test
    void withAWaitTheRowsGoOnceTheOldestHasWaitedItOut() throws Exception {
        RecordingWriter writer = new RecordingWriter();
        SinkProcessor sink = sink(writer, null, null, 1024, WAIT_MILLIS);

        sink.process(0, inbox(row("orders", 1), row("orders", 2)));
        elapse(WAIT_MILLIS - 1);
        sink.tryProcess();
        assertThat(writer.batches).as("before the wait is up").isEmpty();

        elapse(1);
        sink.tryProcess();
        assertThat(writer.batches).containsExactly(List.of(1, 2));
    }

    @Test
    void aFullBatchGoesWithoutWaiting() throws Exception {
        RecordingWriter writer = new RecordingWriter();
        SinkProcessor sink = sink(writer, null, null, 3, WAIT_MILLIS);

        sink.process(0, inbox(row("orders", 1), row("orders", 2), row("orders", 3), row("orders", 4)));
        assertThat(writer.batches).as("full at once; the fourth waits").containsExactly(List.of(1, 2, 3));

        elapse(WAIT_MILLIS);
        sink.tryProcess();
        assertThat(writer.batches).containsExactly(List.of(1, 2, 3), List.of(4));
    }

    @Test
    void theEndOfInputSendsWhateverIsWaiting() throws Exception {
        RecordingWriter writer = new RecordingWriter();
        SinkProcessor sink = sink(writer, null, null, 1024, WAIT_MILLIS);

        sink.process(0, inbox(row("orders", 1)));

        assertThat(sink.complete()).as("done once the last rows are written, not before").isTrue();
        assertThat(writer.batches).containsExactly(List.of(1));
    }

    @Test
    void aWaitIsNeverSpentAsleep() throws Exception {
        RecordingWriter writer = new RecordingWriter();
        SinkProcessor sink = new SinkProcessor(writer, null, null, 1, 1024, FrontierGauge.none(),
                DeliveryGauge.none(), System::currentTimeMillis, null, true, null, TimeUnit.SECONDS.toMillis(30),
                System::nanoTime);
        sink.init(new TestOutbox(new int[] {}, 128), new TestProcessorContext());

        long started = System.nanoTime();
        sink.process(0, inbox(row("orders", 1)));
        sink.tryProcess();
        long tookMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);

        assertThat(tookMillis).as("a thirty-second wait held without holding the thread").isLessThan(5_000);
        assertThat(writer.batches).isEmpty();
    }

    @Test
    void aBatchHoldsOneStreamAndTheStreamsTakeTurns() throws Exception {
        ManualWriter writer = new ManualWriter();
        SinkProcessor sink = sink(writer, null, null, 4, 0);

        sink.process(0, inbox(row("hot", 1), row("hot", 2), row("cold", 1), row("hot", 3)));
        sink.process(0, inbox(row("hot", 4), row("hot", 5)));
        writer.completeAll();
        sink.tryProcess();
        writer.completeAll();
        sink.tryProcess();

        assertThat(writer.streams)
                .as("each batch one stream's rows; the quiet stream's turn comes before the busy one's next")
                .containsExactly("hot", "cold", "hot");
        assertThat(writer.batches).containsExactly(List.of(1, 2, 3), List.of(1), List.of(4, 5));
    }

    @Test
    void atMostOneBatchWaitsInTheSinkAndTheRestStaysUpstream() throws Exception {
        ManualWriter writer = new ManualWriter();
        SinkProcessor sink = sink(writer, null, null, 3, 0);
        TestInbox inbox = inbox();
        for (int id = 1; id <= 10; id++) {
            inbox.add(row(id % 2 == 0 ? "orders" : "lines", id));
        }

        sink.process(0, inbox);

        assertThat(writer.batches).as("the one write out").hasSize(1);
        assertThat(writer.batches.get(0).size() + inbox.size())
                .as("rows being written and rows left upstream: all but at most one batch's worth")
                .isGreaterThanOrEqualTo(10 - 3);
    }

    @Test
    void aBoundWaitsForTheRowsBeforeItAndForNoOthers() throws Exception {
        ManualWriter writer = new ManualWriter();
        RecordingAck ack = new RecordingAck();
        SinkProcessor sink = sink(writer, ack, new ContiguousPrefix(AXES), 1024, WAIT_MILLIS);

        sink.process(0, inbox(at("orders", 1)));
        sink.tryProcessWatermark(boundAt("orders", 1));
        assertThat(writer.batches).as("a bound does not cut the wait short").isEmpty();

        elapse(WAIT_MILLIS / 2);
        sink.process(0, inbox(at("lines", 1)));
        elapse(WAIT_MILLIS / 2);
        sink.tryProcess();
        assertThat(ack.calls).as("the row before the bound is still being written").isEmpty();

        writer.completeAll();
        sink.tryProcess();

        assertThat(ack.calls).as("landed as soon as the row before it did, while a later row still waits")
                .containsExactly("orders=o1");
        assertThat(writer.batches).containsExactly(List.of(1));
    }

    @Test
    void wordThatAChainGotPastPositionsWaitsForTheRowsBeforeIt() throws Exception {
        ManualWriter writer = new ManualWriter();
        RecordingAck ack = new RecordingAck();
        SinkProcessor sink = sink(writer, ack, new ContiguousPrefix(AXES), 1024, WAIT_MILLIS);

        sink.process(0, inbox(at("orders", 1),
                new SettledPositions(Map.of("orders", new ChainPosition(new SourceOrder(1, 2), "o2")))));
        elapse(WAIT_MILLIS);
        sink.tryProcess();
        assertThat(ack.calls).as("the row before the word is still being written").isEmpty();

        writer.completeAll();
        sink.tryProcess();

        assertThat(ack.calls).as("the word closes the row before it once that row has landed")
                .containsExactly("orders=o1");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aWriterMustConfirmTheMoveBeforeSubmittingOldKeyReuse(boolean singleWriter) throws Exception {
        var writer = new ManualWriter();
        var ack = new RecordingAck();
        var sink = sink(writer, ack, new ContiguousPrefix(AXES), 32, 20);
        var targets = Map.of("orders", new SinkTarget("orders", List.of("id"), singleWriter));
        if (singleWriter) sink.withSerialMatchFields("copy", targets);
        else sink.withNativeTargets(targets);
        var move = Envelope.update(2, "orders", Map.of("id", 1), Map.of("id", 2), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 2), "move"));
        var inbox = inbox(row("orders", 1), move, row("orders", 1));
        sink.process(0, inbox);
        elapse(20);
        sink.tryProcess();
        assertThat(writer.batches).containsExactly(List.of(1));
        writer.completeAll();
        sink.tryProcess();
        assertThat(writer.batches).containsExactly(List.of(1), List.of(2));
        writer.pending.getLast().complete(new WriteResult(0));
        assertThatThrownBy(sink::tryProcess).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(EngineError.KEY_MOVE_WRITE_UNCONFIRMED));
        assertThat(ack.calls).isEmpty();
        assertThat(writer.batches).hasSize(2);
    }

    @Test
    void ordinaryUpdatesAtANativeWriterStillShareABatch() throws Exception {
        var writer = new RecordingWriter();
        var sink = sink(writer, null, null, 3, 20)
                .withLaneCoordination()
                .withNativeTargets(Map.of("orders", new SinkTarget("orders", List.of("tenant", "id"))));
        var before = Map.<String, Object>of("tenant", "t", "id", 4, "value", 1);
        var after = Map.<String, Object>of("tenant", "t", "id", 4, "value", 2);
        sink.process(0, inbox(row("orders", 1), Envelope.update(2, "orders", before, after, null), row("orders", 3)));
        assertThat(writer.batches).containsExactly(List.of(1, 4, 3));
    }

    @Test
    void nonUniqueMatchFieldKeyChangesBatchNormallyWithoutQueuedMove() throws Exception {
        var writer = new RecordingWriter();
        var sink = sink(writer, null, null, 3, 20)
                .withNativeTargets(Map.of("orders",
                        new SinkTarget("orders", List.of("customer_id"), SinkTarget.MatchMode.NON_UNIQUE)));
        var before = Map.<String, Object>of("id", 4, "customer_id", 101);
        var after = Map.<String, Object>of("id", 4, "customer_id", 103);
        sink.process(0, inbox(row("orders", 1), Envelope.update(2, "orders", before, after, null), row("orders", 3)));
        assertThat(writer.batches).containsExactly(List.of(1, 4, 3));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void uncoordinatedUniqueMatchFieldKeyMoveIsolatesMoveBatchOnNativeAndSerialWriters(boolean singleWriter)
            throws Exception {
        var writer = new ManualWriter();
        var sink = sink(writer, null, null, 32, 20);
        var targets = Map.of("orders",
                new SinkTarget("orders", List.of("order_no"), SinkTarget.MatchMode.UNCOORDINATED_UNIQUE));
        if (singleWriter) sink.withSerialMatchFields("copy", targets);
        else sink.withNativeTargets(targets);
        var insertA = Envelope.insert(1, "orders", Map.of("id", 1, "order_no", "A"), null);
        var moveAToB = Envelope.update(2, "orders",
                Map.of("id", 1, "order_no", "A"), Map.of("id", 2, "order_no", "B"), null);
        var reuseA = Envelope.insert(3, "orders", Map.of("id", 3, "order_no", "A"), null);
        var otherStream = Envelope.insert(4, "other", Map.of("id", 4), null);
        var inbox = inbox(insertA, moveAToB, reuseA, otherStream);

        sink.process(0, inbox);
        elapse(20);
        sink.tryProcess();
        assertThat(writer.batches).containsExactly(List.of(1));

        writer.completeAll();
        sink.tryProcess();
        assertThat(writer.batches).containsExactly(List.of(1), List.of(2));

        writer.completeAll();
        sink.process(0, inbox);
        elapse(20);
        sink.tryProcess();
        assertThat(writer.batches).containsExactly(List.of(1), List.of(2), List.of(3));

        writer.completeAll();
        sink.tryProcess();
        assertThat(writer.batches).containsExactly(List.of(1), List.of(2), List.of(3), List.of(4));
    }

    @Test
    void aSingleWriterChecksEverySelectedRowBeforeWritingAndStillBatchesStableUpdates() throws Exception {
        var writer = new RecordingWriter();
        var sink = sink(writer, null, null, 3, 20).withSerialMatchFields("copy",
                Map.of("orders", new SinkTarget("archive", List.of("tenant", "id"), true)));
        var partial = Map.<String, Object>of("id", 4);
        var before = Map.<String, Object>of("tenant", "t", "id", 4);
        var after = Map.<String, Object>of("tenant", "t", "id", 4, "value", 2);
        for (var invalid : List.of(Envelope.read(1, "orders", partial, null), Envelope.insert(2, "orders", partial, null),
                Envelope.delete(3, "orders", partial, null), Envelope.update(4, "orders", partial, after, null),
                Envelope.update(5, "orders", before, partial, null))) {
            assertThatThrownBy(() -> sink.process(0, inbox(invalid)))
                    .isInstanceOfSatisfying(TapstateException.class, e -> {
                        assertThat(e.code()).isEqualTo(EngineError.ROUTING_KEY_MISSING);
                        assertThat(e.args()).containsEntry("node", "copy").containsEntry("columns", "tenant, id");
                    });
        }
        assertThat(writer.batches).isEmpty();
        var stable = Envelope.update(6, "orders", before, after, null);
        sink.process(0, inbox(stable, stable, stable));
        assertThat(writer.batches).containsExactly(List.of(4, 4, 4));
    }

    @Test
    void aWriterFenceFlushesPrecedingRowsAndWaitsForTheirAcceptance() throws Exception {
        var writer = new ManualWriter();
        var confirmed = new ArrayList<SinkLaneAcks.Ticket>();
        var sink = sink(writer, null, null, 32, 20)
                .withLaneCoordination().withLaneAcknowledgments(confirmed::addAll);
        var ticket = laneTicket(1);
        var input = inbox(row("orders", 1), row("orders", 2),
                new SinkLaneCommand.Fence("old", ticket), row("orders", 3));

        sink.process(0, input);

        assertThat(writer.batches).containsExactly(List.of(1, 2));
        assertThat(input.size()).isEqualTo(1);
        assertThat(confirmed).isEmpty();
        writer.pending.getFirst().complete(new WriteResult(2));
        sink.tryProcess();
        assertThat(confirmed).containsExactly(ticket);
        sink.process(0, input);
        assertThat(input.size()).isZero();
        assertThat(writer.batches).containsExactly(List.of(1, 2));
        elapse(20);
        sink.tryProcess();
        assertThat(writer.batches).containsExactly(List.of(1, 2), List.of(3));
    }

    @Test
    void aPartlyAcceptedPredecessorCannotConfirmAWriterFence() throws Exception {
        var writer = new ManualWriter();
        var confirmed = new ArrayList<SinkLaneAcks.Ticket>();
        var ack = new RecordingAck();
        var sink = sink(writer, ack, new ContiguousPrefix(AXES), 32, 20)
                .withLaneCoordination().withLaneAcknowledgments(confirmed::addAll);
        sink.process(0, inbox(at("orders", 1), at("orders", 2),
                new SinkLaneCommand.Fence("old", laneTicket(1))));
        writer.pending.getFirst().complete(new WriteResult(1));

        assertThatThrownBy(sink::tryProcess).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(EngineError.KEY_MOVE_WRITE_UNCONFIRMED));
        assertThat(confirmed).isEmpty();
        assertThat(ack.calls).isEmpty();
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = Op.class, names = {"INSERT", "DELETE"})
    void independentReservedRowsShareAWriteButRequireTheWholeReceipt(Op operation) throws Exception {
        for (boolean complete : List.of(false, true)) {
            var writer = new ManualWriter();
            var confirmed = new ArrayList<SinkLaneAcks.Ticket>();
            var ack = new RecordingAck();
            var sink = sink(writer, ack, new ContiguousPrefix(AXES), 2, 20)
                    .withNativeTargets(Map.of("orders", new SinkTarget("archive", List.of("id"), true)))
                    .withLaneCoordination().withLaneAcknowledgments(confirmed::addAll);
            var input = new TestInbox();
            for (int i = 1; i <= 3; i++) {
                var row = operation == Op.INSERT ? at("orders", i)
                        : Envelope.delete(i, "orders", Map.of("id", i), null)
                                .withPosition(new ChainPosition(new SourceOrder(1, i), "o" + i));
                input.add(new SinkLaneCommand.Move("lane" + i, row, laneTicket(i)));
            }
            sink.process(0, input);
            assertThat(writer.batches).containsExactly(List.of(1, 2));
            assertThat(confirmed).isEmpty();
            writer.pending.getFirst().complete(new WriteResult(complete ? 2 : 1));
            if (!complete) {
                assertThatThrownBy(sink::tryProcess).isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(EngineError.KEY_MOVE_WRITE_UNCONFIRMED));
                assertThat(confirmed).isEmpty();
                assertThat(ack.calls).isEmpty();
                continue;
            }
            sink.tryProcess();
            assertThat(confirmed).containsExactly(laneTicket(1), laneTicket(2));
            sink.process(0, input);
            writer.completeAll();
            assertThat(sink.complete()).isTrue();
            assertThat(writer.batches).containsExactly(List.of(1, 2), List.of(3));
            assertThat(confirmed).containsExactly(laneTicket(1), laneTicket(2), laneTicket(3));
        }
    }

    @Test
    void aReservationBatchStopsAtAWriterFenceAndAnActualKeyMove() throws Exception {
        var writer = new RecordingWriter();
        var confirmed = new ArrayList<SinkLaneAcks.Ticket>();
        var sink = sink(writer, null, null, 32, 20)
                .withNativeTargets(Map.of("orders", new SinkTarget("archive", List.of("id"), true)))
                .withLaneCoordination().withLaneAcknowledgments(confirmed::addAll);
        var otherRouter = new SinkLaneAcks.Ticket(laneTicket(1).member(), UUID.randomUUID(), 1);
        var changed = Envelope.update(5, "orders", Map.of("id", 5), Map.of("id", 6), null);
        var input = inbox(new SinkLaneCommand.Move("a", row("orders", 1), laneTicket(1)),
                new SinkLaneCommand.Move("b", row("orders", 2), laneTicket(2)),
                new SinkLaneCommand.Fence("c", laneTicket(3)),
                new SinkLaneCommand.Move("d", row("orders", 4), laneTicket(4)),
                new SinkLaneCommand.Move("e", changed, laneTicket(5)),
                new SinkLaneCommand.Move("f", row("orders", 7), laneTicket(6)),
                new SinkLaneCommand.Move("g", row("orders", 8), otherRouter));
        for (int i = 0; i < 7 && !input.isEmpty(); i++) sink.process(0, input);
        assertThat(input.isEmpty()).isTrue();
        assertThat(sink.complete()).isTrue();
        assertThat(writer.batches).containsExactly(List.of(1, 2), List.of(4), List.of(6), List.of(7), List.of(8));
        assertThat(confirmed).containsExactly(laneTicket(1), laneTicket(2), laneTicket(3),
                laneTicket(4), laneTicket(5), laneTicket(6), otherRouter);
    }

    @Test
    void aConfirmedLaneMoveKeepsIndependentCdcRowsInTheirOrdinaryBatch() throws Exception {
        var writer = new ManualWriter();
        var confirmed = new ArrayList<SinkLaneAcks.Ticket>();
        var sink = sink(writer, null, null, 32, 20)
                .withLaneCoordination().withLaneAcknowledgments(confirmed::addAll);
        var ticket = laneTicket(2);
        var move = Envelope.update(2, "orders", Map.of("id", 1), Map.of("id", 2), null);
        var left = Envelope.update(1, "orders", Map.of("id", 4), Map.of("id", 4), null);
        var right = Envelope.update(3, "orders", Map.of("id", 5), Map.of("id", 5), null);
        var input = inbox(left, new SinkLaneCommand.Move("new", move, ticket), right);

        sink.process(0, input);
        assertThat(writer.batches).containsExactly(List.of(2));
        assertThat(confirmed).isEmpty();
        writer.pending.getFirst().complete(new WriteResult(1));
        sink.tryProcess();
        assertThat(confirmed).containsExactly(ticket);
        sink.process(0, input);
        elapse(20);
        sink.tryProcess();
        assertThat(writer.batches).containsExactly(List.of(2), List.of(4, 5));
    }

    @Test
    void aCoordinatedMoveStillWaitsForAnEarlierSnapshotRowOnItsWriter() throws Exception {
        var writer = new ManualWriter();
        var sink = sink(writer, null, null, 32, 20)
                .withLaneCoordination().withLaneAcknowledgments(ignored -> {});
        var snapshot = Envelope.read(1, "orders", Map.of("id", 4), null);
        var move = Envelope.update(2, "orders", Map.of("id", 1), Map.of("id", 2), null);
        sink.process(0, inbox(snapshot, new SinkLaneCommand.Move("new", move, laneTicket(2))));
        assertThat(writer.batches).containsExactly(List.of(4));
        writer.completeAll();
        sink.tryProcess();
        assertThat(writer.batches).containsExactly(List.of(4), List.of(2));
    }

    @Test
    void aFailedOrUnconfirmedLaneMoveKeepsItsFollowerAndSourcePositionHeld() throws Exception {
        for (boolean disconnected : List.of(true, false)) {
            var writer = new ManualWriter();
            var confirmed = new ArrayList<SinkLaneAcks.Ticket>();
            var ack = new RecordingAck();
            var sink = sink(writer, ack, new ContiguousPrefix(AXES), 32, 20)
                    .withLaneCoordination().withLaneAcknowledgments(confirmed::addAll);
            var move = Envelope.update(2, "orders", Map.of("id", 1), Map.of("id", 2), null)
                    .withPosition(new ChainPosition(new SourceOrder(1, 2), "move"));
            var input = inbox(new SinkLaneCommand.Move("new", move, laneTicket(2)), row("orders", 1));
            sink.process(0, input);
            if (disconnected) {
                writer.pending.getFirst().completeExceptionally(new IllegalStateException("disconnected"));
                assertThatThrownBy(sink::tryProcess).hasMessage("disconnected");
            } else {
                writer.pending.getFirst().complete(new WriteResult(0));
                assertThatThrownBy(sink::tryProcess).isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(EngineError.KEY_MOVE_WRITE_UNCONFIRMED));
            }
            assertThat(confirmed).isEmpty();
            assertThat(ack.calls).isEmpty();
            assertThat(writer.batches).containsExactly(List.of(2));
        }
    }

    private static SinkLaneAcks.Ticket laneTicket(long sequence) {
        return new SinkLaneAcks.Ticket(new UUID(0, 1), new UUID(0, 2), sequence);
    }

    @Test
    void anIgnoredSchemaEventDoesNotMakeAConfirmedDataBatchLookPartial() throws Exception {
        var batches = new ArrayList<List<Envelope>>();
        var confirmed = new ArrayList<SinkLaneAcks.Ticket>();
        var writer = new SinkWriter() {
            @Override public CompletionStage<WriteResult> write(List<Envelope> records) {
                batches.add(List.copyOf(records));
                return CompletableFuture.completedFuture(new WriteResult(
                        records.stream().filter(row -> row.op() != Op.DDL).count()));
            }
            @Override public void close() {}
        };
        var sink = sink(writer, null, null, 32, 20)
                .withLaneCoordination().withLaneAcknowledgments(confirmed::addAll);
        var ticket = laneTicket(1);
        var input = inbox(row("orders", 1), Envelope.ddl(2, "orders", Map.of()),
                row("orders", 3), new SinkLaneCommand.Fence("old", ticket));

        sink.process(0, input);
        sink.tryProcess();

        assertThat(batches).hasSize(1);
        assertThat(batches.getFirst()).extracting(Envelope::op).containsExactly(Op.INSERT, Op.DDL, Op.INSERT);
        assertThat(confirmed).containsExactly(ticket);
    }

    private SinkProcessor sink(SinkWriter writer, SinkAck ack, SinkFrontier frontier, int maxRecords,
            long maxWaitMillis) throws Exception {
        SinkProcessor sink = new SinkProcessor(writer, ack, frontier, 1, maxRecords, FrontierGauge.none(),
                DeliveryGauge.none(), System::currentTimeMillis, null, true, null, maxWaitMillis, nanos::get);
        sink.init(new TestOutbox(new int[] {}, 128), new TestProcessorContext());
        return sink;
    }

    private void elapse(long millis) {
        nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
    }

    private static TestInbox inbox(Object... items) {
        TestInbox inbox = new TestInbox();
        inbox.addAll(List.of(items));
        return inbox;
    }

    private static Envelope row(String stream, int id) {
        return Envelope.insert(id, stream, Map.of("id", id), null);
    }

    /** A row of {@code chain}'s own stream at position {@code seq}, whose token spells the chain's initial. */
    private static Envelope at(String chain, int seq) {
        return Envelope.insert(seq, chain, Map.of("id", seq), null)
                .withPosition(new ChainPosition(new SourceOrder(1, seq), chain.charAt(0) + String.valueOf(seq)));
    }

    private static Watermark boundAt(String chain, int seq) {
        return new Watermark(FrontierOrders.pack(chain, new SourceOrder(1, seq)), AXES.axisOf(chain));
    }

    /** Records the ids of each batch it is handed, and settles at once. */
    private static final class RecordingWriter implements SinkWriter {
        private final List<List<Object>> batches = new ArrayList<>();

        @Override
        public CompletionStage<WriteResult> write(List<Envelope> records) {
            batches.add(records.stream().map(record -> record.after().get("id")).toList());
            return CompletableFuture.completedFuture(new WriteResult(records.size()));
        }

        @Override
        public void close() {
        }
    }

    /** Records each batch's ids and stream, and settles only when the test says so. */
    private static class ManualWriter implements SinkWriter {
        final List<List<Object>> batches = new ArrayList<>();
        private final List<String> streams = new ArrayList<>();
        final List<CompletableFuture<WriteResult>> pending = new ArrayList<>();

        @Override
        public CompletionStage<WriteResult> write(List<Envelope> records) {
            batches.add(records.stream().map(record ->
                    (record.op() == Op.DELETE ? record.before() : record.after()).get("id")).toList());
            streams.add(records.get(0).src());
            CompletableFuture<WriteResult> future = new CompletableFuture<>();
            pending.add(future);
            return future;
        }

        void completeAll() {
            for (int i = 0; i < pending.size(); i++) {
                pending.get(i).complete(new WriteResult(batches.get(i).size()));
            }
        }

        @Override
        public void close() {
        }
    }

    /** Records every position the sink advances a chain to, as {@code chain=token}. */
    private static final class RecordingAck implements SinkAck {
        private final List<String> calls = new ArrayList<>();

        @Override
        public void advance(String chain, ChainPosition position) {
            calls.add(chain + "=" + position.token());
        }
    }
}
