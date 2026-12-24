package io.tapstate.runtime.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.internal.metrics.*;
import com.hazelcast.internal.metrics.impl.MetricDescriptorImpl;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.core.lifecycle.HistogramBounds;
import io.tapstate.core.lifecycle.HistogramValue;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Where rows delivered to a target are counted, and where they are not. The boundary is the whole of what
 * these cover: the same rows counted when the writer is handed them and counted when the write is known to
 * have succeeded give different numbers, and both readings look equally plausible on a healthy run. They
 * come apart exactly when somebody is looking — while writes are piling up unacknowledged, or after one
 * failed — which is why the boundary is written down rather than left to whoever wires the counter.
 *
 * <p>What those rows weighed is held to the same boundary in the same cases, because it is one account
 * taken in one place: the payload is weighed while the batch is formed and applied when the write is known
 * to have succeeded, so a failed write leaves no weight behind any more than it leaves a count. Asserting
 * it beside the count is what keeps the two from being wired to different sets of writes.
 *
 * <p>The recency reading is here for the same reason. What the sink reports is the newest event time it
 * has settled, never how far behind that is: the distance keeps growing while nothing arrives, so a
 * distance worked out here would be frozen at the last settle and would read as healthy for exactly as
 * long as a pipeline stayed stalled.
 */
class WhatReachedTheTargetIsCountedWhereItLandedTest {

    @Test
    void counts_nothing_until_the_write_settles() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        ManualWriter writer = new ManualWriter();
        SinkProcessor processor = init(writer, delivery);

        TestInbox inbox = new TestInbox();
        inbox.addAll(List.of(row("orders", 1L), row("orders", 2L)));
        processor.process(0, inbox);

        // Handed to the writer and not yet written. A count taken here runs ahead of the target by
        // whatever is in flight, and the write can still fail.
        assertThat(delivery.rows).isEmpty();
        assertThat(delivery.bytes).isEmpty();

        writer.completeAll();
        drain(processor);

        assertThat(delivery.latestRows()).isEqualTo(Map.of("orders", Map.of("i", 2L)));
        // Two rows of {id: <number>} at ten bytes each: two for the field's name, eight for the number.
        assertThat(delivery.latestBytes()).isEqualTo(Map.of("orders", 20L));
    }

    @ParameterizedTest(name = "written={0}, acknowledgedRows={1}")
    @CsvSource({"0, 0", "1, 1", "2, 2", "0, 2"})
    void insert_delivery_count_respects_the_writer_receipt(long written, long acknowledgedRows) throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        ManualWriter writer = new ManualWriter();
        SinkProcessor processor = init(writer, delivery);
        TestInbox inbox = new TestInbox();
        inbox.addAll(List.of(row("orders", 1L), row("orders", 2L)));
        processor.process(0, inbox);
        assertThat(writer.pending.values()).containsExactly(2);

        writer.completeNext(new WriteResult(written, acknowledgedRows));
        try {
            drain(processor);
        } catch (TapstateException rejection) {
            assertThat(acknowledgedRows).as("rejected receipt for a two-row batch").isLessThan(2);
            assertThat(delivery.rows).isEmpty();
            return;
        }

        Map<String, Map<String, Long>> reported = delivery.rows.isEmpty() ? Map.of() : delivery.latestRows();
        long insertCount = reported.getOrDefault("orders", Map.of()).getOrDefault("i", 0L);
        assertThat(insertCount).as("delivered INSERTs for %s acknowledged rows", acknowledgedRows)
                .isEqualTo(acknowledgedRows);
    }

    @Test
    void measures_cdc_output_at_confirmation_without_counting_snapshot_or_synthetic_rows() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        ManualWriter writer = new ManualWriter();
        long now = 1_700_000_000_000L;
        SinkProcessor processor = init(writer, delivery, () -> now);
        ChainPosition change = new ChainPosition(new SourceOrder(1, 13), "change");
        ChainPosition snapshot = new ChainPosition(SourceOrder.snapshotRow(1), null);
        TestInbox inbox = new TestInbox();
        inbox.addAll(List.of(
                row("orders", now - 300).withPosition(change),
                update("orders", now - 600).withPosition(change),
                row("orders", now - 800).withPosition(snapshot),
                row("orders", now - 1_200).withPositions(Map.of("orders", change, "customers", snapshot)),
                row("orders", now - 1_600),
                row("orders", now - 1_700).withPositions(Map.of("orders", change,
                        "customers", new ChainPosition(new SourceOrder(1, 22), "other-change"))),
                delete("orders", now + 10).withPosition(change)));
        processor.process(0, inbox);
        assertThat(delivery.cdc).isEmpty();

        writer.completeAll();
        drain(processor);

        assertThat(delivery.cdc.getLast()).isEqualTo(new CdcDeliveryTotals(2, 900));
        assertThat(delivery.latestDurations().get("orders").count()).isEqualTo(7);
    }

    @Test
    void cdc_duration_stops_when_the_writer_acknowledges_the_batch() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        ManualWriter writer = new ManualWriter();
        long[] now = {1_700_000_000_000L};
        SinkProcessor processor = init(writer, delivery, () -> now[0]);
        ChainPosition change = new ChainPosition(new SourceOrder(1, 13), "change");
        TestInbox inbox = new TestInbox();
        inbox.add(row("orders", now[0] - 100).withPosition(change));
        processor.process(0, inbox);

        now[0] += 2_000;
        writer.completeAll();
        now[0] += 5_000;
        drain(processor);

        assertThat(delivery.cdc).containsExactly(new CdcDeliveryTotals(1, 2_100));
    }

    @Test
    void measures_acknowledged_no_op_rows_in_a_batch_with_ignored_ddl() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        ManualWriter writer = new ManualWriter();
        long now = 1_700_000_000_000L;
        SinkProcessor processor = init(writer, delivery, () -> now);
        ChainPosition change = new ChainPosition(new SourceOrder(1, 13), "change");
        TestInbox inbox = new TestInbox();
        inbox.addAll(List.of(
                update("orders", now - 300).withPosition(change),
                Envelope.ddl(now - 500, "orders", Map.of()).withPosition(change),
                delete("orders", now - 600).withPosition(change)));
        processor.process(0, inbox);
        writer.completeNext(new WriteResult(0, 2));
        drain(processor);

        assertThat(delivery.cdc).containsExactly(new CdcDeliveryTotals(2, 900));
    }

    @Test
    void a_partial_receipt_fails_before_publishing_any_delivery_sample() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        ManualWriter writer = new ManualWriter();
        long now = 1_700_000_000_000L;
        SinkProcessor processor = init(writer, delivery, () -> now);
        ChainPosition change = new ChainPosition(new SourceOrder(1, 13), "change");
        TestInbox inbox = new TestInbox();
        inbox.addAll(List.of(row("orders", now - 300).withPosition(change),
                update("orders", now - 600).withPosition(change)));
        processor.process(0, inbox);
        writer.completeNext(new WriteResult(2, 1));
        assertThatThrownBy(processor::tryProcess).isInstanceOfSatisfying(TapstateException.class, failure -> {
            assertThat(failure.code()).isEqualTo(EngineError.SINK_WRITE_UNCONFIRMED);
            assertThat(failure.args()).containsEntry("expected", 2).containsEntry("accepted", 1L);
        });
        assertThat(delivery.rows).isEmpty();
        assertThat(delivery.bytes).isEmpty();
        assertThat(delivery.eventTimes).isEmpty();
        assertThat(delivery.durations).isEmpty();
        assertThat(delivery.cdc).isEmpty();
    }

    /**
     * What is waiting in a writer is reported beside what settled: the rows taken in and not yet handed to the
     * writer, by the stream they came on, and the rows handed to it whose writes have not settled, by the table
     * they go to. Each reading replaces the last, and what has settled is no longer in either.
     */
    @Test
    void what_is_waiting_is_reported_by_stream_and_by_table_until_it_settles() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        ManualWriter writer = new ManualWriter();
        SinkProcessor processor = init(writer, delivery);

        TestInbox inbox = new TestInbox();
        inbox.addAll(List.of(row("orders", 1L), row("orders", 2L), row("customers", 3L)));
        processor.process(0, inbox);

        // One write at a time: the orders went to the writer, and the customer waits its turn.
        assertThat(delivery.latestQueued()).isEqualTo(Map.of("customers", 1L));
        assertThat(delivery.latestInFlight()).isEqualTo(Map.of("orders", 2L));

        writer.completeAll();
        processor.tryProcess();

        assertThat(delivery.latestQueued()).isEmpty();
        assertThat(delivery.latestInFlight()).isEqualTo(Map.of("customers", 1L));

        writer.completeAll();
        drain(processor);

        assertThat(delivery.latestQueued()).isEmpty();
        assertThat(delivery.latestInFlight()).isEmpty();
    }

    @Test
    void counts_nothing_for_a_write_that_failed() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        RuntimeException boom = new IllegalStateException("target refused the batch");
        SinkProcessor processor = init(new FailingWriter(boom), delivery);

        TestInbox inbox = new TestInbox();
        inbox.addAll(List.of(row("orders", 1L)));
        processor.process(0, inbox);

        assertThatThrownBy(processor::complete).isSameAs(boom);

        // The rows never reached the target, so nothing counted them. Counting on hand-off would have
        // reported them delivered, and a pipeline whose every write fails would read as one moving data.
        assertThat(delivery.rows).isEmpty();
        assertThat(delivery.bytes).isEmpty();
        assertThat(delivery.eventTimes).isEmpty();
        assertThat(delivery.durations).isEmpty();
    }

    @Test
    void breaks_the_count_out_by_table_and_by_the_source_operation() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        SinkProcessor processor = init(new ImmediateWriter(), delivery);

        TestInbox inbox = new TestInbox();
        inbox.addAll(List.of(row("orders", 1L), update("orders", 2L), row("items", 3L),
                delete("items", 4L), delete("items", 5L)));
        processor.process(0, inbox);
        drain(processor);

        assertThat(delivery.latestRows()).isEqualTo(Map.of(
                "orders", Map.of("i", 1L, "u", 1L),
                "items", Map.of("i", 1L, "d", 2L)));
        // The weight is broken out by table alone: one insert at ten and one update at twenty, since an
        // update carries both halves of its row and both of them crossed. items: three rows at ten each.
        assertThat(delivery.latestBytes()).isEqualTo(Map.of("orders", 30L, "items", 30L));
    }

    @Test
    void keeps_a_running_total_across_batches() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        SinkProcessor processor = init(new ImmediateWriter(), delivery);

        pump(processor, row("orders", 1L));
        pump(processor, row("orders", 2L), row("orders", 3L));

        // Cumulative rather than per-batch: a rate over any window the reader chooses is a subtraction of
        // two totals, and a delta only ever answers for the window whoever published it happened to pick.
        assertThat(delivery.latestRows()).isEqualTo(Map.of("orders", Map.of("i", 3L)));
        assertThat(delivery.latestBytes()).isEqualTo(Map.of("orders", 30L));
    }

    @Test
    void buckets_each_settled_rows_age_at_the_moment_its_write_was_confirmed() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        long now = 1_700_000_000_000L;
        SinkProcessor processor = init(new ImmediateWriter(), delivery, () -> now);

        // One row stamped three tenths of a second before it settles, one three seconds before.
        pump(processor, row("orders", now - 300L), row("orders", now - 3_000L));

        HistogramValue orders = delivery.latestDurations().get("orders");
        assertThat(orders.count()).isEqualTo(2L);
        assertThat(orders.sum()).isEqualTo(3.3);
        assertThat(orders.bounds()).isEqualTo(HistogramBounds.RECORD_DELIVERY_DURATION.bounds());
        // 0.3 s falls in the bucket bounded by 0.5 s and 3 s in the one bounded by 5 s; nothing elsewhere.
        assertThat(orders.bucketCounts().get(5)).isEqualTo(1L);
        assertThat(orders.bucketCounts().get(8)).isEqualTo(1L);
        assertThat(orders.bucketCounts().stream().mapToLong(Long::longValue).sum()).isEqualTo(2L);
    }

    @Test
    void a_row_exactly_on_a_bound_lands_in_the_bucket_that_bound_closes() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        long now = 1_700_000_000_000L;
        SinkProcessor processor = init(new ImmediateWriter(), delivery, () -> now);

        // Half a second exactly: the bound is an upper bound and inclusive, the way every consumer of an
        // explicit-bucket distribution reads one. Counted above it, the same row would move a bucket
        // between two readers who agree on the bounds.
        pump(processor, row("orders", now - 500L));

        HistogramValue orders = delivery.latestDurations().get("orders");
        assertThat(orders.bucketCounts().get(5)).isEqualTo(1L);
        assertThat(orders.bucketCounts().get(6)).isEqualTo(0L);
    }

    @Test
    void measures_a_row_against_the_moment_it_settled_not_the_moment_it_was_handed_over() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        ManualWriter writer = new ManualWriter();
        long[] now = {1_700_000_000_000L};
        SinkProcessor processor = init(writer, delivery, () -> now[0]);

        TestInbox inbox = new TestInbox();
        inbox.addAll(List.of(row("orders", now[0] - 100L)));
        processor.process(0, inbox);
        // The write sits at the target for two seconds before it is confirmed. That wait is part of how
        // long the row took to be delivered: a duration taken on hand-off would report a slow target as
        // a fast one, on exactly the occasion anybody is looking.
        now[0] += 2_000L;
        writer.completeAll();
        drain(processor);

        HistogramValue orders = delivery.latestDurations().get("orders");
        assertThat(orders.sum()).isEqualTo(2.1);
        assertThat(orders.bucketCounts().get(7)).isEqualTo(1L);
    }

    @Test
    void keeps_a_running_distribution_across_batches_and_apart_per_table() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        long now = 1_700_000_000_000L;
        SinkProcessor processor = init(new ImmediateWriter(), delivery, () -> now);

        pump(processor, row("orders", now - 20L));
        pump(processor, row("orders", now - 30L), row("items", now - 40_000L));

        // Each settle hands over the distributions of the tables it held rows of, and a batch holds one
        // table's rows, so each table's latest distribution is the one its own last batch handed over.
        Map<String, HistogramValue> latest = delivery.latestDurationPerTable();
        assertThat(latest).containsOnlyKeys("orders", "items");
        assertThat(latest.get("orders").count()).isEqualTo(2L);
        assertThat(latest.get("orders").sum()).isEqualTo(0.05);
        assertThat(latest.get("items").count()).isEqualTo(1L);
        assertThat(latest.get("items").bucketCounts().get(11)).isEqualTo(1L);
    }

    @Test
    void reads_a_row_stamped_ahead_of_this_clock_as_taking_no_time_rather_than_negative_time() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        long now = 1_700_000_000_000L;
        SinkProcessor processor = init(new ImmediateWriter(), delivery, () -> now);

        pump(processor, row("orders", now + 5_000L));

        HistogramValue orders = delivery.latestDurations().get("orders");
        assertThat(orders.count()).isEqualTo(1L);
        assertThat(orders.sum()).isEqualTo(0.0);
        assertThat(orders.bucketCounts().get(0)).isEqualTo(1L);
    }

    @Test
    void times_each_batch_it_issues_as_one_unit_of_its_stage_and_nothing_else() throws Exception {
        SinkProcessor processor = init(new ImmediateWriter(), new RecordingDelivery());

        pump(processor, row("orders", 1L));
        pump(processor, row("orders", 2L), row("orders", 3L));
        // Reaping settled writes on an idle call is not a unit: nothing arrived to be processed.
        drain(processor);
        drain(processor);

        assertThat(processor.timing().stage()).isEqualTo(io.tapstate.core.lifecycle.Stage.SINK);
        assertThat(processor.timing().value().count()).isEqualTo(2L);
    }

    @Test
    void reports_the_newest_event_time_of_a_table_not_the_last_one_it_saw() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        SinkProcessor processor = init(new ImmediateWriter(), delivery);

        // Out of order on purpose. Rows reach a sink in arrival order, which is the order a source
        // produced them, and that is not their event time: a snapshot read of an old row arrives after a
        // change to a new one every time a load and a tail meet.
        pump(processor, row("orders", 900L), row("orders", 100L));

        assertThat(delivery.latestEventTimes()).isEqualTo(Map.of("orders", 900L));
    }

    @Test
    void keeps_each_table_recency_apart() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        SinkProcessor processor = init(new ImmediateWriter(), delivery);

        pump(processor, row("orders", 900L), row("items", 100L));

        // One number over both tables would be the newer of them, and the table that has stopped moving is
        // the one nobody would then see.
        assertThat(delivery.latestEventTimes()).isEqualTo(Map.of("orders", 900L, "items", 100L));
    }

    @Test
    void reports_nothing_at_all_for_a_sink_that_has_settled_nothing() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        SinkProcessor processor = init(new ImmediateWriter(), delivery);

        drain(processor);

        // Absent, not present at zero. A table with nothing delivered yet and a sink whose counting is not
        // wired are different states, and a published zero spells them the same way.
        assertThat(delivery.rows).isEmpty();
        assertThat(delivery.bytes).isEmpty();
        assertThat(delivery.eventTimes).isEmpty();
    }

    @Test
    void reports_nothing_for_a_batch_that_settled_without_a_single_row() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        SinkProcessor processor = init(new ImmediateWriter(), delivery);

        // A drain of nothing but word that a chain got past some changes with nothing to deliver for them.
        // That is the ordinary shape on a stream whose changes are absorbed upstream, not an edge case:
        // the write settles at once because there is nothing to write, so this path runs on every such
        // drain of every such pipeline.
        TestInbox inbox = new TestInbox();
        inbox.add(new SettledPositions(
                Map.of("orders", new ChainPosition(new SourceOrder(1, 7), "p7"))));
        processor.process(0, inbox);
        drain(processor);

        // Nothing reported at all, rather than a reading of nothing. Downstream both are a map, and one of
        // them says "this sink has delivered no rows" while the other says "no sink has said anything yet"
        // -- and a pipeline filtering everything out is the case where telling them apart is the answer.
        assertThat(delivery.rows).isEmpty();
        assertThat(delivery.bytes).isEmpty();
        assertThat(delivery.eventTimes).isEmpty();
    }

    @Test
    void reports_what_the_totals_accumulate_from_every_time_it_reports_them() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        SinkProcessor processor = init(new ImmediateWriter(), delivery);

        pump(processor, row("orders", 1L));
        pump(processor, row("orders", 2L));

        // One start, published with every reading of the totals rather than once beside them. A running
        // total is readable only against what it accumulates from, and the two arriving by different
        // routes is how a consumer comes to hold a total from this execution against a start from the
        // one before it.
        assertThat(delivery.starts).hasSameSizeAs(delivery.rows);
        assertThat(delivery.starts).containsOnly(delivery.starts.get(0));
        assertThat(delivery.starts.get(0)).isPositive();
    }

    @Test
    void does_not_say_what_it_counts_from_before_it_has_counted_anything() throws Exception {
        RecordingDelivery delivery = new RecordingDelivery();
        SinkProcessor processor = init(new ImmediateWriter(), delivery);

        drain(processor);

        // The start travels with the totals, so a sink with no totals publishes neither. A start on its
        // own would be a stream that exists with nothing in it, which is not the same as a sink that has
        // not delivered.
        assertThat(delivery.starts).isEmpty();
    }

    @Test
    void drives_by_hand_without_a_job_rather_than_failing_for_want_of_one() throws Exception {
        // The gauge a real sink is given, on a processor with no job behind it - which is how every case
        // above drives one, and how a sink's behaviour is pinned at all. Its readings go into statistics
        // the job collects, and asking for a handle where there is no job fails outright and takes the
        // sink down with it. So the readings go nowhere instead; a sink that could not be driven by hand
        // would be a sink nothing could pin.
        SinkProcessor processor = new SinkProcessor(new ImmediateWriter(), null, null, 1, 1024,
                FrontierGauge.none(), new JetDeliveryGauge());
        processor.init(new TestOutbox(new int[] {}, 128), new TestProcessorContext());

        TestInbox inbox = new TestInbox();
        inbox.addAll(List.of(row("orders", 1L)));
        processor.process(0, inbox);

        assertThatCode(() -> drain(processor)).doesNotThrowAnyException();
    }

    @Test void aWriterIsBusyBeforeDispatchAndOnlyIdleAfterSettlement() throws Exception {
        var gauge = new RecordingDelivery();
        var observed = new ArrayList<Boolean>();
        var writer = new SinkWriter() {
            public CompletionStage<WriteResult> write(List<Envelope> records) {
                observed.add(gauge.idle);
                return CompletableFuture.completedFuture(new WriteResult(records.size()));
            }
            public void close() {}
        };
        var processor = new SinkProcessor(writer, null, null, 1, 1, FrontierGauge.none(), gauge);
        processor.init(new TestOutbox(new int[] {}, 128), new TestProcessorContext());
        processor.tryProcess();
        assertThat(gauge.idle).isTrue();
        pump(processor, row("orders", 1L));
        assertThat(observed).containsExactly(false);
        assertThat(gauge.idle).isTrue();
    }

    @Test void settlementDuringCollectionCannotPairEarlierTotalsWithALaterIdleFlag() {
        var gauge = new JetDeliveryGauge();
        gauge.countingSince(100);
        var readings = new LinkedHashMap<String, Long>();
        var collector = new MetricsCollectionContext() {
            @Override public void collect(MetricDescriptor descriptor, String name, ProbeLevel level, ProbeUnit unit, long value) {
                readings.put(name, value);
                if (JetDeliveryGauge.SINCE_METRIC.equals(name)) {
                    gauge.cdcDelivered(new CdcDeliveryTotals(1, 25));
                    gauge.waiting(Map.of(), Map.of());
                }
            }
            @Override public void collect(MetricDescriptor d, Object s) { throw new AssertionError(); }
            @Override public void collect(MetricDescriptor d, String n, ProbeLevel l, ProbeUnit u, double v) { throw new AssertionError(); }
            @Override public void collect(MetricDescriptor d, long v) { throw new AssertionError(); }
            @Override public void collect(MetricDescriptor d, double v) { throw new AssertionError(); }
        };
        gauge.collectCdcDelivery(descriptor(), collector);
        assertThat(readings).containsEntry(JetDeliveryGauge.CDC_COUNT, 0L)
                .containsEntry(JetDeliveryGauge.HAS_PENDING_WRITES, -1L);
        gauge.collectCdcDelivery(descriptor(), collector);
        assertThat(readings).containsEntry(JetDeliveryGauge.CDC_COUNT, 1L)
                .containsEntry(JetDeliveryGauge.HAS_PENDING_WRITES, 0L);
    }

    private static MetricDescriptorImpl descriptor() {
        return new MetricDescriptorImpl(WhatReachedTheTargetIsCountedWhereItLandedTest::descriptor);
    }

    /** A row of {@code table} whose event time is {@code ts}. */
    private static Envelope row(String table, long ts) {
        return Envelope.insert(ts, table, Map.of("id", ts), null);
    }

    private static Envelope update(String table, long ts) {
        return Envelope.update(ts, table, Map.of("id", ts), Map.of("id", ts), null);
    }

    private static Envelope delete(String table, long ts) {
        return Envelope.delete(ts, table, Map.of("id", ts), null);
    }

    private static SinkProcessor init(SinkWriter writer, DeliveryGauge delivery) throws Exception {
        return init(writer, delivery, System::currentTimeMillis);
    }

    private static SinkProcessor init(SinkWriter writer, DeliveryGauge delivery, LongSupplier clock)
            throws Exception {
        SinkProcessor processor =
                new SinkProcessor(writer, null, null, 1, 1024, FrontierGauge.none(), delivery, clock);
        processor.init(new TestOutbox(new int[] {}, 128), new TestProcessorContext());
        return processor;
    }

    private static void pump(SinkProcessor processor, Envelope... events) {
        TestInbox inbox = new TestInbox();
        inbox.addAll(List.of(events));
        processor.process(0, inbox);
        drain(processor);
    }

    private static void drain(SinkProcessor processor) {
        for (int i = 0; i < 10_000; i++) {
            if (processor.complete()) {
                return;
            }
        }
        throw new AssertionError("processor did not complete");
    }

    /** Keeps every reading handed to it, so a test can assert both what was reported and when. */
    private static final class RecordingDelivery implements DeliveryGauge {
        private boolean idle;
        @Override public void acceptingWrites() { idle = false; }

        private final List<Map<String, Map<String, Long>>> rows = new ArrayList<>();
        private final List<Map<String, Long>> bytes = new ArrayList<>();
        private final List<Map<String, Long>> eventTimes = new ArrayList<>();
        private final List<Map<String, HistogramValue>> durations = new ArrayList<>();
        private final List<CdcDeliveryTotals> cdc = new ArrayList<>();

        @Override
        public void cdcDelivered(CdcDeliveryTotals totals) {
            cdc.add(totals);
        }

        private final List<Long> starts = new ArrayList<>();
        private final List<Map<String, Long>> queued = new ArrayList<>();
        private final List<Map<String, Long>> inFlight = new ArrayList<>();

        @Override
        public void waiting(Map<String, Long> queuedByStream, Map<String, Long> inFlightByTable) {
            idle = queuedByStream.isEmpty() && inFlightByTable.isEmpty();
            queued.add(Map.copyOf(queuedByStream));
            inFlight.add(Map.copyOf(inFlightByTable));
        }

        Map<String, Long> latestQueued() {
            return queued.get(queued.size() - 1);
        }

        Map<String, Long> latestInFlight() {
            return inFlight.get(inFlight.size() - 1);
        }

        @Override
        public void delivered(Map<String, Map<String, Long>> rowsByTableAndOp) {
            Map<String, Map<String, Long>> copy = new LinkedHashMap<>();
            rowsByTableAndOp.forEach((table, byOp) -> copy.put(table, Map.copyOf(byOp)));
            rows.add(copy);
        }

        @Override
        public void carried(Map<String, Long> bytesByTable) {
            bytes.add(Map.copyOf(bytesByTable));
        }

        @Override
        public void reached(Map<String, Long> newestEventTimeByTable) {
            eventTimes.add(Map.copyOf(newestEventTimeByTable));
        }

        @Override
        public void took(Map<String, HistogramValue> durationByTable) {
            durations.add(Map.copyOf(durationByTable));
        }

        @Override
        public void countingSince(long epochMillis) {
            starts.add(epochMillis);
        }

        Map<String, HistogramValue> latestDurations() {
            return durations.get(durations.size() - 1);
        }

        /** Each table's distribution as most recently handed over, whichever settle it came with. */
        Map<String, HistogramValue> latestDurationPerTable() {
            Map<String, HistogramValue> latest = new LinkedHashMap<>();
            durations.forEach(latest::putAll);
            return latest;
        }

        Map<String, Map<String, Long>> latestRows() {
            return rows.get(rows.size() - 1);
        }

        Map<String, Long> latestBytes() {
            return bytes.get(bytes.size() - 1);
        }

        Map<String, Long> latestEventTimes() {
            return eventTimes.get(eventTimes.size() - 1);
        }
    }

    /** Settles every write at once. */
    private static final class ImmediateWriter implements SinkWriter {

        @Override
        public CompletionStage<WriteResult> write(List<Envelope> records) {
            return CompletableFuture.completedFuture(new WriteResult(records.size()));
        }

        @Override
        public void close() {
        }
    }

    /** Hands out futures the test settles by hand. */
    private static final class ManualWriter implements SinkWriter {
        private final Map<CompletableFuture<WriteResult>, Integer> pending = new LinkedHashMap<>();

        @Override
        public CompletionStage<WriteResult> write(List<Envelope> records) {
            CompletableFuture<WriteResult> future = new CompletableFuture<>();
            pending.put(future, records.size());
            return future;
        }

        void completeNext(WriteResult result) {
            pending.keySet().stream().filter(future -> !future.isDone()).findFirst().orElseThrow()
                    .complete(result);
        }

        void completeAll() {
            pending.forEach((future, size) -> future.complete(new WriteResult(size)));
        }

        @Override
        public void close() {
        }
    }

    /** Fails every write with the given cause. */
    private static final class FailingWriter implements SinkWriter {
        private final RuntimeException cause;

        FailingWriter(RuntimeException cause) {
            this.cause = cause;
        }

        @Override
        public CompletionStage<WriteResult> write(List<Envelope> records) {
            return CompletableFuture.failedFuture(cause);
        }

        @Override
        public void close() {
        }
    }
}
