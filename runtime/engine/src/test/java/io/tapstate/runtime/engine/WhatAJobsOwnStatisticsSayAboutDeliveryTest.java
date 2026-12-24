package io.tapstate.runtime.engine;

import com.hazelcast.jet.core.metrics.JobMetrics;
import com.hazelcast.jet.core.metrics.Measurement;
import com.hazelcast.jet.core.metrics.MetricTags;
import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.core.lifecycle.PendingCdcWrite;
import io.tapstate.core.lifecycle.HistogramBounds;
import io.tapstate.core.lifecycle.HistogramValue;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * How a run's own statistics are read back into the three delivery readings, and which names each one
 * takes. A run's statistics are one flat namespace of bare numbers, so every reading here is telling its
 * own names apart from its neighbours' by prefix alone — and getting that wrong does not fail, it
 * answers with the neighbour's numbers.
 *
 * <p>Driven with statistics built by hand rather than through a running job. That is the point: the
 * half of each readback that finds the job has no decisions in it, and the half that reads the names is
 * all decisions — which names are taken, which are passed over, and how several sinks' figures combine.
 * Reachable only through a live job, those decisions had nothing checking them: a readback pointed at
 * the wrong family of names, or adding what it should keep at its widest, returns a plausible map either
 * way.
 *
 * <p>Two sinks over one table is the shape every case here uses, because it is the one that tells the
 * combining rules apart. With a single sink, adding and keeping the widest give the same answer.
 */
class WhatAJobsOwnStatisticsSayAboutDeliveryTest {

    private static JobMetrics statistics(Map<String, List<Long>> valuesByMetric) {
        Map<String, List<Measurement>> measurements = new LinkedHashMap<>();
        valuesByMetric.forEach((metric, values) -> measurements.put(metric,
                values.stream().map(value -> Measurement.of(metric, value, 0L, Map.of())).toList()));
        return JobMetrics.of(measurements);
    }

    @Test
    void pendingCdcUsesTheLargestAgeFromFreshSinkSamples() {
        String name = JetDeliveryGauge.OLDEST_PENDING_CDC;
        var samples = List.of(Measurement.of(name, 97_000, 99_000, Map.of()),
                Measurement.of(name, 96_000, 100_000, Map.of()),
                Measurement.of(name, 500, 39_000, Map.of()),
                Measurement.of(name, 0, 100_000, Map.of()),
                Measurement.of(name, 100_001, 100_000, Map.of()));
        var now = Instant.ofEpochMilli(100_000);

        assertThat(Engine.pendingCdcWriteIn(JobMetrics.of(Map.of(name, samples)), now))
                .isEqualTo(new PendingCdcWrite(4_000, now));
        assertThat(Engine.pendingCdcWriteIn(JobMetrics.of(Map.of(name, samples.subList(2, 5))), now))
                .isNull();
    }

    @Test
    void cdcTotalsRequireMatchingWriterAndScrape() {
        String count = JetDeliveryGauge.CDC_COUNT;
        String millis = JetDeliveryGauge.CDC_TOTAL_MILLIS;
        Map<String, String> first = Map.of(MetricTags.VERTEX, "sink", MetricTags.PROCESSOR, "0");
        Map<String, String> second = Map.of(MetricTags.VERTEX, "sink", MetricTags.PROCESSOR, "1");
        var counts = List.of(Measurement.of(count, 10, 500, first), Measurement.of(count, 5, 600, second));
        var firstTotal = Measurement.of(millis, 1_000, 500, first);
        var secondTotal = Measurement.of(millis, 600, 600, second);

        assertThat(Engine.cdcDeliveryIn(JobMetrics.of(Map.of(count, counts, millis,
                List.of(secondTotal, firstTotal))))).isEqualTo(new CdcDeliveryTotals(15, 1_600));
        assertThat(Engine.cdcDeliveryIn(JobMetrics.of(Map.of(count, counts, millis,
                List.of(firstTotal, Measurement.of(millis, 400, 599, second)))))).isNull();
        assertThat(Engine.cdcDeliveryIn(JobMetrics.of(Map.of(count, counts, millis,
                List.of(firstTotal, Measurement.of(millis, 600, 600, first)))))).isNull();
    }

    @Test
    void aMonitorWindowNeedsAllParticipantsAndExplicitIdleWritersRegardlessOfEventTime() {
        var execution = com.hazelcast.jet.Util.idToString(7);
        var tags = Map.of(MetricTags.MEMBER, "a", MetricTags.ADDRESS, "first", MetricTags.EXECUTION, execution,
                MetricTags.VERTEX, "sink", MetricTags.PROCESSOR, "0", MetricTags.PROCESSOR_TYPE, "SinkProcessor");
        var values = new LinkedHashMap<String, List<Measurement>>();
        var names = List.of(com.hazelcast.jet.core.metrics.MetricNames.EXECUTION_START_TIME,
                com.hazelcast.jet.core.metrics.MetricNames.RECEIVED_COUNT, JetDeliveryGauge.SINCE_METRIC,
                JetDeliveryGauge.CDC_COUNT, JetDeliveryGauge.CDC_TOTAL_MILLIS, "sourceCountingSince");
        for (String name : names) values.put(name, List.of(Measurement.of(name, 1, 500, tags)));
        String pending = JetDeliveryGauge.HAS_PENDING_WRITES;
        values.put(pending, List.of(Measurement.of(pending, 0, 500, tags)));
        var participant = Set.of("first");
        assertThat(Engine.movementIn(JobMetrics.of(values), 1, 7, participant)).isPresent();
        assertThat(Engine.movementIn(JobMetrics.of(values), 1, 7, Set.of("first", "absent")))
                .as("a participant did not report").isEmpty();
        values.put(pending, List.of(Measurement.of(pending, 1, 500, tags)));
        for (long event : List.of(0L, 501L)) {
            String age = JetDeliveryGauge.OLDEST_PENDING_CDC;
            values.put(age, List.of(Measurement.of(age, event, 500, tags)));
            assertThat(Engine.movementIn(JobMetrics.of(values), 1, 7, participant))
                    .as("pending write with missing or future event time").isEmpty();
        }
        values.put(pending, List.of(Measurement.of(pending, 0, 500, tags)));
        var count = values.remove(JetDeliveryGauge.CDC_COUNT);
        assertThat(Engine.movementIn(JobMetrics.of(values), 1, 7, participant)).as("missing CDC total").isEmpty();
        values.put(JetDeliveryGauge.CDC_COUNT, count);
        values.remove(pending);
        assertThat(Engine.movementIn(JobMetrics.of(values), 1, 7, participant)).as("no idle evidence").isEmpty();
        values.put(pending, List.of(Measurement.of(pending, 0, 499, tags)));
        assertThat(Engine.movementIn(JobMetrics.of(values), 1, 7, participant)).as("stale writer").isEmpty();
    }

    @Test
    void theOutboundZeroMustCoverEveryContributingWriterInThisExecution() {
        String start = JetDeliveryGauge.SINCE_METRIC;
        String rows = "recordsOut.i.orders";
        String bytes = "bytesOut.orders";
        String received = com.hazelcast.jet.core.metrics.MetricNames.RECEIVED_COUNT;
        String memberStart = com.hazelcast.jet.core.metrics.MetricNames.EXECUTION_START_TIME;
        Set<String> participants = Set.of("first", "second");
        Map<String, String> first = Map.of(MetricTags.MEMBER, "a", MetricTags.ADDRESS, "first", MetricTags.EXECUTION, "live",
                MetricTags.VERTEX, "sink", MetricTags.PROCESSOR, "0", MetricTags.PROCESSOR_TYPE, "SinkProcessor");
        Map<String, String> second = Map.of(MetricTags.MEMBER, "b", MetricTags.ADDRESS, "second", MetricTags.EXECUTION, "live",
                MetricTags.VERTEX, "sink", MetricTags.PROCESSOR, "1", MetricTags.PROCESSOR_TYPE, "SinkProcessor");
        var starts = List.of(Measurement.of(start, 100, 500, first), Measurement.of(start, 110, 500, second));
        var records = List.of(Measurement.of(rows, 10, 500, first));
        var payload = List.of(Measurement.of(bytes, 90, 500, second));
        var receipts = List.of(Measurement.of(received, 10, 500, first), Measurement.of(received, 0, 500, second));
        var members = List.of(Measurement.of(memberStart, 1, 500, first), Measurement.of(memberStart, 1, 500, second));
        var complete = Map.of(start, starts, rows, records, bytes, payload, received, receipts, memberStart, members);

        assertThat(Engine.outboundZeroAt(JobMetrics.of(complete), "live", participants))
                .isEqualTo(Instant.ofEpochMilli(100));
        assertThat(Engine.outboundZeroAt(JobMetrics.of(complete), "previous", participants)).isNull();
        assertThat(Engine.outboundZeroAt(JobMetrics.of(Map.of(start, List.of(starts.getFirst()),
                received, receipts, memberStart, members)), "live", participants))
                .as("a writer still has no start").isNull();
        assertThat(Engine.outboundZeroAt(JobMetrics.of(Map.of(start, List.of(starts.getFirst()),
                received, List.of(receipts.getFirst()), memberStart, List.of(members.getFirst()))), "live", participants))
                .as("another participating member has no snapshot").isNull();
        assertThat(Engine.outboundZeroAt(JobMetrics.of(Map.of(start, starts, received, receipts, memberStart, members,
                rows, List.of(Measurement.of(rows, 10, 499, first)))), "live", participants)).isNull();
    }

    @Test
    @DisplayName("the payload total is read from the payload names and from no others")
    void theByteReadbackTakesItsOwnFamilyOfNames() {
        JobMetrics collected = statistics(new LinkedHashMap<>(Map.of(
                "bytesOut.orders", List.of(4_000L),
                // The neighbours, present on purpose. Read by mistake they answer in the right shape and
                // the wrong units - an event time as a byte count is a number in the billions, and a row
                // count as one is a number that looks entirely reasonable.
                "outEventTime.orders", List.of(1_700_000_000_000L),
                "recordsOut.i.orders", List.of(7L))));

        assertThat(Engine.settledBytesIn(collected)).containsExactly(Map.entry("orders", 4_000L));
    }

    @Test
    @DisplayName("two sinks over one table have their payloads added, because both writes happened")
    void twoSinksPayloadsAreAddedRatherThanTheWidestKept() {
        JobMetrics collected = statistics(Map.of("bytesOut.orders", List.of(4_000L, 1_500L)));

        // Added, not maxed. A row written to two targets was written twice and its payload crossed
        // twice; keeping the widest would report the busier sink's work as the pipeline's whole output.
        assertThat(Engine.settledBytesIn(collected)).containsExactly(Map.entry("orders", 5_500L));
    }

    @Test
    @DisplayName("the row counts come out by table and by the operation the source performed")
    void theRowReadbackSplitsTheNameBackIntoItsDimensions() {
        JobMetrics collected = statistics(new LinkedHashMap<>(Map.of(
                "recordsOut.i.orders", List.of(7L, 3L),
                "recordsOut.d.orders", List.of(2L),
                "recordsOut.r.public.items", List.of(5_000L),
                "bytesOut.orders", List.of(4_000L))));

        // The table goes last and takes the whole remainder, dots and all: a schema-qualified name is
        // the ordinary case, and a split that guessed would put one table's rows under two names.
        assertThat(Engine.deliveredRowsIn(collected)).containsOnly(
                Map.entry("orders", Map.of("i", 10L, "d", 2L)),
                Map.entry("public.items", Map.of("r", 5_000L)));
    }

    @Test
    @DisplayName("a recency reading keeps the newer of two sinks, rather than adding them")
    void theRecencyReadbackKeepsTheWidestRatherThanAddingIt() {
        JobMetrics collected = statistics(Map.of("outEventTime.orders", List.of(1_000L, 9_000L)));

        // Added, these two would make a timestamp in the future of both of them, and the age worked out
        // from it would read as a pipeline that is ahead of its own source.
        assertThat(Engine.highestIn(collected, JetDeliveryGauge::reachedTableOf))
                .containsExactly(Map.entry("orders", 9_000L));
    }

    @Test
    @DisplayName("a statistic none of the readbacks claims is passed over by all of them")
    void anUnrelatedStatisticIsNotReadByAnyOfThem() {
        JobMetrics collected = statistics(Map.of("queuesCapacity", List.of(1_024L)));

        // A run's statistics hold whatever the engine itself publishes alongside what a sink leaves
        // there. A readback that claimed one of those would put an internal number on a user's chart.
        assertThat(Engine.settledBytesIn(collected)).isEmpty();
        assertThat(Engine.deliveredRowsIn(collected)).isEmpty();
        assertThat(Engine.highestIn(collected, JetDeliveryGauge::reachedTableOf)).isEmpty();
    }

    @Test
    @DisplayName("a table whose name contains a dot survives every readback that names it")
    void aDottedTableNameIsNotSplitByAnyOfThem() {
        JobMetrics collected = statistics(new LinkedHashMap<>(Map.of(
                "bytesOut.public.orders", List.of(4_000L),
                "outEventTime.public.orders", List.of(9_000L))));

        assertThat(Engine.settledBytesIn(collected))
                .containsExactly(Map.entry("public.orders", 4_000L));
        assertThat(Engine.highestIn(collected, JetDeliveryGauge::reachedTableOf))
                .containsExactly(Map.entry("public.orders", 9_000L));
    }

    @Test
    @DisplayName("statistics with nothing in them read back as nothing, not as tables at zero")
    void emptyStatisticsReadBackAsEmptyRatherThanAsZeroes() {
        JobMetrics collected = JobMetrics.empty();

        assertThat(Engine.settledBytesIn(collected)).isEmpty();
        assertThat(Engine.deliveredRowsIn(collected)).isEmpty();
        assertThat(Engine.highestIn(collected, JetDeliveryGauge::reachedTableOf)).isEmpty();
    }

    // ---- the delivery-duration distribution travels as its count, its sum and one number per bucket ----

    private static Map<String, List<Long>> aDistribution(String table, long count, long sumMillis, int inBucket,
            List<Long> perSink) {
        Map<String, List<Long>> statistics = new LinkedHashMap<>();
        statistics.put("outDeliveryCount." + table, perSink.stream().map(share -> count * share).toList());
        statistics.put("outDeliverySumMillis." + table, perSink.stream().map(share -> sumMillis * share).toList());
        for (int index = 0; index < 16; index++) {
            int bucket = index;
            statistics.put("outDeliveryBucket." + index + "." + table,
                    perSink.stream().map(share -> bucket == inBucket ? count * share : 0L).toList());
        }
        return statistics;
    }

    @Test
    @DisplayName("a table's distribution is read back whole: count, sum in seconds and every bucket")
    void theDurationReadbackReassemblesADistributionFromItsParts() {
        JobMetrics collected = statistics(aDistribution("orders", 7L, 2_100L, 5, List.of(1L)));

        Map<String, HistogramValue> read = Engine.settledDurationsIn(collected);

        assertThat(read).containsOnlyKeys("orders");
        HistogramValue orders = read.get("orders");
        assertThat(orders.count()).isEqualTo(7L);
        assertThat(orders.sum()).isEqualTo(2.1);
        assertThat(orders.bounds()).isEqualTo(HistogramBounds.RECORD_DELIVERY_DURATION.bounds());
        assertThat(orders.bucketCounts()).hasSize(16);
        assertThat(orders.bucketCounts().get(5)).isEqualTo(7L);
        assertThat(orders.bucketCounts().stream().mapToLong(Long::longValue).sum()).isEqualTo(7L);
    }

    @Test
    @DisplayName("two sinks over one table have their distributions added bucket by bucket")
    void twoSinksDistributionsAreAddedBucketByBucket() {
        // Each sink reports its own running totals; the second delivered twice as many rows as the first.
        JobMetrics collected = statistics(aDistribution("orders", 3L, 900L, 8, List.of(1L, 2L)));

        HistogramValue orders = Engine.settledDurationsIn(collected).get("orders");

        assertThat(orders.count()).isEqualTo(9L);
        assertThat(orders.sum()).isEqualTo(2.7);
        assertThat(orders.bucketCounts().get(8)).isEqualTo(9L);
    }

    @Test
    @DisplayName("a distribution caught with a bucket missing is left out rather than read as a shape")
    void aHalfReportedDistributionIsLeftOut() {
        Map<String, List<Long>> parts = aDistribution("orders", 7L, 2_100L, 5, List.of(1L));
        parts.remove("outDeliveryBucket.15.orders");
        JobMetrics collected = statistics(parts);

        // Fifteen buckets are not a distribution short one bucket: a consumer given them cannot tell an
        // overflow bucket that was dropped from one that never existed, and reads a tail that is not there.
        assertThat(Engine.settledDurationsIn(collected)).isEmpty();
    }

    @Test
    @DisplayName("a dotted table name is not split by the duration readback either")
    void aDottedTableNameSurvivesTheDurationReadback() {
        JobMetrics collected = statistics(aDistribution("shop.orders", 1L, 40L, 2, List.of(1L)));

        assertThat(Engine.settledDurationsIn(collected)).containsOnlyKeys("shop.orders");
    }

    @Test
    @DisplayName("the neighbouring delivery names are not read as parts of a distribution")
    void theDurationReadbackTakesItsOwnFamilyOfNames() {
        JobMetrics collected = statistics(new LinkedHashMap<>(Map.of(
                "bytesOut.orders", List.of(4_000L),
                "outEventTime.orders", List.of(1_700_000_000_000L),
                "recordsOut.i.orders", List.of(7L),
                "outCountingSince", List.of(1_700_000_000_000L))));

        assertThat(Engine.settledDurationsIn(collected)).isEmpty();
    }
}
