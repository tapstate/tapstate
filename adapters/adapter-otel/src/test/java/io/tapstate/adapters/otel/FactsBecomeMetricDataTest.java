package io.tapstate.adapters.otel;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.data.MetricDataType;
import io.opentelemetry.sdk.metrics.data.PointData;
import io.opentelemetry.sdk.metrics.data.SumData;
import io.opentelemetry.sdk.resources.Resource;
import io.tapstate.core.lifecycle.MetricAttributes;
import io.tapstate.core.lifecycle.PipelineState;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.List;

import static io.tapstate.adapters.otel.Facts.AT;
import static io.tapstate.adapters.otel.Facts.DELIVERY;
import static io.tapstate.adapters.otel.Facts.LAG;
import static io.tapstate.adapters.otel.Facts.RECORDS;
import static io.tapstate.adapters.otel.Facts.START;
import static io.tapstate.adapters.otel.Facts.nanos;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The facts are projected onto the SDK's data model as they are: the same names, attributes, units,
 * times and numbers, in the type each kind of fact is.
 */
class FactsBecomeMetricDataTest {

    private final FactsMetricProducer producer = new FactsMetricProducer(START.minusSeconds(5));

    private static MetricData only(Collection<MetricData> produced, String name) {
        List<MetricData> named = produced.stream().filter(metric -> metric.getName().equals(name)).toList();
        assertThat(named).as("one metric named %s", name).hasSize(1);
        return named.get(0);
    }

    private static <T extends PointData> T with(Collection<T> points, String attribute, String value) {
        return points.stream()
                .filter(point -> value.equals(point.getAttributes().get(AttributeKey.stringKey(attribute))))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no point with " + attribute + "=" + value + " in " + points));
    }

    @Test
    void aCounterFactIsACumulativeMonotonicSumWithItsOwnStartAndAttributes() {
        producer.offer("orders_sync", PipelineState.RUNNING, AT, List.of(Facts.records("orders_sync", 42, 50)));

        MetricData records = only(producer.produce(Resource.empty()), RECORDS);

        assertThat(records.getType()).isEqualTo(MetricDataType.LONG_SUM);
        assertThat(records.getUnit()).isEqualTo("{record}");
        assertThat(records.getInstrumentationScopeInfo().getName()).isEqualTo("io.tapstate");
        SumData<LongPointData> sum = records.getLongSumData();
        assertThat(sum.isMonotonic()).isTrue();
        assertThat(sum.getAggregationTemporality()).isEqualTo(AggregationTemporality.CUMULATIVE);
        assertThat(sum.getPoints()).extracting(LongPointData::getValue).containsExactlyInAnyOrder(42L, 50L);
        LongPointData out = with(sum.getPoints(), MetricAttributes.DIRECTION, "out");
        assertThat(out.getValue()).isEqualTo(42L);
        assertThat(out.getStartEpochNanos()).isEqualTo(nanos(START));
        assertThat(out.getEpochNanos()).isEqualTo(nanos(AT));
        assertThat(out.getAttributes().get(AttributeKey.stringKey(MetricAttributes.TABLE_ID))).isEqualTo("orders");
        assertThat(out.getAttributes().get(AttributeKey.stringKey(MetricAttributes.PIPELINE_ID))).isEqualTo("orders_sync");
    }

    @Test
    void aGaugeFactIsAGaugeDatedFromWhenTheExporterCameUp() {
        producer.offer("orders_sync", PipelineState.RUNNING, AT, List.of(Facts.lag("orders_sync", 7)));

        MetricData lag = only(producer.produce(Resource.empty()), LAG);

        assertThat(lag.getType()).isEqualTo(MetricDataType.LONG_GAUGE);
        assertThat(lag.getUnit()).isEqualTo("s");
        LongPointData point = lag.getLongGaugeData().getPoints().iterator().next();
        assertThat(point.getValue()).isEqualTo(7L);
        assertThat(point.getEpochNanos()).isEqualTo(nanos(AT));
        // A reading has no start of its own; what stands in is when this exporter came up, never nought.
        assertThat(point.getStartEpochNanos()).isEqualTo(nanos(START.minusSeconds(5)));
    }

    @Test
    void aHistogramFactKeepsItsOwnBucketsCountAndSum() {
        producer.offer("orders_sync", PipelineState.RUNNING, AT, List.of(Facts.delivery("orders_sync")));

        MetricData delivery = only(producer.produce(Resource.empty()), DELIVERY);

        assertThat(delivery.getType()).isEqualTo(MetricDataType.HISTOGRAM);
        assertThat(delivery.getHistogramData().getAggregationTemporality()).isEqualTo(AggregationTemporality.CUMULATIVE);
        HistogramPointData point = delivery.getHistogramData().getPoints().iterator().next();
        assertThat(point.getCount()).isEqualTo(3L);
        assertThat(point.getSum()).isEqualTo(1.5);
        assertThat(point.getBoundaries()).containsExactlyElementsOf(Facts.DELIVERY_BOUNDS);
        assertThat(point.getCounts()).containsExactlyElementsOf(Facts.deliveryCounts());
        assertThat(point.getStartEpochNanos()).isEqualTo(nanos(START));
        assertThat(point.hasMin()).isFalse();
        assertThat(point.hasMax()).isFalse();
    }

    @Test
    void theStateIsAGaugePerStateOneAtOneAndTheRestAtNought() {
        producer.offer("orders_sync", PipelineState.PAUSED, AT, List.of(Facts.lag("orders_sync", 1)));

        MetricData state = only(producer.produce(Resource.empty()), FactsMetricProducer.STATE_METRIC);

        assertThat(state.getType()).isEqualTo(MetricDataType.LONG_GAUGE);
        Collection<LongPointData> points = state.getLongGaugeData().getPoints();
        assertThat(points).hasSize(PipelineState.values().length);
        assertThat(with(points, FactsMetricProducer.STATE_ATTRIBUTE, "paused").getValue()).isEqualTo(1L);
        assertThat(points.stream().mapToLong(LongPointData::getValue).sum())
                .as("exactly one state is the state the pipeline is in").isEqualTo(1L);
        assertThat(with(points, FactsMetricProducer.STATE_ATTRIBUTE, "running").getValue()).isZero();
    }

    @Test
    void aRevokedPeriodicOfferCannotReplaceTheTerminalExport() {
        producer.offer("a", PipelineState.STOPPED, AT, List.of());
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        producer.offerIfCurrent("a", PipelineState.RUNNING, AT, List.of(Facts.records("a", 1, 1)),
                () -> checks.getAndIncrement() == 0);

        var state = only(producer.produce(Resource.empty()), FactsMetricProducer.STATE_METRIC)
                .getLongGaugeData().getPoints();
        assertThat(with(state, FactsMetricProducer.STATE_ATTRIBUTE, "stopped").getValue()).isEqualTo(1L);
    }

    @Test
    void aRevokedFoldCannotSpendTheNextOffersNamedSeries() {
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        var points = java.util.stream.IntStream.range(0, 1000).mapToObj(index ->
                io.tapstate.core.lifecycle.MetricPoint.reading(java.util.Map.of(
                        MetricAttributes.PIPELINE_ID, "a", MetricAttributes.TABLE_ID, "revoked-" + index), AT, 1)).toList();
        var fact = new io.tapstate.core.lifecycle.MetricFact(LAG,
                io.tapstate.core.lifecycle.MetricType.GAUGE, "ms", points);
        producer.offerIfCurrent("a", PipelineState.RUNNING, AT, List.of(fact), () -> checks.getAndIncrement() == 0);
        var accepted = new io.tapstate.core.lifecycle.MetricFact(LAG,
                io.tapstate.core.lifecycle.MetricType.GAUGE, "ms", List.of(
                        io.tapstate.core.lifecycle.MetricPoint.reading(java.util.Map.of(
                                MetricAttributes.PIPELINE_ID, "a", MetricAttributes.TABLE_ID, "accepted"), AT, 2)));
        producer.offer("a", PipelineState.RUNNING, AT, List.of(accepted));
        assertThat(only(producer.produce(Resource.empty()), LAG).getLongGaugeData().getPoints())
                .singleElement().satisfies(point -> assertThat(point.getAttributes()
                        .get(AttributeKey.stringKey(MetricAttributes.TABLE_ID))).isEqualTo("accepted"));
    }

    @Test
    void aHeldFoldDoesNotBlockAnotherPipelineOrRetention() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        try (var executor = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            try {
                var held = executor.submit(() -> producer.offerIfCurrent("a", PipelineState.RUNNING, AT,
                        List.of(Facts.records("a", 1, 1)), () -> {
                            entered.countDown();
                            try { assertThat(release.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue(); }
                            catch (InterruptedException stopped) { throw new AssertionError(stopped); }
                            return true;
                        }));
                assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                executor.submit(() -> {
                    producer.offer("b", PipelineState.RUNNING, AT, List.of(Facts.records("b", 2, 2)));
                    producer.forgetPipelinesOutside(List.of("b"));
                }).get(1, java.util.concurrent.TimeUnit.SECONDS);
                release.countDown(); held.get(2, java.util.concurrent.TimeUnit.SECONDS);
                assertThat(producer.pipelines()).containsExactly("b");
            } finally { release.countDown(); }
        }
    }

    @Test
    void aLaterOfferReplacesThePipelinesFactsAndAForgottenPipelinesSeriesStop() {
        producer.offer("a", PipelineState.RUNNING, AT, List.of(Facts.records("a", 1, 1)));
        producer.offer("b", PipelineState.RUNNING, AT, List.of(Facts.records("b", 2, 2)));
        producer.offer("a", PipelineState.RUNNING, AT.plusSeconds(1), List.of(Facts.records("a", 10, 10)));

        SumData<LongPointData> both = only(producer.produce(Resource.empty()), RECORDS).getLongSumData();
        assertThat(both.getPoints()).hasSize(4);
        assertThat(with(both.getPoints(), MetricAttributes.PIPELINE_ID, "a").getValue()).isEqualTo(10L);

        producer.forgetPipelinesOutside(List.of("b"));

        SumData<LongPointData> onlyB = only(producer.produce(Resource.empty()), RECORDS).getLongSumData();
        assertThat(onlyB.getPoints()).hasSize(2);
        assertThat(onlyB.getPoints()).allSatisfy(point -> assertThat(
                point.getAttributes().get(AttributeKey.stringKey(MetricAttributes.PIPELINE_ID))).isEqualTo("b"));
        assertThat(producer.produce(Resource.empty()))
                .filteredOn(metric -> metric.getName().equals(FactsMetricProducer.STATE_METRIC))
                .singleElement()
                .satisfies(state -> assertThat(state.getLongGaugeData().getPoints()).hasSize(PipelineState.values().length));
    }

    @Test
    void nothingOfferedIsNothingProduced() {
        assertThat(producer.produce(Resource.empty())).isEmpty();
    }
    @org.junit.jupiter.api.Test void processFactsAreExportedWithoutCreatingPipelineStateOrBeingForgottenWithPipelines() {
        var at=java.time.Instant.parse("2026-10-29T00:00:00Z");var producer=new FactsMetricProducer(at);
        var fact=new io.tapstate.core.lifecycle.MetricFact("tapstate.alerting.pending",io.tapstate.core.lifecycle.MetricType.GAUGE,"1",
                java.util.List.of(io.tapstate.core.lifecycle.MetricPoint.reading(java.util.Map.of(),at,7)));
        producer.offerRuntime(at,java.util.List.of(fact));producer.forgetPipelinesOutside(java.util.List.of());
        org.assertj.core.api.Assertions.assertThat(producer.pipelines()).isEmpty();
        var exported=producer.produce(io.opentelemetry.sdk.resources.Resource.empty());
        org.assertj.core.api.Assertions.assertThat(exported).singleElement().satisfies(metric->{
            org.assertj.core.api.Assertions.assertThat(metric.getName()).isEqualTo("tapstate.alerting.pending");
            org.assertj.core.api.Assertions.assertThat(metric.getLongGaugeData().getPoints()).singleElement().satisfies(point->{
                org.assertj.core.api.Assertions.assertThat(point.getValue()).isEqualTo(7);org.assertj.core.api.Assertions.assertThat(point.getAttributes().isEmpty()).isTrue();
            });
        });
    }

    @Test void cacheLatencyKeepsItsOwnGaugeAndClearsOnPublisherDeparture() {
        var now = java.time.Instant.parse("2026-12-05T00:00:00Z");
        var producer = new FactsMetricProducer(now);
        var latency = io.tapstate.core.lifecycle.MetricFact.single("tapstate.cache.rtt.p50",
                io.tapstate.core.lifecycle.MetricType.GAUGE, "ns",
                io.tapstate.core.lifecycle.MetricPoint.reading(java.util.Map.of(), now, 26_000_000L));
        producer.offerCacheRtt(now, List.of(latency));
        producer.offerRuntime(now, List.of());
        assertThat(producer.produce(Resource.empty())).singleElement().satisfies(metric -> {
            assertThat(metric.getName()).isEqualTo("tapstate.cache.rtt.p50");
            assertThat(metric.getUnit()).isEqualTo("ns");
            assertThat(metric.getLongGaugeData().getPoints()).singleElement().satisfies(point ->
                    assertThat(point.getValue()).isEqualTo(26_000_000L));
        });
        producer.offerCacheRtt(now, List.of());
        assertThat(producer.produce(Resource.empty())).isEmpty();
    }

}
