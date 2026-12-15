package io.tapstate.runtime.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.ProbeLevel;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.internal.metrics.impl.MetricDescriptorImpl;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SinkNodeMetricsTest {
    private final AtomicLong wall = new AtomicLong(59_000);
    private final AtomicLong nanos = new AtomicLong();

    @ParameterizedTest
    @ValueSource(strings = {"success", "failed-future", "short-receipt"})
    void attributesTheWholeWriteToItsCompletionMinuteAfterReceiptValidation(String outcome) throws Exception {
        var response = new CompletableFuture<WriteResult>();
        var sink = measured(rows -> response, 2);
        sink.process(0, inbox(row(1)));
        nanos.set(TimeUnit.MILLISECONDS.toNanos(10));
        sink.process(0, inbox(row(2)));
        assertThat(response).isNotDone();

        wall.set(60_001);
        nanos.set(TimeUnit.MILLISECONDS.toNanos(30));
        var failure = new IllegalStateException("connector write unavailable");
        if (outcome.equals("failed-future")) response.completeExceptionally(failure);
        else response.complete(new WriteResult(outcome.equals("success") ? 2 : 1));
        wall.set(180_001);
        var beforeReap = collect(sink);
        assertThat(beforeReap.value(60_000, NodeMetricReads.Part.INPUTS)).isZero();
        if (outcome.equals("success")) sink.tryProcess();
        else if (outcome.equals("failed-future")) assertThatThrownBy(sink::tryProcess).isSameAs(failure);
        else assertThatThrownBy(sink::tryProcess).isInstanceOf(io.tapstate.core.common.TapstateException.class);

        if (outcome.equals("failed-future")) {
            assertThatThrownBy(sink::tryProcess).isSameAs(failure);
        }
        var metrics = collect(sink);
        assertThat(metrics.value(0, NodeMetricReads.Part.WAIT_COUNT)).isEqualTo(2);
        assertThat(metrics.value(0, NodeMetricReads.Part.WAIT_NANOS)).isEqualTo(TimeUnit.MILLISECONDS.toNanos(10));
        assertThat(metrics.value(60_000, NodeMetricReads.Part.INPUTS)).isEqualTo(2);
        assertThat(metrics.value(120_000, NodeMetricReads.Part.INPUTS)).isZero();
        boolean success = outcome.equals("success");
        assertThat(metrics.value(60_000, NodeMetricReads.Part.SUCCEEDED)).isEqualTo(success ? 1 : 0);
        assertThat(metrics.value(60_000, NodeMetricReads.Part.FAILED)).isEqualTo(success ? 0 : 1);
        assertThat(metrics.value(60_000, NodeMetricReads.Part.OUTPUTS)).isEqualTo(success ? 2 : 0);
        assertThat(metrics.value(60_000, success ? NodeMetricReads.Part.SUCCESS_NANOS : NodeMetricReads.Part.FAILURE_NANOS))
                .isEqualTo(TimeUnit.MILLISECONDS.toNanos(20));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aSynchronousWriteFailureKeepsItsIdentityAndRecordsTheElapsedAttempt(boolean fatal) throws Exception {
        Throwable failure = fatal ? new AssertionError("writer invariant") : new IllegalStateException("writer unavailable");
        var sink = measured(rows -> {
            wall.set(60_001);
            nanos.set(TimeUnit.MILLISECONDS.toNanos(12));
            if (failure instanceof Error error) throw error;
            throw (RuntimeException) failure;
        }, 1);
        var input = inbox(row(1));
        assertThatThrownBy(() -> sink.process(0, input)).isSameAs(failure);
        wall.set(180_001);
        var metrics = collect(sink);
        assertThat(metrics.value(60_000, NodeMetricReads.Part.INPUTS)).isOne();
        assertThat(metrics.value(60_000, NodeMetricReads.Part.FAILED)).isOne();
        assertThat(metrics.value(60_000, NodeMetricReads.Part.FAILURE_NANOS)).isEqualTo(TimeUnit.MILLISECONDS.toNanos(12));
        assertThat(metrics.value(0, NodeMetricReads.Part.WAIT_COUNT)).isOne();
        assertThat(metrics.value(60_000, NodeMetricReads.Part.OUTPUTS)).isZero();
    }

    @Test
    void ddlIsDeliveredWithoutARecordTimingSampleOrQueueWait() throws Exception {
        var delivered = new java.util.ArrayList<Envelope>();
        var sink = measured(rows -> {
            delivered.addAll(rows);
            return CompletableFuture.completedFuture(new WriteResult(0));
        }, 1);
        var ddl = Envelope.ddl(1, "orders", Map.of());
        sink.process(0, inbox(ddl));
        assertThat(sink.complete()).isTrue();
        wall.set(180_001);
        var metrics = collect(sink);
        assertThat(delivered).containsExactly(ddl);
        assertThat(metrics.value(0, NodeMetricReads.Part.INPUTS)).isZero();
        assertThat(metrics.value(0, NodeMetricReads.Part.SUCCEEDED)).isZero();
        assertThat(metrics.value(0, NodeMetricReads.Part.WAIT_COUNT)).isZero();
    }

    private SinkProcessor measured(Function<List<Envelope>, CompletionStage<WriteResult>> writes, int batchSize) throws Exception {
        var writer = new SinkWriter() {
            @Override public CompletionStage<WriteResult> write(List<Envelope> rows) { return writes.apply(rows); }
            @Override public void close() { }
        };
        var sink = new SinkProcessor(writer, null, null, 1, batchSize, FrontierGauge.none(), DeliveryGauge.none(),
                wall::get, "sink", true, null, 100, nanos::get);
        sink.init(new TestOutbox(new int[] {}, 128), new TestProcessorContext());
        sink.initializeNodeTiming();
        return sink;
    }

    private static Envelope row(int id) {
        return Envelope.insert(1, "orders", Map.of("id", id), null);
    }

    private static TestInbox inbox(Envelope... rows) {
        var inbox = new TestInbox();
        inbox.addAll(List.of(rows));
        return inbox;
    }

    private static Recorded collect(SinkProcessor sink) {
        var values = new Recorded();
        sink.provideDynamicMetrics(descriptor(), values);
        return values;
    }

    private static MetricDescriptorImpl descriptor() {
        return new MetricDescriptorImpl(SinkNodeMetricsTest::descriptor);
    }

    private static final class Recorded implements MetricsCollectionContext {
        private final Map<String, Map<String, Long>> minutes = new LinkedHashMap<>();

        long value(long minute, NodeMetricReads.Part part) {
            return minutes.getOrDefault(Long.toString(minute), Map.of()).getOrDefault(part.metric, 0L);
        }

        @Override public void collect(MetricDescriptor descriptor, String name, ProbeLevel level, ProbeUnit unit, long value) {
            var tags = new LinkedHashMap<String, String>();
            descriptor.readTags(tags::put);
            assertThat(tags).containsEntry(NodeMetricReads.NODE, "sink");
            minutes.computeIfAbsent(tags.get(NodeMetricReads.START), ignored -> new LinkedHashMap<>()).merge(name, value, Long::sum);
        }
        @Override public void collect(MetricDescriptor descriptor, Object source) { throw new AssertionError("Unexpected metric source"); }
        @Override public void collect(MetricDescriptor descriptor, String name, ProbeLevel level, ProbeUnit unit, double value) {
            throw new AssertionError("Unexpected floating point metric");
        }
        @Override public void collect(MetricDescriptor descriptor, long value) { throw new AssertionError("Unnamed metric"); }
        @Override public void collect(MetricDescriptor descriptor, double value) { throw new AssertionError("Unnamed metric"); }
    }
}
