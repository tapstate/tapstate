package io.tapstate.runtime.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.ProbeLevel;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.internal.metrics.impl.MetricDescriptorImpl;
import com.hazelcast.jet.config.JobConfig;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.spi.transform.RowFilter;
import io.tapstate.spi.transform.TransformPort;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SelectedFilterNodeMetricsTest {
    private static final List<String> NODES = List.of("before", "visible", "merge", "after");

    @Test
    void recordsEachBusinessStageOnceAcrossBothVisibilityImagesAndACompleteDrop() throws Exception {
        var path = path();
        var port = path.factory("sink", SelectedFilterNodeMetricsTest::bind, targets()).get();
        var processor = new TransformProcessor(port);
        var outbox = new TestOutbox(128);
        processor.init(outbox, context());
        var update = new Envelope(Op.UPDATE, 1, "orders", Map.of("id", 1, "visible", true),
                Map.of("id", 1, "visible", false), null);
        processor.process(0, new TestInbox(List.of(update)));
        processor.process(0, new TestInbox(List.of(Envelope.insert(2, "orders", Map.of("id", 2, "visible", false), null))));
        close(processor);
        var facts = new Collected();
        processor.provideDynamicMetrics(descriptor(), facts);
        assertThat(outbox.<Envelope>queue(0)).singleElement().satisfies(row -> assertThat(row.op()).isEqualTo(Op.DELETE));
        assertThat(facts.value("before", NodeMetricReads.Part.SUCCESS_INPUTS.metric)).isEqualTo(2);
        assertThat(facts.value("before", NodeMetricReads.Part.OUTPUTS.metric)).isEqualTo(2);
        assertThat(facts.value("visible", NodeMetricReads.Part.SUCCESS_INPUTS.metric)).isEqualTo(2);
        assertThat(facts.value("visible", NodeMetricReads.Part.SUCCEEDED.metric)).isEqualTo(2);
        assertThat(facts.value("visible", NodeMetricReads.Part.OUTPUTS.metric)).isOne();
        assertThat(facts.value("after", NodeMetricReads.Part.SUCCESS_INPUTS.metric)).isOne();
        assertThat(facts.value("merge", NodeMetricReads.Part.OUTPUTS.metric)).isOne();
        assertThat(facts.value("merge", NodeMetricReads.Part.SUCCEEDED.metric)).isZero();
        assertThat(facts.value("visible", NodeMetricReads.Part.SUCCESS_NANOS.metric)).isPositive();

        var admission = path.admissionFactory("sink", SelectedFilterNodeMetricsTest::bind, targets(),
                path.factory("sink", SelectedFilterNodeMetricsTest::bind, targets())).get();
        assertThat(admission.transform(update)).singleElement().satisfies(row -> assertThat(row.op()).isEqualTo(Op.DELETE));
        var admissionFacts = new Collected();
        ((com.hazelcast.internal.metrics.DynamicMetricsProvider) admission).provideDynamicMetrics(descriptor(), admissionFacts);
        assertThat(admissionFacts.values).isEmpty();
        admission.close();
    }

    @Test
    void failedVisibilityHasItsOwnAttemptAndDoesNotCountDownstreamWork() throws Exception {
        var port = path().factory("sink", SelectedFilterNodeMetricsTest::bind, targets()).get();
        var processor = new TransformProcessor(port);
        processor.init(new TestOutbox(128), context());
        var inbox = new TestInbox(List.of(Envelope.insert(3, "orders", Map.of("id", 3, "explode", true), null)));
        assertThatThrownBy(() -> processor.process(0, inbox))
                .isInstanceOf(IllegalStateException.class).hasMessage("visibility failure");
        close(processor);
        var facts = new Collected();
        processor.provideDynamicMetrics(descriptor(), facts);
        assertThat(facts.value("before", NodeMetricReads.Part.SUCCESS_INPUTS.metric)).isOne();
        assertThat(facts.value("visible", NodeMetricReads.Part.INPUTS.metric)).isOne();
        assertThat(facts.value("visible", NodeMetricReads.Part.FAILED.metric)).isOne();
        assertThat(facts.value("visible", NodeMetricReads.Part.SUCCESS_INPUTS.metric)).isZero();
        assertThat(facts.value("visible", NodeMetricReads.Part.FAILURE_NANOS.metric)).isPositive();
        assertThat(facts.value("after", NodeMetricReads.Part.INPUTS.metric)).isZero();
        assertThat(facts.value("merge", NodeMetricReads.Part.OUTPUTS.metric)).isZero();
    }

    @Test
    void legacyRowsCountEveryStageButDoNotRunAfterAnEmptyOutput() throws Exception {
        var port = path().factory("sink", SelectedFilterNodeMetricsTest::bind, Map.of()).get();
        var processor = new TransformProcessor(port);
        var outbox = new TestOutbox(128);
        processor.init(outbox, context());
        var visible = Envelope.insert(1, "orders", Map.of("id", 1, "visible", true), null);
        var hidden = Envelope.insert(2, "orders", Map.of("id", 2, "visible", false), null);
        processor.process(0, new TestInbox(List.of(visible, hidden)));
        close(processor);
        var facts = new Collected();
        processor.provideDynamicMetrics(descriptor(), facts);
        assertThat(outbox.<Envelope>queue(0)).containsExactly(visible);
        assertThat(facts.value("before", NodeMetricReads.Part.SUCCESS_INPUTS.metric)).isEqualTo(2);
        assertThat(facts.value("visible", NodeMetricReads.Part.OUTPUTS.metric)).isOne();
        assertThat(facts.value("after", NodeMetricReads.Part.SUCCESS_INPUTS.metric)).isOne();
        assertThat(facts.value("merge", NodeMetricReads.Part.OUTPUTS.metric)).isOne();
    }

    @Test
    void aNullLegacyTransformOutputRecordsFailureAndPreservesTheInvariantError() throws Exception {
        var port = path().factory("sink", step -> () -> {
            if (step.id().equals("visible")) return bind(step).get();
            return row -> null;
        }, Map.of()).get();
        var processor = new TransformProcessor(port);
        processor.init(new TestOutbox(128), context());
        var inbox = new TestInbox(List.of(Envelope.insert(1, "orders", Map.of("id", 1), null)));
        assertThatThrownBy(() -> processor.process(0, inbox)).isInstanceOf(NullPointerException.class)
                .hasMessage("transform output");
        close(processor);
        var facts = new Collected();
        processor.provideDynamicMetrics(descriptor(), facts);
        assertThat(facts.value("before", NodeMetricReads.Part.FAILED.metric)).isOne();
        assertThat(facts.value("before", NodeMetricReads.Part.OUTPUTS.metric)).isZero();
        assertThat(facts.value("visible", NodeMetricReads.Part.INPUTS.metric)).isZero();
    }

    private static SelectedFilterBranches.Path path() {
        var from = FromClause.list(FromRef.literal("orders"));
        var map = new TransformBody.MapProjection(Map.of("id", FieldRule.rename("id")));
        return new SelectedFilterBranches.Path("orders", NODES, List.of(
                Step.inline("before", from, map, null),
                Step.inline("visible", from, new TransformBody.Filter("row.visible == true"), null),
                Step.inline("after", from, map, null)), null);
    }

    private static com.hazelcast.function.SupplierEx<TransformPort> bind(Step step) {
        return () -> step.id().equals("visible") ? new RowFilter() {
            @Override public boolean visible(Envelope row, boolean earlier) {
                var image = earlier ? row.before() : row.after();
                if (Boolean.TRUE.equals(image.get("explode"))) throw new IllegalStateException("visibility failure");
                return Boolean.TRUE.equals(image.get("visible"));
            }
            @Override public List<Envelope> transform(Envelope row) {
                return visible(row, false) ? List.of(row) : List.of();
            }
        } : row -> List.of(row);
    }

    private static Map<String, SinkTarget> targets() {
        return Map.of("orders", new SinkTarget("orders", List.of("id"), true));
    }

    private static TestProcessorContext context() {
        var nodes = NODES.stream().map(node -> new PipelineNodeMetrics.Node(node, node.equals("merge")
                ? PipelineNodeMetrics.NodeKind.MERGE : PipelineNodeMetrics.NodeKind.TRANSFORM)).toList();
        var definition = new PipelineNodeMetrics.Definition("selected-filter", nodes, List.of(), 1, Map.of(), Map.of());
        return new TestProcessorContext().setVertexName("selected-filter.sink.0")
                .setJobConfig(new JobConfig().setName("selected-filter").setArgument(Engine.NODE_METRICS_DEFINITION, definition));
    }

    private static void close(TransformProcessor processor) throws InterruptedException {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(1);
        while (Math.floorMod(System.currentTimeMillis(), 60_000) == 0) {
            if (System.nanoTime() >= deadline) throw new AssertionError("minute boundary did not advance");
            Thread.onSpinWait();
        }
        processor.close();
    }

    private static MetricDescriptorImpl descriptor() {
        return new MetricDescriptorImpl(SelectedFilterNodeMetricsTest::descriptor);
    }

    private static final class Collected implements MetricsCollectionContext {
        private final Map<String, Map<String, Long>> values = new LinkedHashMap<>();

        long value(String node, String metric) { return values.getOrDefault(node, Map.of()).getOrDefault(metric, 0L); }

        @Override public void collect(MetricDescriptor descriptor, String name, ProbeLevel level, ProbeUnit unit, long value) {
            var tags = new LinkedHashMap<String, String>();
            descriptor.readTags(tags::put);
            var node = tags.get(NodeMetricReads.NODE);
            if (node != null) values.computeIfAbsent(node, ignored -> new LinkedHashMap<>()).merge(name, value, Long::sum);
        }
        @Override public void collect(MetricDescriptor descriptor, Object source) { throw new AssertionError("Unexpected metric source"); }
        @Override public void collect(MetricDescriptor descriptor, String name, ProbeLevel level, ProbeUnit unit, double value) {
            throw new AssertionError("Unexpected floating-point minute fact");
        }
        @Override public void collect(MetricDescriptor descriptor, long value) { throw new AssertionError("Unnamed metric"); }
        @Override public void collect(MetricDescriptor descriptor, double value) { throw new AssertionError("Unnamed metric"); }
    }
}
