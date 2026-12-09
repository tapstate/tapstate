package io.tapstate.runtime.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.jet.Util;
import com.hazelcast.jet.core.metrics.JobMetrics;
import com.hazelcast.jet.core.metrics.Measurement;
import com.hazelcast.jet.core.metrics.MetricTags;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class NodeMetricReadsTest {
    private static final PipelineNodeMetrics.Execution EXECUTION = new PipelineNodeMetrics.Execution(101, 202);

    @Test
    void combinesOnlyTheCompleteFactFromOneScrapeAndExecution() {
        var facts = new LinkedHashMap<String, List<Measurement>>();
        for (var part : NodeMetricReads.Part.values()) {
            if (part.ordinal() >= NodeMetricReads.Part.WAIT_COUNT.ordinal()) continue;
            long value = switch (part) {
                case COVERED_FROM -> 69_000;
                case COVERED_TO -> 120_000;
                case INPUTS -> 3;
                case SUCCESS_INPUTS -> 2;
                case SUCCEEDED -> 2;
                case SUCCESS_NANOS -> 12_000;
                case OUTPUTS -> 0;
                case FAILED -> 1;
                case FAILURE_NANOS -> 8_000;
                case WAIT_COUNT, WAIT_NANOS -> throw new AssertionError(part);
            };
            long secondScrape = part == NodeMetricReads.Part.FAILED ? 120_200 : 120_100;
            facts.put(part.metric, List.of(
                    point(part, value, 120_050, "mapA", EXECUTION.executionId(), "processor-1"),
                    point(part, value, secondScrape, "mapB", EXECUTION.executionId(), "processor-2"),
                    point(part, value, 120_050, "otherAttempt", 303, "processor-1")));
        }

        facts.put(NodeMetricReads.BUCKET_VERSION, List.of(
                histogram(NodeMetricReads.BUCKET_VERSION, null, 1, 120_050, "mapA"),
                histogram(NodeMetricReads.BUCKET_VERSION, null, 1, 120_050, "otherAttempt")));
        facts.put(NodeMetricReads.SUCCESS_BIN, List.of(
                histogram(NodeMetricReads.SUCCESS_BIN, "10", 2, 120_050, "mapA")));
        facts.put(NodeMetricReads.FAILURE_BIN, List.of(
                histogram(NodeMetricReads.FAILURE_BIN, "10", 1, 120_053, "mapA")));

        assertThat(NodeMetricReads.completed(JobMetrics.of(facts), EXECUTION, Instant.ofEpochMilli(68_000)))
                .singleElement().satisfies(minute -> {
                    assertThat(minute.node()).isEqualTo("mapA");
                    assertThat(minute.start()).isEqualTo(Instant.ofEpochMilli(60_000));
                    assertThat(minute.coveredFrom()).isEqualTo(Instant.ofEpochMilli(69_000));
                    assertThat(minute.coveredTo()).isEqualTo(Instant.ofEpochMilli(120_000));
                    assertThat(minute.counts()).isEqualTo(new PipelineNodeMetrics.Counts(3L, 2L, 0L, null, null));
                    assertThat(minute.timings()).extracting(PipelineNodeMetrics.Timing::sumNanos)
                            .containsExactly(12_000L, 8_000L);
                    assertThat(minute.timings().getFirst().distribution().bins().get(10)).isEqualTo(2L);
                    assertThat(minute.timings().getLast().distribution()).isNull();
                });
    }

    private static Measurement histogram(String name, String index, long value, long timestamp, String node) {
        var tags = new LinkedHashMap<>(Map.of(MetricTags.JOB, Util.idToString(EXECUTION.jobId()),
                MetricTags.EXECUTION, Util.idToString(EXECUTION.executionId()),
                MetricTags.MEMBER, "member", MetricTags.VERTEX, "vertex", MetricTags.PROCESSOR, "processor-1",
                NodeMetricReads.NODE, node, NodeMetricReads.START, "60000", NodeMetricReads.MODE, NodeMetricReads.Mode.EVENT.name()));
        if (index != null) tags.put(NodeMetricReads.BUCKET_INDEX, index);
        return Measurement.of(name, value, timestamp, tags);
    }

    private static Measurement point(NodeMetricReads.Part part, long value, long timestamp, String node,
            long attempt, String processor) {
        return Measurement.of(part.metric, value, timestamp,
                Map.of(MetricTags.JOB, Util.idToString(EXECUTION.jobId()), MetricTags.EXECUTION, Util.idToString(attempt),
                        MetricTags.MEMBER, "member", MetricTags.VERTEX, "vertex", MetricTags.PROCESSOR, processor,
                        NodeMetricReads.NODE, node, NodeMetricReads.START, "60000",
                        NodeMetricReads.MODE, NodeMetricReads.Mode.EVENT.name()));
    }
}
