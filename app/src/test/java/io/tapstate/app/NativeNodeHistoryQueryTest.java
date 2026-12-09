package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class NativeNodeHistoryQueryTest {
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    private static final Instant END = START.plus(PipelineNodeMetrics.WINDOW);
    private static final PipelineNodeMetrics.Execution EXECUTION = new PipelineNodeMetrics.Execution(7, 81);
    private static final String NODE = "map";

    @Test void carriesTheExpectedCollectorCountWithTheFactsThatActuallyArrived() {
        var left = minute("left", 2);
        var right = minute("right", 3);
        assertThat(NativeNodeHistoryQuery.points(List.of(left), Map.of(NODE, 2))).singleElement()
                .satisfies(point -> {
                    assertThat(point.collectors()).isEqualTo(1);
                    assertThat(point.expectedCollectors()).isEqualTo(2);
                    assertThat(point.counts().successfulInputs()).isEqualTo(2);
                    assertThat(point.coveredFrom()).isEqualTo(START);
                    assertThat(point.coveredTo()).isEqualTo(END);
                });
        assertThat(NativeNodeHistoryQuery.points(List.of(left, right), Map.of(NODE, 2))).singleElement()
                .satisfies(point -> {
                    assertThat(point.expectedCollectors()).isEqualTo(point.collectors());
                    assertThat(point.counts().successfulInputs()).isEqualTo(5);
                });
        assertThat(NativeNodeHistoryQuery.points(List.of(left), Map.of())).singleElement()
                .satisfies(point -> {
                    assertThat(point.expectedCollectors()).isNull();
                    assertThat(point.counts().successfulInputs()).isEqualTo(2);
                });
    }

    private static PipelineNodeMetrics.Minute minute(String collector, long inputs) {
        return new PipelineNodeMetrics.Minute(EXECUTION, NODE, collector, START, START, END,
                new PipelineNodeMetrics.Counts(inputs, inputs, inputs, null, null), List.of());
    }
}
