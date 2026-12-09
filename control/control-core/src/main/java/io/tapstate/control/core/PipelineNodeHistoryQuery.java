package io.tapstate.control.core;

import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import java.time.Instant;
import java.util.List;

/** Authorized read of the observed execution graph and its retained logical-node facts. */
@FunctionalInterface
public interface PipelineNodeHistoryQuery {
    int MAX_NODES = 32;

    View read(String pipeline, Instant from, Instant to, PipelineNodeMetrics.Execution execution, List<String> nodes);

    enum Status { AVAILABLE, NO_RETAINED_SAMPLES, OUTSIDE_RETENTION, UNAVAILABLE }

    record Graph(String execution, String definition, Instant startedAt, Instant observedThrough,
            List<PipelineNodeMetrics.Node> nodes, List<PipelineNodeMetrics.Edge> edges) {
        public static String key(PipelineNodeMetrics.Execution execution) {
            return Long.toUnsignedString(execution.jobId()) + "/" + Long.toUnsignedString(execution.executionId());
        }
    }

    // Collector identities stay private. An absent expected count means completeness cannot be established.
    record Point(String node, Instant from, Instant to, Instant coveredFrom, Instant coveredTo, int collectors,
            PipelineNodeMetrics.Counts counts, List<PipelineNodeMetrics.Timing> timings, Integer expectedCollectors) {
        public Point(String node, Instant from, Instant to, Instant coveredFrom, Instant coveredTo, int collectors,
                PipelineNodeMetrics.Counts counts, List<PipelineNodeMetrics.Timing> timings) {
            this(node, from, to, coveredFrom, coveredTo, collectors, counts, timings, null);
        }
    }

    record View(Status status, Instant from, Instant to, Instant retentionCutoff, String resolution,
            List<Graph> executions, String selectedExecution, List<Point> points, boolean truncated) {
        public static View empty(Status status, Instant from, Instant to, Instant cutoff) {
            return new View(status, from, to, cutoff, "PT1M", List.of(), null, List.of(), false);
        }
    }
}
