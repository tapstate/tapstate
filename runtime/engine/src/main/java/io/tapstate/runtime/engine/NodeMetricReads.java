package io.tapstate.runtime.engine;

import com.hazelcast.jet.Util;
import com.hazelcast.jet.core.metrics.JobMetrics;
import com.hazelcast.jet.core.metrics.Measurement;
import com.hazelcast.jet.core.metrics.MetricTags;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Counts;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Execution;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Minute;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Timing;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Only complete facts from one execution, collector and scrape can enter minute history. */
final class NodeMetricReads {
    static final String NODE = "logicalNode";
    static final String START = "windowStart";
    static final String MODE = "nodeSeries";
    enum Mode {
        EVENT(PipelineNodeMetrics.Metric.PROCESSING, PipelineNodeMetrics.Unit.EVENT, null),
        SOURCE(PipelineNodeMetrics.Metric.PROCESSING, PipelineNodeMetrics.Unit.BATCH, PipelineNodeMetrics.Metric.BACKPRESSURE),
        MERGE(null, null, PipelineNodeMetrics.Metric.BACKPRESSURE),
        WORK(PipelineNodeMetrics.Metric.PROCESSING, PipelineNodeMetrics.Unit.SHARED_WORK, PipelineNodeMetrics.Metric.BACKPRESSURE),
        NEST(PipelineNodeMetrics.Metric.PROCESSING, PipelineNodeMetrics.Unit.SHARED_WORK, PipelineNodeMetrics.Metric.BACKPRESSURE),
        ACK(PipelineNodeMetrics.Metric.ACKNOWLEDGEMENT, PipelineNodeMetrics.Unit.BATCH, PipelineNodeMetrics.Metric.QUEUE);

        final PipelineNodeMetrics.Metric metric;
        final PipelineNodeMetrics.Unit unit;
        final PipelineNodeMetrics.Metric waitMetric;

        Mode(PipelineNodeMetrics.Metric metric, PipelineNodeMetrics.Unit unit, PipelineNodeMetrics.Metric waitMetric) {
            this.metric = metric;
            this.unit = unit;
            this.waitMetric = waitMetric;
        }
    }

    enum Part {
        COVERED_FROM("node.processing.covered.from"),
        INPUTS("node.processing.input.count"),
        SUCCESS_INPUTS("node.processing.success.input.count"),
        SUCCEEDED("node.processing.success.count"),
        SUCCESS_NANOS("node.processing.success.duration"),
        OUTPUTS("node.processing.output.count"),
        FAILED("node.processing.failure.count"),
        FAILURE_NANOS("node.processing.failure.duration"),
        WAIT_COUNT("node.wait.count"),
        WAIT_NANOS("node.wait.duration");

        final String metric;
        Part(String metric) { this.metric = metric; }
    }

    private record Key(long minuteMillis, String node, String collector, Mode mode) {}
    private record Scrape(Key key, long timestamp) {}

    private NodeMetricReads() {}

    static List<Minute> completed(JobMetrics collected, Execution execution, Instant executionStarted) {
        var expectedJob = Util.idToString(execution.jobId());
        var expectedAttempt = Util.idToString(execution.executionId());
        Map<Scrape, Parts> groups = new LinkedHashMap<>();
        for (Part part : Part.values()) {
            for (var measurement : collected.get(part.metric)) {
                if (!expectedJob.equals(measurement.tag(MetricTags.JOB))
                        || !expectedAttempt.equals(measurement.tag(MetricTags.EXECUTION))) continue;
                Scrape scrape = identify(measurement);
                if (scrape != null) groups.computeIfAbsent(scrape, ignored -> new Parts()).add(part, measurement.value());
            }
        }
        var newest = new LinkedHashMap<Key, Scrape>();
        for (var entry : groups.entrySet()) {
            Scrape scrape = entry.getKey();
            newest.merge(scrape.key(), scrape, (first, second) -> second.timestamp() > first.timestamp() ? second : first);
        }
        return newest.values().stream().map(scrape -> groups.get(scrape).minute(scrape, execution, executionStarted))
                .filter(java.util.Objects::nonNull).toList();
    }

    private static Scrape identify(Measurement measurement) {
        String node = measurement.tag(NODE);
        String member = measurement.tag(MetricTags.MEMBER);
        String vertex = measurement.tag(MetricTags.VERTEX);
        String processor = measurement.tag(MetricTags.PROCESSOR);
        String minute = measurement.tag(START);
        String mode = measurement.tag(MODE);
        if (node == null || member == null || vertex == null || processor == null || minute == null || mode == null) return null;
        try {
            long millis = Long.parseLong(minute);
            if (millis < 0 || Math.floorMod(millis, NodeMinuteTimer.MINUTE_MILLIS) != 0) return null;
            String identity = member.length() + ":" + member + vertex.length() + ":" + vertex + processor;
            var collector = UUID.nameUUIDFromBytes(identity.getBytes(StandardCharsets.UTF_8)).toString();
            return new Scrape(new Key(millis, node, collector, Mode.valueOf(mode)), measurement.timestamp());
        } catch (IllegalArgumentException unavailable) {
            return null;
        }
    }

    private static final class Parts {
        private final EnumMap<Part, Long> values = new EnumMap<>(Part.class);
        private boolean invalid;

        void add(Part part, long value) {
            if (value < 0 || values.putIfAbsent(part, value) != null) invalid = true;
        }

        Minute minute(Scrape scrape, Execution execution, Instant executionStarted) {
            Key key = scrape.key();
            Mode mode = key.mode();
            if (invalid || values.size() != (mode.waitMetric == null ? Part.WAIT_COUNT.ordinal() : Part.values().length)) {
                return null;
            }
            Instant start = Instant.ofEpochMilli(key.minuteMillis());
            Instant end = start.plus(PipelineNodeMetrics.WINDOW);
            Instant coveredFrom = Instant.ofEpochMilli(values.get(Part.COVERED_FROM));
            if (coveredFrom.isBefore(executionStarted)) coveredFrom = executionStarted;
            if (end.toEpochMilli() > scrape.timestamp()) return null;
            long successes = values.get(Part.SUCCEEDED);
            long failures = values.get(Part.FAILED);
            try {
                long inputs = values.get(Part.INPUTS);
                long outputs = values.get(Part.OUTPUTS);
                var counts = switch (mode) {
                    case EVENT -> new Counts(inputs, successes, outputs, null, null);
                    case ACK -> new Counts(inputs, outputs, null, outputs, successes);
                    case WORK -> new Counts(inputs, values.get(Part.SUCCESS_INPUTS), outputs, null, null);
                    case NEST -> new Counts(null, null, outputs, null, null);
                    case SOURCE, MERGE -> new Counts(null, outputs, outputs, null, null);
                };
                var series = new java.util.ArrayList<Timing>(3);
                if (mode.metric != null) {
                    series.add(new Timing(mode.metric, mode.unit, PipelineNodeMetrics.Outcome.SUCCESS, successes,
                            values.get(Part.SUCCESS_NANOS), null));
                    series.add(new Timing(mode.metric, mode.unit, PipelineNodeMetrics.Outcome.FAILURE, failures,
                            values.get(Part.FAILURE_NANOS), null));
                }
                if (mode.waitMetric != null) {
                    series.add(new Timing(mode.waitMetric, PipelineNodeMetrics.Unit.EVENT,
                            PipelineNodeMetrics.Outcome.NOT_APPLICABLE, values.get(Part.WAIT_COUNT),
                            values.get(Part.WAIT_NANOS), null));
                }
                return new Minute(execution, key.node(), key.collector(), start, coveredFrom, end, counts, series);
            } catch (IllegalArgumentException unavailable) {
                return null;
            }
        }

    }
}
