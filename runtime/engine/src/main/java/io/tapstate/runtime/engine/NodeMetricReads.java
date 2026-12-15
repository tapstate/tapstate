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
    static final String BUCKET_INDEX = "durationBucket";
    static final String BUCKET_VERSION = "node.processing.histogram.version";
    static final String SUCCESS_BIN = "node.processing.success.bin";
    static final String FAILURE_BIN = "node.processing.failure.bin";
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

        private static final boolean QUEUE_CALIBRATION_DISABLED =
                Boolean.getBoolean("tapstate.node-metrics.calibration-disable-queue");
        private static final boolean PRESSURE_CALIBRATION_DISABLED =
                Boolean.getBoolean("tapstate.node-metrics.calibration-disable-backpressure");

        boolean measuresWait() {
            if (waitMetric == null) return false;
            return this == ACK ? !QUEUE_CALIBRATION_DISABLED : !PRESSURE_CALIBRATION_DISABLED;
        }

        Mode(PipelineNodeMetrics.Metric metric, PipelineNodeMetrics.Unit unit, PipelineNodeMetrics.Metric waitMetric) {
            this.metric = metric;
            this.unit = unit;
            this.waitMetric = waitMetric;
        }
    }

    enum Part {
        COVERED_FROM("node.processing.covered.from"),
        COVERED_TO("node.processing.covered.to"),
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
        for (String name : List.of(BUCKET_VERSION, SUCCESS_BIN, FAILURE_BIN)) {
            for (var measurement : collected.get(name)) {
                if (!expectedJob.equals(measurement.tag(MetricTags.JOB))
                        || !expectedAttempt.equals(measurement.tag(MetricTags.EXECUTION))) continue;
                var scrape = identify(measurement);
                var fact = scrape == null ? null : groups.get(scrape);
                if (fact != null) fact.addHistogram(name, measurement.tag(BUCKET_INDEX), measurement.value());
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
        private HistogramParts histogram;

        void addHistogram(String metric, String index, long value) {
            if (histogram == null) histogram = new HistogramParts();
            histogram.add(metric, index, value);
        }

        void add(Part part, long value) {
            if (value < 0 || values.putIfAbsent(part, value) != null) invalid = true;
        }

        Minute minute(Scrape scrape, Execution execution, Instant executionStarted) {
            Key key = scrape.key();
            Mode mode = key.mode();
            boolean waited = values.containsKey(Part.WAIT_COUNT);
            boolean hasCoverageEnd = values.containsKey(Part.COVERED_TO);
            if (invalid || waited != values.containsKey(Part.WAIT_NANOS) || waited && mode.waitMetric == null
                    || values.size() != (waited ? Part.values().length : Part.WAIT_COUNT.ordinal()) - (hasCoverageEnd ? 0 : 1)) {
                return null;
            }
            Instant start = Instant.ofEpochMilli(key.minuteMillis());
            Instant end = start.plus(PipelineNodeMetrics.WINDOW);
            Instant coveredFrom = Instant.ofEpochMilli(values.get(Part.COVERED_FROM));
            Instant coveredTo = hasCoverageEnd ? Instant.ofEpochMilli(values.get(Part.COVERED_TO)) : end;
            if (coveredFrom.isBefore(executionStarted)) coveredFrom = executionStarted;
            if (coveredTo.toEpochMilli() > scrape.timestamp()) return null;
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
                            values.get(Part.SUCCESS_NANOS), histogram == null ? null : histogram.success(successes)));
                    series.add(new Timing(mode.metric, mode.unit, PipelineNodeMetrics.Outcome.FAILURE, failures,
                            values.get(Part.FAILURE_NANOS), histogram == null ? null : histogram.failure(failures)));
                }
                if (waited) {
                    series.add(new Timing(mode.waitMetric, PipelineNodeMetrics.Unit.EVENT,
                            PipelineNodeMetrics.Outcome.NOT_APPLICABLE, values.get(Part.WAIT_COUNT),
                            values.get(Part.WAIT_NANOS), null));
                }
                return new Minute(execution, key.node(), key.collector(), start, coveredFrom, coveredTo, counts, series);
            } catch (IllegalArgumentException unavailable) {
                return null;
            }
        }

    }

    private static final class HistogramParts {
        private long version;
        private boolean invalid;
        private final long[] succeeded = new long[NodeDurationBuckets.COUNT];
        private final long[] failed = new long[NodeDurationBuckets.COUNT];

        void add(String metric, String index, long value) {
            if (BUCKET_VERSION.equals(metric)) {
                if (version != 0 || value != NodeDurationBuckets.VERSION) invalid = true;
                version = value;
                return;
            }
            try {
                int bucket = Integer.parseInt(index);
                var bins = SUCCESS_BIN.equals(metric) ? succeeded : failed;
                if (value <= 0 || bucket < 0 || bucket >= bins.length || bins[bucket] != 0) {
                    invalid = true;
                } else {
                    bins[bucket] = value;
                }
            } catch (NumberFormatException invalidIndex) {
                invalid = true;
            }
        }

        PipelineNodeMetrics.Distribution success(long count) {
            return valid() ? NodeDurationBuckets.distribution(count, succeeded) : null;
        }

        PipelineNodeMetrics.Distribution failure(long count) {
            return valid() ? NodeDurationBuckets.distribution(count, failed) : null;
        }

        private boolean valid() {
            return !invalid && version == NodeDurationBuckets.VERSION;
        }
    }
}
