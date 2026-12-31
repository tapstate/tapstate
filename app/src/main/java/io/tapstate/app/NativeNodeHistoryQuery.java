package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCacheNodeMetricsStore;
import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.PipelineNodeHistoryQuery;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.LifecycleError;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Counts;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Distribution;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Minute;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Timing;
import io.tapstate.spi.store.IoError;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Projects the scoped CACHE history without exposing processor identities or inventing missing points. */
final class NativeNodeHistoryQuery implements PipelineNodeHistoryQuery {
    private static final Duration READ_ALLOWANCE = Duration.ofSeconds(3);
    private final ArtifactQueryService artifacts;
    private final ThreeLayerStorePort store;
    private final Clock clock;

    NativeNodeHistoryQuery(ArtifactQueryService artifacts, ThreeLayerStorePort store, Clock clock) {
        this.artifacts = artifacts;
        this.store = store;
        this.clock = clock;
    }

    @Override
    public View read(String pipeline, Instant from, Instant to, PipelineNodeMetrics.Execution execution, List<String> nodes) {
        if (artifacts.get(pipeline).filter(artifact -> artifact.kind().equals("pipeline")).isEmpty()) {
            throw new TapstateException(LifecycleError.UNKNOWN_PIPELINE, Map.of("pipeline", pipeline), null);
        }
        Instant now = clock.instant();
        Instant cutoff = now.minus(PipelineNodeMetrics.RETENTION);
        Instant begin = from.isBefore(cutoff) ? cutoff : from;
        Instant end = to.isAfter(now) ? now : to;
        if (!begin.isBefore(end)) {
            return View.empty(!to.isAfter(cutoff) ? Status.OUTSIDE_RETENTION : Status.NO_RETAINED_SAMPLES,
                    end, end, cutoff);
        }
        if (store == null) return View.empty(Status.UNAVAILABLE, begin, end, cutoff);

        MongoCacheNodeMetricsStore.Selection found;
        try {
            var selection = store.selectNodeHistory(pipeline, begin, end, execution, nodes, MAX_NODES, READ_ALLOWANCE);
            if (selection.isEmpty()) return View.empty(Status.UNAVAILABLE, begin, end, cutoff);
            found = selection.orElseThrow();
        } catch (TapstateException unavailable) {
            if (unavailable.code() == ControlError.STORAGE_UNAVAILABLE || unavailable.code() == IoError.STORE_UNAVAILABLE
                    || unavailable.code() == IoError.DOCUMENT_UNREADABLE
                    || unavailable.code() == IoError.PIPELINE_INTENT_FENCED || unavailable.code() == IoError.CACHE_BUSINESS_FENCED
                    || unavailable.code() == IoError.CACHE_AUTH_FENCED || unavailable.code() == IoError.WORKLOAD_CLAIM_FENCED) {
                return View.empty(Status.UNAVAILABLE, begin, end, cutoff);
            }
            throw unavailable;
        }
        return project(found, begin, end, cutoff);
    }

    private static View project(MongoCacheNodeMetricsStore.Selection found, Instant begin, Instant end, Instant cutoff) {
        var selected = found.selected();
        var executions = new ArrayList<>(found.executions().stream().map(NativeNodeHistoryQuery::graph).toList());
        if (selected != null && found.executions().stream().noneMatch(selected::equals)) executions.add(graph(selected));
        var points = selected == null ? List.<Point>of() : points(found.minutes(), selected.graph().expectedCollectors());
        return new View(selected == null ? Status.NO_RETAINED_SAMPLES : Status.AVAILABLE, begin, end, cutoff, "PT1M",
                List.copyOf(executions), selected == null ? null : Graph.key(selected.graph().execution()), points, found.truncated());
    }

    private static Graph graph(MongoCacheNodeMetricsStore.GraphEntry entry) {
        var graph = entry.graph();
        return new Graph(Graph.key(graph.execution()), graph.definition(), graph.startedAt(), entry.observedThrough(),
                graph.nodes(), graph.edges());
    }

    private record Position(String node, Instant start) {}
    private record Series(PipelineNodeMetrics.Metric metric, PipelineNodeMetrics.Unit unit, PipelineNodeMetrics.Outcome result) {}

    static List<Point> points(List<Minute> source, Map<String, Integer> expectedCollectors) {
        var byPosition = new LinkedHashMap<Position, Aggregate>();
        for (var minute : source) {
            var key = new Position(minute.node(), minute.start());
            byPosition.computeIfAbsent(key, ignored -> new Aggregate()).add(minute);
        }
        return byPosition.entrySet().stream().map(entry -> entry.getValue().view(entry.getKey(),
                expectedCollectors.get(entry.getKey().node()))).toList();
    }

    private static final class Aggregate {
        private final Map<Series, Timing> timings = new LinkedHashMap<>();
        private Counts counts;
        private int collectors;
        private Instant commonFrom;
        private Instant commonTo;

        void add(Minute minute) {
            var row = minute.counts();
            if (counts == null) {
                counts = row;
            } else {
                counts = new Counts(add(counts.attemptedInputs(), row.attemptedInputs()),
                        add(counts.successfulInputs(), row.successfulInputs()), add(counts.outputRecords(), row.outputRecords()),
                        add(counts.confirmedRecords(), row.confirmedRecords()), add(counts.confirmedBatches(), row.confirmedBatches()));
            }
            if (commonFrom == null || minute.coveredFrom().isAfter(commonFrom)) commonFrom = minute.coveredFrom();
            if (commonTo == null || minute.coveredTo().isBefore(commonTo)) commonTo = minute.coveredTo();
            collectors++;
            for (var timing : minute.timings()) {
                var key = new Series(timing.metric(), timing.unit(), timing.outcome());
                timings.merge(key, timing, Aggregate::merge);
            }
        }

        Point view(Position key, Integer expectedCollectors) {
            boolean sharedCoverage = commonFrom.isBefore(commonTo);
            return new Point(key.node(), key.start(), key.start().plus(PipelineNodeMetrics.WINDOW),
                    sharedCoverage ? commonFrom : null, sharedCoverage ? commonTo : null,
                    collectors, counts, List.copyOf(timings.values()), expectedCollectors);
        }

        private static Long add(Long left, Long right) {
            return left == null || right == null ? null : left + right;
        }

        private static Timing merge(Timing left, Timing right) {
            return new Timing(left.metric(), left.unit(), left.outcome(), left.count() + right.count(),
                    left.sumNanos() + right.sumNanos(), merge(left.distribution(), right.distribution()));
        }

        private static Distribution merge(Distribution left, Distribution right) {
            if (left == null || right == null || left.version() != right.version()
                    || left.bins().size() != right.bins().size()) return null;
            var bins = new ArrayList<Long>(left.bins().size());
            for (int index = 0; index < left.bins().size(); index++) {
                bins.add(left.bins().get(index) + right.bins().get(index));
            }
            return new Distribution(left.version(), bins);
        }
    }
}
