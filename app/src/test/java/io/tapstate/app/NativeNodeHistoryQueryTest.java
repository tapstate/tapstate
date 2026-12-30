package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import io.tapstate.adapters.mongostore.MongoCacheNodeMetricsStore.GraphEntry;
import io.tapstate.adapters.mongostore.MongoCacheNodeMetricsStore.Selection;
import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.PipelineNodeHistoryQuery;
import io.tapstate.control.core.PipelineNodeHistoryQuery.Status;
import io.tapstate.control.core.StoredArtifact;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.LifecycleError;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import io.tapstate.spi.store.IoError;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.Optional;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class NativeNodeHistoryQueryTest {
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    private static final Instant END = START.plus(PipelineNodeMetrics.WINDOW);
    private static final PipelineNodeMetrics.Execution EXECUTION = new PipelineNodeMetrics.Execution(7, 81);
    private static final String NODE = "map";

    private static final String PIPELINE = "orders";
    private static final List<String> NODES = List.of(NODE);
    private final ArtifactQueryService artifacts = mock(ArtifactQueryService.class);
    private final ThreeLayerStorePort store = mock(ThreeLayerStorePort.class);
    private final Clock clock = Clock.fixed(END, ZoneOffset.UTC);
    private final NativeNodeHistoryQuery query = new NativeNodeHistoryQuery(artifacts, store, clock);

    @org.junit.jupiter.api.BeforeEach
    void registerPipeline() {
        when(artifacts.get(PIPELINE)).thenReturn(Optional.of(new StoredArtifact(PIPELINE, "pipeline", "yaml", "hash")));
    }

    @Test void unknownArtifactNeverReadsTheCache() {
        when(artifacts.get("other")).thenReturn(Optional.of(new StoredArtifact("other", "source", "yaml", "hash")));
        for (String name : List.of("other", "deleted")) {
            assertThatThrownBy(() -> query.read(name, START, END, EXECUTION, NODES))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(LifecycleError.UNKNOWN_PIPELINE));
        }
        verifyNoInteractions(store);
    }

    @Test void separatesExpiredFutureAndUnavailableWindowsWithoutReadingStorage() {
        Instant cutoff = END.minus(PipelineNodeMetrics.RETENTION);
        assertThat(query.read(PIPELINE, cutoff.minusSeconds(60), cutoff, null, NODES).status())
                .isEqualTo(Status.OUTSIDE_RETENTION);
        assertThat(query.read(PIPELINE, END, END.plusSeconds(60), null, NODES).status())
                .isEqualTo(Status.NO_RETAINED_SAMPLES);
        var noCache = new NativeNodeHistoryQuery(artifacts, null, clock);
        assertThat(noCache.read(PIPELINE, START, END, null, NODES).status()).isEqualTo(Status.UNAVAILABLE);
        verifyNoInteractions(store);
    }

    @Test void clipsToRetentionAndIncludesTheRequestedExecutionBeyondTheGraphPage() {
        var cutoff = END.minus(PipelineNodeMetrics.RETENTION);
        var old = new GraphEntry(new PipelineNodeMetrics.Graph(EXECUTION, "old", START,
                List.of(new PipelineNodeMetrics.Node(NODE, PipelineNodeMetrics.NodeKind.TRANSFORM)),
                List.of(), Map.of(NODE, 2)), END);
        var newer = new GraphEntry(new PipelineNodeMetrics.Graph(new PipelineNodeMetrics.Execution(7, 82), "new",
                START.plusSeconds(10), old.graph().nodes(), List.of()), END);
        when(store.selectNodeHistory(PIPELINE, cutoff, END, EXECUTION, NODES, 32, Duration.ofSeconds(3)))
                .thenReturn(Optional.of(new Selection(List.of(newer), old, List.of(minute("one", 2)), true)));
        var result = query.read(PIPELINE, cutoff.minusSeconds(1), END.plusSeconds(1), EXECUTION, NODES);
        assertThat(result.status()).isEqualTo(Status.AVAILABLE);
        assertThat(result.from()).isEqualTo(cutoff);
        assertThat(result.to()).isEqualTo(END);
        assertThat(result.selectedExecution()).isEqualTo("7/81");
        assertThat(result.executions()).extracting(PipelineNodeHistoryQuery.Graph::definition).containsExactly("new", "old");
        assertThat(result.truncated()).isTrue();
        assertThat(result.points()).singleElement().satisfies(point -> {
            assertThat(point.expectedCollectors()).isEqualTo(2);
            assertThat(point.collectors()).isOne();
        });
    }

    @Test void absentExecutionAndUnavailableHistoryAreDifferentResults() {
        when(store.selectNodeHistory(PIPELINE, START, END, EXECUTION, NODES, 32, Duration.ofSeconds(3)))
                .thenReturn(Optional.of(new Selection(List.of(), null, List.of(), false)))
                .thenThrow(new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of(), null))
                .thenThrow(new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null))
                .thenThrow(new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null))
                .thenThrow(new TapstateException(IoError.CACHE_AUTH_FENCED, Map.of(), null))
                .thenThrow(new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null))
                .thenThrow(new TapstateException(LifecycleError.UNKNOWN_PIPELINE, Map.of("pipeline", PIPELINE), null));
        var empty = query.read(PIPELINE, START, END, EXECUTION, NODES);
        assertThat(empty.status()).isEqualTo(Status.NO_RETAINED_SAMPLES);
        assertThat(empty.selectedExecution()).isNull();
        assertThat(empty.points()).isEmpty();
        for (int i = 0; i < 5; i++) {
            assertThat(query.read(PIPELINE, START, END, EXECUTION, NODES).status()).isEqualTo(Status.UNAVAILABLE);
        }
        assertThatThrownBy(() -> query.read(PIPELINE, START, END, EXECUTION, NODES))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(LifecycleError.UNKNOWN_PIPELINE));
    }

    @Test void rebuildRequiredPreservesTheOperatorConflict() {
        var rebuild = new TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED, Map.of("pipeline", PIPELINE), null);
        when(store.selectNodeHistory(PIPELINE, START, END, EXECUTION, NODES, 32, Duration.ofSeconds(3)))
                .thenThrow(rebuild);
        assertThatThrownBy(() -> query.read(PIPELINE, START, END, EXECUTION, NODES)).isSameAs(rebuild);
    }

    @Test void combinesOnlyCompatibleHistogramsAndOverlappingCollectorCoverage() {
        var first = timed("a", 0, 40, new PipelineNodeMetrics.Distribution(1, List.of(1L, 0L)));
        var second = timed("b", 10, 60, new PipelineNodeMetrics.Distribution(1, List.of(0L, 1L)));
        var point = NativeNodeHistoryQuery.points(List.of(first, second), Map.of()).getFirst();
        assertThat(point.coveredFrom()).isEqualTo(START.plusSeconds(10));
        assertThat(point.coveredTo()).isEqualTo(START.plusSeconds(40));
        assertThat(point.timings()).singleElement().satisfies(timing -> {
            assertThat(timing.count()).isEqualTo(2);
            assertThat(timing.sumNanos()).isEqualTo(42);
            assertThat(timing.distribution().bins()).containsExactly(1L, 1L);
        });
        for (var other : List.of(timed("b", 40, 60, null),
                timed("b", 40, 60, new PipelineNodeMetrics.Distribution(2, List.of(1L, 0L))),
                timed("b", 40, 60, new PipelineNodeMetrics.Distribution(1, List.of(1L, 0L, 0L))))) {
            var partial = NativeNodeHistoryQuery.points(List.of(first, other), Map.of()).getFirst();
            assertThat(partial.coveredFrom()).isNull();
            assertThat(partial.coveredTo()).isNull();
            assertThat(partial.timings().getFirst().distribution()).isNull();
            assertThat(partial.timings().getFirst().count()).isEqualTo(2);
        }
    }

    private static PipelineNodeMetrics.Minute timed(String collector, int from, int to, PipelineNodeMetrics.Distribution bins) {
        return new PipelineNodeMetrics.Minute(EXECUTION, NODE, collector, START, START.plusSeconds(from), START.plusSeconds(to),
                new PipelineNodeMetrics.Counts(1L, 1L, 1L, null, null), List.of(new PipelineNodeMetrics.Timing(
                        PipelineNodeMetrics.Metric.PROCESSING, PipelineNodeMetrics.Unit.EVENT,
                        PipelineNodeMetrics.Outcome.SUCCESS, 1, 21, bins)));
    }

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
