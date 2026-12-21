package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

import io.tapstate.control.core.*;
import io.tapstate.core.lifecycle.*;
import io.tapstate.core.model.*;
import io.tapstate.spi.store.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class PipelineLifecycleWithoutMetricsTest {
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);

    @Test void listAndDetailUseTheEngineWithoutInventingAMetricsObservation() {
        var memory = new InMemoryStorePort();
        memory.artifacts().save(new PipelineResource("orders", null, List.of(SourceRef.bare("input")), List.of(),
                null, null, null, Map.of()));
        var current = new AtomicReference<>(Optional.of(PipelineState.RUNNING));
        var desired = new AtomicReference<>(PipelineState.RUNNING);
        var store = mock(StorePort.class);
        when(store.desired()).thenReturn(memory.desired());
        when(store.pipelineCatalogStates(List.of("orders"))).thenAnswer(call -> Map.of("orders",
                new StorePort.PipelineCatalogState(Optional.empty(), Optional.of(new DesiredState("orders", desired.get(), "hash")),
                        Optional.empty(), false, PipelineState.RUNNING, SCOPE)));
        var artifacts = new ArtifactQueryService(memory.artifacts());
        var diagnostics = new PipelineStatusDiagnostics() {
            @Override public Optional<ObservationFailure> failure(String id, PipelineState observed) { return Optional.empty(); }
            @Override public Optional<PipelineState> currentState(String id, PipelineIntentScope scope) {
                assertThat(id).isEqualTo("orders"); assertThat(scope).isEqualTo(SCOPE); return current.get();
            }
        };
        var observations = new PipelineObservationQueryService(artifacts, memory.observations(), ExecutionPlans.NONE,
                List::of, diagnostics);
        var catalog = new PipelineCatalogService(artifacts, new PipelineDraftService(mock(PipelineDraftStore.class)), observations, store);
        var detail = catalog.find("orders").orElseThrow();
        assertThat(detail.status().displayState()).isEqualTo(PipelineCatalogItem.UiState.RUNNING);
        assertThat(detail.status().state()).isEqualTo(PipelineCatalogItem.DisplayState.RUNNING);
        assertThat(catalog.list()).containsExactly(detail);
        assertThat(detail.status().observedState()).isNull();
        assertThat(detail.status().observedAt()).isNull();
        assertThat(memory.observations().read("orders")).isEmpty();

        desired.set(PipelineState.STOPPED);
        assertThat(catalog.find("orders").orElseThrow().status().displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPING);
        desired.set(PipelineState.RUNNING);
        current.set(Optional.empty());
        assertThat(catalog.find("orders").orElseThrow().status().displayState()).isEqualTo(PipelineCatalogItem.UiState.STARTING);
        assertThat(catalog.find("orders").orElseThrow().status().state()).isEqualTo(PipelineCatalogItem.DisplayState.STARTING);
    }

    @Test void stopResultsUseTheBatchedIntentAndCompletionFacts() {
        var memory = new InMemoryStorePort();
        var facts = Map.of(
                "clearing", stopFacts("clearing", PipelineState.STOPPED, true, false),
                "cleared", stopFacts("cleared", PipelineState.STOPPED, false, true),
                "retained", stopFacts("retained", PipelineState.STOPPED, false, false),
                "pending", stopFacts("pending", PipelineState.RUNNING, false, false));
        for (String id : facts.keySet()) {
            memory.artifacts().save(new PipelineResource(id, null, List.of(SourceRef.bare("input")), List.of(),
                    null, null, null, Map.of()));
        }
        var fallback = mock(DesiredStore.class);
        var store = mock(StorePort.class);
        when(store.desired()).thenReturn(fallback);
        when(store.pipelineCatalogStates(anyList())).thenReturn(facts);
        var artifacts = new ArtifactQueryService(memory.artifacts());
        var observations = new PipelineObservationQueryService(artifacts, memory.observations());
        var catalog = new PipelineCatalogService(
                artifacts, new PipelineDraftService(mock(PipelineDraftStore.class)), observations, store);

        var listed = catalog.list();
        for (var item : listed) {
            assertThat(catalog.find(item.id())).contains(item);
        }
        assertThat(listed).extracting(item -> item.status().stopState())
                .containsExactly(PipelineCatalogItem.StopState.CLEARED, PipelineCatalogItem.StopState.CLEARING,
                        null, PipelineCatalogItem.StopState.RETAINED);
        var clearing = catalog.find("clearing").orElseThrow().status();
        assertThat(clearing.displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPING);
        assertThat(clearing.failure()).isNull();
        assertThat(clearing.observedState()).isNull();
        assertThat(clearing.observedAt()).isNull();
        assertThat(clearing.lastIncrementalEvent()).isEqualTo(new LastIncrementalEvent(Instant.EPOCH,
                Map.of("input", Instant.EPOCH)));
        verifyNoInteractions(fallback);
    }

    @Test void stoppedCheckpointWithoutObservationStaysStoppedUnlessClearing() {
        var memory = new InMemoryStorePort();
        var unreadable = new io.tapstate.core.common.TapstateException(
                IoError.DOCUMENT_UNREADABLE, Map.of("id", "unreadable", "field", "targetState"), null);
        var facts = Map.of(
                "cleared", new StorePort.PipelineCatalogState(Optional.empty(),
                        Optional.of(new DesiredState("cleared", PipelineState.STOPPED, "hash", false)),
                        Optional.empty(), false, PipelineState.STOPPED, SCOPE, true),
                "retained", new StorePort.PipelineCatalogState(Optional.empty(),
                        Optional.of(new DesiredState("retained", PipelineState.STOPPED, "hash", false)),
                        Optional.empty(), false, PipelineState.STOPPED, SCOPE, false),
                "clearing", new StorePort.PipelineCatalogState(Optional.empty(),
                        Optional.of(new DesiredState("clearing", PipelineState.STOPPED, "hash", true)),
                        Optional.empty(), false, PipelineState.STOPPED, SCOPE, false),
                "starting", new StorePort.PipelineCatalogState(Optional.empty(),
                        Optional.of(new DesiredState("starting", PipelineState.RUNNING, "hash", false)),
                        Optional.empty(), false, PipelineState.STOPPED, SCOPE, false),
                "unreadable", new StorePort.PipelineCatalogState(Optional.empty(),
                        Optional.empty(),
                        Optional.of(unreadable), false, PipelineState.STOPPED, SCOPE, false));
        for (String id : facts.keySet()) {
            memory.artifacts().save(new PipelineResource(id, null, List.of(SourceRef.bare("input")), List.of(),
                    null, null, null, Map.of()));
        }
        var fallback = mock(DesiredStore.class);
        var store = mock(StorePort.class);
        when(store.desired()).thenReturn(fallback);
        when(store.pipelineCatalogStates(anyList())).thenReturn(facts);
        var artifacts = new ArtifactQueryService(memory.artifacts());
        var observations = new PipelineObservationQueryService(artifacts, memory.observations());
        var catalog = new PipelineCatalogService(
                artifacts, new PipelineDraftService(mock(PipelineDraftStore.class)), observations, store);

        var cleared = catalog.find("cleared").orElseThrow().status();
        assertThat(cleared.state()).isEqualTo(PipelineCatalogItem.DisplayState.STOPPED);
        assertThat(cleared.displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPED);
        assertThat(cleared.stopState()).isEqualTo(PipelineCatalogItem.StopState.CLEARED);
        assertThat(cleared.observedState()).isNull();
        assertThat(cleared.observedAt()).isNull();

        var retained = catalog.find("retained").orElseThrow().status();
        assertThat(retained.state()).isEqualTo(PipelineCatalogItem.DisplayState.STOPPED);
        assertThat(retained.displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPED);
        assertThat(retained.stopState()).isEqualTo(PipelineCatalogItem.StopState.RETAINED);
        assertThat(retained.observedState()).isNull();
        assertThat(retained.observedAt()).isNull();

        var clearing = catalog.find("clearing").orElseThrow().status();
        assertThat(clearing.state()).isEqualTo(PipelineCatalogItem.DisplayState.STOPPED);
        assertThat(clearing.displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPING);
        assertThat(clearing.stopState()).isEqualTo(PipelineCatalogItem.StopState.CLEARING);

        var starting = catalog.find("starting").orElseThrow().status();
        assertThat(starting.state()).isEqualTo(PipelineCatalogItem.DisplayState.STOPPED);
        assertThat(starting.displayState()).isEqualTo(PipelineCatalogItem.UiState.STARTING);
        assertThat(starting.stopState()).isNull();

        var unread = catalog.find("unreadable").orElseThrow().status();
        assertThat(unread.state()).isEqualTo(PipelineCatalogItem.DisplayState.STOPPED);
        assertThat(unread.displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPED);
        assertThat(unread.desiredState()).isNull();
        assertThat(unread.intentReadFailure()).isNotNull();
        assertThat(unread.intentReadFailure().code()).isEqualTo(IoError.DOCUMENT_UNREADABLE.code());
        verifyNoInteractions(fallback);
    }

    private static StorePort.PipelineCatalogState stopFacts(
            String id, PipelineState checkpoint, boolean purge, boolean cleared) {
        var priorFailure = purge ? new ObservationFailure(IoError.PIPELINE_INTENT_FENCED.code(),
                Map.of("pipeline", id)) : null;
        var observation = new Observation(id, checkpoint, Map.of(), Map.of(), Map.of(), priorFailure,
                Instant.EPOCH, List.of(), null, new LastIncrementalEvent(Instant.EPOCH, Map.of("input", Instant.EPOCH)));
        return new StorePort.PipelineCatalogState(Optional.of(observation),
                Optional.of(new DesiredState(id, PipelineState.STOPPED, "hash", purge)),
                Optional.empty(), false, checkpoint, null, cleared);
    }
}
