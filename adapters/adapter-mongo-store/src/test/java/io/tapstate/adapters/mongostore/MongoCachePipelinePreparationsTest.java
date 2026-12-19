package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.ReadMode;
import io.tapstate.spi.store.DirectChannelContext;
import io.tapstate.spi.store.DirectChannelPreparation;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineCachePreparations;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelinePreparationInputs;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MongoCachePipelinePreparationsTest {
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster", 1, "cache", "flow", 2);
    private static final String ORIGINAL = "a".repeat(64);
    private static final String EDITED = "b".repeat(64);

    @Test void aChangedSourceCarriesTheComparedVersionsOnTheIdentityRefusal() {
        var original = inputs(ORIGINAL, "original");
        var edited = inputs(EDITED, "replacement");
        assertThatThrownBy(() -> MongoCachePipelinePreparations.verifyTableSelection(SCOPE, edited, original))
                .isInstanceOfSatisfying(PipelineCachePreparations.BoundSourceRevisionChanged.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN);
                    assertThat(failure.requested()).isEqualTo(ORIGINAL);
                    assertThat(failure.latest()).isEqualTo(EDITED);
                });
    }

    @Test void aDifferentCaptureWithTheSameSourceVersionKeepsTheIdentityRefusal() {
        var original = inputs(ORIGINAL, "original");
        var otherCapture = inputs(ORIGINAL, "replacement");
        assertThatThrownBy(() -> MongoCachePipelinePreparations.verifyTableSelection(SCOPE, otherCapture, original))
                .isExactlyInstanceOf(TapstateException.class)
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN));
    }

    @Test void removingASourceBindingFromRetainedInputsRefusesUnprovenIdentity() {
        var original = new PipelinePreparationInputs(ORIGINAL,
                Map.of("source_a", ORIGINAL, "source_b", EDITED),
                Map.of("source_a", Set.of("orders"), "source_b", Set.of("customers")),
                List.of());
        var removed = new PipelinePreparationInputs(ORIGINAL,
                Map.of("source_a", ORIGINAL),
                Map.of("source_a", Set.of("orders")),
                List.of());
        assertThatThrownBy(() -> MongoCachePipelinePreparations.verifyTableSelection(SCOPE, removed, original))
                .isExactlyInstanceOf(TapstateException.class)
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN));
    }

    @Test void nonEmptySourceEmptiedRefusesUnprovenIdentity() {
        var original = new PipelinePreparationInputs(ORIGINAL,
                Map.of("source_a", ORIGINAL),
                Map.of("source_a", Set.of("orders")),
                List.of());
        var emptied = new PipelinePreparationInputs(ORIGINAL,
                Map.of("source_a", ORIGINAL),
                Map.of("source_a", Set.of()),
                List.of());
        assertThatThrownBy(() -> MongoCachePipelinePreparations.verifyTableSelection(SCOPE, emptied, original))
                .isExactlyInstanceOf(TapstateException.class)
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN));
    }

    @Test void snapshotOnlyReductionRefusesUnprovenIdentityWhileSharedCdcReductionRemainsAllowed() {
        var original = new PipelinePreparationInputs(ORIGINAL,
                Map.of("source", ORIGINAL),
                Map.of("source", Set.of("orders", "customers")),
                List.of());
        var shrunk = new PipelinePreparationInputs(ORIGINAL,
                Map.of("source", EDITED),
                Map.of("source", Set.of("orders")),
                List.of());
        assertThatThrownBy(() -> MongoCachePipelinePreparations.verifyTableSelection(
                SCOPE, shrunk, original, ReadMode.SNAPSHOT_ONLY, false))
                .isExactlyInstanceOf(TapstateException.class)
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN));
        MongoCachePipelinePreparations.verifyTableSelection(SCOPE, shrunk, original, ReadMode.CDC_ONLY, false);
    }

    @Test void clearedStartRequiresSameSourceRevisionEvenWithoutDirectChannels() {
        var tables = Map.of("source", Set.of("orders"));
        var original = new PipelinePreparationInputs(ORIGINAL, Map.of("source", ORIGINAL), tables, List.of());
        var edited = new PipelinePreparationInputs(ORIGINAL, Map.of("source", EDITED), tables, List.of());

        MongoCachePipelinePreparations.verifyTableSelection(SCOPE, original, original, ReadMode.SNAPSHOT_ONLY, true);
        assertThatThrownBy(() -> MongoCachePipelinePreparations.verifyTableSelection(
                SCOPE, edited, original, ReadMode.SNAPSHOT_ONLY, true))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN));
        MongoCachePipelinePreparations.verifyTableSelection(SCOPE, edited, original, ReadMode.CDC_ONLY, false);
    }

    @Test void addingATableRequiresRebuildEvenIfTheSourceIsUnchanged() {
        var sources = Map.of("source", ORIGINAL);
        var original = new PipelinePreparationInputs(ORIGINAL, sources, Map.of("source", Set.of("orders")), List.of());
        var expanded = new PipelinePreparationInputs(
                ORIGINAL, sources, Map.of("source", Set.of("orders", "items")), List.of());
        assertThatThrownBy(() -> MongoCachePipelinePreparations.verifyTableSelection(
                SCOPE, expanded, original, ReadMode.SNAPSHOT_ONLY, true))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.PIPELINE_TABLE_SELECTION_REBUILD_REQUIRED);
                    assertThat(failure.args()).containsEntry("tables", "source.items");
                });
    }

    private static PipelinePreparationInputs inputs(String sourceHash, String capture) {
        var context = new DirectChannelContext(SCOPE, "channel", "source", capture);
        Set<String> tables = Set.of("orders");
        var channel = new DirectChannelPreparation(context, tables, ReadMode.SNAPSHOT_AND_CDC, "mc-" + sourceHash);
        return new PipelinePreparationInputs(ORIGINAL, Map.of("source", sourceHash),
                Map.of("source", tables), List.of(channel));
    }
}
