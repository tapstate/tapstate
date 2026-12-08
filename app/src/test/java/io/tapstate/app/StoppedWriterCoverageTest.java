package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SyncElement;
import io.tapstate.spi.store.*;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class StoppedWriterCoverageTest {
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
    private static final WorkloadClaimFence WRITER = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "pipeline"),
            new WorkloadOwner("node", "boot"), 3, 2, 1);
    private static final WorkloadClaimFence CONTROL = new WorkloadClaimFence(WRITER.key(), WRITER.owner(), 4, 2, 1);
    private static final ServeBlock.Inline SERVE = new ServeBlock.Inline("serve", FromRef.literal("nest"),
            List.of(new SyncElement("a", "mongo", null, null, null),
                    new SyncElement("b", "mongo", null, null, null)), null, null);
    private static final Set<String> TABLES = Set.of("orders");
    private static final String HASH = "0".repeat(64);
    private static final String A = "serve.a#0";
    private static final String B = "serve.b#0";
    private static final ChainPosition CONFIRMED = new ChainPosition(new SourceOrder(1, 12), "t12");
    private static final WriterProgress ACTIVE = new WriterProgress(CONFIRMED.order(), CONFIRMED);
    private static final WriterProgress IDLE = new WriterProgress(CONFIRMED.order(), null);
    private static final Map<String, List<String>> EXPECTED = Map.of("orders", List.of(A, B));

    private static ConsumerOffset cursor(boolean shared) {
        return new ConsumerOffset("consumer", shared ? Map.of("orders", 12L) : Map.of(),
                new ChainPosition(new SourceOrder(1, 13), "batch"), List.of("orders"), "start", 1,
                Map.of("orders", CONFIRMED), shared ? ConsumerProgressKind.SRS : ConsumerProgressKind.DIRECT_SOURCE);
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "lag", "advanced", "token", "roster", "gap", "run"})
    void aValidCursorCannotStandInForOneMissingOrConflictingWriter(String fault) {
        var progress = new java.util.HashMap<>(Map.of(A, ACTIVE, B, IDLE));
        var expected = EXPECTED;
        switch (fault) {
            case "missing" -> progress.remove(B);
            case "lag" -> progress.put(B, new WriterProgress(new SourceOrder(1, 11), null));
            case "advanced" -> {
                var next = new ChainPosition(new SourceOrder(1, 14), "t14");
                progress.put(B, new WriterProgress(next.order(), next));
            }
            case "token" -> progress.put(B, new WriterProgress(CONFIRMED.order(), new ChainPosition(CONFIRMED.order(), "other")));
            case "roster" -> { expected = Map.of("orders", List.of(A)); progress.remove(B); }
            case "gap" -> { expected = Map.of("orders", List.of(A, "serve.b#1")); progress.put("serve.b#1", progress.remove(B)); }
        }
        var run = new WriterRun(fault.equals("run") ? "g1" : "g2", expected, Map.of("orders", progress), 1L);
        assertThatThrownBy(() -> StoppedWriterCoverage.requireWriters(run, cursor(false), TABLES,
                Set.of("serve.a", "serve.b"), "g2", null)).isInstanceOf(TapstateException.class);
    }

    @Test void twoInputsOfOneNestMustUseTheSameExecutionRoster() {
        var run = new WriterRun("g2", EXPECTED, Map.of("orders", Map.of(A, ACTIVE, B, IDLE)), 1L);
        assertThatThrownBy(() -> StoppedWriterCoverage.requireWriters(run, cursor(false), TABLES,
                Set.of("serve.a", "serve.b"), "g2", Set.of(A, B, "serve.b#1")))
                .isInstanceOf(TapstateException.class);
    }

    @Test void aFullyLandedPrivateBatchCanEndAfterItsLastOutputButAnOpenBatchCannot() {
        var context = new DirectChannelContext(SCOPE, "channel", "input", "capture");
        var inputs = new PipelinePreparationInputs(HASH, Map.of("input", HASH), Map.of("input", TABLES),
                List.of(new DirectChannelPreparation(context, TABLES, ReadMode.SNAPSHOT_AND_CDC, "mc-" + HASH)));
        var views = mock(SrsStoreViews.class);
        var channels = mock(DirectChannelStore.class);
        when(views.directChannels(any(), any())).thenReturn(channels);
        var state = mock(DirectChannelProgress.class);
        when(channels.load(context)).thenReturn(state);
        when(state.context()).thenReturn(context);
        when(state.tables()).thenReturn(TABLES);
        when(state.cursor()).thenReturn(cursor(false));
        var window = mock(DirectCaptureWindow.class);
        when(state.current()).thenReturn(window);
        when(window.anchor()).thenReturn("start");
        when(state.writerRun()).thenReturn(new DirectWriterRun(1, WRITER,
                new WriterRun("g2", EXPECTED, Map.of("orders", Map.of(A, ACTIVE, B, IDLE)), 1L)));
        var result = StoppedWriterCoverage.capture(views, SCOPE, CONTROL, inputs, SERVE, () -> {});
        assertThat(result.confirmed("input", "orders")).isEqualTo(CONFIRMED);
        var reserved = new WorkloadClaimFence(CONTROL.key(), CONTROL.owner(), 4, 3, 1);
        when(window.pipelineFence()).thenReturn(WRITER);
        assertThat(StoppedWriterCoverage.retainedSwitch(views, SCOPE, reserved, inputs, SERVE, () -> {})).isEqualTo(result);
        assertThatThrownBy(() -> StoppedWriterCoverage.capture(views, SCOPE, reserved, inputs, SERVE, () -> {}))
                .isInstanceOf(TapstateException.class);
        when(window.pipelineFence()).thenReturn(reserved);
        assertThatThrownBy(() -> StoppedWriterCoverage.retainedSwitch(views, SCOPE, reserved, inputs, SERVE, () -> {}))
                .isInstanceOf(TapstateException.class);
        when(window.pendingCount()).thenReturn(1L);
        assertThatThrownBy(() -> StoppedWriterCoverage.capture(views, SCOPE, CONTROL, inputs, SERVE, () -> {}))
                .isInstanceOf(TapstateException.class);
    }

    @Test void aSharedConsumerCannotSkipBeyondItsWritersOrBorrowAnotherMembership() {
        var inputs = new PipelinePreparationInputs(HASH, Map.of("input", HASH), Map.of("input", TABLES), List.of());
        var views = mock(SrsStoreViews.class);
        var consumers = mock(SrsConsumerStore.class);
        when(views.srs(any(), any())).thenReturn(new SrsStores(mock(SrsChainStore.class), mock(SrsModelStore.class),
                mock(SrsLogStore.class), consumers));
        var context = new SrsConsumerContext(new SrsConsumerKey("chain", "pipeline", "input"), 2);
        var member = new SrsConsumerMembership(context, 4, false, TABLES, WRITER);
        when(consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
        var state = mock(SrsConsumerProgress.class);
        when(consumers.progress(context)).thenReturn(Optional.of(state));
        when(state.context()).thenReturn(context);
        when(state.membershipRevision()).thenReturn(4L);
        when(state.cursor()).thenReturn(cursor(true));
        when(state.writerRun()).thenReturn(new SrsConsumerWriterRun(4, WRITER, "g2", EXPECTED,
                Map.of("orders", Map.of(A, ACTIVE, B, IDLE))));
        when(state.ringDoneThrough()).thenReturn(Map.of("orders", 12L));
        assertThat(StoppedWriterCoverage.capture(views, SCOPE, CONTROL, inputs, SERVE, () -> {})
                .confirmed("input", "orders")).isEqualTo(CONFIRMED);
        when(state.ringDoneThrough()).thenReturn(Map.of("orders", 15L));
        assertThatThrownBy(() -> StoppedWriterCoverage.capture(views, SCOPE, CONTROL, inputs, SERVE, () -> {}))
                .isInstanceOf(TapstateException.class);
        when(state.ringDoneThrough()).thenReturn(Map.of("orders", 12L));
        when(state.membershipRevision()).thenReturn(5L);
        assertThatThrownBy(() -> StoppedWriterCoverage.capture(views, SCOPE, CONTROL, inputs, SERVE, () -> {}))
                .isInstanceOf(TapstateException.class);
    }

    @Test void aStoredRootCannotExceedTheWriterBoundaryOrSubstituteTheTokenAtThatBoundary() {
        StoppedWriterCoverage.requireCovered(CONFIRMED, new ChainPosition(SourceOrder.snapshotRow(1), null));
        for (var position : List.of(new ChainPosition(new SourceOrder(1, 13), "next"),
                new ChainPosition(new SourceOrder(2, 1), "future"), new ChainPosition(CONFIRMED.order(), "other"))) {
            assertThatThrownBy(() -> StoppedWriterCoverage.requireCovered(CONFIRMED, position))
                    .isInstanceOf(TapstateException.class);
        }
    }
}
