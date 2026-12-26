package io.tapstate.app;

import io.tapstate.adapters.mongostore.*;
import io.tapstate.control.core.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.*;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.srs.CaptureId;
import io.tapstate.spi.store.*;
import org.junit.jupiter.api.Test;
import java.time.*;
import java.util.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class NativeSourcePositionEditsTest {
    @Test void failedMutationAttemptsEveryOriginalCaptureReleaseAndKeepsItsPrimaryFailure() {
        var f = new Fixture(); var original = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
        var cleanup = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        var command = f.edits.prepare("flow", f.current, f.moves);
        doThrow(original).when(f.writes).rewrite(any(), any(), any());
        doThrow(cleanup).when(f.captures).release(f.first);
        assertThatThrownBy(command::run).isSameAs(original).satisfies(error -> assertThat(error.getSuppressed()).contains(cleanup));
        verify(f.captures).release(f.second); verify(f.control).close();
    }
    @Test void aCommandDelayedByAuditRefusesChangedConfigurationBeforeAcquiringAnyOwner() {
        var f = new Fixture(); var command = f.edits.prepare("flow", f.current, f.moves);
        when(f.configuration.configurationRevision()).thenReturn(2L);
        assertThatThrownBy(command::run).isInstanceOf(TapstateException.class);
        verifyNoInteractions(f.owners); verifyNoInteractions(f.writes); verifyNoInteractions(f.captures);
    }
    @Test void aDelayedCommandCannotAdoptANewGenerationEvenWithAnUnchangedDefinitionAndRevision() {
        var f = new Fixture(); var command = f.edits.prepare("flow", f.current, f.moves);
        when(f.port.scope("flow")).thenReturn(new PipelineIntentScope("cluster",1,"cache","flow",2));
        assertThatThrownBy(command::run).isInstanceOf(TapstateException.class);
        verifyNoInteractions(f.owners); verifyNoInteractions(f.writes); verifyNoInteractions(f.captures);
    }
    @Test void positionPreparationDoesNotFenceAnUnattachedReaderWithDifferentLocalSettings() {
        var f = new Fixture(true);
        assertThatCode(() -> f.edits.prepare("flow", f.current, f.moves)).doesNotThrowAnyException();
        verify(f.port, never()).scope("other");
        verifyNoInteractions(f.owners, f.writes, f.captures);
    }

    @Test
    void anUnmaterializedSwitchOnAnotherPipelineDoesNotBreakTheReaderScan() {
        var f = new Fixture();
        ArtifactStore artifacts = f.configuration.artifacts();
        var inventory = new ArrayList<>(artifacts.list());
        inventory.add(new PipelineResource("unmaterialized", null,
                List.of(SourceRef.of("source-a", null, Map.of(), "input")),
                null, null, null, null, null));
        when(artifacts.list()).thenReturn(inventory);

        assertThatCode(() -> f.edits.prepare("flow", f.current, f.moves)).doesNotThrowAnyException();
        verify(f.port, never()).scope("unmaterialized");
    }

    @Test void aRunningReaderWithASeparateRetainedLogDoesNotOwnTheNormalizedPosition() {
        var f = new Fixture();
        var artifacts = f.configuration.artifacts();
        var source = new SourceResource("peer", null, "fixture", Map.of("database", "a", "preImage", true),
                null, null, new Srs("shared-key", null, null, null, null), null);
        var ref = new SourceRef.Spec("peer", true, Map.of("preImage", true), "alias");
        var reader = new PipelineResource("other", null, List.of(ref), null, null, null, null, null);
        var inventory = new ArrayList<>(artifacts.list());
        inventory.add(source);
        inventory.add(reader);
        when(artifacts.list()).thenReturn(inventory);
        when(artifacts.get("peer")).thenReturn(Optional.of(source));
        var scope = new PipelineIntentScope("cluster", 1, "cache", "other", 1);
        when(f.port.scope("other")).thenReturn(scope);
        when(f.configuration.preparations().read("other")).thenReturn(Optional.of(
                new PipelinePreparation("other", 1, PipelinePreparation.Phase.UNASSIGNED, null, null, null)));
        when(f.port.desired().read("other")).thenReturn(Optional.of(new io.tapstate.core.lifecycle.DesiredState(
                "other", io.tapstate.core.lifecycle.PipelineState.RUNNING, "hash")));
        var key = new SrsConsumerKey(PipelineSourceConfig.authoredChain(ref, source), "other", ref.binding());
        var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "other"),
                new WorkloadOwner("node", "boot"), 1, 1, 1);
        var member = new SrsConsumerMembership(new SrsConsumerContext(key, 1), 1, false, Set.of("orders"), fence);
        when(f.consumers.forPipeline(scope)).thenReturn(List.of(member));
        when(f.port.sharedCaptureForTopology(eq(reader), eq(source), any()))
                .thenReturn(Optional.of(SourceCaptureIdentity.sharedCapture(key.miningChainId())));
        assertThatCode(() -> f.edits.prepare("flow", f.current, f.moves)).doesNotThrowAnyException();
        var same = new SrsConsumerKey(PipelineSourceConfig.chain(ref, source), "other", ref.binding());
        when(f.consumers.forPipeline(scope)).thenReturn(List.of(new SrsConsumerMembership(
                new SrsConsumerContext(same, 1), 1, false, Set.of("orders"), fence)));
        assertThatThrownBy(() -> f.edits.prepare("flow", f.current, f.moves))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(PositionError.WRITE_BACK_WHILE_LIVE));
        when(f.consumers.forPipeline(scope)).thenReturn(List.of());
        assertThatThrownBy(() -> f.edits.prepare("flow", f.current, f.moves))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(PositionError.WRITE_BACK_WHILE_LIVE));
        verifyNoInteractions(f.owners, f.writes, f.captures);
    }

    @Test void aSharedPositionCannotDiscardAnotherReadersPendingMove() {
        var f = new Fixture();
        var inventory = new ArrayList<>(f.configuration.artifacts().list());
        inventory.add(new PipelineResource("other", null, List.of(SourceRef.spec("source-a", true)),
                null, null, null, null, null));
        when(f.configuration.artifacts().list()).thenReturn(inventory);
        when(f.port.scope("other")).thenReturn(new PipelineIntentScope("cluster", 1, "cache", "other", 1));
        when(f.configuration.preparations().read("other")).thenReturn(Optional.of(
                new PipelinePreparation("other", 1, PipelinePreparation.Phase.UNASSIGNED, null, null, null)));
        f.pending("other", f.current.chains().getFirst().chainId());
        assertThatThrownBy(() -> f.edits.prepare("flow", f.current, f.moves))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.KEY_MOVE_RECOVERY_UNCERTAIN));
        verifyNoInteractions(f.owners, f.writes, f.captures);
    }

    @Test void aMoveArmedWhileTheCommandWaitsForAuditPreventsWriteBack() {
        var f = new Fixture();
        var command = f.edits.prepare("flow", f.current, f.moves);
        f.pending("flow", f.current.chains().getFirst().chainId());
        assertThatThrownBy(command::run).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(IoError.KEY_MOVE_RECOVERY_UNCERTAIN));
        verifyNoInteractions(f.writes);
        verify(f.control).close();
    }

    @Test void anUnrelatedPendingMoveDoesNotBlockAnIndependentPosition() {
        var f = new Fixture();
        f.pending("flow", f.current.chains().getFirst().chainId());
        f.edits.prepare("flow", f.current, Map.of(f.current.chains().getLast().chainId(), "requested-b")).run();
        verify(f.writes).rewrite(any(), any(), any());
    }

    @Test void completedPipelineWithConsumedRunningIntentAllowsPositionEdit() {
        var f = new Fixture();
        when(f.port.state().read("flow")).thenReturn(Optional.of(new io.tapstate.core.lifecycle.CheckpointDoc(
                "flow", io.tapstate.core.lifecycle.StateJson.of(io.tapstate.core.lifecycle.PipelineState.COMPLETED),
                2L, Instant.EPOCH)));
        when(f.port.desired().read("flow")).thenReturn(Optional.of(new io.tapstate.core.lifecycle.DesiredState(
                "flow", io.tapstate.core.lifecycle.PipelineState.RUNNING, "hash")));

        assertThatCode(() -> f.edits.prepare("flow", f.current, f.moves).run()).doesNotThrowAnyException();
        verify(f.writes).rewrite(any(), any(), any());
    }

    @Test void completedPipelineWithPendingRestartIntentStillRefusesPositionEdit() {
        var f = new Fixture();
        when(f.port.state().read("flow")).thenReturn(Optional.of(new io.tapstate.core.lifecycle.CheckpointDoc(
                "flow", io.tapstate.core.lifecycle.StateJson.of(io.tapstate.core.lifecycle.PipelineState.COMPLETED),
                2L, Instant.EPOCH)));
        when(f.port.desired().read("flow")).thenReturn(Optional.of(new io.tapstate.core.lifecycle.DesiredState(
                "flow", io.tapstate.core.lifecycle.PipelineState.RUNNING, "hash", false, "asm-1", true, 2L)));

        assertThatThrownBy(() -> f.edits.prepare("flow", f.current, f.moves))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(PositionError.WRITE_BACK_WHILE_LIVE));
        verifyNoInteractions(f.owners, f.writes, f.captures);
    }

    private static final class Fixture {
        final PipelineKeyMoveWindows windows = mock(PipelineKeyMoveWindows.class);
        void pending(String pipeline, String chain) {
            var stream = new PipelineKeyMoveWindows.Stream(chain, "source-a", "orders", null);
            var window = new PipelineKeyMoveWindows.Window(port.scope(pipeline), 1, "original", UUID.randomUUID(),
                    Map.of(stream, new PipelineKeyMoveWindows.Range(1, 1, 2)));
            when(windows.read(pipeline)).thenReturn(Optional.of(window));
        }
        final MongoConfigurationDomain configuration = mock(MongoConfigurationDomain.class);
        final SrsConsumerStore consumers = mock(SrsConsumerStore.class);
        final ThreeLayerStorePort port = mock(ThreeLayerStorePort.class);
        final PipelineActuationOwnership owners = mock(PipelineActuationOwnership.class);
        final PipelineActuationOwnership.Control control = mock(PipelineActuationOwnership.Control.class);
        final CaptureOwnership captures = mock(CaptureOwnership.class);
        final SourcePositionEdits writes = mock(SourcePositionEdits.class);
        final WorkloadClaim first, second;
        final PipelinePosition current;
        final Map<String,String> moves;
        final NativeSourcePositionEdits edits;
        Fixture() { this(false); }
        Fixture(boolean localOverride) {
            when(configuration.keyMoveWindows()).thenReturn(windows);
            var business = new CacheBusinessScope("cluster", 1, "cache"); var scope = new PipelineIntentScope("cluster", 1, "cache", "flow", 1);
            var cache = mock(MongoCacheDomain.class);
            var reading = mock(PipelinePositionService.class); var artifacts = mock(ArtifactStore.class);
            var sourceA = new SourceResource("source-a", null, "fixture", Map.of("database", "a", "preImage", true), null, null, new Srs("shared-key", null, null, null, null), null);
            var sourceB = new SourceResource("source-b", null, "fixture", Map.of("database", "b"), null, null, null, null);
            var pipeline = new PipelineResource("flow", null, List.of(new SourceRef.Spec("source-a", true, localOverride ? Map.of("preImage", false) : Map.of()), SourceRef.spec("source-b", true)), null, null, null, null, null);
            String a = PipelineSourceConfig.chain(pipeline, sourceA), b = PipelineSourceConfig.chain(pipeline, sourceB);
            var captureNames = new ArrayList<>(List.of(SourceCaptureIdentity.sharedCapture(a), SourceCaptureIdentity.sharedCapture(b))); Collections.sort(captureNames);
            first = capture(captureNames.getFirst()); second = capture(captureNames.getLast());
            current = new PipelinePosition("flow", List.of(new PipelinePosition.Chain(a, "source-a", List.of("orders"), null, null, null, List.of()),
                    new PipelinePosition.Chain(b, "source-b", List.of("orders"), null, null, null, List.of())));
            moves = new LinkedHashMap<>(); moves.put(a, "requested-a"); moves.put(b, "requested-b");
            when(configuration.configurationRevision()).thenReturn(1L); when(configuration.artifacts()).thenReturn(artifacts);
            var inventory = new ArrayList<io.tapstate.core.model.Resource>(List.of(pipeline, sourceA, sourceB));
            if (localOverride) inventory.add(new PipelineResource("other", null,
                    List.of(SourceRef.spec("source-a", true)), null, null, null, null, null));
            when(artifacts.list()).thenReturn(inventory);
            when(artifacts.get("flow")).thenReturn(Optional.of(pipeline)); when(artifacts.get("source-a")).thenReturn(Optional.of(sourceA)); when(artifacts.get("source-b")).thenReturn(Optional.of(sourceB));
            var preparations = mock(PipelineStatePreparations.class); when(configuration.preparations()).thenReturn(preparations);
            when(preparations.read("flow")).thenReturn(Optional.of(new PipelinePreparation("flow", 1, PipelinePreparation.Phase.UNASSIGNED, null, null, null)));
            when(port.scope("flow")).thenReturn(scope); when(port.state()).thenReturn(mock(StateStore.class)); when(port.desired()).thenReturn(mock(DesiredStore.class));
            when(reading.read("flow")).thenReturn(current); when(owners.controlAfterPass(eq(scope), eq(true), any())).thenReturn(control);
            var chains = mock(SrsChainStore.class);
            when(cache.srs(any(), any())).thenReturn(new SrsStores(chains, mock(SrsModelStore.class), mock(SrsLogStore.class), consumers));
            for (String chain : List.of(a, b)) {
                var checkpoint = new SrsCaptureCheckpoint(new ChainPosition(SourceOrder.snapshotRow(1), "old"),
                        Map.of("orders", new SrsTableCheckpoint(new SrsModelKey(chain, "orders", "cache", 1, 0), -1)));
                when(chains.load(chain)).thenReturn(Optional.of(new SrsChainState(chain, SourceCaptureIdentity.sharedCapture(chain), null, 1, Set.of("orders"), Set.of("orders"), 1, checkpoint, Instant.EPOCH, 0, 0)));
                when(consumers.attached(chain)).thenReturn(new SrsConsumerTopology(business, chain, 0, List.of()));
            }
            when(captures.acquire(new CaptureId(first.key().resourceId()))).thenReturn(new CaptureOwnership.Permit(true, first));
            when(captures.acquire(new CaptureId(second.key().resourceId()))).thenReturn(new CaptureOwnership.Permit(true, second));
            when(cache.sourcePositions(any(), any(), any())).thenReturn(writes);
            var node = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"), new WorkloadOwner("node", "boot"), 1, 0, 1);
            edits = new NativeSourcePositionEdits(configuration, cache, business, port, reading, owners, captures, () -> node, () -> {},
                    mock(Engine.class), mock(EngineLifecycleActuator.class), mock(HazelcastOperatorReadiness.class), mock(HazelcastExecutionPlans.class), Clock.systemUTC());
        }
        private static WorkloadClaim capture(String id) { return new WorkloadClaim(new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, id), new WorkloadOwner("node", "boot"), 1, 0, 1, Instant.now().plusSeconds(60)); }
    }
}
