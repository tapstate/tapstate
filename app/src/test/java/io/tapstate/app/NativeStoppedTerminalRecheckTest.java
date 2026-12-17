package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.spi.store.*;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

class NativeStoppedTerminalRecheckTest {
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster", 1, "cache", "p", 2);
    private static final WorkloadClaimFence FENCE = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "p"), new WorkloadOwner("node", "boot"), 4, 9, 3);
    private static final CheckpointDoc CHECKPOINT = new CheckpointDoc("p", "STOPPED", 7, Instant.EPOCH);
    private static final PipelineIntentSnapshot PROCESSED = new PipelineIntentSnapshot(SCOPE, 12,
            new DesiredState("p", PipelineState.STOPPED, "revision", false));

    private static final class Fixture {
        final MongoConfigurationDomain config = mock(MongoConfigurationDomain.class);
        final MongoCacheDomain cache = mock(MongoCacheDomain.class);
        final Engine engine = mock(Engine.class);
        final HazelcastExecutionPlans plans = mock(HazelcastExecutionPlans.class);
        final HazelcastOperatorReadiness operators = mock(HazelcastOperatorReadiness.class);
        final Runnable active = () -> {};
        final NativeStoppedTerminalRecheck recheck = new NativeStoppedTerminalRecheck(config, cache, engine, plans, operators, active);
        Fixture() {
            when(config.loadForStoppedRecheck("p")).thenReturn(Optional.of(PROCESSED));
            when(cache.stoppedCheckpointUnchanged(eq(SCOPE), eq(CHECKPOINT), eq(FENCE), anyBoolean(), same(active))).thenReturn(true);
            when(engine.captureRun("p")).thenReturn(Optional.empty());
            when(plans.terminalAt(SCOPE, FENCE)).thenReturn(true);
        }
        boolean check(StoppedTerminalRecheck.Tenure tenure) { return recheck.unchanged(PROCESSED, CHECKPOINT, FENCE, tenure); }
        void job(ExecutionFence original, com.hazelcast.jet.core.JobStatus status) {
            var run = mock(Engine.Run.class);
            when(run.status()).thenReturn(status);
            when(run.operatorManifest()).thenReturn(new OperatorRunManifest("p", original, List.of()));
            when(engine.captureRun("p")).thenReturn(Optional.of(run));
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void exactHeldOrLocallyConfirmedEndedTenureUsesOnlyReadProofs(boolean ended) {
        var f = new Fixture();
        assertThat(f.check(ended ? StoppedTerminalRecheck.Tenure.ENDED : StoppedTerminalRecheck.Tenure.HELD)).isTrue();
        verify(f.cache, times(2)).stoppedCheckpointUnchanged(SCOPE, CHECKPOINT, FENCE, ended, f.active);
        verify(f.config, times(2)).loadForStoppedRecheck("p");
        verify(f.operators).requireTerminal(SCOPE, FENCE, f.active);
        verifyNoMoreInteractions(f.cache, f.config, f.operators);
    }

    private static final class Inspection {
        final Fixture f = new Fixture();
        final PipelineActuationOwnership ownership = mock(PipelineActuationOwnership.class);
        final PipelineActuationOwnership.Control command = mock(PipelineActuationOwnership.Control.class);
        final StateStore states = mock(StateStore.class);
        final PipelineIntentStore intents = mock(PipelineIntentStore.class);

        Inspection() {
            when(f.config.intents()).thenReturn(intents);
            when(intents.loadForActuation("p")).thenReturn(Optional.of(PROCESSED));
            when(ownership.controlAfterPass(eq(SCOPE), eq(false), any())).thenReturn(command);
            when(command.claim()).thenReturn(FENCE);
            when(f.cache.pipelineStates(SCOPE)).thenReturn(states);
            when(states.read("p")).thenReturn(Optional.of(CHECKPOINT));
            var preparations = mock(PipelineStatePreparations.class);
            var node = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                    FENCE.owner(), 1, 0, 1);
            when(f.config.preparations()).thenReturn(preparations);
            when(preparations.read("p")).thenReturn(Optional.of(new PipelinePreparation("p", 2,
                    PipelinePreparation.Phase.COMPLETE, SCOPE, java.util.UUID.randomUUID().toString(), node)));
            when(f.config.keyMoveWindows()).thenReturn(mock(PipelineKeyMoveWindows.class));
        }

        void invalidate(String change) {
            switch (change) {
                case "edit" -> when(f.config.configurationRevision()).thenReturn(2L);
                case "checkpoint" -> when(states.read("p")).thenReturn(Optional.of(
                        new CheckpointDoc("p", "STOPPED", 8, Instant.EPOCH)));
                case "restart" -> when(intents.loadForActuation("p")).thenReturn(Optional.of(
                        new PipelineIntentSnapshot(SCOPE, 13, new DesiredState("p", PipelineState.RUNNING, "revision", false))));
                case "new-plan" -> when(f.plans.terminalAt(SCOPE, FENCE)).thenReturn(false);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"edit", "restart", "new-plan", "checkpoint"})
    void ordinaryInspectionRejectsAChangedStopDuringComparison(String change) {
        var inspection = new Inspection();
        var compared = new java.util.concurrent.atomic.AtomicBoolean();
        assertThatThrownBy(() -> inspection.f.recheck.inspectStopped(inspection.ownership, PROCESSED, 7,
                (claim, guard, scan, requireStopped) -> {
                    guard.run();
                    compared.set(true);
                    inspection.invalidate(change);
                    return 1;
                }))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(compared.get()).isTrue();
        verify(inspection.command).close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"edit", "restart", "pending", "new-plan", "checkpoint", "takeover", "late-edit", "late-plan", "late-write"})
    void onlineInspectionDiscardsRowsIfTheStopOrOutputIsNoLongerSettled(String change) {
        var inspection = new Inspection();
        var f = inspection.f;
        var ownership = inspection.ownership;
        var command = inspection.command;
        var visitor = mock(PipelineStoreViews.NestVisitor.class);
        if (change.equals("takeover")) {
            var next = mock(PipelineActuationOwnership.Control.class);
            when(command.ownsLastExecution()).thenReturn(true);
            when(command.replaceWriterTenure()).thenReturn(next);
            when(next.claim()).thenReturn(new WorkloadClaimFence(FENCE.key(), FENCE.owner(), 5, 10, 3));
            assertThatThrownBy(() -> f.recheck.inspectStopped(ownership, PROCESSED, 7, (claim, guard, scan, requireStopped) -> scan.read(visitor)))
                    .isInstanceOf(io.tapstate.core.common.TapstateException.class);
            verify(command).replaceWriterTenure();
            verify(command).close();
            verify(next).close();
            verify(f.cache, never()).readStoppedNest(any(), any(), anyLong(), any(), any());
            return;
        }
        var location = new OperatorPlacement(SCOPE, "cache", OperatorPlacement.Resource.NEST_STATE,
                "nest", "[]", "state");
        var delivery = new java.util.concurrent.atomic.AtomicBoolean();
        when(f.cache.readStoppedNest(eq(SCOPE), eq(FENCE), eq(7L), any(), any())).thenAnswer(call -> {
            call.getArgument(3, Runnable.class).run();
            call.getArgument(4, PipelineStoreViews.NestVisitor.class)
                    .accept(location, "key", new byte[]{1}, change.equals("pending"));
            inspection.invalidate(change);
            return new MongoCacheDomain.StoppedNestReading(java.util.Map.of(location, 1L), () -> {
                if (change.equals("late-write") && delivery.get()) throw ThreeLayerStorePort.refused();
            });
        });
        assertThatThrownBy(() -> f.recheck.inspectStopped(ownership, PROCESSED, 7,
                (claim, guard, scan, requireStopped) -> {
                    var rows = scan.read(visitor);
                    requireStopped.run();
                    delivery.set(true);
                    if (change.equals("late-edit")) when(f.config.configurationRevision()).thenReturn(2L);
                    if (change.equals("late-plan")) when(f.plans.terminalAt(SCOPE, FENCE)).thenReturn(false);
                    return rows;
                }))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(change.equals("pending")
                                ? IoError.KEY_MOVE_RECOVERY_UNCERTAIN : IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(delivery.get()).isEqualTo(change.startsWith("late-"));
        if (change.equals("pending")) verifyNoInteractions(visitor);
        else verify(visitor).accept(eq(location), eq("key"), any(), eq(false));
        verify(command).close();
    }

    @Test void localCompletionReceiptsCannotAuthorizeRemoteTenuresOrAChangedTopology() {
        var member = mock(com.hazelcast.core.HazelcastInstance.class, org.mockito.Mockito.RETURNS_DEEP_STUBS);
        var local = mock(com.hazelcast.cluster.Member.class);
        var remote = mock(com.hazelcast.cluster.Member.class);
        var membership = mock(ClusterMembershipGate.class);
        var claim = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "p"),
                new WorkloadOwner("node", "boot"), 1, 1, 1);
        when(local.getAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE)).thenReturn("node");
        when(local.localMember()).thenReturn(true);
        when(member.getCluster().getMembers()).thenReturn(java.util.Set.of(local));
        when(membership.committed()).thenReturn(new io.tapstate.spi.store.ClusterMembership("cluster", 1, java.util.Set.of("node")));
        assertThat(NativeStoppedTerminalRecheck.localEvidence(member, membership, claim)).isTrue();
        when(member.getCluster().getMembers()).thenReturn(java.util.Set.of(local, remote));
        assertThat(NativeStoppedTerminalRecheck.localEvidence(member, membership, claim)).isFalse();
        when(member.getCluster().getMembers()).thenReturn(java.util.Set.of(local));
        when(membership.committed()).thenReturn(new io.tapstate.spi.store.ClusterMembership("cluster", 2, java.util.Set.of("node")));
        assertThat(NativeStoppedTerminalRecheck.localEvidence(member, membership, claim)).isFalse();
    }

    @Test void aNewRunOrSameTargetNewStopRevisionCannotReuseTheProcessedStop() {
        for (var state : List.of(PipelineState.RUNNING, PipelineState.STOPPED)) {
            var f = new Fixture();
            when(f.config.loadForStoppedRecheck("p")).thenReturn(Optional.of(new PipelineIntentSnapshot(SCOPE, 13,
                    new DesiredState("p", state, "revision", false))));
            assertThat(f.check(StoppedTerminalRecheck.Tenure.HELD)).isFalse();
            verifyNoInteractions(f.cache, f.engine, f.plans, f.operators);
        }
    }

    @Test void aChangeDuringClusterReadsDoesNotBecomeAnOwnerFreeHint() {
        var f = new Fixture();
        when(f.config.loadForStoppedRecheck("p")).thenReturn(Optional.of(PROCESSED), Optional.empty());
        assertThat(f.check(StoppedTerminalRecheck.Tenure.ENDED)).isFalse();
    }

    @Test void anExplicitlyRetiredOldGenerationDoesNotHideAnActualLiveJob() {
        var f = new Fixture();
        var prior = new ExecutionFence(new PipelineIntentScope("cluster", 1, "cache", "p", 1),
                new WorkloadClaimFence(FENCE.key(), new WorkloadOwner("old", "boot-old"), 3, 8, 2));
        f.job(prior, com.hazelcast.jet.core.JobStatus.FAILED);
        assertThat(f.check(StoppedTerminalRecheck.Tenure.ENDED)).isTrue();
        f.job(prior, com.hazelcast.jet.core.JobStatus.RUNNING);
        assertThat(f.check(StoppedTerminalRecheck.Tenure.ENDED)).isFalse();
        f.job(prior, com.hazelcast.jet.core.JobStatus.COMPLETING);
        assertThat(f.check(StoppedTerminalRecheck.Tenure.ENDED)).isFalse();
    }

    @Test void aLivePlanLostEngineOrChangedLeaseKeepsTheOriginalStopPath() {
        var f = new Fixture(); when(f.plans.terminalAt(SCOPE, FENCE)).thenReturn(false);
        assertThat(f.check(StoppedTerminalRecheck.Tenure.HELD)).isFalse();
        f = new Fixture(); when(f.engine.isLost()).thenReturn(true);
        assertThat(f.check(StoppedTerminalRecheck.Tenure.HELD)).isFalse();
        f = new Fixture(); when(f.engine.isLost()).thenReturn(false, false, true);
        assertThat(f.check(StoppedTerminalRecheck.Tenure.HELD)).isFalse();
        f = new Fixture(); when(f.cache.stoppedCheckpointUnchanged(SCOPE, CHECKPOINT, FENCE, false, f.active)).thenReturn(false);
        assertThat(f.check(StoppedTerminalRecheck.Tenure.HELD)).isFalse();
    }

    @Test void aNewerOwnerCannotBeCoveredByAnOlderRetiredPlan() {
        var f = new Fixture();
        f.job(new ExecutionFence(SCOPE, new WorkloadClaimFence(FENCE.key(), new WorkloadOwner("new", "boot-new"), 5, 10, 4)),
                com.hazelcast.jet.core.JobStatus.FAILED);
        assertThatThrownBy(() -> f.check(StoppedTerminalRecheck.Tenure.ENDED)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
    }
}
