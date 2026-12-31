package io.tapstate.app;

import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.JobStatus;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.LifecycleError;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.core.lifecycle.PipelineRunProgress;
import io.tapstate.core.lifecycle.PipelineRunStage;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.engine.EngineError;
import io.tapstate.runtime.engine.ExecutionShape;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.scheduler.LifecycleActuator;
import io.tapstate.runtime.scheduler.RebuildAdmission;
import io.tapstate.spi.store.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class ScopedEngineLifecycleActuatorTest {
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster",1,"cache","p",1);
    private static final WorkloadOwner OWNER = new WorkloadOwner("node","boot");
    private final Engine engine = mock(Engine.class);
    private final Engine.Run previous = mock(Engine.Run.class), submitted = mock(Engine.Run.class);
    private final DagSource dags = mock(DagSource.class);
    private final PipelineCaptureCoordinator captures = mock(PipelineCaptureCoordinator.class);
    private final PipelineCaptureCoordinator fixedCapture = mock(PipelineCaptureCoordinator.class);
    private final PipelineActuationOwnership ownership = mock(PipelineActuationOwnership.class);
    private final AtomicBoolean active = new AtomicBoolean(true);
    private final AtomicReference<WorkloadClaimFence> held = new AtomicReference<>(claim(1));
    private final List<String> events = new ArrayList<>();
    private final ScopedEngineLifecycleActuator.Submissions submissions = new ScopedEngineLifecycleActuator.Submissions();
    private final List<OperatorRunManifest> released = new ArrayList<>();
    private final List<OperatorRunManifest> prepared = new ArrayList<>();
    private final List<PipelineConvergencePass> rebuilds = new ArrayList<>();
    private final List<ExecutionFence> forgottenPlans = new ArrayList<>();
    private final PipelineStoreViews views = mock(PipelineStoreViews.class);
    private final PipelineConvergencePass pass;
    private DagSource.StartPreparation preparation;
    private Runnable onPrepare = () -> {};
    private Runnable onRelease = () -> {};
    private Runnable onDatabasePrepare = () -> {};

    ScopedEngineLifecycleActuatorTest() {
        var intent = new PipelineIntentSnapshot(SCOPE,1,new DesiredState("p",PipelineState.RUNNING,"hash",false));
        pass = new PipelineConvergencePass(intent,held.get(),views,() -> { if (!active.get()) throw fenced(); });
        doAnswer(call -> {
            events.add("database:"+call.getArgument(1));
            assertThat((WorkloadClaimFence)call.getArgument(2)).isEqualTo(claim(2));
            assertThat(java.util.UUID.fromString(call.getArgument(3)).toString()).isEqualTo((String)call.getArgument(3));
            onDatabasePrepare.run(); ((Runnable)call.getArgument(4)).run(); return null;
        }).when(views).prepareOperatorDatabase(eq(SCOPE),anyString(),any(),anyString(),any());
        when(ownership.proveClaim(eq(SCOPE),any())).thenAnswer(call -> active.get() && held.get().equals(call.getArgument(1)));
        when(ownership.proveStartClaim(eq(SCOPE),any())).thenAnswer(call -> active.get() && held.get().equals(call.getArgument(1)));
        when(engine.captureRun("p")).thenReturn(Optional.of(previous));
        when(previous.operatorManifest()).thenReturn(manifest(1));
        when(previous.awaitTerminal(any())).thenReturn(true); when(previous.isCarryingAJob()).thenReturn(true);
        when(submitted.awaitTerminal(any())).thenReturn(true); when(submitted.isCarryingAJob()).thenReturn(true);
        when(captures.forRun(any(),any(),any())).thenAnswer(call -> { events.add("bind:"+((ExecutionFence)call.getArgument(2)).executionGeneration()); return fixedCapture; });
        doAnswer(call -> { events.add("capture"); return null; }).when(fixedCapture).startCapture(eq("p"),any(ArtifactStore.class),any(SourceModelSnapshot.class));
        when(fixedCapture.stopCaptureIfPresent(anyString(), anyBoolean())).thenCallRealMethod();
        when(fixedCapture.finiteLoad()).thenCallRealMethod();
        when(fixedCapture.loadDelivered("p")).thenReturn(true);
        when(fixedCapture.captureBindings()).thenAnswer(call -> new PipelineCaptureBindings(new ExecutionFence(SCOPE,held.get()),Map.of(),false));
        when(ownership.beginExecution(eq(SCOPE),any())).thenAnswer(call -> {
            WorkloadClaimFence before = call.getArgument(1); assertThat(before).isEqualTo(held.get());
            var next = claim(before.executionGeneration()+1); held.set(next); events.add("advance");
            return new PipelineActuationOwnership.Execution(true,new ExecutionFence(SCOPE,next),7L,next);
        });
        when(engine.submitRun(eq("p"),any(DAG.class),anyMap(),any(NestSettings.class),any(OperatorRunManifest.class)))
                .thenAnswer(call -> { events.add("submit"); return submitted; });
        var pipeline = new PipelineResource("p",null,List.of(),null,null,null,null,null);
        var coordinates = OperatorCoordinatePlan.compile(SCOPE,pipeline,"cache",step -> null,Map.of(),NestSettings.defaults());
        preparation = new DagSource.StartPreparation(DagSource.NestCapacity.none(),Set.of(),Optional.of(mock(ArtifactStore.class)),
                () -> new DagSource.PlannedTopology(List.of("node"),fence -> {
                    events.add("build"); return new DagSource.PlannedDag(new DAG(),ExecutionShape.totalOne(),List.of("node"),Map.of(),Map.of());
                }),Map.of(),Optional.of(SourceModelSnapshot.capture("p",List.of(),mock(SchemaStore.class))),Optional.of(coordinates));
        when(dags.prepareStart(eq(pass),eq("cache"))).thenAnswer(call -> { events.add("prepare"); return preparation; });
        when(dags.prepareStart(any(PipelineConvergencePass.class), anyString(), any())).thenCallRealMethod();
        when(fixedCapture.prepareCaptureStart(anyString(), any(ArtifactStore.class), any(SourceModelSnapshot.class)))
                .thenCallRealMethod();
        when(fixedCapture.prepareRecoveryCaptureStart(anyString(), any(), any(), anyList(), any()))
                .thenCallRealMethod();
    }
    private ScopedEngineLifecycleActuator.Ports ports() {
        return ports(null);
    }
    private ScopedEngineLifecycleActuator.Ports ports(PipelineConnectorExecutions executions) {
        return new ScopedEngineLifecycleActuator.Ports((original,capacities,members,guard) -> {
            events.add("operators"); prepared.add(original); assertThat(members).containsExactly("node");
            onPrepare.run(); guard.run();
        },original -> { onRelease.run(); released.add(original); },(original,manifest) -> rebuilds.add(original),(original,command) -> new ExecutionPlanRecorder() {
            @Override public void record(io.tapstate.core.lifecycle.ExecutionPlan plan) { events.add("record"); }
            @Override public void forget(String pipeline) { assertThat(pipeline).isEqualTo(original.pipelineId()); forgottenPlans.add(original); }
            @Override public void forget(io.tapstate.core.lifecycle.ExecutionPlan expected) {
                assertThat(expected.pipelineId()).isEqualTo(original.pipelineId()); forgottenPlans.add(original);
            }
        }, ignored -> false, executions);
    }
    private ScopedEngineLifecycleActuator actuator() {
        return new ScopedEngineLifecycleActuator(pass,engine,dags,captures,ownership,"cache",ConnectorReadiness.NONE,Clock.systemUTC(),ports(),submissions);
    }
    private EngineLifecycleActuator assembly() {
        var teardown = mock(NestStateTeardown.class); when(teardown.defaultDatabase()).thenReturn("cache");
        return new EngineLifecycleActuator(engine,dags,captures,teardown,ownership);
    }
    private static WorkloadClaimFence claim(long execution) {
        return new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.PIPELINE_ACTUATION,"p"),OWNER,3,execution,7);
    }

    @ParameterizedTest
    @EnumSource(value = ClusterRecoveryStore.State.class, names = {"WAITING_PERMIT", "RETRY_BACKOFF",
            "PERMITTED", "STARTING", "OUTCOME_UNKNOWN", "REBUILD_FAILED", "CANCELLED"})
    void ordinaryStartDoesNotBypassTheCurrentDurableRecoveryItem(ClusterRecoveryStore.State state) {
        var queue = mock(ClusterRecoveryStore.class);
        var original = held.get();
        when(queue.read(SCOPE)).thenReturn(Optional.of(new ClusterRecoveryStore.Item(
                ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART, state, pass.intent().intentRevision(),
                original.executionGeneration(), 0, 1, 1, null)));

        actuatorWithRecovery(pass, queue).start("p");

        assertThat(held.get()).isEqualTo(original);
        verifyNoInteractions(dags);
        verify(previous, never()).cancel();
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
    }

    @Test void anExplicitNewIntentCanStartAfterAPreviousRecoveryFailed() {
        var queue = mock(ClusterRecoveryStore.class);
        var original = held.get();
        when(queue.read(SCOPE)).thenReturn(Optional.of(new ClusterRecoveryStore.Item(
                ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART, ClusterRecoveryStore.State.REBUILD_FAILED,
                pass.intent().intentRevision(), original.executionGeneration(), 0, 1, 1, null)));
        var intent = new PipelineIntentSnapshot(SCOPE, pass.intent().intentRevision() + 1, pass.intent().desired());
        var next = new PipelineConvergencePass(intent, original, views, () -> {});
        when(dags.prepareStart(next, "cache")).thenReturn(preparation);

        actuatorWithRecovery(next, queue).start("p");

        assertThat(held.get()).isEqualTo(claim(2));
        verify(queue).cancelObsolete(intent, original);
        verify(engine).submitRun(eq("p"), any(DAG.class), anyMap(), any(), any());
    }

    @Test void coldOrphanUsesTheOriginalQueueBeforeClassifyingMemberLoss() {
        var queue = mock(ClusterRecoveryStore.class);
        var item = new ClusterRecoveryStore.Item(ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART,
                ClusterRecoveryStore.State.WAITING_PERMIT, pass.intent().intentRevision(), pass.claim().executionGeneration(),
                0, 1, 0, null);
        when(queue.discover(pass.intent(), pass.claim(), ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART))
                .thenReturn(Optional.of(item));
        var admission = new DurableClusterRebuildAdmission(queue, new ClusterProperties(), null, null, null,
                ownership, engine, Duration.ZERO);

        assertThat(admission.forPass(pass).orphan("p", new CheckpointDoc("p", "RUNNING", 1, Instant.EPOCH)))
                .isEqualTo(RebuildAdmission.Orphan.REBUILD);
        assertThat(pass.recovery()).isEqualTo(item);
        verify(queue, never()).discover(pass.intent(), pass.claim(), ClusterRecoveryStore.Cause.MEMBER_LOSS);
        verify(ownership, never()).recordFailure(any(), any(), anyLong(), anyLong());
    }

    @ParameterizedTest
    @EnumSource(value = ClusterRecoveryStore.State.class, names = {"STARTING", "OUTCOME_UNKNOWN", "REBUILD_FAILED"})
    void aConsumedColdStartupDoesNotRequestASecondPermit(ClusterRecoveryStore.State state) {
        var queue = mock(ClusterRecoveryStore.class);
        var item = new ClusterRecoveryStore.Item(ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART, state,
                pass.intent().intentRevision(), pass.claim().executionGeneration(), 2, 1, 1, null);
        when(queue.read(SCOPE)).thenReturn(Optional.of(item));
        var admission = new DurableClusterRebuildAdmission(queue, new ClusterProperties(), null, null, null,
                ownership, engine, Duration.ZERO);

        assertThat(admission.forPass(pass).orphan("p", new CheckpointDoc("p", "RUNNING", 1, Instant.EPOCH)))
                .isEqualTo(RebuildAdmission.Orphan.WAIT);
        assertThat(pass.recovery()).isNull();
        verify(queue, never()).discover(any(), any(), any());
    }

    @ParameterizedTest
    @CsvSource({"A_MEMBER_LEFT, false, true", "ITS_OWN_FAILURE, true, false", "START_REFUSED, true, false",
            "NOBODY_LEFT, true, true", "NOBODY_LEFT, false, false", "INHERITED, false, false"})
    void onlyProvedMemberLossOffersAutomaticRecovery(PipelineActuationOwnership.Departure departure,
            boolean membershipRefusal, boolean admitted) {
        var queue = mock(ClusterRecoveryStore.class);
        var settings = new ClusterProperties();
        var admission = new DurableClusterRebuildAdmission(queue, settings, null, null, null,
                ownership, engine, Duration.ZERO);
        when(ownership.departure("p", settings.getWorkloadClaimTtl().toNanos() * 3)).thenReturn(departure);
        var failure = membershipRefusal
                ? new TapstateException(EngineError.MEMBERSHIP_CHANGED_BEFORE_START,
                        Map.of("pipeline", "p", "planned", "node,peer", "actual", "node"), null)
                : new TapstateException(EngineError.JOB_FAILED, Map.of("pipeline", "p", "cause", "fixture connector failure"), null);
        when(engine.failureOf("p")).thenReturn(Optional.of(failure));
        var item = new ClusterRecoveryStore.Item(ClusterRecoveryStore.Cause.MEMBER_LOSS,
                ClusterRecoveryStore.State.WAITING_PERMIT, pass.intent().intentRevision(), pass.claim().executionGeneration(),
                0, 1, 0, null);
        when(queue.discover(pass.intent(), pass.claim(), ClusterRecoveryStore.Cause.MEMBER_LOSS))
                .thenReturn(Optional.of(item));

        assertThat(admission.forPass(pass).admits("p")).isEqualTo(admitted);
        verify(queue, times(admitted ? 1 : 0)).discover(pass.intent(), pass.claim(), ClusterRecoveryStore.Cause.MEMBER_LOSS);
        assertThat(pass.recovery()).isEqualTo(admitted ? item : null);
    }

    @ParameterizedTest
    @CsvSource({"true, false, false, true", "true, false, true, false",
            "true, true, true, true", "false, true, false, false"})
    void anInheritedFailureNeedsMembershipEvidenceFromItsOwnExecution(boolean currentContext,
            boolean recordedMemberLoss, boolean peerVisible, boolean admitted) {
        var queue = mock(ClusterRecoveryStore.class);
        var membership = mock(ClusterMembershipGate.class);
        when(membership.visibleNodeIds()).thenReturn(peerVisible ? Set.of(OWNER.nodeId(), "peer") : Set.of(OWNER.nodeId()));
        var settings = new ClusterProperties();
        var admission = new DurableClusterRebuildAdmission(queue, settings, membership, null, null,
                ownership, engine, Duration.ZERO);
        when(ownership.departure("p", settings.getWorkloadClaimTtl().toNanos() * 3))
                .thenReturn(PipelineActuationOwnership.Departure.INHERITED);
        var inherited = new WorkloadClaim(pass.claim().key(), OWNER, 2, 1, 7, Instant.MAX,
                currentContext ? 1 : 0, 1, Set.of(OWNER.nodeId(), "peer"), 1, recordedMemberLoss);
        var attempt = new PipelineConvergencePass(pass.intent(), inherited, views, () -> {}, ignored -> {});
        var item = new ClusterRecoveryStore.Item(ClusterRecoveryStore.Cause.MEMBER_LOSS,
                ClusterRecoveryStore.State.WAITING_PERMIT, pass.intent().intentRevision(), 1, 0, 1, 0, null);
        when(queue.discover(pass.intent(), attempt.claim(), ClusterRecoveryStore.Cause.MEMBER_LOSS))
                .thenReturn(Optional.of(item));

        assertThat(admission.forPass(attempt).admits("p")).isEqualTo(admitted);
        verify(queue, times(admitted ? 1 : 0)).discover(pass.intent(), attempt.claim(), ClusterRecoveryStore.Cause.MEMBER_LOSS);
    }

    @ParameterizedTest
    @CsvSource(value = {
            "RUNNING, false, true, 4, 5, RUNNING, true",
            "STOPPED, false, true, 4, 5, RUNNING, false",
            "RUNNING, true, true, 4, 5, RUNNING, false",
            "RUNNING, false, false, 4, 5, RUNNING, false",
            "RUNNING, false, true, absent, 5, RUNNING, false",
            "RUNNING, false, true, 4, 0, RUNNING, false",
            "RUNNING, false, true, 4, 6, RUNNING, false",
            "RUNNING, false, true, 4, 5, STOPPED, false"
    }, nullValues = "absent")
    void onlyAnAlreadyAcceptedStampedStartCanUseTheOriginalRunningCheckpoint(PipelineState desired,
            boolean clear, boolean rebuild, Long stamp, long epoch, String actual, boolean allowed) {
        var stamped = new DesiredState("p", desired, "hash", clear, null, rebuild, stamp);
        var accepted = new PipelineIntentSnapshot(SCOPE, pass.intent().intentRevision(), stamped);
        var candidate = new PipelineConvergencePass(accepted, pass.claim(), views, () -> {});
        var checkpoint = new CheckpointDoc("p", actual, epoch, Instant.EPOCH);

        assertThat(DurableClusterRebuildAdmission.acceptedStampedStart(candidate, checkpoint)).isEqualTo(allowed);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aStampedStartCannotReissueTheAcceptedIntentWhenItsJobIsGone(boolean hasReceipt) {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var desired = new DesiredState("p", PipelineState.RUNNING, "hash", false, null, true, 4L);
        var accepted = new PipelineIntentSnapshot(SCOPE, pass.intent().intentRevision() + 1, desired);
        var current = new PipelineConvergencePass(accepted, pass.claim(), views, () -> {});
        var states = mock(StateStore.class);
        when(views.pipelineStates(SCOPE)).thenReturn(states);
        when(states.read("p")).thenReturn(Optional.of(new CheckpointDoc("p", "RUNNING", 5, Instant.EPOCH)));
        var receipt = new ClusterCapacityStore.Submitted(accepted.intentRevision(), desired, pass.claim(),
                1, 120, List.of(), true, true);
        when(capacity.submitted(SCOPE, pass.claim())).thenReturn(hasReceipt ? Optional.of(receipt) : Optional.empty());
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        var actor = actuatorWithRecovery(current, queue, capacity, ignored -> false);

        if (hasReceipt) {
            actor.start("p");
        } else {
            assertThatThrownBy(() -> actor.start("p")).isInstanceOfSatisfying(TapstateException.class,
                    failure -> {
                        assertThat(failure.code()).isEqualTo(LifecycleError.START_BLOCKED);
                        assertThat(failure.args()).containsEntry("subject", "submitted-execution-unproven");
                    });
        }

        assertThat(held.get()).isEqualTo(pass.claim());
        verifyNoInteractions(dags);
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
    }

    @ParameterizedTest
    @CsvSource({"true, true", "false, true", "true, false", "false, false"})
    void aStampedStartCanRetryItsOwnUnsubmittedCaptureAcrossPasses(boolean waitingForBindings, boolean stoppedInThisPass) {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var desired = new DesiredState("p", PipelineState.RUNNING, "hash", false, null, true, 3L);
        var intent = new PipelineIntentSnapshot(SCOPE, 3, desired);
        var states = mock(StateStore.class);
        when(views.pipelineStates(SCOPE)).thenReturn(states);
        when(states.read("p")).thenReturn(Optional.of(new CheckpointDoc("p", "RUNNING", 4, Instant.EPOCH)));
        when(dags.prepareStart(any(PipelineConvergencePass.class), eq("cache")))
                .thenAnswer(call -> withDemand(preparation, new ClusterCapacity(3, 2, 1, 1, 32, 64)));
        when(previous.isCarryingAJob()).thenReturn(false);
        when(submitted.jobId()).thenReturn(120L);
        var waiting = new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("capture"));
        if (waitingForBindings) {
            doThrow(waiting).doThrow(waiting).doReturn(Map.of()).when(bindings).prepare(eq(intent), anyList(), any(), any());
        } else {
            doThrow(waiting).doThrow(waiting).doNothing().when(fixedCapture)
                    .startCapture(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));
        }
        var first = new PipelineConvergencePass(intent, held.get(), views, () -> {});
        if (!stoppedInThisPass) {
            var oldAuthority = new WorkloadClaimFence(claim(1).key(), new WorkloadOwner("predecessor", "old-boot"), 2, 1, 7);
            when(previous.operatorManifest()).thenReturn(new OperatorRunManifest("p", new ExecutionFence(SCOPE, oldAuthority), List.of()));
            when(capacity.submitted(SCOPE, claim(1))).thenReturn(Optional.of(new ClusterCapacityStore.Submitted(
                    1, pass.intent().desired(), oldAuthority, 1, 119, List.of(), true, true)));
        }
        var actor = stampedStartActuator(first, queue, capacity, bindings);
        if (stoppedInThisPass) actor.stop("p", false);
        actor.start("p");
        assertThat(held.get()).isEqualTo(claim(2));
        verify(capacity).release(SCOPE, claim(2), 2);
        verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));

        var second = new PipelineConvergencePass(intent, held.get(), views, () -> {});
        var retirement = inOrder(captures, fixedCapture, ownership);
        stampedStartActuator(second, queue, capacity, bindings).start("p");
        retirement.verify(captures).forRun(SCOPE, claim(2), new ExecutionFence(SCOPE, claim(2)));
        retirement.verify(fixedCapture).stopCaptureIfPresent("p", false);
        retirement.verify(ownership).beginExecution(SCOPE, claim(2));
        assertThat(held.get()).isEqualTo(claim(3));
        verify(capacity).release(SCOPE, claim(3), 3);
        verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));

        var third = new PipelineConvergencePass(intent, held.get(), views, () -> {});
        stampedStartActuator(third, queue, capacity, bindings).start("p");
        retirement.verify(captures).forRun(SCOPE, claim(3), new ExecutionFence(SCOPE, claim(3)));
        retirement.verify(fixedCapture).stopCaptureIfPresent("p", false);
        retirement.verify(ownership).beginExecution(SCOPE, claim(3));
        assertThat(held.get()).isEqualTo(claim(4));
        verify(engine).submitRun(eq("p"), any(), anyMap(), any(), eq(manifest(4)));
        verify(capacity).recordSubmitted(intent, claim(4), 120);
        verify(capacity, times(stoppedInThisPass ? 0 : 1)).submitted(any(), any());

        when(engine.captureRun("p")).thenReturn(Optional.empty());
        var afterSubmission = new PipelineConvergencePass(intent, held.get(), views, () -> {});
        assertThatThrownBy(() -> stampedStartActuator(afterSubmission, queue, capacity, bindings).start("p"))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.args()).containsEntry("subject", "submitted-execution-unproven"));
        verify(engine).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }

    private ScopedEngineLifecycleActuator stampedStartActuator(PipelineConvergencePass current,
            ClusterRecoveryStore queue, ClusterCapacityStore capacity, PipelineConnectorExecutions bindings) {
        when(ownership.alignStartClaim(current.scope(), current.claim())).thenReturn(Optional.of(current.claim()));
        var recovery = new DurableClusterRebuildAdmission(queue, new ClusterProperties(), null, null, null,
                ownership, engine, Duration.ZERO);
        var local = ports(bindings);
        var withRecovery = new ScopedEngineLifecycleActuator.Ports(local.operators(), local.releaseHot(), local.rebuild(),
                local.plans(), local.capturePreparationLease(), bindings, capacity, recovery, ignored -> false);
        return new ScopedEngineLifecycleActuator(current, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), withRecovery, submissions);
    }

    @ParameterizedTest
    @CsvSource({"true, 4", "false, 4", "true, 5", "false, 5", "true, 0", "false, 0"})
    void aDeferredStampedStartRetiresItsExactCaptureBeforeAnotherExecution(boolean cleanupFails, long checkpointEpoch) {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var intent = deferStampedStart(queue, capacity, bindings);
        when(views.pipelineStates(SCOPE).read("p")).thenReturn(Optional.of(
                new CheckpointDoc("p", "RUNNING", checkpointEpoch, Instant.EPOCH)));
        var retained = mock(PipelineCaptureCoordinator.class);
        when(retained.stopCaptureIfPresent("p", false)).thenCallRealMethod();
        var cleanup = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "retained capture close unavailable"), null);
        if (cleanupFails) doThrow(cleanup).when(retained).stopCapture("p", false);
        doReturn(retained).when(captures).forRun(eq(SCOPE), eq(claim(2)), eq(new ExecutionFence(SCOPE, claim(2))));
        var current = new PipelineConvergencePass(intent, held.get(), views, () -> {});
        var actor = stampedStartActuator(current, queue, capacity, bindings);
        if (cleanupFails) {
            assertThatThrownBy(() -> actor.start("p")).isSameAs(cleanup);
            assertThat(held.get()).isEqualTo(claim(2));
            verify(ownership, never()).beginExecution(SCOPE, claim(2));
        } else {
            actor.start("p");
            var order = inOrder(retained, ownership);
            order.verify(retained).stopCaptureIfPresent("p", false);
            order.verify(ownership).beginExecution(SCOPE, claim(2));
        }
    }

    @Test void theSameActuatorRetiresEachNewDeferredCaptureBeforeAdvancingAgain() {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var intent = deferStampedStart(queue, capacity, bindings);
        doThrow(new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("capture"))).doReturn(Map.of())
                .when(bindings).prepare(eq(intent), anyList(), any(), any());
        var current = new PipelineConvergencePass(intent, held.get(), views, () -> {});
        var actor = stampedStartActuator(current, queue, capacity, bindings);
        doAnswer(call -> Optional.of(call.getArgument(1))).when(ownership).alignStartClaim(eq(SCOPE), any());
        actor.start("p");
        assertThat(held.get()).isEqualTo(claim(3));
        clearInvocations(captures, fixedCapture, ownership);
        actor.start("p");
        var order = inOrder(captures, fixedCapture, ownership);
        order.verify(captures).forRun(SCOPE, claim(3), new ExecutionFence(SCOPE, claim(3)));
        order.verify(fixedCapture).stopCaptureIfPresent("p", false);
        order.verify(ownership).beginExecution(SCOPE, claim(3));
        assertThat(held.get()).isEqualTo(claim(4));
    }

    @Test void failedRetirementOfADeferredCapturePublishesItsSafeCauseWithoutAdvancing() {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var intent = deferStampedStart(queue, capacity, bindings);
        var retained = mock(PipelineCaptureCoordinator.class);
        when(retained.stopCaptureIfPresent("p", false)).thenCallRealMethod();
        var cause = new java.io.IOException("close failed at mongodb://operator:retirement-secret@db.test/state");
        var failure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", cause.getMessage()), cause);
        var blocked = new AtomicBoolean(true);
        var retired = new AtomicBoolean();
        doAnswer(call -> {
            if (blocked.get()) throw failure;
            retired.set(true);
            return null;
        }).when(retained).stopCapture("p", false);
        doReturn(retained).when(captures).forRun(eq(SCOPE), eq(claim(2)), eq(new ExecutionFence(SCOPE, claim(2))));
        try (var consumer = new StampedStartConsumer(intent, queue, capacity, bindings)) {
            consumer.driver.reconcile();
            consumer.assertFailed(IoError.STORE_UNAVAILABLE.code(), failure);
            assertThat(failure.getCause()).isSameAs(cause);
            var published = consumer.observations.read("p").orElseThrow().failure();
            assertThat(published.params().get("detail")).doesNotContain("retirement-secret");
            assertThat(held.get()).isEqualTo(claim(2));
            assertThat(submissions.canRetryStart(intent, claim(2))).isFalse();
            consumer.driver.reconcile();
            assertThat(consumer.passes).hasSize(2);
            assertThat(consumer.observations.read("p").orElseThrow().failure()).isEqualTo(published);
            assertThat(consumer.committed).hasSize(1);
            verify(ownership, never()).beginExecution(SCOPE, claim(2));
            verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
            blocked.set(false);
            when(previous.awaitTerminal()).thenReturn(true);
            var stopIntent = new PipelineIntentSnapshot(SCOPE, 4,
                    new DesiredState("p", PipelineState.STOPPED, "hash", false));
            var stopPass = new PipelineConvergencePass(stopIntent, held.get(), views, () -> {});
            stampedStartActuator(stopPass, queue, capacity, bindings).stop("p", false);
            assertThat(retired).as("a later Stop still reaches the deferred execution").isTrue();
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"attempt", "admission"})
    void anUnsubmittedProofRequiresTheCompleteStartIdentity(String changed) {
        var intent = new PipelineIntentSnapshot(SCOPE, 3,
                new DesiredState("p", PipelineState.RUNNING, "hash", false, null, true, 3L));
        submissions.deferStart(intent, claim(2));
        var other = new PipelineIntentSnapshot(SCOPE, 3, intent.desired(),
                changed.equals("attempt") ? PipelineRunAttempt.started(Instant.EPOCH, null) : null,
                changed.equals("admission") ? StartAdmission.EFFECTS_POSSIBLE : null);
        assertThat(other).isEqualTo(intent);
        assertThat(submissions.canRetryStart(other, claim(2))).isFalse();
        assertThat(submissions.canRetryStart(intent, claim(2))).isFalse();
    }

    @Test void theSameStartMayPublishTelemetryAndAdvanceItsAdmissionWithoutLosingItsProof() {
        var desired = new DesiredState("p", PipelineState.RUNNING, "hash", false, null, true, 3L);
        var attempt = PipelineRunAttempt.started(Instant.EPOCH, null);
        var intent = new PipelineIntentSnapshot(SCOPE, 3, desired, attempt, StartAdmission.WAITING);
        submissions.deferStart(intent, claim(2));
        var enriched = new PipelineRunAttempt(attempt.operationId(), attempt.attemptId(), attempt.retryCount(),
                attempt.startedAt(), attempt.stoppedAfterFailure(), new PipelineRunAttempt.Dimensions("mysql", "mysql", "sync"),
                attempt.analyticsActorId(), attempt.tracksStartup());
        var admitted = new PipelineIntentSnapshot(SCOPE, 3, desired, enriched, StartAdmission.EFFECTS_POSSIBLE);
        assertThat(submissions.canRetryStart(admitted, claim(2))).isTrue();
        assertThat(submissions.canRetryStart(admitted, claim(2))).isTrue();
        assertThat(submissions.canRetryStart(intent, claim(2))).as("admission cannot move backwards").isFalse();
    }

    @ParameterizedTest
    @CsvSource({"2, false", "3, false", "2, true", "3, true"})
    void aFailedStopRevokesRetryPermissionButKeepsItsExactCaptureReachable(long currentExecution, boolean currentFails) {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var intent = deferStampedStart(queue, capacity, bindings);
        held.set(claim(currentExecution));
        var retained = mock(PipelineCaptureCoordinator.class);
        when(retained.stopCaptureIfPresent("p", false)).thenCallRealMethod();
        var unavailable = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "stop unavailable"), null);
        doThrow(unavailable).doNothing().when(retained).stopCapture("p", false);
        doReturn(retained).when(captures).forRun(SCOPE, held.get(), new ExecutionFence(SCOPE, claim(2)));
        clearInvocations(captures);
        var stopIntent = new PipelineIntentSnapshot(SCOPE, 4, new DesiredState("p", PipelineState.STOPPED, "hash", false));
        when(previous.awaitTerminal()).thenReturn(true);
        var first = new PipelineConvergencePass(stopIntent, held.get(), views, () -> {});
        clearInvocations(previous);
        var cancellation = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "cancel unavailable"),
                new java.io.IOException("cancel cause"));
        if (currentFails) doThrow(cancellation).doNothing().when(previous).cancel();
        assertThatThrownBy(() -> stampedStartActuator(first, queue, capacity, bindings).stop("p", false))
                .isSameAs(currentFails ? cancellation : unavailable);
        if (currentFails) {
            assertThat(cancellation.getSuppressed()).containsExactly(unavailable);
            assertThat(cancellation.getCause()).hasMessage("cancel cause");
        }
        verify(previous).cancel();
        assertThat(submissions.canRetryStart(intent, claim(2))).isFalse();
        var retry = new PipelineConvergencePass(stopIntent, held.get(), views, () -> {});
        stampedStartActuator(retry, queue, capacity, bindings).stop("p", false);
        verify(captures, times(2)).forRun(SCOPE, held.get(), new ExecutionFence(SCOPE, claim(2)));
        verify(retained, times(2)).stopCaptureIfPresent("p", false);
        verify(ownership, never()).beginExecution(SCOPE, claim(2));
        verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"state", "binding", "cache", "late", "late-eligible"})
    void aStopCannotRetireAFutureOrUnrelatedDeferredCapture(String changed) {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var intent = deferStampedStart(queue, capacity, bindings);
        var futureScope = new PipelineIntentScope("cluster", changed.equals("binding") ? 2 : 1,
                changed.equals("cache") ? "other-cache" : "cache", "p", changed.equals("state") ? 2 : 1);
        var future = new PipelineIntentSnapshot(futureScope, 4, intent.desired());
        var laterClaim = changed.equals("late-eligible")
                ? new WorkloadClaimFence(claim(2).key(), new WorkloadOwner("other", "other-boot"), 3, 2, 7) : claim(3);
        var fence = new ExecutionFence(futureScope, laterClaim);
        if (!changed.startsWith("late")) submissions.deferStart(future, laterClaim);
        when(previous.awaitTerminal()).thenAnswer(call -> {
            if (changed.startsWith("late")) submissions.deferStart(future, laterClaim);
            return true;
        });
        var stopIntent = new PipelineIntentSnapshot(SCOPE, 4, new DesiredState("p", PipelineState.STOPPED, "hash", false));
        var current = new PipelineConvergencePass(stopIntent, held.get(), views, () -> {});
        stampedStartActuator(current, queue, capacity, bindings).stop("p", false);
        verify(captures, never()).forRun(SCOPE, held.get(), fence);
        assertThat(submissions.deferredCaptures(futureScope)).contains(fence);
        assertThat(submissions.deferredCaptures(SCOPE)).doesNotContain(new ExecutionFence(SCOPE, claim(2)));
    }

    @Test void deferredCleanupRetainsEveryExactFenceWithinItsBusinessPipeline() {
        var first = new PipelineIntentSnapshot(SCOPE, 3, pass.intent().desired());
        var nextScope = new PipelineIntentScope("cluster", 1, "cache", "p", 2);
        var next = new PipelineIntentSnapshot(nextScope, 4, first.desired());
        submissions.deferStart(first, claim(2));
        submissions.deferStart(next, claim(3));
        var firstFence = new ExecutionFence(SCOPE, claim(2));
        var nextFence = new ExecutionFence(nextScope, claim(3));
        assertThat(submissions.deferredCaptures(SCOPE)).containsExactlyInAnyOrder(firstFence, nextFence);
        submissions.retired(firstFence);
        assertThat(submissions.deferredCaptures(nextScope)).containsExactly(nextFence);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"operation", "attempt"})
    void anotherStartOperationOrAttemptCannotReuseAnUnsubmittedProof(String changed) {
        var desired = new DesiredState("p", PipelineState.RUNNING, "hash", false, null, true, 3L);
        var attempt = PipelineRunAttempt.started(Instant.EPOCH, null);
        var intent = new PipelineIntentSnapshot(SCOPE, 3, desired, attempt, StartAdmission.EFFECTS_POSSIBLE);
        submissions.deferStart(intent, claim(2));
        var replacement = new PipelineRunAttempt(changed.equals("operation") ? java.util.UUID.randomUUID() : attempt.operationId(),
                changed.equals("attempt") ? java.util.UUID.randomUUID() : attempt.attemptId(), attempt.retryCount(),
                attempt.startedAt(), false, attempt.dimensions());
        var other = new PipelineIntentSnapshot(SCOPE, 3, desired, replacement, StartAdmission.EFFECTS_POSSIBLE);
        assertThat(submissions.canRetryStart(other, claim(2))).isFalse();
    }

    @Test void anUnsubmittedStampedStartKeepsItsProofWhilePlanningAndCapacityArePending() {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var intent = deferStampedStart(queue, capacity, bindings);
        var waiting = new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("capture"));
        var demand = new ClusterCapacity(3, 2, 1, 1, 32, 64);
        when(dags.prepareStart(any(PipelineConvergencePass.class), eq("cache")))
                .thenThrow(waiting).thenThrow(waiting).thenAnswer(call -> withDemand(preparation, demand));
        when(capacity.reserve(intent, claim(2), 3, List.of("node"), demand))
                .thenReturn(Optional.of(new ClusterCapacityStore.Refusal("p", null, "native-view-unproven")), Optional.empty());
        for (int attempt = 0; attempt < 3; attempt++) {
            var current = new PipelineConvergencePass(intent, held.get(), views, () -> {});
            stampedStartActuator(current, queue, capacity, bindings).start("p");
            assertThat(held.get()).isEqualTo(claim(2));
        }
        var ready = new PipelineConvergencePass(intent, held.get(), views, () -> {});
        stampedStartActuator(ready, queue, capacity, bindings).start("p");
        assertThat(held.get()).isEqualTo(claim(3));
        verify(engine).submitRun(eq("p"), any(), anyMap(), any(), eq(manifest(3)));
        verify(capacity).recordSubmitted(intent, claim(3), 120);
        verify(capacity, never()).submitted(any(), any());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "scope", "intent", "desired", "claim", "owner", "boot", "execution", "topology"})
    void anUnsubmittedStampedStartCannotAuthorizeAnotherCommand(String changed) {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var intent = deferStampedStart(queue, capacity, bindings);
        var original = held.get();
        var scope = changed.equals("scope") ? new PipelineIntentScope("cluster", 1, "cache", "p", 2) : SCOPE;
        var desired = changed.equals("desired")
                ? new DesiredState("p", PipelineState.RUNNING, "changed", false, null, true, 3L) : intent.desired();
        var candidateIntent = new PipelineIntentSnapshot(scope, changed.equals("intent") ? 4 : 3, desired);
        var owner = new WorkloadOwner(changed.equals("owner") ? "other" : OWNER.nodeId(),
                changed.equals("boot") ? "other" : OWNER.bootId());
        var candidate = new WorkloadClaimFence(original.key(), owner,
                changed.equals("claim") ? 4 : original.claimGeneration(),
                changed.equals("execution") ? 3 : original.executionGeneration(),
                changed.equals("topology") ? 8 : original.topologyRevision());
        held.set(candidate);
        when(ownership.proveClaim(eq(scope), any())).thenAnswer(call -> held.get().equals(call.getArgument(1)));
        when(ownership.proveStartClaim(eq(scope), any())).thenAnswer(call -> held.get().equals(call.getArgument(1)));
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        var states = views.pipelineStates(SCOPE);
        when(views.pipelineStates(scope)).thenReturn(states);
        var current = new PipelineConvergencePass(candidateIntent, candidate, views, () -> {});

        assertThatThrownBy(() -> stampedStartActuator(current, queue, capacity, bindings).start("p"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(LifecycleError.START_BLOCKED);
                    assertThat(failure.args()).containsEntry("subject", "submitted-execution-unproven");
                });
        assertThat(submissions.canRetryStart(intent, original)).as("a stale command cannot revive its proof").isFalse();
        verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }

    @Test void anUnsubmittedStampedStartLosesItsProofBeforeAnUncertainSubmission() {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var intent = deferStampedStart(queue, capacity, bindings);
        var uncertain = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
        when(engine.submitRun(eq("p"), any(), anyMap(), any(), any(OperatorRunManifest.class))).thenThrow(uncertain);
        var current = new PipelineConvergencePass(intent, held.get(), views, () -> {});
        assertThatThrownBy(() -> stampedStartActuator(current, queue, capacity, bindings).start("p")).isSameAs(uncertain);
        assertThat(submissions.canRetryStart(intent, held.get())).isFalse();
        assertThat(submissions.hasPending("p")).isTrue();
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        var retry = new PipelineConvergencePass(intent, held.get(), views, () -> {});
        assertThatThrownBy(() -> stampedStartActuator(retry, queue, capacity, bindings))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        verify(engine).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }

    @Test void anUnsubmittedStampedStartRequiresItsCapacityReleaseToFinish() {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var unavailable = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
        doThrow(unavailable).when(capacity).release(SCOPE, claim(2), 2);

        assertThatThrownBy(() -> deferStampedStart(queue, capacity, bindings)).isSameAs(unavailable);

        var desired = new DesiredState("p", PipelineState.RUNNING, "hash", false, null, true, 3L);
        assertThat(submissions.canRetryStart(new PipelineIntentSnapshot(SCOPE, 3, desired), claim(2))).isFalse();
        assertThat(submissions.hasPending("p")).isFalse();
        verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }

    @Test void aForeignStartCannotDiscardEitherPipelinesUnsubmittedProof() {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var intent = deferStampedStart(queue, capacity, bindings);
        var foreignScope = new PipelineIntentScope("cluster", 1, "cache", "foreign", 1);
        var foreignIntent = new PipelineIntentSnapshot(foreignScope, 3,
                new DesiredState("foreign", PipelineState.RUNNING, "hash", false, null, true, 3L));
        var foreignClaim = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION,
                "foreign"), OWNER, 3, 2, 7);
        submissions.deferStart(foreignIntent, foreignClaim);
        var current = new PipelineConvergencePass(intent, held.get(), views, () -> {});
        var actor = stampedStartActuator(current, queue, capacity, bindings);

        assertThatThrownBy(() -> actor.start("foreign")).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));

        assertThat(submissions.canRetryStart(intent, claim(2))).isTrue();
        assertThat(submissions.canRetryStart(foreignIntent, foreignClaim)).isTrue();
        verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }

    private PipelineIntentSnapshot deferStampedStart(ClusterRecoveryStore queue, ClusterCapacityStore capacity,
            PipelineConnectorExecutions bindings) {
        var desired = new DesiredState("p", PipelineState.RUNNING, "hash", false, null, true, 3L);
        var intent = new PipelineIntentSnapshot(SCOPE, 3, desired);
        var states = mock(StateStore.class);
        when(views.pipelineStates(SCOPE)).thenReturn(states);
        when(states.read("p")).thenReturn(Optional.of(new CheckpointDoc("p", "RUNNING", 4, Instant.EPOCH)));
        when(dags.prepareStart(any(PipelineConvergencePass.class), eq("cache")))
                .thenAnswer(call -> withDemand(preparation, new ClusterCapacity(3, 2, 1, 1, 32, 64)));
        when(previous.isCarryingAJob()).thenReturn(false);
        when(submitted.jobId()).thenReturn(120L);
        doThrow(new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("capture"))).doReturn(Map.of())
                .when(bindings).prepare(eq(intent), anyList(), any(), any());
        var first = new PipelineConvergencePass(intent, held.get(), views, () -> {});
        var actor = stampedStartActuator(first, queue, capacity, bindings);
        actor.stop("p", false);
        actor.start("p");
        assertThat(held.get()).isEqualTo(claim(2));
        verify(capacity).release(SCOPE, claim(2), 2);
        return intent;
    }

    @Test void anUncertainDeferredSubmissionPublishesItsOriginalSafeFailureAndCannotSubmitAgain() {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var intent = deferStampedStart(queue, capacity, bindings);
        var cause = new java.io.IOException("connection reset at mongodb://operator:submission-secret@db.test/state");
        var uncertain = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", cause.getMessage()), cause);
        when(engine.submitRun(eq("p"), any(), anyMap(), any(), any(OperatorRunManifest.class))).thenThrow(uncertain);

        try (var consumer = new StampedStartConsumer(intent, queue, capacity, bindings)) {
            consumer.driver.reconcile();

            consumer.assertFailed(IoError.STORE_UNAVAILABLE.code(), uncertain);
            assertThat(uncertain.getCause()).isSameAs(cause);
            assertThat(uncertain.getCause().getMessage()).contains("submission-secret");
            var published = consumer.observations.read("p").orElseThrow();
            assertThat(published.failure().params()).containsKey("detail");
            assertThat(published.failure().params().get("detail")).doesNotContain("submission-secret");
            assertThat(submissions.hasPending("p")).isTrue();
            assertThat(submissions.canRetryStart(intent, held.get())).isFalse();
            when(engine.captureRun("p")).thenReturn(Optional.empty());

            consumer.driver.reconcile();

            assertThat(consumer.passes).hasSize(2);
            assertThat(consumer.unavailable).hasSize(1);
            assertThat(consumer.store.read("p")).hasValue(publishedCheckpoint(consumer));
            assertThat(consumer.observations.read("p").orElseThrow().failure()).isEqualTo(published.failure());
            assertThat(consumer.observations.read("p").orElseThrow().metrics())
                    .containsEntry("reconcileFailuresInARow", 1L);
            assertThat(consumer.committed).hasSize(1);
            assertThat(consumer.causes).containsExactly(uncertain);
            verify(consumer.store).fail(eq("p"), eq(4L), any(), any());
            verify(engine).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
        }
    }

    @Test void aDeferredCapacityReleaseFailurePublishesItsPrimaryCauseAndCannotRestartOnTheNextPass() {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var intent = deferStampedStart(queue, capacity, bindings);
        var cause = new java.io.IOException("release reply lost at mongodb://operator:release-secret@db.test/state");
        var unavailable = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", cause.getMessage()), cause);
        var cleanup = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "cleanup release unavailable"),
                new java.io.IOException("cleanup reply lost"));
        doThrow(new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("capture")))
                .when(bindings).prepare(eq(intent), anyList(), any(), any());
        doThrow(unavailable).doThrow(cleanup).doNothing().when(capacity).release(SCOPE, claim(3), 3);

        try (var consumer = new StampedStartConsumer(intent, queue, capacity, bindings)) {
            consumer.driver.reconcile();

            consumer.assertFailed(IoError.STORE_UNAVAILABLE.code(), unavailable);
            assertThat(unavailable.getCause()).isSameAs(cause);
            assertThat(unavailable.getSuppressed()).containsExactly(cleanup);
            assertThat(cleanup.getCause()).hasMessage("cleanup reply lost");
            var failure = consumer.observations.read("p").orElseThrow().failure();
            assertThat(failure.params()).containsKey("detail");
            assertThat(failure.params().get("detail")).doesNotContain("release-secret");
            assertThat(submissions.canRetryStart(intent, held.get())).isFalse();
            assertThat(submissions.hasPending("p")).isFalse();

            consumer.driver.reconcile();

            assertThat(consumer.passes).hasSize(2);
            assertThat(consumer.unavailable).isEmpty();
            assertThat(consumer.store.read("p")).hasValue(publishedCheckpoint(consumer));
            assertThat(consumer.observations.read("p").orElseThrow().failure()).isEqualTo(failure);
            assertThat(consumer.committed).hasSize(1);
            assertThat(consumer.causes.stream().filter(java.util.Objects::nonNull)).containsExactly(unavailable);
            verify(consumer.store).fail(eq("p"), eq(4L), any(), any());
            verify(capacity, times(2)).release(SCOPE, claim(3), 3);
            verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "scope", "intent", "desired", "claim", "owner", "boot", "execution", "topology", "attempt", "admission"})
    void aDeferredIdentityMismatchPublishesTheStartRefusalWithoutSubmitting(String changed) {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var bindings = mock(PipelineConnectorExecutions.class);
        var originalIntent = deferStampedStart(queue, capacity, bindings);
        var original = held.get();
        var scope = changed.equals("scope") ? new PipelineIntentScope("cluster", 1, "cache", "p", 2) : SCOPE;
        var desired = changed.equals("desired")
                ? new DesiredState("p", PipelineState.RUNNING, "changed", false, null, true, 3L) : originalIntent.desired();
        var intent = new PipelineIntentSnapshot(scope, changed.equals("intent") ? 4 : 3, desired,
                changed.equals("attempt") ? PipelineRunAttempt.started(Instant.EPOCH, null) : null,
                changed.equals("admission") ? StartAdmission.EFFECTS_POSSIBLE : null);
        var owner = new WorkloadOwner(changed.equals("owner") ? "other" : OWNER.nodeId(),
                changed.equals("boot") ? "other" : OWNER.bootId());
        held.set(new WorkloadClaimFence(original.key(), owner, changed.equals("claim") ? 4 : original.claimGeneration(),
                changed.equals("execution") ? 3 : original.executionGeneration(),
                changed.equals("topology") ? 8 : original.topologyRevision()));
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        when(ownership.proveClaim(eq(scope), any())).thenAnswer(call -> held.get().equals(call.getArgument(1)));
        when(ownership.proveStartClaim(eq(scope), any())).thenAnswer(call -> held.get().equals(call.getArgument(1)));

        var retained = mock(PipelineCaptureCoordinator.class);
        doReturn(retained).when(captures).forRun(scope, held.get(), new ExecutionFence(SCOPE, original));
        try (var consumer = new StampedStartConsumer(intent, queue, capacity, bindings)) {
            consumer.driver.reconcile();
            verify(retained, atLeastOnce()).stopCaptureIfPresent("p", false);

            var refused = consumer.causes.getFirst();
            consumer.assertFailed(LifecycleError.START_BLOCKED.code(), refused);
            assertThat(refused).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(LifecycleError.START_BLOCKED));
            var failure = consumer.observations.read("p").orElseThrow().failure();
            assertThat(failure.params()).containsExactlyInAnyOrderEntriesOf(Map.of(
                    "pipeline", "p", "count", "1", "check", "cluster-capacity", "subject", "submitted-execution-unproven"));
            assertThat(submissions.canRetryStart(originalIntent, original)).isFalse();

            consumer.driver.reconcile();

            assertThat(consumer.passes).hasSize(2);
            assertThat(consumer.store.read("p")).hasValue(publishedCheckpoint(consumer));
            assertThat(consumer.observations.read("p").orElseThrow().failure()).isEqualTo(failure);
            assertThat(consumer.committed).hasSize(1);
            verify(consumer.store).fail(eq("p"), eq(4L), any(), any());
            verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
        }
    }

    private static CheckpointDoc publishedCheckpoint(StampedStartConsumer consumer) {
        return new CheckpointDoc("p", StateJson.of(PipelineState.FAILED), 5, consumer.failedAt);
    }

    private final class StampedStartConsumer implements AutoCloseable {
        private final InMemoryStateStore store = spy(new InMemoryStateStore());
        private final InMemoryObservationStore observations = new InMemoryObservationStore();
        private final List<ObservationFailure> committed = new ArrayList<>();
        private final List<Throwable> causes = new ArrayList<>();
        private final List<PipelineConvergencePass> passes = new ArrayList<>();
        private final List<PipelineConvergencePass> unavailable = new ArrayList<>();
        private final Instant failedAt = Instant.parse("2026-12-29T12:00:00Z");
        private final ConvergenceDriver driver;

        private StampedStartConsumer(PipelineIntentSnapshot intent, ClusterRecoveryStore queue,
                ClusterCapacityStore capacity, PipelineConnectorExecutions bindings) {
            store.create("p", StateJson.of(PipelineState.RUNNING), Instant.EPOCH);
            for (int epoch = 0; epoch < 4; epoch++)
                store.compareAndSwap("p", epoch, StateJson.of(PipelineState.RUNNING), Instant.EPOCH);
            var scope = intent.scope();
            when(views.pipelineStates(scope)).thenReturn(store);
            when(views.pipelineStates(eq(scope), any(), any())).thenAnswer(call -> {
                call.getArgument(2, Runnable.class).run();
                assertThat(call.getArgument(1, WorkloadClaimFence.class)).isEqualTo(held.get());
                return store;
            });
            when(views.pipelineStates(eq(scope), any(), any(), any())).thenAnswer(call -> {
                call.getArgument(2, Runnable.class).run();
                assertThat(call.getArgument(1, WorkloadClaimFence.class)).isEqualTo(held.get());
                return store;
            });
            when(views.pipelineObservations(scope)).thenReturn(observations);
            when(views.pipelineObservations(eq(scope), any(), any())).thenAnswer(call -> {
                call.getArgument(2, Runnable.class).run();
                assertThat(call.getArgument(1, WorkloadClaimFence.class)).isEqualTo(held.get());
                return observations;
            });
            when(ownership.permit(scope)).thenAnswer(call -> {
                var current = held.get();
                return new PipelineActuationOwnership.Permit(true, new WorkloadClaim(current.key(), current.owner(),
                        current.claimGeneration(), current.executionGeneration(), current.topologyRevision(), Instant.MAX,
                        current.executionGeneration(), current.claimGeneration(), Set.of(current.owner().nodeId()), 0, false));
            });
            when(ownership.enterPass(scope)).thenAnswer(call -> mock(PipelineActuationOwnership.Pass.class));
            var intents = mock(PipelineIntentStore.class);
            when(intents.pipelineIds()).thenReturn(List.of("p"));
            when(intents.loadForActuation("p")).thenReturn(Optional.of(intent));
            var alerts = new PipelineAlertFeed() {
                public void expecting(PipelineConvergencePass current) {}
                public void published(PipelineConvergencePass current, io.tapstate.core.lifecycle.Observation reading, Throwable failure) {
                    causes.add(failure);
                }
                public void unavailable(PipelineConvergencePass current) { unavailable.add(current); }
                public void retain(java.util.Collection<String> ids) {}
            };
            var recovery = new DurableClusterRebuildAdmission(queue, new ClusterProperties(), null, null, null,
                    ownership, engine, Duration.ZERO);
            var ports = new ConvergenceDriver.ScopedPorts(intents, views, () -> {}, current -> {
                passes.add(current);
                current.metricState().observeCheckpoints((written, failure) -> {
                    assertThat(store.read("p")).contains(written);
                    if (failure != null) committed.add(failure);
                }, ignored -> {});
                return stampedStartActuator(current, queue, capacity, bindings);
            }, recovery::forPass, ignored -> {}, alerts);
            var clock = Clock.fixed(failedAt, ZoneOffset.UTC);
            var converger = new io.tapstate.runtime.scheduler.PipelineConverger(mock(DesiredStore.class), store,
                    mock(LifecycleActuator.class), clock);
            var publisher = new io.tapstate.runtime.scheduler.ObservationPublisher(store, observations);
            driver = ConvergenceDriver.scoped(converger, publisher, null, io.tapstate.spi.metrics.MetricsExport.none(),
                    () -> true, ownership, ports);
        }

        private void assertFailed(String code, Throwable cause) {
            assertThat(store.read("p")).hasValue(publishedCheckpoint(this));
            assertThat(committed).singleElement().satisfies(failure -> assertThat(failure.code()).isEqualTo(code));
            var observation = observations.read("p").orElseThrow();
            assertThat(observation.state()).isEqualTo(PipelineState.FAILED);
            assertThat(observation.failure()).isEqualTo(committed.getFirst());
            assertThat(causes).containsExactly(cause);
        }

        @Override public void close() { driver.close(); }
    }

    @ParameterizedTest
    @CsvSource({"120, 1, true", "121, 1, false", "120, 2, false"})
    void aStampedStartLeavesTheJobAloneWhenItsReceiptIsIneligible(long recordedJob, long recordedExecution, boolean sameSubmission) {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var desired = new DesiredState("p", PipelineState.RUNNING, "hash", false, null, true, 4L);
        var accepted = new PipelineIntentSnapshot(SCOPE, pass.intent().intentRevision() + 1, desired);
        var current = new PipelineConvergencePass(accepted, pass.claim(), views, () -> {});
        when(previous.jobId()).thenReturn(120L);
        var receipt = new ClusterCapacityStore.Submitted(accepted.intentRevision(),
                sameSubmission ? desired : pass.intent().desired(), claim(recordedExecution), 1, recordedJob,
                List.of(), false, false);
        when(capacity.submitted(SCOPE, pass.claim())).thenReturn(Optional.of(receipt));
        var actor = actuatorWithRecovery(current, queue, capacity, ignored -> false);
        var checkpoint = new CheckpointDoc("p", "RUNNING", 5, Instant.EPOCH);

        if (sameSubmission) {
            assertThat(actor.continueStampedStart(checkpoint)).isFalse();
        } else {
            assertThatThrownBy(() -> actor.continueStampedStart(checkpoint))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.args()).containsEntry("subject", "submitted-execution-unproven"));
        }

        verify(previous, never()).cancel();
        verifyNoInteractions(dags);
        assertThat(held.get()).isEqualTo(pass.claim());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aStartupFailureSettlesOnlyTheIssuedSuccessor(boolean issuedSuccessor) {
        var queue = mock(ClusterRecoveryStore.class);
        var execution = claim(2);
        var successorPass = new PipelineConvergencePass(pass.intent(), execution, views, () -> {});
        var item = new ClusterRecoveryStore.Item(ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART,
                ClusterRecoveryStore.State.STARTING, pass.intent().intentRevision(), 1, issuedSuccessor ? 2 : 3,
                1, 1, null);
        when(queue.read(SCOPE)).thenReturn(Optional.of(item));
        var settings = new ClusterProperties();
        var admission = new DurableClusterRebuildAdmission(queue, settings, null, null, null,
                ownership, engine, Duration.ZERO);
        admission.awaitingStartup(successorPass);
        var failure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("internal", "fixture detail"), null);

        admission.forPass(successorPass).recordFailure("p", failure);

        verify(queue, times(issuedSuccessor ? 1 : 0)).result(pass.intent(), execution, false,
                IoError.STORE_UNAVAILABLE.code(), Map.of(), settings.getWorkloadClaimTtl());
        assertThat(admission.awaitingProof(successorPass)).isFalse();
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "true, true"})
    void aColdStartNeedsItsCurrentPermitAndKeepsAJobAfterAnUncertainReceipt(boolean permitReady, boolean receiptLost) {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var demand = new ClusterCapacity(3, 2, 1, 1, 32, 64);
        var original = pass.claim();
        pass.recovering(new ClusterRecoveryStore.Item(ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART,
                ClusterRecoveryStore.State.PERMITTED, pass.intent().intentRevision(), original.executionGeneration(),
                0, 1, 0, null));
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        when(dags.prepareStart(pass, "cache")).thenReturn(withDemand(preparation, demand));
        when(queue.ready(pass.intent(), original, List.of("node"), Optional.of(demand))).thenReturn(permitReady);
        when(fixedCapture.recoveryStreams("p")).thenReturn(Set.of("source-a"));
        when(submitted.jobId()).thenReturn(120L);
        if (receiptLost) {
            doThrow(new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null))
                    .when(capacity).recordSubmitted(pass.intent(), claim(2), 120);
        }

        var actor = actuatorWithRecovery(pass, queue, capacity, ignored -> true);
        actor.start("p");

        if (permitReady) {
            var order = inOrder(queue, engine, capacity);
            order.verify(queue).expectSources(pass.intent(), claim(2), Set.of("source-a"));
            order.verify(engine).submitRun(eq("p"), any(DAG.class), anyMap(), any(), any());
            order.verify(capacity).recordSubmitted(pass.intent(), claim(2), 120);
            assertThat(held.get()).isEqualTo(claim(2));
            verifyRecoveryWaitsForTheOriginalSources(actor, queue, capacity);
        } else {
            verify(fixedCapture, never()).startCapture(anyString(), any(ArtifactStore.class), any(SourceModelSnapshot.class));
            verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
            assertThat(held.get()).isEqualTo(original);
        }
    }

    @Test void aReplacedIntentCannotSubmitTheAllocatedSuccessorAfterJoiningAnOpeningReader() {
        var queue = mock(ClusterRecoveryStore.class);
        var actor = recoveryWaitingForReader(queue, true);

        assertThatThrownBy(() -> actor.startRecovery("p")).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        verify(ownership).beginExecution(eq(SCOPE), any());
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
    }

    @Test void aReplacedIntentDuringReaderWaitCannotPublishAFailedCheckpoint() {
        var queue = mock(ClusterRecoveryStore.class);
        var actor = recoveryWaitingForReader(queue, true);
        var state = mock(StateStore.class);
        var checkpoint = new CheckpointDoc("p", io.tapstate.core.lifecycle.StateJson.of(PipelineState.RUNNING), 1, Instant.EPOCH);
        when(state.read("p")).thenReturn(Optional.of(checkpoint));
        var converger = new io.tapstate.runtime.scheduler.PipelineConverger(mock(DesiredStore.class), state,
                actor, Clock.systemUTC());
        var recovery = mock(RebuildAdmission.class);
        when(recovery.durable()).thenReturn(true);
        when(recovery.orphan("p", checkpoint)).thenReturn(RebuildAdmission.Orphan.REBUILD);

        var result = converger.convergeScoped(pass.intent(), state, actor, recovery, ignored -> {}, () -> true);
        assertThat(result.status()).isEqualTo(io.tapstate.runtime.scheduler.ConvergeStatus.SUPERSEDED);
        verify(state, never()).fail(anyString(), anyLong(), any(), any());
        verify(state, never()).compareAndSwap(anyString(), anyLong(), any(), any());
        verify(queue, never()).result(any(), any(), anyBoolean(), any(), any());
        verify(ownership).beginExecution(eq(SCOPE), any());
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
    }

    @Test void aReaderTimeoutOnTheCurrentIntentStillReportsTheBlockedCaptureOnce() {
        var queue = mock(ClusterRecoveryStore.class);
        var actor = recoveryWaitingForReader(queue, false);
        assertThatThrownBy(() -> actor.startRecovery("p")).isInstanceOfSatisfying(TapstateException.class,
                failure -> {
                    assertThat(failure.code()).isEqualTo(LifecycleError.START_BLOCKED);
                    assertThat(failure.args()).containsEntry("check", "recovery")
                            .containsEntry("subject", "capture-preparation");
                });
        verify(queue).result(pass.intent(), claim(2), false, LifecycleError.START_BLOCKED.code(),
                new ClusterProperties().getWorkloadClaimTtl());
        verify(ownership).beginExecution(eq(SCOPE), any());
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
    }

    @Test void aCurrentReaderTimeoutCommitsTheBlockedCaptureDiagnosticWithTheFailedCheckpoint() {
        var queue = mock(ClusterRecoveryStore.class);
        var actor = recoveryWaitingForReader(queue, false);
        var store = spy(new InMemoryStateStore());
        store.create("p", StateJson.of(PipelineState.RUNNING), Instant.EPOCH);
        var checkpoint = store.read("p").orElseThrow();
        when(views.pipelineStates(SCOPE)).thenReturn(store);
        when(views.pipelineStates(eq(SCOPE), eq(claim(2)), any())).thenReturn(store);
        var committed = new ArrayList<ObservationFailure>();
        pass.metricState().observeCheckpoints((written, failure) -> {
            assertThat(store.read("p")).contains(written);
            committed.add(failure);
        }, ignored -> {});
        var recovery = mock(RebuildAdmission.class);
        when(recovery.durable()).thenReturn(true);
        when(recovery.orphan("p", checkpoint)).thenReturn(RebuildAdmission.Orphan.REBUILD);
        var converger = new io.tapstate.runtime.scheduler.PipelineConverger(mock(DesiredStore.class),
                pass.state(), actor, Clock.systemUTC());

        var result = converger.convergeScoped(pass.intent(), pass.state(), actor, recovery, ignored -> {},
                () -> true, false, fact -> PipelineFailures.of("p", fact.cause(), fact.diagnostic(), fact.publicFailure()));

        assertThat(result.status()).isEqualTo(io.tapstate.runtime.scheduler.ConvergeStatus.FAILED);
        var failed = store.read("p").orElseThrow();
        assertThat(result.checkpoint()).contains(failed);
        assertThat(failed.epoch()).isEqualTo(checkpoint.epoch() + 1);
        assertThat(StateJson.parse(failed.stateJson())).isEqualTo(PipelineState.FAILED);
        assertThat(committed).singleElement().satisfies(failure -> {
            assertThat(failure.code()).isEqualTo(LifecycleError.START_BLOCKED.code());
            assertThat(failure.params()).containsExactlyInAnyOrderEntriesOf(Map.of(
                    "pipeline", "p", "count", "1", "check", "recovery", "subject", "capture-preparation"));
            verify(store).fail(eq("p"), eq(checkpoint.epoch()), any(), eq(failure));
        });
        verify(queue).result(pass.intent(), claim(2), false, LifecycleError.START_BLOCKED.code(),
                new ClusterProperties().getWorkloadClaimTtl());
        verify(ownership).beginExecution(eq(SCOPE), any());
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
    }

    private ScopedEngineLifecycleActuator recoveryWaitingForReader(ClusterRecoveryStore queue, boolean replaced) {
        var capacity = mock(ClusterCapacityStore.class);
        var demand = new ClusterCapacity(3, 2, 1, 1, 32, 64);
        var original = pass.claim();
        pass.recovering(new ClusterRecoveryStore.Item(ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART,
                ClusterRecoveryStore.State.PERMITTED, pass.intent().intentRevision(), original.executionGeneration(),
                0, 1, 0, null));
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        when(dags.prepareStart(pass, "cache")).thenReturn(withDemand(preparation, demand));
        when(queue.ready(pass.intent(), original, List.of("node"), Optional.of(demand))).thenReturn(true);
        doAnswer(call -> (Runnable) () -> {
            if (replaced) pass.verifyIntentWith(() -> false);
            call.getArgument(4, Runnable.class).run();
            throw new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("shared-capture"));
        }).when(fixedCapture).prepareRecoveryCaptureStart(eq("p"), any(), any(), anyList(), any());
        return actuatorWithRecovery(pass, queue, capacity, ignored -> true);
    }

    private void verifyRecoveryWaitsForTheOriginalSources(ScopedEngineLifecycleActuator actor,
            ClusterRecoveryStore queue, ClusterCapacityStore capacity) {
        var backoff = new ClusterProperties().getWorkloadClaimTtl();
        when(submitted.status()).thenReturn(JobStatus.SUSPENDED);
        assertThat(actor.recoveredJobRunning("p")).isFalse();
        verify(capacity, never()).recordRunning(SCOPE, claim(2), 120);

        when(submitted.status()).thenReturn(JobStatus.RUNNING);
        assertThat(actor.recoveredJobRunning("p")).isTrue();
        when(fixedCapture.recoverySourcesAccepted("p")).thenReturn(true);
        var failedSource = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
        when(fixedCapture.captureFailure("p")).thenReturn(Optional.of(failedSource));
        assertThat(actor.recoveredJobRunning("p")).isTrue();
        verify(queue, never()).result(pass.intent(), claim(2), true, null, backoff);

        when(fixedCapture.captureFailure("p")).thenReturn(Optional.empty());
        when(queue.result(pass.intent(), claim(2), true, null, backoff)).thenReturn(true);
        assertThat(actor.recoveredJobRunning("p")).isTrue();
        assertThat(actor.recoveredJobRunning("p")).isTrue();
        verify(queue).result(pass.intent(), claim(2), true, null, backoff);
        verify(capacity).recordRunning(SCOPE, claim(2), 120);
    }

    @ParameterizedTest
    @EnumSource(value = IoError.class, names = {"DOCUMENT_UNREADABLE", "STORE_UNAVAILABLE", "WORKLOAD_CLAIM_FENCED"})
    void aColdStartRecordsOnlyAKnownPreSubmissionFailure(IoError reason) {
        var queue = mock(ClusterRecoveryStore.class);
        var capacity = mock(ClusterCapacityStore.class);
        var demand = new ClusterCapacity(3, 2, 1, 1, 32, 64);
        var original = pass.claim();
        pass.recovering(new ClusterRecoveryStore.Item(ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART,
                ClusterRecoveryStore.State.PERMITTED, pass.intent().intentRevision(), original.executionGeneration(),
                0, 1, 0, null));
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        when(dags.prepareStart(pass, "cache")).thenReturn(withDemand(preparation, demand));
        when(queue.ready(pass.intent(), original, List.of("node"), Optional.of(demand))).thenReturn(true);
        var failure = new TapstateException(reason, Map.of(), null);
        doThrow(failure).when(fixedCapture).startCapture(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));
        var actor = actuatorWithRecovery(pass, queue, capacity, ignored -> true);

        assertThatThrownBy(() -> actor.start("p")).isSameAs(failure);

        assertThat(pass.claim()).isEqualTo(claim(2));
        verify(queue, times(reason == IoError.DOCUMENT_UNREADABLE ? 1 : 0))
                .result(pass.intent(), claim(2), false, reason.code(), new ClusterProperties().getWorkloadClaimTtl());
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
    }

    private static DagSource.StartPreparation withDemand(DagSource.StartPreparation plan, ClusterCapacity demand) {
        return new DagSource.StartPreparation(plan.capacity(), plan.stateLocations(), plan.artifactSnapshot(), () -> {
            var topology = (DagSource.PlannedTopology) plan.planner().plan();
            return new DagSource.PlannedTopology(topology.members(), topology.builder(), Optional.of(demand), topology.publishModels());
        }, plan.sinkConnectors(), plan.sourceModels(), plan.operatorPlan(), plan.connectorHashes(), plan.connectorNodes());
    }

    @ParameterizedTest
    @CsvSource({"native-view-unproven, false", "resume-authorization-pending, false", "processors, true"})
    void aRefusedCapacityReservationDoesNotAllocateExecutionOrOpenCapture(String dimension, boolean terminal) {
        var capacity = mock(ClusterCapacityStore.class);
        var demand = new ClusterCapacity(3, 2, 1, 1, 32, 64);
        var original = pass.claim();
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        when(dags.prepareStart(pass, "cache")).thenReturn(withDemand(preparation, demand));
        when(capacity.reserve(pass.intent(), original, 2, List.of("node"), demand))
                .thenReturn(Optional.of(new ClusterCapacityStore.Refusal("p", "node", dimension)));
        var actor = actuatorWithRecovery(pass, mock(ClusterRecoveryStore.class), capacity, ignored -> true);

        if (terminal) {
            assertThatThrownBy(() -> actor.start("p")).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.args()).containsEntry("subject", dimension));
        } else {
            actor.start("p");
        }

        assertThat(held.get()).isEqualTo(original);
        verify(ownership, never()).beginExecution(eq(SCOPE), any());
        verify(ownership, times(terminal ? 1 : 0)).startRefusedBeforeItsRun(SCOPE, original);
        verify(fixedCapture, never()).startCapture(anyString(), any(ArtifactStore.class), any(SourceModelSnapshot.class));
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void allocationFailureReleasesOnlyTheReservationThatPrecededIt(boolean releaseFails) {
        var capacity = mock(ClusterCapacityStore.class);
        var demand = new ClusterCapacity(3, 2, 1, 1, 32, 64);
        var original = pass.claim();
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        when(dags.prepareStart(pass, "cache")).thenReturn(withDemand(preparation, demand));
        var failure = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        var cleanup = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
        doThrow(failure).when(ownership).beginExecution(SCOPE, original);
        if (releaseFails) doThrow(cleanup).when(capacity).release(SCOPE, original, 2);
        var actor = actuatorWithRecovery(pass, mock(ClusterRecoveryStore.class), capacity, ignored -> true);

        assertThatThrownBy(() -> actor.start("p")).isSameAs(failure);

        verify(capacity).reserve(pass.intent(), original, 2, List.of("node"), demand);
        verify(capacity).release(SCOPE, original, 2);
        assertThat(failure.getSuppressed()).hasSize(releaseFails ? 1 : 0);
        if (releaseFails) assertThat(failure.getSuppressed()).containsExactly(cleanup);
        assertThat(held.get()).isEqualTo(original);
        verify(fixedCapture, never()).startCapture(anyString(), any(ArtifactStore.class), any(SourceModelSnapshot.class));
    }

    @Test void distributionReacquiresTheCoordinatorWhenCommittedTopologyChanges() {
        var queue = mock(ClusterRecoveryStore.class);
        var membership = mock(ClusterMembershipGate.class);
        var claims = mock(ClusterWorkloadClaims.class);
        var node = mock(NodeSessionLease.class);
        var settings = new ClusterProperties();
        var admission = new DurableClusterRebuildAdmission(queue, settings, membership, claims, node,
                ownership, engine, Duration.ZERO);
        var local = new WorkloadClaim(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, OWNER.nodeId()),
                OWNER, 1, 0, 0, Instant.MAX);
        when(node.active()).thenReturn(true);
        when(node.currentFence()).thenReturn(Optional.of(WorkloadClaimFence.from(local)));
        admission.distribute();
        verifyNoInteractions(claims, queue);

        var key = new WorkloadClaimKey("cluster", WorkloadClaimType.CLUSTER_RECOVERY, "cluster");
        var first = new WorkloadClaim(key, OWNER, 1, 0, 1, Instant.MAX);
        var second = new WorkloadClaim(key, OWNER, 2, 0, 2, Instant.MAX);
        var members = Set.of(OWNER.nodeId(), "peer");
        when(membership.businessEligible()).thenReturn(true);
        when(membership.visibleNodeIds()).thenReturn(members);
        when(membership.committed()).thenReturn(new ClusterMembership("cluster", 1, members),
                new ClusterMembership("cluster", 2, members));
        when(claims.acquire(key, OWNER, 1, settings.getWorkloadClaimTtl()))
                .thenReturn(Optional.of(WorkloadClaimAttempt.acquired(first)));
        when(claims.acquire(key, OWNER, 2, settings.getWorkloadClaimTtl()))
                .thenReturn(Optional.of(WorkloadClaimAttempt.acquired(second)));

        admission.distribute();
        admission.distribute();

        var ordered = inOrder(claims, queue);
        ordered.verify(queue).coordinate(WorkloadClaimFence.from(first), members, 1, settings.getWorkloadClaimTtl());
        ordered.verify(claims).release(first);
        ordered.verify(queue).coordinate(WorkloadClaimFence.from(second), members, 1, settings.getWorkloadClaimTtl());
    }

    private ScopedEngineLifecycleActuator actuatorWithRecovery(PipelineConvergencePass command, ClusterRecoveryStore queue) {
        return actuatorWithRecovery(command, queue, null, ignored -> false);
    }

    private ScopedEngineLifecycleActuator actuatorWithRecovery(PipelineConvergencePass command, ClusterRecoveryStore queue,
            ClusterCapacityStore capacity, java.util.function.Predicate<List<ClusterMembershipStore.NativeMember>> sameCohort) {
        when(ownership.alignStartClaim(SCOPE, command.claim())).thenReturn(Optional.of(command.claim()));
        var nativeAdmission = new DurableClusterRebuildAdmission(
                queue, new ClusterProperties(), null, null, null, ownership, engine, Duration.ZERO);
        var ordinary = ports();
        var withAdmission = new ScopedEngineLifecycleActuator.Ports(
                ordinary.operators(), ordinary.releaseHot(), ordinary.rebuild(), ordinary.plans(),
                ordinary.capturePreparationLease(), ordinary.connectorExecutions(), capacity, nativeAdmission, sameCohort);
        return new ScopedEngineLifecycleActuator(command, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), withAdmission, submissions);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aResumeUsesTheOldJobOnlyForItsExactNativeCohort(boolean sameCohort) {
        var capacity = mock(ClusterCapacityStore.class);
        var original = held.get();
        var members = List.of(new ClusterMembershipStore.NativeMember("node", "boot", "native-uuid", "host:5711"));
        when(previous.jobId()).thenReturn(17L);
        when(previous.suspendedNativeExecution()).thenReturn(java.util.OptionalLong.of(89));
        when(capacity.submitted(SCOPE, original)).thenReturn(Optional.of(new ClusterCapacityStore.Submitted(
                1, pass.intent().desired(), original, 1, 17, members, false, false)));
        when(capacity.view()).thenReturn(Optional.of(new ClusterCapacityStore.View(
                1, "hash", Map.of(), ClusterCapacity.ZERO, Map.of(), null)));
        var actor = actuatorWithRecovery(pass, mock(ClusterRecoveryStore.class), capacity, ignored -> sameCohort);
        var paused = new io.tapstate.core.lifecycle.CheckpointDoc("p", "PAUSED", 9, Instant.EPOCH);

        var accepted = actor.prepareResume(paused).orElseThrow();

        assertThat(accepted.acceptedEpoch()).isEqualTo(10);
        assertThat(accepted.nativeExecution()).isEqualTo(89);
        assertThat(accepted.rebuild()).isEqualTo(!sameCohort);
        verify(previous, never()).resume();
        if (!sameCohort) {
            when(previous.status()).thenReturn(JobStatus.SUSPENDED);
            assertThat(actor.continueResume(accepted)).isEqualTo(LifecycleActuator.ResumeProgress.WAITING);
            verifyNoInteractions(dags);
            verify(capacity, never()).reserve(any(PipelineIntentSnapshot.class), any(), anyLong(), anyList(), any());
            verify(ownership).relinquishResumeOrigin(SCOPE, original);
            return;
        }

        when(previous.status()).thenReturn(JobStatus.SUSPENDED);
        assertThat(actor.continueResume(accepted)).isEqualTo(LifecycleActuator.ResumeProgress.WAITING);
        verify(previous).resume();
        when(previous.status()).thenReturn(JobStatus.RUNNING);
        when(fixedCapture.recoveryStreams("p")).thenReturn(Set.of("orders"));
        assertThat(actor.continueResume(accepted)).isEqualTo(LifecycleActuator.ResumeProgress.WAITING);
        when(previous.initializedAfter(89, true, Set.of("host:5711"))).thenReturn(true);
        assertThat(actor.continueResume(accepted)).isEqualTo(LifecycleActuator.ResumeProgress.WAITING);
        when(fixedCapture.recoverySourcesAccepted("p")).thenReturn(true);
        assertThat(actor.continueResume(accepted)).isEqualTo(LifecycleActuator.ResumeProgress.PROVED);
        verify(previous, times(1)).resume();
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
    }

    @ParameterizedTest
    @CsvSource({"job, submitted-execution-unproven", "receipt, submitted-execution-unproven",
            "job-id, submitted-execution-unproven", "execution, submitted-execution-unproven",
            "suspension, paused-execution-unproven"})
    void aResumeRequiresTheOriginalPausedJobAndItsOwnSubmission(String missingEvidence, String subject) {
        var capacity = mock(ClusterCapacityStore.class);
        var current = pass.claim();
        var members = List.of(new ClusterMembershipStore.NativeMember("node", "boot", "native-uuid", "host:5711"));
        when(previous.jobId()).thenReturn(17L);
        if (missingEvidence.equals("job")) when(engine.captureRun("p")).thenReturn(Optional.empty());
        var recorded = new ClusterCapacityStore.Submitted(1, pass.intent().desired(),
                missingEvidence.equals("execution") ? claim(2) : current, 1,
                missingEvidence.equals("job-id") ? 18 : 17, members, false, false);
        when(capacity.submitted(SCOPE, current))
                .thenReturn(missingEvidence.equals("receipt") ? Optional.empty() : Optional.of(recorded));
        var actor = actuatorWithRecovery(pass, mock(ClusterRecoveryStore.class), capacity, ignored -> true);
        var paused = new CheckpointDoc("p", "PAUSED", 9, Instant.EPOCH);

        assertThatThrownBy(() -> actor.prepareResume(paused)).isInstanceOfSatisfying(TapstateException.class,
                failure -> {
                    assertThat(failure.code()).isEqualTo(LifecycleError.START_BLOCKED);
                    assertThat(failure.args()).containsEntry("subject", subject);
                });
        verify(previous, never()).resume();
        verifyNoInteractions(dags);
        assertThat(held.get()).isEqualTo(current);
    }

    @Test void aManualResumeAfterAFullRestartCanUseTheRetiredExecution() {
        var capacity = mock(ClusterCapacityStore.class);
        var queue = mock(ClusterRecoveryStore.class);
        var current = pass.claim();
        var intent = new PipelineIntentSnapshot(SCOPE, pass.intent().intentRevision() + 2, pass.intent().desired());
        var resume = new PipelineConvergencePass(intent, current, views, () -> {});
        var cold = ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART;
        var item = new ClusterRecoveryStore.Item(cold, ClusterRecoveryStore.State.WAITING_PERMIT,
                intent.intentRevision(), current.executionGeneration(), 0, 2, 0, null);
        var demand = new ClusterCapacity(3, 2, 1, 1, 32, 64);
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        when(queue.read(SCOPE)).thenReturn(Optional.of(new ClusterRecoveryStore.Item(cold,
                ClusterRecoveryStore.State.WAITING_PERMIT, pass.intent().intentRevision(),
                current.executionGeneration(), 0, 1, 0, null)));
        when(queue.discover(intent, current, cold)).thenReturn(Optional.of(item));
        when(dags.prepareStart(resume, "cache")).thenReturn(withDemand(preparation, demand));
        var actor = actuatorWithRecovery(resume, queue, capacity, ignored -> false);
        var paused = new CheckpointDoc("p", "PAUSED", 9, Instant.EPOCH);

        assertThat(actor.prepareResume(paused)).isEmpty();
        assertThat(resume.recovery()).isEqualTo(item);
        verify(queue, never()).ready(any(), any(), anyList(), any());
        actor.resume("p");

        var ordered = inOrder(capacity, queue);
        ordered.verify(queue).cancelObsolete(intent, current);
        ordered.verify(queue).discover(intent, current, cold);
        ordered.verify(capacity).release(SCOPE, current, current.executionGeneration());
        ordered.verify(queue).ready(intent, current, List.of("node"), Optional.of(demand));
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
        assertThat(held.get()).isEqualTo(current);
    }

    @ParameterizedTest
    @CsvSource({"0, 0, WAITING", "2, 0, YIELD", "1, 2, YIELD"})
    void resumeContinuationCannotStartAgainstAnUnprovenProfileOrSuccessor(long generation, long successor,
            LifecycleActuator.ResumeProgress expected) {
        var capacity = mock(ClusterCapacityStore.class);
        var members = List.of(new ClusterMembershipStore.NativeMember("node", "boot", "native-uuid", "host:5711"));
        var accepted = new PendingPipelineResume(10, pass.intent().intentRevision(), pass.intent().desired(),
                pass.claim(), "hash", 1, 17, 89, members, true, successor);
        if (generation != 0) {
            when(capacity.view()).thenReturn(Optional.of(new ClusterCapacityStore.View(
                    generation, "hash", Map.of(), ClusterCapacity.ZERO, Map.of(), null)));
        }
        var actor = actuatorWithRecovery(pass, mock(ClusterRecoveryStore.class), capacity, ignored -> true);

        assertThat(actor.continueResume(accepted)).isEqualTo(expected);
        verify(previous, never()).resume();
        verifyNoInteractions(dags);
        assertThat(held.get()).isEqualTo(pass.claim());
    }

    @ParameterizedTest
    @CsvSource({"false, 17, false", "true, 18, false", "true, 17, true"})
    void aNewResumeOwnerRecompilesOnlyAfterTheExactPausedJobLosesAuthority(boolean retired, long recordedJob,
            boolean maySubmit) {
        var capacity = mock(ClusterCapacityStore.class);
        var original = pass.claim();
        var newOwner = new WorkloadOwner("replacement", "replacement-boot");
        var takeover = new WorkloadClaimFence(original.key(), newOwner, original.claimGeneration() + 1,
                original.executionGeneration(), original.topologyRevision());
        var successor = new WorkloadClaimFence(original.key(), newOwner, takeover.claimGeneration(),
                original.executionGeneration() + 1, original.topologyRevision());
        held.set(takeover);
        var current = new PipelineConvergencePass(pass.intent(), takeover, views, () -> {});
        var members = List.of(new ClusterMembershipStore.NativeMember("old-node", "boot", "native-uuid", "host:5711"));
        var accepted = new PendingPipelineResume(10, pass.intent().intentRevision(), pass.intent().desired(),
                original, "hash", 1, 17, 89, members, true, 0);
        var recorded = new ClusterCapacityStore.Submitted(accepted.intentRevision(), accepted.intent(), original,
                1, recordedJob, members, true, retired);
        var demand = new ClusterCapacity(3, 2, 1, 1, 32, 64);
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        when(capacity.view()).thenReturn(Optional.of(new ClusterCapacityStore.View(
                1, "hash", Map.of(), ClusterCapacity.ZERO, Map.of(), null)));
        when(capacity.submitted(SCOPE, takeover)).thenReturn(Optional.of(recorded));
        when(capacity.issueResumeSubmission(SCOPE, successor, accepted.withSuccessor(2))).thenReturn(true);
        when(dags.prepareStart(current, "cache")).thenReturn(withDemand(preparation, demand));
        when(ownership.beginExecution(SCOPE, takeover, accepted.intentRevision())).thenAnswer(ignored -> {
            held.set(successor);
            return new PipelineActuationOwnership.Execution(true, new ExecutionFence(SCOPE, successor),
                    successor.topologyRevision(), successor);
        });
        doAnswer(call -> { call.<Runnable>getArgument(4).run(); return null; }).when(views)
                .prepareOperatorDatabase(eq(SCOPE), anyString(), eq(successor), anyString(), any());
        when(submitted.jobId()).thenReturn(120L);
        var actor = actuatorWithRecovery(current, mock(ClusterRecoveryStore.class), capacity, ignored -> false);

        assertThat(actor.continueResume(accepted)).isEqualTo(LifecycleActuator.ResumeProgress.WAITING);

        verify(ownership, times(maySubmit ? 1 : 0)).beginExecution(SCOPE, takeover, accepted.intentRevision());
        verify(engine, times(maySubmit ? 1 : 0)).submitRun(eq("p"), any(DAG.class), anyMap(), any(), any());
        verify(capacity, times(maySubmit ? 1 : 0)).recordSubmitted(current.intent(), successor, 120);
        assertThat(current.claim()).isEqualTo(maySubmit ? successor : takeover);
    }

    @ParameterizedTest
    @CsvSource({"true, false, false, false, YIELD", "false, false, false, false, WAITING",
            "false, true, false, false, WAITING", "false, true, true, false, WAITING", "false, true, true, true, WAITING"})
    void onlyAnUnissuedResumeSuccessorCanSubmitOnItsExistingExecution(boolean recorded, boolean unissued,
            boolean authorized, boolean issued, LifecycleActuator.ResumeProgress expected) {
        var capacity = mock(ClusterCapacityStore.class);
        var original = pass.claim();
        var successor = claim(2);
        held.set(successor);
        var current = new PipelineConvergencePass(pass.intent(), successor, views, () -> {});
        var members = List.of(new ClusterMembershipStore.NativeMember("node", "boot", "native-uuid", "host:5711"));
        var accepted = new PendingPipelineResume(10, pass.intent().intentRevision(), pass.intent().desired(),
                original, "hash", 1, 17, 89, members, true, 2);
        var receipt = new ClusterCapacityStore.Submitted(accepted.intentRevision(), accepted.intent(), successor,
                1, 120, members, false, false);
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        when(capacity.view()).thenReturn(Optional.of(new ClusterCapacityStore.View(
                1, "hash", Map.of(), ClusterCapacity.ZERO, Map.of(), null)));
        when(capacity.submitted(SCOPE, successor)).thenReturn(recorded ? Optional.of(receipt) : Optional.empty());
        when(capacity.resumeSuccessorUnissued(SCOPE, successor, accepted)).thenReturn(unissued);
        when(capacity.prepareResumeSuccessor(SCOPE, successor, accepted, List.of("node"))).thenReturn(authorized);
        when(capacity.issueResumeSubmission(SCOPE, successor, accepted)).thenReturn(issued);
        when(dags.prepareStart(current, "cache")).thenReturn(withDemand(preparation, new ClusterCapacity(3, 2, 1, 1, 32, 64)));
        when(submitted.jobId()).thenReturn(120L);
        var actor = actuatorWithRecovery(current, mock(ClusterRecoveryStore.class), capacity, ignored -> true);

        assertThat(actor.continueResume(accepted)).isEqualTo(expected);

        verify(ownership, never()).beginExecution(eq(SCOPE), any());
        verify(ownership, never()).beginExecution(eq(SCOPE), any(), anyLong());
        verify(engine, times(issued ? 1 : 0)).submitRun(eq("p"), any(DAG.class), anyMap(), any(), any());
        verify(capacity, times(issued ? 1 : 0)).recordSubmitted(current.intent(), successor, 120);
        assertThat(current.claim()).isEqualTo(successor);
    }

    @Test void aVisibleResumeSuccessorRepairsItsMissingSubmissionReceiptWithoutResubmitting() {
        var capacity = mock(ClusterCapacityStore.class);
        var queue = mock(ClusterRecoveryStore.class);
        var original = held.get();
        var successor = claim(2);
        held.set(successor);
        when(previous.operatorManifest()).thenReturn(manifest(2));
        when(previous.jobId()).thenReturn(17L);
        var current = new PipelineConvergencePass(pass.intent(), successor, views, () -> {});
        var members = List.of(new ClusterMembershipStore.NativeMember("node", "boot", "native-uuid", "host:5711"));
        var accepted = new PendingPipelineResume(10, pass.intent().intentRevision(), pass.intent().desired(),
                original, "hash", 1, 16, 89, members, true, 2);
        when(capacity.view()).thenReturn(Optional.of(new ClusterCapacityStore.View(
                1, "hash", Map.of(), ClusterCapacity.ZERO, Map.of(), null)));
        when(capacity.submitted(SCOPE, successor)).thenReturn(Optional.empty());

        var actor = actuatorWithRecovery(current, queue, capacity, ignored -> true);
        assertThat(actor.continueResume(accepted)).isEqualTo(LifecycleActuator.ResumeProgress.WAITING);

        verify(capacity).recordSubmitted(current.intent(), successor, 17);
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
    }

    @Test void aNewHolderRecognizesTheIssuedSuccessorsConcreteJobWithoutTakingItsIdentity() {
        var capacity = mock(ClusterCapacityStore.class);
        var old = claim(1);
        var submittedBy = claim(2);
        var current = new WorkloadClaimFence(submittedBy.key(), new WorkloadOwner("next", "next-boot"),
                submittedBy.claimGeneration() + 1, submittedBy.executionGeneration(), submittedBy.topologyRevision());
        held.set(current);
        when(previous.operatorManifest()).thenReturn(manifest(2));
        when(previous.jobId()).thenReturn(17L);
        var nextPass = new PipelineConvergencePass(pass.intent(), current, views, () -> {});
        var members = List.of(new ClusterMembershipStore.NativeMember("node", "boot", "native-uuid", "host:5711"));
        var accepted = new PendingPipelineResume(10, pass.intent().intentRevision(), pass.intent().desired(),
                old, "hash", 1, 16, 89, members, true, 2);
        when(capacity.view()).thenReturn(Optional.of(new ClusterCapacityStore.View(
                1, "hash", Map.of(), ClusterCapacity.ZERO, Map.of(), null)));
        when(capacity.submitted(SCOPE, current)).thenReturn(Optional.empty());
        when(capacity.repairResumeSubmission(SCOPE, current, accepted, submittedBy, 17)).thenReturn(true);

        var actor = actuatorWithRecovery(nextPass, mock(ClusterRecoveryStore.class), capacity, ignored -> true);

        assertThat(actor.continueResume(accepted)).isEqualTo(LifecycleActuator.ResumeProgress.YIELD);
        verify(capacity).repairResumeSubmission(SCOPE, current, accepted, submittedBy, 17);
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any());
        verify(capacity, never()).recordSubmitted(any(PipelineIntentSnapshot.class), eq(current), anyLong());
    }
    private static OperatorRunManifest manifest(long execution) { return new OperatorRunManifest("p",new ExecutionFence(SCOPE,claim(execution)),List.of()); }
    private static TapstateException fenced() { return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null); }

    @Test void aPendingPlanningOriginDefersBeforeTakingAnExecutionAndRetriesTheSameStart() {
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        var executions = mock(PipelineConnectorExecutions.class);
        var pending = new PipelineConnectorExecutions.OriginPending(mock(CapturePreparation.class), mock(RequiredNoteScope.class));
        when(dags.prepareStart(pass, "cache")).thenThrow(pending).thenReturn(preparation);
        when(executions.waitForPlanningOrigin(eq(pass.intent()), eq(pending), any()))
                .thenReturn(new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("shared-capture")));
        var actor = new ScopedEngineLifecycleActuator(pass, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(executions), submissions);

        actor.start("p");
        assertThat(pass.claim()).isEqualTo(claim(1));
        assertThat(prepared).isEmpty();
        verify(ownership, never()).beginExecution(eq(SCOPE), any());
        verify(ownership, never()).startRefusedBeforeItsRun(eq(SCOPE), any());
        verify(engine, never()).submitRun(eq("p"), any(), anyMap(), any(), any(OperatorRunManifest.class));

        actor.start("p");
        assertThat(pass.claim()).isEqualTo(claim(2));
        verify(engine).submitRun(eq("p"), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }

    @Test void aPendingPlanningOriginStillRefusesAStartWithACarryingJob() {
        var executions = mock(PipelineConnectorExecutions.class);
        when(dags.prepareStart(pass, "cache"))
                .thenThrow(new PipelineConnectorExecutions.OriginPending(mock(CapturePreparation.class), mock(RequiredNoteScope.class)));
        var actor = new ScopedEngineLifecycleActuator(pass, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(executions), submissions);

        assertThatThrownBy(() -> actor.start("p")).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_SCOPE_UNAVAILABLE));
        verify(executions, never()).waitForPlanningOrigin(any(), any(), any());
        verify(previous, never()).cancel();
        verify(ownership).startRefusedBeforeItsRun(SCOPE, claim(1));
    }

    @Test void anExplicitStartAfterAJoinRetiresTheOldRunBeforeAdvancingItsPassToTheNewTopology() {
        var oldGuard = pass.guardOriginal(claim(1));
        var next = new WorkloadClaimFence(claim(2).key(), OWNER, 3, 2, 8);
        when(previous.awaitTerminal(any())).thenAnswer(call -> { events.add("terminal"); return true; });
        when(ownership.beginExecution(eq(SCOPE), any())).thenAnswer(call -> {
            assertThat((WorkloadClaimFence) call.getArgument(1)).isEqualTo(claim(1));
            assertThat(events).contains("terminal");
            held.set(next);
            return new PipelineActuationOwnership.Execution(true, new ExecutionFence(SCOPE, next), 8L, next);
        });
        actuator().start("p");
        assertThat(pass.claim()).isEqualTo(next);
        assertThatThrownBy(oldGuard::run).isInstanceOf(TapstateException.class);
        assertThat(prepared).singleElement().satisfies(value ->
                assertThat(value.executionIdentity()).isEqualTo(new ExecutionFence(SCOPE, next)));
        verify(previous).cancel();
        verify(engine).submitRun(eq("p"), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }

    @Test void aWaitingSharedRingKeepsTheDirectRetryOnItsOriginalDeadline() {
        var time = new java.util.concurrent.atomic.AtomicLong();
        var retry = new CaptureReadRetry(new io.tapstate.core.common.RetryWindow(time::get));
        var fact = new io.tapstate.core.common.FailureFact(new java.io.IOException("source read was interrupted"));
        var policy = new io.tapstate.core.common.RetryPolicy(true, Duration.ofSeconds(2), Duration.ofSeconds(8));
        retry.interrupted(fact);
        time.set(Duration.ofSeconds(3).toNanos());
        var root = mock(ScopedPipelineCaptureCoordinator.class);
        when(root.forRun(any(), any(), any())).thenReturn(fixedCapture);
        when(root.directRetry(new ExecutionFence(SCOPE, claim(1)))).thenReturn(Optional.of(retry));
        when(root.directRetry(new ExecutionFence(SCOPE, claim(2)))).thenReturn(Optional.of(retry));
        when(root.streamRetryPolicy()).thenReturn(policy);
        doThrow(new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("shared-capture")))
                .when(fixedCapture).startCapture(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));

        var actor = new ScopedEngineLifecycleActuator(pass, engine, dags, root, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(), submissions);
        assertThat(actor.recoverSource("p", () -> true)).contains(new LifecycleActuator.SourceRecovery(null));
        assertThat(retry.decision(policy)).isEqualTo(new CaptureReadRetry.Pending(fact, Duration.ofSeconds(2)));
        verify(root).carryDirectRetries(new ExecutionFence(SCOPE, claim(1)), new ExecutionFence(SCOPE, claim(2)));
        verify(root, never()).clearDirectRetries(SCOPE);
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(NestSettings.class),
                any(OperatorRunManifest.class));

        time.set(Duration.ofSeconds(8).toNanos());
        assertThat(retry.decision(policy)).isEqualTo(new CaptureReadRetry.Pending(fact, null));
        assertThat(actor.recoverSource("p", () -> true)).contains(new LifecycleActuator.SourceRecovery(fact));
        verify(root).clearDirectRetries(SCOPE);
    }

    @Test void aCancelledPredecessorKeepsTheAttemptedExecutionsRetryAndPartialCapture() {
        var time = new java.util.concurrent.atomic.AtomicLong();
        var retry = new CaptureReadRetry(new io.tapstate.core.common.RetryWindow(time::get));
        var policy = new io.tapstate.core.common.RetryPolicy(true, Duration.ofSeconds(2), Duration.ofSeconds(8));
        var failedRead = new io.tapstate.core.common.FailureFact(new java.io.IOException("source interrupted"));
        retry.interrupted(failedRead);
        time.set(Duration.ofSeconds(3).toNanos());
        var unavailable = new TapstateException(EngineError.JOB_FAILED,
                Map.of("pipeline", "p", "cause", "replacement reader still unavailable"), null);
        var replacementFailure = new io.tapstate.core.common.FailureFact(unavailable);
        retry.interrupted(replacementFailure);
        held.set(claim(2));
        when(previous.status()).thenReturn(com.hazelcast.jet.core.JobStatus.FAILED);
        when(previous.isCarryingAJob()).thenReturn(false);
        when(previous.failure()).thenReturn(Optional.empty());
        var root = mock(ScopedPipelineCaptureCoordinator.class);
        var partialCapture = mock(PipelineCaptureCoordinator.class);
        when(partialCapture.stopCaptureIfPresent("p", false)).thenCallRealMethod();
        var attempted = new ExecutionFence(SCOPE, claim(2));
        var episodes = new java.util.concurrent.ConcurrentHashMap<ExecutionFence, CaptureReadRetry>();
        episodes.put(attempted, retry);
        when(root.forRun(any(), any(), any())).thenAnswer(call ->
                attempted.equals(call.getArgument(2)) ? partialCapture : fixedCapture);
        when(root.directRetry(any())).thenAnswer(call -> {
            var episode = episodes.get(call.getArgument(0));
            return episode != null && episode.waiting() ? Optional.of(episode) : Optional.empty();
        });
        when(root.hasDirectRetryFor(any(), any())).thenAnswer(call -> {
            var episode = episodes.get(call.getArgument(0));
            return episode != null && episode.waitingFor(call.getArgument(1));
        });
        when(root.streamRetryPolicy()).thenReturn(policy);
        doAnswer(call -> {
            var episode = episodes.remove(call.getArgument(0));
            if (episode != null) episodes.put(call.getArgument(1), episode);
            return null;
        }).when(root).carryDirectRetries(any(), any());
        doAnswer(call -> { episodes.clear(); return null; }).when(root).clearDirectRetries(SCOPE);
        doAnswer(call -> {
            retry.interrupted(replacementFailure);
            throw unavailable;
        }).when(fixedCapture).startCapture(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));
        var nextPass = new PipelineConvergencePass(pass.intent(), held.get(), views, () -> {});
        when(dags.prepareStart(eq(nextPass), eq("cache"))).thenReturn(preparation);
        var actor = new ScopedEngineLifecycleActuator(nextPass, engine, dags, root, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(), submissions);
        verify(root).forRun(SCOPE, claim(2), attempted);
        var state = mock(StateStore.class);
        when(state.read("p")).thenReturn(Optional.of(new io.tapstate.core.lifecycle.CheckpointDoc("p",
                io.tapstate.core.lifecycle.StateJson.of(PipelineState.RUNNING), 1,
                java.time.Instant.parse("2026-11-24T00:00:00Z"))));
        var converger = new io.tapstate.runtime.scheduler.PipelineConverger(mock(DesiredStore.class), state,
                actor, Clock.systemUTC());

        time.set(Duration.ofSeconds(4).toNanos());
        var result = converger.convergeScoped(nextPass.intent(), state, actor,
                io.tapstate.runtime.scheduler.RebuildAdmission.never(), ignored -> {}, () -> true);
        assertThat(result.status()).isEqualTo(io.tapstate.runtime.scheduler.ConvergeStatus.RECOVERING);
        assertThat(held.get()).isEqualTo(claim(2));
        assertThat(retry.decision(policy)).isEqualTo(new CaptureReadRetry.Pending(replacementFailure, Duration.ofSeconds(1)));
        verify(ownership, never()).beginExecution(eq(SCOPE), any());

        time.set(Duration.ofSeconds(5).toNanos());
        assertThat(actor.recoverSource("p", () -> true)).contains(new LifecycleActuator.SourceRecovery(null));
        var order = inOrder(partialCapture, ownership);
        order.verify(partialCapture).stopCapture("p", false);
        order.verify(ownership).beginExecution(SCOPE, claim(2));
        verify(root).carryDirectRetries(attempted, new ExecutionFence(SCOPE, claim(3)));
        assertThat(episodes.get(new ExecutionFence(SCOPE, claim(3)))).isSameAs(retry);
        verify(previous, never()).cancel();
        verify(root, never()).clearDirectRetries(SCOPE);

        time.set(Duration.ofSeconds(8).toNanos());
        assertThat(actor.recoverSource("p", () -> true)).contains(new LifecycleActuator.SourceRecovery(replacementFailure));
        assertThat(episodes).isEmpty();
    }

    @Test void aPendingRetryCannotDiscardALivePredecessorBeforeRetirement() {
        held.set(claim(2));
        when(previous.status()).thenReturn(com.hazelcast.jet.core.JobStatus.RUNNING);
        var root = mock(ScopedPipelineCaptureCoordinator.class);
        when(root.forRun(any(), any(), any())).thenReturn(fixedCapture);
        when(root.directRetry(new ExecutionFence(SCOPE, claim(2)))).thenReturn(Optional.of(new CaptureReadRetry()));
        var nextPass = new PipelineConvergencePass(pass.intent(), held.get(), views, () -> {});
        var actor = new ScopedEngineLifecycleActuator(nextPass, engine, dags, root, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(), submissions);
        verify(root).forRun(SCOPE, claim(2), new ExecutionFence(SCOPE, claim(1)));
        actor.stop("p", false);
        verify(previous).cancel();
        verify(previous).awaitTerminal(any());
    }

    @Test void aCurrentTerminalJobKeepsItsOwnFailureWhileARetryIsPending() {
        when(previous.status()).thenReturn(com.hazelcast.jet.core.JobStatus.FAILED);
        var root = mock(ScopedPipelineCaptureCoordinator.class);
        when(root.forRun(any(), any(), any())).thenReturn(fixedCapture);
        var failed = new io.tapstate.core.common.FailureFact(new TapstateException(EngineError.JOB_FAILED,
                Map.of("pipeline", "p", "cause", "current job failed"), null));
        when(previous.failureFact()).thenReturn(Optional.of(failed));
        var retry = new CaptureReadRetry();
        retry.interrupted(failed);
        when(root.directRetry(new ExecutionFence(SCOPE, claim(1)))).thenReturn(Optional.of(retry));
        var actor = new ScopedEngineLifecycleActuator(pass, engine, dags, root, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(), submissions);
        assertThat(actor.failureFact("p")).containsSame(failed);
        verify(root).forRun(SCOPE, claim(1), new ExecutionFence(SCOPE, claim(1)));
    }

    @Test void aSharedCaptureWaitReleasesItsUnsubmittedHotBindingsAcrossPasses() {
        var placement = new OperatorPlacement(SCOPE, "cache", OperatorPlacement.Resource.NEST_STATE,
                "nest", "[]", "state");
        var capacity = new io.tapstate.runtime.engine.OperatorMapCapacity(placement, 512);
        var coordinates = mock(OperatorCoordinatePlan.class);
        when(coordinates.bind(any())).thenAnswer(call -> {
            ExecutionFence fence = call.getArgument(0);
            return new OperatorRunManifest("p", fence, List.of(new io.tapstate.runtime.engine.OperatorMapBinding(
                    placement, fence, fence.operatorExecutionKey())));
        });
        when(coordinates.capacities()).thenReturn(List.of(capacity));
        when(coordinates.nestDatabases()).thenReturn(Map.of());
        preparation = new DagSource.StartPreparation(preparation.capacity(), preparation.stateLocations(),
                preparation.artifactSnapshot(), preparation.planner(), preparation.sinkConnectors(), preparation.sourceModels(),
                Optional.of(coordinates));
        var member = mock(com.hazelcast.core.HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new java.util.concurrent.ConcurrentHashMap<>());
        when(member.getDistributedObjects()).thenReturn(List.of());
        when(member.getConfig()).thenReturn(new com.hazelcast.config.Config());
        var registry = io.tapstate.runtime.engine.OperatorMapBindings.bindTo(member,
                (binding, active) -> mock(KeyedStateStore.class));
        var installed = new ArrayList<OperatorRunManifest>();
        var releasedHot = new ArrayList<OperatorRunManifest>();
        var originalPorts = ports();
        var recording = new ScopedEngineLifecycleActuator.Ports((original, capacities, members, guard) -> {
            guard.run();
            io.tapstate.runtime.engine.OperatorMapConfigurations.install(member, original, capacities);
            installed.add(original);
        }, original -> {
            original.bindings().forEach(registry::release);
            releasedHot.add(original);
        }, originalPorts.rebuild(), originalPorts.plans());
        doThrow(new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("shared-owner-retrying")))
                .when(fixedCapture).startCapture(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));
        new ScopedEngineLifecycleActuator(pass, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), recording, submissions).start("p");
        assertThat(registry.originals(SCOPE)).isEmpty();
        assertThat(releasedHot).contains(installed.getFirst());
        assertThat(installed.getFirst().executionIdentity()).isEqualTo(new ExecutionFence(SCOPE, claim(2)));

        when(engine.captureRun("p")).thenReturn(Optional.empty());
        var restartPass = new PipelineConvergencePass(pass.intent(), held.get(), views, () -> {});
        when(dags.prepareStart(eq(restartPass), eq("cache"))).thenReturn(preparation);
        new ScopedEngineLifecycleActuator(restartPass, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), recording, submissions).start("p");
        var stopIntent = new PipelineIntentSnapshot(SCOPE, 2,
                new DesiredState("p", PipelineState.STOPPED, "hash", false));
        var stopPass = new PipelineConvergencePass(stopIntent, held.get(), views, () -> {});
        new ScopedEngineLifecycleActuator(stopPass, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), recording, submissions).stop("p", false);
        verify(dags).retireCoveredKeyMoves(stopPass);
        assertThat(registry.originals(SCOPE)).isEmpty();
        assertThat(releasedHot).containsAll(installed);
        assertThat(installed).hasSize(2);
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(), any(OperatorRunManifest.class));
    }

    @Test void anUnreleasedWaitingManifestRemainsAvailableToFailedStartCleanup() {
        doThrow(new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("shared-owner-retrying")))
                .when(fixedCapture).startCapture(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var unavailable = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "hot release interrupted"), null);
        onRelease = () -> {
            if (!prepared.isEmpty() && attempts.incrementAndGet() == 1) throw unavailable;
        };
        assertThatThrownBy(() -> actuator().start("p")).isSameAs(unavailable);
        assertThat(attempts).hasValue(2);
        assertThat(released).containsExactly(manifest(1), manifest(2));
    }

    @Test void aRefusedRecoveryBeforeReplacementSurfacesTheStartFailure() {
        var time = new java.util.concurrent.atomic.AtomicLong();
        var retry = new CaptureReadRetry(new io.tapstate.core.common.RetryWindow(time::get));
        var otherSource = new CaptureReadRetry(new io.tapstate.core.common.RetryWindow(time::get));
        retry.interrupted(new io.tapstate.core.common.FailureFact(new java.io.IOException("source interrupted")));
        otherSource.interrupted(new io.tapstate.core.common.FailureFact(new java.io.IOException("another source interrupted")));
        time.set(Duration.ofSeconds(3).toNanos());
        var root = mock(ScopedPipelineCaptureCoordinator.class);
        when(root.forRun(any(), any(), any())).thenReturn(fixedCapture);
        when(root.directRetry(new ExecutionFence(SCOPE, claim(1))))
                .thenAnswer(call -> Optional.of(retry.waiting() ? retry : otherSource));
        when(root.streamRetryPolicy()).thenReturn(new io.tapstate.core.common.RetryPolicy(
                true, Duration.ofSeconds(2), Duration.ofSeconds(8)));
        var refused = new TapstateException(EngineError.JOB_FAILED,
                Map.of("pipeline", "p", "cause", "recovery preparation refused"), null);
        when(dags.prepareStart(eq(pass), eq("cache"))).thenThrow(refused);
        var actor = new ScopedEngineLifecycleActuator(pass, engine, dags, root, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(), submissions);

        assertThat(actor.recoverSource("p", () -> true)).hasValueSatisfying(result ->
                assertThat(result.failure()).isNotNull().satisfies(fact -> assertThat(fact.cause()).isSameAs(refused)));
        verify(root).clearDirectRetries(SCOPE);
        verify(ownership, never()).beginExecution(eq(SCOPE), any());
    }

    @Test void aMatchingReplacementFailureKeepsItsPendingRetry() {
        var time = new java.util.concurrent.atomic.AtomicLong();
        var retry = new CaptureReadRetry(new io.tapstate.core.common.RetryWindow(time::get));
        var policy = new io.tapstate.core.common.RetryPolicy(true, Duration.ofSeconds(2), Duration.ofSeconds(8));
        retry.interrupted(new io.tapstate.core.common.FailureFact(new java.io.IOException("source interrupted")));
        time.set(Duration.ofSeconds(3).toNanos());
        var root = mock(ScopedPipelineCaptureCoordinator.class);
        when(root.forRun(any(), any(), any())).thenReturn(fixedCapture);
        when(root.directRetry(new ExecutionFence(SCOPE, claim(1)))).thenReturn(Optional.of(retry));
        when(root.streamRetryPolicy()).thenReturn(policy);
        var failure = new TapstateException(EngineError.JOB_FAILED,
                Map.of("pipeline", "p", "cause", "source still unavailable"), null);
        var fact = new io.tapstate.core.common.FailureFact(failure);
        doAnswer(call -> {
            retry.interrupted(fact);
            throw failure;
        }).when(fixedCapture).startCapture(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));
        when(root.hasDirectRetryFor(eq(new ExecutionFence(SCOPE, claim(2))), any()))
                .thenAnswer(call -> retry.waitingFor(call.getArgument(1)));
        var actor = new ScopedEngineLifecycleActuator(pass, engine, dags, root, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(), submissions);

        assertThat(actor.recoverSource("p", () -> true)).contains(new LifecycleActuator.SourceRecovery(null));
        assertThat(retry.decision(policy)).isEqualTo(new CaptureReadRetry.Pending(fact, Duration.ofSeconds(2)));
        assertThat(retry.waitingFor(new TapstateException(EngineError.JOB_FAILED,
                Map.of("pipeline", "p", "cause", "source still unavailable"), null))).isFalse();
        verify(root, never()).clearDirectRetries(SCOPE);
    }

    @Test void failedSubmissionKeepsItsDiagnosticReadableAfterInvalidatingActuation() {
        var failure = new TapstateException(EngineError.JOB_FAILED,
                Map.of("pipeline", "p", "cause", "submission refused"), null);
        var fact = io.tapstate.core.common.FailureFact.unavailable(failure);
        when(fixedCapture.openingFailureFact("p", failure)).thenReturn(fact);
        when(engine.submitRun(eq("p"), any(DAG.class), anyMap(), any(NestSettings.class), any(OperatorRunManifest.class)))
                .thenThrow(failure);
        var actor = actuator();
        assertThatThrownBy(() -> actor.start("p")).isSameAs(failure);
        assertThat(actor.actuationFailureFact("p", failure)).isSameAs(fact);
        assertThatThrownBy(() -> actor.actuationFailureFact("other", failure)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> actor.stop("p", false)).isInstanceOf(TapstateException.class);
    }

    @Test void targetAcknowledgementAloneCannotCompleteAStillRunningOriginalJob() {
        boundedCapture();
        assertThat(actuator().completed("p")).isFalse();
        verify(previous,never()).cancel();
        verify(fixedCapture,never()).stopCapture(anyString(),anyBoolean());
    }

    @Test void aSuccessfulBoundedJobStillCarriesThePipelineWhileItsReceiptsArrive() {
        boundedCapture();
        var actor = actuator();
        assertThat(actor.completion("p")).isEmpty();

        when(previous.completed()).thenReturn(true);
        when(previous.isCarryingAJob()).thenReturn(false);
        when(fixedCapture.loadDelivered("p")).thenReturn(false);
        assertThat(actor.isCarryingAJob("p")).isTrue();
        assertThat(actor.completion("p")).isEmpty();

        when(fixedCapture.loadDelivered("p")).thenReturn(true);
        assertThat(actor.completion("p")).contains(new LifecycleActuator.Completion("71", claim(1)));
    }

    @Test void aTerminalJobWithNoBoundedCaptureDoesNotCarryThePipeline() {
        when(previous.completed()).thenReturn(true);
        when(previous.isCarryingAJob()).thenReturn(false);
        when(fixedCapture.isCapturing("p")).thenReturn(true);

        assertThat(actuator().isCarryingAJob("p")).isFalse();
    }

    @Test void aFastBoundedJobProvesItRanBeforeItsTargetAcknowledgementArrives() {
        boundedCapture();
        when(previous.completed()).thenReturn(true);
        when(previous.isCarryingAJob()).thenReturn(false);
        when(previous.status()).thenReturn(com.hazelcast.jet.core.JobStatus.COMPLETED);
        when(fixedCapture.loadDelivered("p")).thenReturn(false);
        var progress = new ArrayList<PipelineRunProgressEvents.Event>();
        var actor = new ScopedEngineLifecycleActuator(pass, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(), submissions, progress::add);

        assertThat(actor.completion("p")).isEmpty();
        assertThat(progress).singleElement().satisfies(event -> {
            assertThat(event.claim()).isEqualTo(claim(1));
            assertThat(event.stage()).isEqualTo(PipelineRunStage.ENGINE_RUNNING);
            assertThat(event.edge()).isEqualTo(PipelineRunProgressEvents.Edge.REACHED);
            assertThat(event.at()).isNull();
        });

        when(fixedCapture.loadDelivered("p")).thenReturn(true);
        assertThat(actor.completion("p")).contains(new LifecycleActuator.Completion("71", claim(1)));
        assertThat(progress.getLast().stage()).isEqualTo(PipelineRunStage.INITIAL_LOAD_COMPLETED);
    }

    private void boundedCapture() {
        when(fixedCapture.isCapturing("p")).thenReturn(true);
        when(fixedCapture.captureBindings()).thenReturn(new PipelineCaptureBindings(new ExecutionFence(SCOPE,claim(1)),
                Map.of(),Map.of(),Map.of("source",new PipelineCaptureBindings.SnapshotOnlySource("snapshot",Set.of("orders"),1)),false));
        when(previous.jobId()).thenReturn(71L);
    }

    @Test void completionCarriesTheOriginalJobAndClaimWithoutCancellingAReplacement() {
        boundedCapture(); when(previous.completed()).thenReturn(true); when(previous.isCarryingAJob()).thenReturn(false);
        var actor=actuator(); var proof=actor.completion("p").orElseThrow();
        assertThat(proof).isEqualTo(new LifecycleActuator.Completion("71",claim(1)));
        var replacement=mock(Engine.Run.class); when(engine.captureRun("p")).thenReturn(Optional.of(replacement));
        actor.complete("p",proof);
        verify(fixedCapture).stopCapture("p",false); assertThat(released).containsExactly(manifest(1));
        assertThat(forgottenPlans).containsExactly(new ExecutionFence(SCOPE,claim(1)));
        verify(engine,times(1)).captureRun("p"); verify(replacement,never()).cancel();
        verify(previous,never()).cancel();
    }

    @Test void completedCleanupCanRetryAfterItsCaptureAndAckEvidenceHaveBeenReleased() {
        boundedCapture(); when(previous.completed()).thenReturn(true); when(previous.isCarryingAJob()).thenReturn(false);
        var actor=actuator(); var proof=actor.completion("p").orElseThrow();
        doAnswer(call -> {
            when(fixedCapture.isCapturing("p")).thenReturn(false);
            doThrow(new AssertionError("released capture must not be required again")).when(fixedCapture).captureBindings();
            return null;
        }).when(fixedCapture).stopCapture("p",false);
        onRelease=() -> { throw fenced(); };
        assertThatThrownBy(() -> actor.complete("p",proof)).isInstanceOf(TapstateException.class);
        onRelease=() -> {};
        actor.retryCompletion("p");
        assertThat(released).containsExactly(manifest(1));
        assertThat(forgottenPlans).containsExactly(new ExecutionFence(SCOPE,claim(1)));
        verify(fixedCapture,times(2)).stopCapture("p",false); verify(previous,never()).cancel();
    }

    @Test void aCompletedCheckpointStillSettlesCaptureAndHotResourcesAfterTheJobWasCancelled() {
        when(previous.isCarryingAJob()).thenReturn(false);
        var desired=mock(io.tapstate.spi.store.DesiredStore.class);var state=mock(io.tapstate.spi.store.StateStore.class);
        when(desired.read("p")).thenReturn(Optional.of(pass.intent().desired()));
        when(state.read("p")).thenReturn(Optional.of(io.tapstate.core.lifecycle.CheckpointDoc.initial("p",
                io.tapstate.core.lifecycle.StateJson.of(io.tapstate.core.lifecycle.PipelineState.COMPLETED),java.time.Instant.now())));
        new io.tapstate.runtime.scheduler.PipelineConverger(desired,state,actuator(),Clock.systemUTC()).converge("p");
        verify(fixedCapture).stopCapture("p",false);assertThat(released).containsExactly(manifest(1));
        assertThat(forgottenPlans).containsExactly(new ExecutionFence(SCOPE,claim(1)));verify(dags,never()).prepareStart(any(PipelineConvergencePass.class),anyString());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void startOnlyReprovesPreviousCaptureWhenItWasStopped(boolean retired) {
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        doReturn(retired).when(fixedCapture).stopCaptureIfPresent("p", false);
        var localPorts = new ScopedEngineLifecycleActuator.Ports((m, c, n, g) -> {}, released::add,
                (p, m) -> {}, (f, c) -> ExecutionPlanRecorder.NONE);
        var actor = new ScopedEngineLifecycleActuator(pass, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), localPorts, submissions);
        var boundary = new IllegalStateException("execution boundary");
        when(ownership.beginExecution(eq(SCOPE), any())).thenThrow(boundary);
        assertThatThrownBy(() -> actor.start("p")).isSameAs(boundary);
        // One proof at Start entry and one at old-instance cleanup. A real cleanup adds a post-proof.
        verify(ownership, times(retired ? 3 : 2)).proveStartClaim(SCOPE, claim(1));
        verify(fixedCapture).stopCaptureIfPresent("p", false);
        verify(previous, never()).cancel();
        assertThat(released).isEmpty();
    }

    @Test void ordinaryStopUsesTheCapturedJobAndNeverResolvesItsReplacementOrPurgesColdState() {
        var actor = actuator(); var replacement = mock(Engine.Run.class);
        when(engine.captureRun("p")).thenReturn(Optional.of(replacement));
        actor.stop("p",false);
        verify(previous).cancel(); verify(previous).awaitTerminal(Duration.ofSeconds(30));
        verify(replacement,never()).cancel(); verify(engine,times(1)).captureRun("p");
        verify(engine,never()).cancel(anyString()); verify(engine,never()).awaitTerminal(anyString(),any());
        verify(fixedCapture).stopCapture("p",false); assertThat(released).containsExactly(manifest(1)); assertThat(rebuilds).isEmpty();
        assertThat(forgottenPlans).containsExactly(new ExecutionFence(SCOPE, claim(1)));
    }

    @Test void aRetainedStopCannotBindThePredecessorOverALiveReplacement() {
        held.set(claim(2));
        when(previous.operatorManifest()).thenReturn(manifest(2));
        var actor = stopActuator(ports());
        var retained = new StopReservation.Subject(42L, SCOPE, claim(1));

        assertThatThrownBy(() -> actor.bindStopSubject("p", retained))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        verify(engine, never()).captureRun(anyString(), anyLong(), any());
        verify(previous, never()).cancel();
        verify(fixedCapture, never()).stopCapture(anyString(), anyBoolean());
    }

    @Test void aRetainedStopClosesTheExactOriginalAfterALocalHandleIsLost() {
        held.set(claim(2));
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        when(previous.jobId()).thenReturn(42L);
        var original = new ExecutionFence(SCOPE, claim(1));
        when(engine.captureRun("p", 42L, original)).thenReturn(Optional.of(previous));
        when(previous.awaitTerminal()).thenReturn(true);
        var actor = stopActuator(ports());
        actor.bindStopSubject("p", new StopReservation.Subject(42L, SCOPE, claim(1)));

        assertThat(actor.closeForStop("p", false)).isTrue();
        var order = inOrder(previous, fixedCapture);
        order.verify(previous).cancel();
        order.verify(previous).awaitTerminal();
        order.verify(fixedCapture).stopCapture("p", false);
        assertThat(released).containsExactly(manifest(1));
        assertThat(forgottenPlans).containsExactly(original);
    }

    @Test void aTakeoverClosesTheOriginalOwnersCaptureBeforeReportingCompletion() {
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        var predecessor = new WorkloadClaimFence(claim(1).key(), new WorkloadOwner("other-node", "other-boot"), 2, 1, 7);
        var original = new ExecutionFence(SCOPE, predecessor);
        var remote = mock(ScopedEngineLifecycleActuator.OriginalCaptureStop.class);
        var capacity = mock(ClusterCapacityStore.class);
        var local = ports();
        var actor = stopActuator(new ScopedEngineLifecycleActuator.Ports(local.operators(), local.releaseHot(),
                local.rebuild(), local.plans(), local.capturePreparationLease(), local.connectorExecutions(),
                capacity, local.recovery(), local.sameCohort(), remote));
        actor.bindStopSubject("p", new StopReservation.Subject(null, SCOPE, predecessor));
        var pending = new TapstateException(io.tapstate.runtime.srs.CaptureError.STILL_ENDING, Map.of("pipeline", "p"), null);
        doThrow(pending).doNothing().when(remote).close(eq(SCOPE), eq(original), eq(claim(1)), any());

        assertThat(actor.closeForStop("p", false)).isFalse();
        assertThat(forgottenPlans).isEmpty();
        verifyNoInteractions(capacity);
        assertThat(actor.closeForStop("p", false)).isTrue();
        var order = inOrder(remote, capacity);
        order.verify(remote, times(2)).close(eq(SCOPE), eq(original), eq(claim(1)), any());
        order.verify(capacity).release(SCOPE, claim(1), original.executionGeneration());
        assertThat(forgottenPlans).containsExactly(original);
    }

    @Test void aStopWaitsOnTheOriginalCaptureCloseAndRetriesOnlyThatCapture() {
        when(previous.awaitTerminal()).thenReturn(true);
        var completion = java.util.concurrent.CompletableFuture.<Void>completedFuture(null);
        var pending = new io.tapstate.spi.capture.SnapshotSession.PendingClose(
                io.tapstate.runtime.srs.CaptureError.STILL_ENDING, Map.of("pipeline", "p"), null, completion);
        var connectorEnding = new TapstateException(io.tapstate.adapters.pdk.ConnectorError.CAPTURE_FAILED,
                Map.of(), new java.util.concurrent.TimeoutException());
        doThrow(pending).doThrow(connectorEnding).doNothing().when(fixedCapture).stopCapture("p", false);
        var actor = stopActuator(ports());

        assertThat(actor.closeForStop("p", false)).isTrue();
        verify(previous).cancel();
        verify(fixedCapture, times(3)).stopCapture("p", false);
        assertThat(released).containsExactly(manifest(1));
    }

    @Test void aFailedCaptureCloseIsPropagatedWithoutReleasingOriginalPlacements() {
        when(previous.awaitTerminal()).thenReturn(true);
        var failure = new IllegalStateException("original close failed");
        var completion = java.util.concurrent.CompletableFuture.<Void>failedFuture(failure);
        var pending = new io.tapstate.spi.capture.SnapshotSession.PendingClose(
                io.tapstate.runtime.srs.CaptureError.STILL_ENDING, Map.of("pipeline", "p"), null, completion);
        doThrow(pending).when(fixedCapture).stopCapture("p", false);

        assertThatThrownBy(() -> stopActuator(ports()).closeForStop("p", false)).isSameAs(failure);
        assertThat(released).isEmpty();
        assertThat(forgottenPlans).isEmpty();
    }

    private ScopedEngineLifecycleActuator stopActuator(ScopedEngineLifecycleActuator.Ports stopPorts) {
        var stop = new PipelineIntentSnapshot(SCOPE, 2, new DesiredState("p", PipelineState.STOPPED, "hash", false));
        var stopPass = new PipelineConvergencePass(stop, held.get(), views, () -> {});
        return new ScopedEngineLifecycleActuator(stopPass, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), stopPorts, submissions);
    }
    @Test void revokedAndForeignCommandsCannotEvenBindAJob() {
        active.set(false); assertThatThrownBy(this::actuator).isInstanceOf(TapstateException.class);
        verify(engine,never()).captureRun(anyString());
    }
    @Test void aLaterPhysicalGenerationCannotBeCapturedByAnEarlierPass() {
        var future = new PipelineIntentScope("cluster",1,"cache","p",2);
        when(previous.operatorManifest()).thenReturn(new OperatorRunManifest("p",new ExecutionFence(future,claim(1)),List.of()));
        assertThatThrownBy(this::actuator).isInstanceOf(TapstateException.class); verify(previous,never()).cancel();
        verify(captures,never()).forRun(any(),any(),any());
    }
    @Test void aJobFromALaterTopologyCannotBeCancelledByAnEarlierCommand() {
        var future = new WorkloadClaimFence(claim(1).key(),OWNER,3,1,8);
        when(previous.operatorManifest()).thenReturn(new OperatorRunManifest("p",new ExecutionFence(SCOPE,future),List.of()));
        assertThatThrownBy(this::actuator).isInstanceOf(TapstateException.class);
        verify(previous,never()).cancel(); verify(captures,never()).forRun(any(),any(),any());
    }
    @Test void aPurgeCommandCannotBeReusedEvenWhenItsCallbackHasNotChangedTheCacheClaim() {
        var actor = actuator(); assertThatThrownBy(() -> actor.stop("p",true)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> actor.start("p")).isInstanceOf(TapstateException.class);
        verify(ownership,never()).beginExecution(eq(SCOPE),any()); verify(dags,never()).prepareStart(eq(pass),anyString());
    }
    @Test void anUnknownSubmissionKeepsItsOwnCaptureAndHotBindings() {
        when(engine.submitRun(eq("p"),any(),anyMap(),any(),any(OperatorRunManifest.class))).thenThrow(fenced());
        assertThatThrownBy(() -> actuator().start("p")).isInstanceOf(TapstateException.class);
        verify(fixedCapture,times(1)).stopCapture("p",false);
        assertThat(released).containsExactly(manifest(1));
    }
    @Test void anUnknownSubmissionCannotBeRetriedThroughTheSameActor() {
        when(engine.submitRun(eq("p"),any(),anyMap(),any(),any(OperatorRunManifest.class))).thenThrow(fenced());
        var actor = actuator(); assertThatThrownBy(() -> actor.start("p")).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> actor.start("p")).isInstanceOf(TapstateException.class);
        verify(ownership,times(1)).beginExecution(eq(SCOPE),any());
    }
    @Test void anUnknownSubmissionCannotBecomeNoWriterInTheNextPassOfTheSameAssembly() {
        var assembly = assembly(); var actor = assembly.forPass(pass,ports());
        when(engine.submitRun(eq("p"),any(),anyMap(),any(),any(OperatorRunManifest.class))).thenThrow(fenced());
        assertThatThrownBy(() -> actor.start("p")).isInstanceOf(TapstateException.class);
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        var next = new PipelineConvergencePass(pass.intent(),held.get(),mock(PipelineStoreViews.class),() -> {});
        assertThatThrownBy(() -> assembly.forPass(next,ports())).isInstanceOf(TapstateException.class);
        assertThat(released).containsExactly(manifest(1));
    }
    @Test void aLaterPassCanResolveAnUnknownSubmissionOnlyByObservingItsExactOriginalManifest() {
        var assembly = assembly(); var actor = assembly.forPass(pass,ports());
        when(engine.submitRun(eq("p"),any(),anyMap(),any(),any(OperatorRunManifest.class))).thenThrow(fenced());
        assertThatThrownBy(() -> actor.start("p")).isInstanceOf(TapstateException.class);
        when(submitted.operatorManifest()).thenReturn(manifest(2)); when(engine.captureRun("p")).thenReturn(Optional.of(submitted));
        var next = new PipelineConvergencePass(pass.intent(),held.get(),mock(PipelineStoreViews.class),() -> {});
        var resolved = assembly.forPass(next,ports()); assertThat(resolved.isCarryingAJob("p")).isTrue();
        resolved.stop("p",false); verify(submitted).cancel(); assertThat(released).containsExactly(manifest(1),manifest(2));
        verify(captures,times(1)).runOnlyWhileDriving(any());
    }
    @Test void aDifferentJobCannotSettleAnUnknownSubmissionEvenIfThePipelineIdMatches() {
        var assembly = assembly(); var actor = assembly.forPass(pass,ports());
        when(engine.submitRun(eq("p"),any(),anyMap(),any(),any(OperatorRunManifest.class))).thenThrow(fenced());
        assertThatThrownBy(() -> actor.start("p")).isInstanceOf(TapstateException.class);
        when(submitted.operatorManifest()).thenReturn(new OperatorRunManifest("p",new ExecutionFence(SCOPE,claim(1)),List.of()));
        when(engine.captureRun("p")).thenReturn(Optional.of(submitted));
        var next = new PipelineConvergencePass(pass.intent(),held.get(),mock(PipelineStoreViews.class),() -> {});
        assertThatThrownBy(() -> assembly.forPass(next,ports())).isInstanceOf(TapstateException.class); verify(submitted,never()).cancel();
    }
    @Test void controllingAnOlderCaptureKeepsTheNewCommandsOwnPhysicalScopeExplicit() {
        var nextScope = new PipelineIntentScope("cluster",1,"cache","p",2);
        var nextPass = new PipelineConvergencePass(new PipelineIntentSnapshot(nextScope,2,pass.intent().desired()),claim(1),
                mock(PipelineStoreViews.class),() -> {});
        when(ownership.proveClaim(nextScope,claim(1))).thenReturn(true);
        new ScopedEngineLifecycleActuator(nextPass,engine,dags,captures,ownership,"cache",ConnectorReadiness.NONE,Clock.systemUTC(),ports(),submissions);
        verify(captures).forRun(nextScope,claim(1),new ExecutionFence(SCOPE,claim(1)));
        verify(captures,never()).forRun(eq(SCOPE),any(),any());
    }
    @Test void aNewerExecutionDoesNotInheritThePreviousCapturesRefusal() {
        held.set(claim(2));
        var next = new PipelineConvergencePass(pass.intent(), claim(2), views, () -> {});
        var oldFailure = new TapstateException(EngineError.EXECUTION_NOT_AUTHORIZED, Map.of("pipeline", "p"), null);
        when(fixedCapture.captureFailure("p")).thenReturn(Optional.of(oldFailure));
        var actor = new ScopedEngineLifecycleActuator(next, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(), submissions);

        assertThat(actor.failure("p"))
                .as("the current command cannot inherit a fenced predecessor's capture failure").isEmpty();
        assertThat(actor.isCarryingAJob("p")).isFalse();
        verify(captures).forRun(SCOPE, claim(2), new ExecutionFence(SCOPE, claim(1)));
        verify(previous, never()).failure();
        verify(fixedCapture, never()).captureFailure("p");
    }
    @Test void aCurrentDeferredCaptureStillReportsItsOwnFailure() {
        doThrow(new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("capture"))).when(fixedCapture)
                .startCapture(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));
        var currentFailure = new TapstateException(EngineError.EXECUTION_NOT_AUTHORIZED, Map.of("pipeline", "p"), null);
        when(fixedCapture.captureFailureFact("p")).thenReturn(Optional.of(new io.tapstate.core.common.FailureFact(currentFailure, Map.of("message", "current capture"))));
        var actor = actuator();
        actor.start("p");

        assertThat(actor.failure("p")).containsSame(currentFailure);
        assertThat(actor.failureFact("p")).hasValueSatisfying(fact ->
                assertThat(fact.diagnostic()).containsEntry("message", "current capture"));
        verify(previous, never()).failure();
        verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }
    @Test void callbacksCannotAdoptANewerCommandOrControlAnyJobAfterIt() {
        var actor = actuator(); held.set(claim(2));
        assertThatThrownBy(() -> actor.stop("p",false)).isInstanceOf(TapstateException.class);
        verify(previous,never()).cancel(); verify(fixedCapture,never()).stopCapture(anyString(),anyBoolean()); assertThat(released).isEmpty();
    }
    @Test void stopWaitsForItsOriginalWriterBeforeReleasingCaptureAndMaps() {
        when(previous.awaitTerminal(any())).thenReturn(false); var actor = actuator();
        assertThatThrownBy(() -> actor.stop("p",false)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(EngineError.JOB_STILL_ENDING));
        assertThat(actor.closeForStop("p", false)).isFalse();
        verify(fixedCapture,never()).stopCapture(anyString(),anyBoolean()); assertThat(released).isEmpty();
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aTrackedStopReleasesOnlyAfterItsOriginalCaptureFinishesClosing(boolean closed) {
        var stopping = new PipelineIntentSnapshot(SCOPE, pass.intent().intentRevision() + 1,
                new DesiredState("p", PipelineState.STOPPED, "hash"));
        var current = new PipelineConvergencePass(stopping, pass.claim(), views, () -> {});
        when(previous.awaitTerminal()).thenReturn(true);
        var refusal = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
        java.util.concurrent.CompletableFuture<Void> completion = closed
                ? java.util.concurrent.CompletableFuture.completedFuture(null)
                : java.util.concurrent.CompletableFuture.failedFuture(refusal);
        var pending = new io.tapstate.spi.capture.SnapshotSession.PendingClose(
                io.tapstate.runtime.srs.CaptureError.STILL_ENDING, Map.of("capture", "fixture"), null, completion);
        doThrow(pending).doNothing().when(fixedCapture).stopCapture("p", false);
        var actor = new ScopedEngineLifecycleActuator(current, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(), submissions);

        if (closed) {
            actor.stop("p", false);
            verify(fixedCapture, times(2)).stopCapture("p", false);
            assertThat(released).containsExactly(manifest(1));
        } else {
            assertThatThrownBy(() -> actor.stop("p", false)).isSameAs(refusal);
            verify(fixedCapture).stopCapture("p", false);
            assertThat(released).isEmpty();
        }
    }
    @Test void explicitPurgeUsesTheOriginalRebuildCommandAndCannotStartAgainOnItsOldScope() {
        var actor = actuator();
        assertThatThrownBy(() -> actor.stop("p",true)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        assertThat(rebuilds).containsExactly(pass); verify(engine,never()).submitRun(anyString(),any(),anyMap(),any(),any(OperatorRunManifest.class));
        verify(fixedCapture,never()).stopCapture("p",true);
    }
    @Test void startPreparesExactMembersBeforeCaptureAndBuildAndCarriesItsActualAdvancedClaim() {
        var actor = actuator(); actor.start("p");
        assertThat(events).containsSubsequence("prepare","advance","bind:2","operators","capture","build","submit");
        assertThat(pass.claim()).isEqualTo(claim(2)); assertThat(prepared).containsExactly(manifest(2));
        verify(dags,never()).prepareStart(anyString(),anyString());
        verify(ownership).beginExecution(SCOPE,claim(1)); verify(ownership,never()).beginExecution(anyString());
        verify(engine).submitRun(eq("p"),any(),anyMap(),any(),eq(manifest(2)));
    }
    @Test void aStartDoesNotRepeatRemoteProofsForLocalPreparation() {
        var actor = actuator();
        clearInvocations(ownership);

        actor.start("p");

        long proofs = mockingDetails(ownership).getInvocations().stream()
                .filter(call -> Set.of("proveClaim", "proveStartClaim").contains(call.getMethod().getName()))
                .count();
        // This fixture retires an old run, installs operators, starts capture and submits Jet.
        assertThat(proofs).isLessThanOrEqualTo(13);
        verify(engine).submitRun(eq("p"), any(), anyMap(), any(), eq(manifest(2)));
    }

    @Test void ownershipLostDuringDagBuildCannotPublishOrSubmit() {
        preparation = new DagSource.StartPreparation(preparation.capacity(), Set.of(), preparation.artifactSnapshot(),
                () -> new DagSource.PlannedTopology(List.of("node"), fence -> {
                    held.set(claim(3));
                    return new DagSource.PlannedDag(new DAG(), ExecutionShape.totalOne(), List.of("node"), Map.of(), Map.of());
                }), Map.of(), preparation.sourceModels(), preparation.operatorPlan());

        assertThatThrownBy(() -> actuator().start("p")).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(events).doesNotContain("record", "submit");
        verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }

    @Test void aCaptureResultFromAnotherExecutionCannotBuildOrSubmitTheNewRun() {
        when(fixedCapture.captureBindings()).thenReturn(new PipelineCaptureBindings(new ExecutionFence(SCOPE,claim(1)),Map.of(),false));
        assertThatThrownBy(() -> actuator().start("p")).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(events).doesNotContain("build","submit");
        verify(engine,never()).submitRun(anyString(),any(),anyMap(),any(),any(OperatorRunManifest.class));
    }

    @Test void everyDistinctNestDatabaseIsPreparedAfterAdvanceAndBeforeMembersEvenForPassthroughNests() {
        withNestDatabases(); var actor = actuator(); actor.start("p");
        assertThat(events).containsSubsequence("advance","bind:2","database:extra-cache","database:second-cache","operators","capture","build","submit");
        verify(views,times(1)).prepareOperatorDatabase(eq(SCOPE),eq("extra-cache"),eq(claim(2)),anyString(),any());
        verify(views,times(1)).prepareOperatorDatabase(eq(SCOPE),eq("second-cache"),eq(claim(2)),anyString(),any());
        assertThat(prepared.getFirst().bindings()).as("passthrough Nests have shape placement but no state maps").isEmpty();
    }
    @Test void aDatabasePreparationRefusalOpensNoMemberMapsCaptureOrJob() {
        withNestDatabases(); onDatabasePrepare = () -> {throw fenced();};
        assertThatThrownBy(() -> actuator().start("p")).isInstanceOf(TapstateException.class);
        assertThat(prepared).isEmpty();
        verify(fixedCapture,never()).startCapture(anyString(),any(ArtifactStore.class),any(SourceModelSnapshot.class));
        verify(engine,never()).submitRun(anyString(),any(),anyMap(),any(),any(OperatorRunManifest.class));
    }
    private void withNestDatabases() {
        var root = new io.tapstate.core.model.NestRoot("s",List.of("id"),null,null,List.of());
        var steps = new ArrayList<io.tapstate.core.model.Step>();
        for (var entry : Map.of("one","extra-cache","two","extra-cache","three","second-cache").entrySet()) {
            var body = new io.tapstate.core.model.TransformBody.Nest(null,null,null,null,new io.tapstate.core.model.NestStateStorage(entry.getValue()),root);
            steps.add(io.tapstate.core.model.Step.inline(entry.getKey(),io.tapstate.core.model.FromClause.aliases(
                    Map.of("s",io.tapstate.core.model.FromRef.literal("source"))),body,null));
        }
        var pipeline = new PipelineResource("p",null,List.of(io.tapstate.core.model.SourceRef.bare("source")),steps,null,null,null,null);
        var plan = OperatorCoordinatePlan.compile(SCOPE,pipeline,"cache",alias -> new io.tapstate.runtime.engine.nest.NestTable("rows",List.of("id")),Map.of(),NestSettings.defaults());
        preparation = new DagSource.StartPreparation(preparation.capacity(),preparation.stateLocations(),preparation.artifactSnapshot(),
                preparation.planner(),preparation.sinkConnectors(),preparation.sourceModels(),Optional.of(plan));
    }
    @Test void firstExecutionZeroStillRequiresTheOriginalNodeAdmittedPipelineClaim() {
        held.set(claim(0));
        var zero = new PipelineConvergencePass(pass.intent(),held.get(),mock(PipelineStoreViews.class),() -> {});
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        var ports = new ScopedEngineLifecycleActuator.Ports((m,c,n,g) -> {},released::add,(p,m) -> {},(f,c) -> ExecutionPlanRecorder.NONE);
        var actor = new ScopedEngineLifecycleActuator(zero,engine,dags,captures,ownership,"cache",ConnectorReadiness.NONE,Clock.systemUTC(),ports,submissions);
        assertThat(actor.isCarryingAJob("p")).isFalse(); verify(captures,never()).forRun(any(),any(),any());
    }
    @Test void operatorPreparationLosingItsOriginalClaimOpensNoCaptureOrJob() {
        onPrepare = () -> held.set(claim(3)); var actor = actuator();
        assertThatThrownBy(() -> actor.start("p")).isInstanceOf(TapstateException.class);
        verify(fixedCapture,never()).startCapture(anyString(),any(ArtifactStore.class),any(SourceModelSnapshot.class));
        verify(engine,never()).submitRun(anyString(),any(),anyMap(),any(),any(OperatorRunManifest.class));
    }
    @Test void connectorReadinessOverlapsPlanningButOldRunWaitsForBoth() {
        var checking = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var checked = new AtomicBoolean();
        ConnectorReadiness readiness = (pipelineId, ids) -> {
            assertThat(ids).containsExactly("sink");
            checking.countDown();
            await(release);
            checked.set(true);
            return Set.of();
        };
        doAnswer(call -> {
            call.<java.util.function.BiConsumer<Set<String>, Map<String, String>>>getArgument(2)
                    .accept(Set.of("sink"), Map.of());
            try {
                await(checking);
                verify(previous, never()).cancel();
                var p = preparation;
                return new DagSource.StartPreparation(p.capacity(), p.stateLocations(), p.artifactSnapshot(), p.planner(),
                        Map.of("target", "sink"), p.sourceModels(), p.operatorPlan());
            } finally {
                release.countDown();
            }
        }).when(dags).prepareStart(eq(pass), eq("cache"), any());
        when(previous.awaitTerminal(any())).thenAnswer(call -> {
            assertThat(checked.get()).isTrue();
            return true;
        });
        new ScopedEngineLifecycleActuator(pass, engine, dags, captures, ownership, "cache",
                readiness, Clock.systemUTC(), ports(), submissions).start("p");
        verify(previous).cancel();
        verify(engine).submitRun(eq("p"), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }

    @Test void readOnlyCaptureInputsOverlapMapsAndCaptureOpensOnlyAfterBoth() {
        var preparingCapture = new java.util.concurrent.CountDownLatch(1);
        var mapsReady = new java.util.concurrent.CountDownLatch(1);
        doAnswer(call -> {
            preparingCapture.countDown();
            await(mapsReady);
            return (Runnable) () -> fixedCapture.startCapture("p", call.getArgument(1), call.getArgument(2));
        }).when(fixedCapture).prepareCaptureStart(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));
        onPrepare = () -> {
            try {
                await(preparingCapture);
                verify(fixedCapture, never()).startCapture(anyString(), any(ArtifactStore.class), any(SourceModelSnapshot.class));
            } finally {
                mapsReady.countDown();
            }
        };
        actuator().start("p");
        verify(fixedCapture).startCapture(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));
        verify(engine).submitRun(eq("p"), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }

    private static void await(java.util.concurrent.CountDownLatch step) {
        try {
            assertThat(step.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    @Test void aTopologyWithoutAnOriginalMemberSnapshotCannotStartCapture() {
        preparation = new DagSource.StartPreparation(preparation.capacity(),Set.of(),preparation.artifactSnapshot(),
                () -> fence -> new DagSource.PlannedDag(new DAG(),ExecutionShape.totalOne(),List.of("node"),Map.of(),Map.of()),
                Map.of(),preparation.sourceModels(),preparation.operatorPlan());
        assertThatThrownBy(() -> actuator().start("p")).isInstanceOf(TapstateException.class);
        verify(fixedCapture,never()).startCapture(anyString(),any(ArtifactStore.class),any(SourceModelSnapshot.class));
    }
    @ParameterizedTest
    @CsvSource({"false,false,false", "true,false,false", "false,true,false", "false,false,true"})
    void terminalRefusalAfterAReplacementWaitOnlyRetiresANewUnpinnedJoin(boolean existing, boolean pinned, boolean capacity) {
        var intents = mock(PipelineIntentStore.class);
        var bindings = mock(ConnectorBindingStore.class);
        when(intents.guardedBy(any())).thenReturn(intents);
        when(intents.connectorBindings()).thenReturn(bindings);
        var pending = new ConnectorRunBindings.Handoff(1, ConnectorRunBindings.Phase.PREPARED, List.of(), List.of());
        when(bindings.load(SCOPE)).thenReturn(Optional.of(new ConnectorRunBindings(SCOPE, 0, List.of(), pending)));
        var sources = mock(SrsStoreViews.class);
        var stores = mock(SrsStores.class);
        var consumers = mock(SrsConsumerStore.class);
        when(sources.srs(any(), any())).thenReturn(stores);
        when(stores.consumers()).thenReturn(consumers);
        var executions = new PipelineConnectorExecutions(intents, mock(CaptureStatePreparations.class),
                mock(RequiredNoteStore.class), sources, mock(io.tapstate.adapters.pdk.LocalConnectorArtifacts.class),
                scope -> false, Duration.ofSeconds(30));
        var context = new SrsConsumerContext(new SrsConsumerKey("srs-recovery-old", "p", "input"), SCOPE.stateGeneration());
        var member = new SrsConsumerMembership(context, 1, false, Set.of("orders"), claim(2));
        when(consumers.find(context.key())).thenReturn(Optional.of(member));
        when(consumers.retainsUnpublishedSnapshot(member, "capture", claim(2))).thenReturn(pinned);
        when(consumers.detach(context, 1, claim(2))).thenReturn(Optional.of(member));
        doAnswer(call -> {
            executions.joinedShared(SCOPE, 1, "capture", existing ? member : null, member);
            throw new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("capture"));
        }).when(fixedCapture).startCapture(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));
        when(engine.captureRun("p")).thenReturn(Optional.empty());
        var actor = new ScopedEngineLifecycleActuator(pass, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(executions), submissions);
        actor.start("p");
        verify(consumers, never()).detach(any(), anyLong(), any());
        var original = ports(executions);
        var next = new ScopedEngineLifecycleActuator.Ports(original.operators(), original.releaseHot(), original.rebuild(),
                original.plans(), original.capturePreparationLease(), executions, capacity ? mock(ClusterCapacityStore.class) : null);
        var retry = new ScopedEngineLifecycleActuator(pass, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), next, submissions);
        if (capacity) {
            assertThatThrownBy(() -> retry.start("p")).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.args()).containsEntry("subject", "unknown-demand"));
        } else {
            var refusal = new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
            when(dags.prepareStart(pass, "cache")).thenThrow(refusal);
            assertThatThrownBy(() -> retry.start("p")).isSameAs(refusal);
        }
        retry.stop("p", false);
        verify(ownership).startRefusedBeforeItsRun(SCOPE, claim(2));
        verify(consumers, times(existing || pinned ? 0 : 1)).detach(context, 1, claim(2));
    }

    @Test void aDeferredCaptureSubmitsNoJobAndDoesNotReadThePreviousJobsFailure() {
        doThrow(new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("capture"))).when(fixedCapture)
                .startCapture(eq("p"),any(ArtifactStore.class),any(SourceModelSnapshot.class));
        var actor = actuator(); actor.start("p"); assertThat(actor.isCarryingAJob("p")).isFalse(); assertThat(actor.failure("p")).isEmpty();
        verify(previous,never()).failure(); verify(engine,never()).submitRun(anyString(),any(),anyMap(),any(),any(OperatorRunManifest.class));
    }
    @Test void waitingForAnOriginDefersTheStartBeforePreparingAnyRuntimeResources() {
        var bindings = mock(PipelineConnectorExecutions.class);
        doThrow(new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("capture")))
                .when(bindings).prepare(eq(pass.intent()), anyList(), any(), any());
        var original = ports();
        var local = new ScopedEngineLifecycleActuator.Ports(original.operators(), original.releaseHot(),
                original.rebuild(), original.plans(), original.capturePreparationLease(), bindings);
        var state = new AtomicReference<>(PipelineRunProgress.empty("waiting-origin"));
        var waitingAt = Instant.parse("2026-11-28T00:00:00Z");
        var actor = new ScopedEngineLifecycleActuator(pass, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.fixed(waitingAt, ZoneOffset.UTC), local, submissions,
                event -> state.updateAndGet(event::applyTo));

        actor.start("p");

        assertThat(state.get().active()).containsExactly(
                new PipelineRunProgress.Activity(PipelineRunStage.WAITING_FOR_CAPTURE, waitingAt));
        assertThat(prepared).isEmpty();
        verify(fixedCapture, never()).prepareCaptureStart(anyString(), any(), any());
        verify(bindings, never()).abandon(any(), any(), any());
        verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }
    @Test void aStartupErrorReleasesTheAttemptedResourcesBeforeRethrowingTheSameError() {
        var failure = new AssertionError("partially prepared operator resources");
        onPrepare = () -> { throw failure; };
        var actor = actuator();

        assertThatThrownBy(() -> actor.start("p")).isSameAs(failure);

        assertThat(prepared).containsExactly(manifest(2));
        assertThat(released).contains(manifest(2));
        verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));
    }
    @Test void openingCaptureOnTheNextPassEndsItsWaitBeforeTheEngineStarts() {
        var startingProgress = new AtomicReference<>(PipelineRunProgress.empty("same-start"));
        // Reduce the actual events without a binding reset, which can also clear the old activity.
        PipelineRunProgressEvents progress = event -> startingProgress.updateAndGet(event::applyTo);
        var waitingAt = Instant.parse("2026-11-28T00:00:00Z");
        var openedAt = waitingAt.plusSeconds(5);
        doThrow(new RingNotOpenYet(new io.tapstate.runtime.srs.CaptureId("capture"))).doNothing()
                .when(fixedCapture).startCapture(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));

        new ScopedEngineLifecycleActuator(pass, engine, dags, captures, ownership, "cache", ConnectorReadiness.NONE,
                Clock.fixed(waitingAt, ZoneOffset.UTC), ports(), submissions, progress).start("p");

        assertThat(startingProgress.get().active()).containsExactly(
                new PipelineRunProgress.Activity(PipelineRunStage.WAITING_FOR_CAPTURE, waitingAt));
        verify(engine, never()).submitRun(anyString(), any(), anyMap(), any(), any(OperatorRunManifest.class));

        when(engine.captureRun("p")).thenReturn(Optional.empty());
        when(submitted.status()).thenReturn(JobStatus.STARTING);
        var nextPass = new PipelineConvergencePass(pass.intent(), held.get(), views, () -> {});
        when(dags.prepareStart(eq(nextPass), eq("cache"))).thenReturn(preparation);
        var next = new ScopedEngineLifecycleActuator(nextPass, engine, dags, captures, ownership, "cache", ConnectorReadiness.NONE,
                Clock.fixed(openedAt, ZoneOffset.UTC), ports(), submissions, progress);
        next.start("p");

        assertThat(next.isCarryingAJob("p")).isTrue();
        assertThat(startingProgress.get().active()).containsExactly(
                new PipelineRunProgress.Activity(PipelineRunStage.WAITING_FOR_ENGINE, openedAt));
        assertThat(startingProgress.get().milestones()).extracting(PipelineRunProgress.Milestone::stage)
                .doesNotContain(PipelineRunStage.ENGINE_RUNNING);
    }
    @Test void aSubmissionThatLosesAuthorityIsCancelledThroughOnlyItsReturnedConcreteHandle() {
        when(engine.submitRun(eq("p"),any(),anyMap(),any(),any(OperatorRunManifest.class))).thenAnswer(call -> { held.set(claim(3)); return submitted; });
        assertThatThrownBy(() -> actuator().start("p")).isInstanceOf(TapstateException.class);
        verify(submitted).cancel(); verify(submitted).awaitTerminal(any()); verify(engine,never()).cancel(anyString());
    }
    @Test void otherPipelineIdsAreRefusedBeforeAnyVerbAndNeverLookedUp() {
        var actor = actuator(); assertThatThrownBy(() -> actor.pause("foreign")).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> actor.start("foreign")).isInstanceOf(TapstateException.class); verify(previous,never()).suspend();
        verify(engine,never()).captureRun("foreign");
    }
    @Test void unadaptedCaptureCoordinatorsCannotFallBackToTheirBareIdLifecycle() {
        PipelineCaptureCoordinator legacy = new PipelineCaptureCoordinator() {
            @Override public void startCapture(String id) { throw new AssertionError("bare start"); }
            @Override public void stopCapture(String id,boolean purge) { throw new AssertionError("bare stop"); }
        };
        assertThatThrownBy(() -> legacy.forRun(SCOPE,claim(1),new ExecutionFence(SCOPE,claim(1)))).isInstanceOf(TapstateException.class);
    }
    private ScopedEngineLifecycleActuator actuatorWithLocalCaptureLease() {
        var original = ports();
        var local = new ScopedEngineLifecycleActuator.Ports(original.operators(), original.releaseHot(), original.rebuild(),
                original.plans(), ignored -> true);
        return new ScopedEngineLifecycleActuator(pass, engine, dags, captures, ownership, "cache", ConnectorReadiness.NONE,
                Clock.systemUTC(), local, submissions);
    }

    @Test void localCapturePreparationLeaseCannotReplaceTheLaterJetSubmissionProof() {
        var checkedAfterCapture = new AtomicBoolean();
        when(ownership.proveStartClaim(eq(SCOPE), any())).thenAnswer(call -> {
            if (events.contains("capture")) checkedAfterCapture.set(true);
            return active.get() && held.get().equals(call.getArgument(1));
        });
        when(ownership.proveClaim(eq(SCOPE), any())).thenAnswer(call ->
                !events.contains("record") && active.get() && held.get().equals(call.getArgument(1)));
        assertThatThrownBy(() -> actuatorWithLocalCaptureLease().start("p")).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(events).contains("capture", "build", "record");
        assertThat(checkedAfterCapture).isTrue();
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(NestSettings.class), any(OperatorRunManifest.class));
    }

    @Test void localCapturePreparationLeaseCannotReplaceTheCaptureBindingProof() {
        when(ownership.proveStartClaim(eq(SCOPE), any())).thenAnswer(call ->
                !events.contains("capture") && active.get() && held.get().equals(call.getArgument(1)));
        assertThatThrownBy(() -> actuatorWithLocalCaptureLease().start("p")).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(events).contains("capture").doesNotContain("build", "record", "submit");
        verify(engine, never()).submitRun(anyString(), any(DAG.class), anyMap(), any(NestSettings.class), any(OperatorRunManifest.class));
    }

    @Test void failedStartBeforeConsumerRegistrationAbandonsPreparedHandoffWithoutSuppressedConsumerError() {
        String chain = "mck-pre-consumer";
        String hash = "a".repeat(64);
        var sourceNode = new PipelineConnectorExecutions.Node("input", io.tapstate.core.model.PipelineNode.Purpose.CAPTURE,
                "postgres", Map.of("database", "orders"), chain);
        var candidate = new ConnectorRunBindings.Binding(sourceNode.id(), sourceNode.purpose(), sourceNode.connectorId(),
                "1.0", hash, new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1),
                io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(chain), chain, chain);
        var requested = new ConnectorRunBindings(SCOPE, 0, List.of(),
                new ConnectorRunBindings.Handoff(1, ConnectorRunBindings.Phase.REQUESTED, List.of(), List.of()));
        var preparedBindings = new ConnectorRunBindings(SCOPE, 0, List.of(),
                new ConnectorRunBindings.Handoff(1, ConnectorRunBindings.Phase.PREPARED, List.of(candidate), List.of()));

        var intentStore = mock(PipelineIntentStore.class);
        var bindings = mock(ConnectorBindingStore.class);
        var captureStore = mock(CaptureStatePreparations.class);
        var noteStore = mock(RequiredNoteStore.class);
        var srsViews = mock(SrsStoreViews.class);
        var srsStores = mock(SrsStores.class);
        var consumers = mock(SrsConsumerStore.class);
        var localConnectors = mock(io.tapstate.adapters.pdk.LocalConnectorArtifacts.class);
        when(intentStore.guardedBy(any())).thenReturn(intentStore);
        when(intentStore.connectorBindings()).thenReturn(bindings);
        when(captureStore.guardedBy(any())).thenReturn(captureStore);
        when(captureStore.read(any(), anyString())).thenReturn(Optional.empty());
        when(noteStore.guardedBy(any())).thenReturn(noteStore);
        when(srsViews.srs(eq(PipelineConnectorExecutions.business(SCOPE)), any())).thenReturn(srsStores);
        when(srsStores.consumers()).thenReturn(consumers);
        when(localConnectors.withArtifactRetention(any())).thenCallRealMethod();
        when(localConnectors.resolve("postgres")).thenReturn(
                new io.tapstate.adapters.pdk.ConnectorRef(List.of(), "unused", "1.0", null, null, hash, false));
        when(localConnectors.artifactVersion("postgres", hash)).thenReturn(Optional.of("1.0"));
        when(bindings.load(SCOPE)).thenReturn(Optional.of(requested), Optional.of(preparedBindings));
        when(bindings.prepare(pass.intent(), List.of(candidate))).thenReturn(preparedBindings);
        var consumerKey = new SrsConsumerKey(chain, SCOPE.pipelineId(), sourceNode.id());
        when(consumers.findMembership(consumerKey)).thenReturn(Optional.empty());
        when(consumers.find(consumerKey)).thenThrow(
                new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", chain), null));

        var executions = new PipelineConnectorExecutions(intentStore, captureStore, noteStore, srsViews,
                localConnectors, ignored -> false, Duration.ofSeconds(30));
        preparation = new DagSource.StartPreparation(preparation.capacity(), preparation.stateLocations(),
                preparation.artifactSnapshot(), preparation.planner(), preparation.sinkConnectors(),
                preparation.sourceModels(), preparation.operatorPlan(), preparation.connectorHashes(), List.of(sourceNode));
        var startFailure = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
        doThrow(startFailure).when(fixedCapture).startCapture(eq("p"), any(ArtifactStore.class), any(SourceModelSnapshot.class));

        var actor = new ScopedEngineLifecycleActuator(pass, engine, dags, captures, ownership, "cache",
                ConnectorReadiness.NONE, Clock.systemUTC(), ports(executions), submissions);

        assertThatThrownBy(() -> actor.start("p")).isSameAs(startFailure)
                .satisfies(thrown -> assertThat(thrown.getSuppressed()).isEmpty());
        verify(bindings).prepare(pass.intent(), List.of(candidate));
        verify(consumers).findMembership(consumerKey);
        verify(consumers, never()).find(consumerKey);
        verify(bindings).abort(SCOPE, 1);
    }

    @Test void closeForStopConvergesWithAStalePreparedHandoffLackingConsumerRegistration() {
        String chain = "mck-stale-pre-consumer";
        String hash = "b".repeat(64);
        var candidate = new ConnectorRunBindings.Binding("input", io.tapstate.core.model.PipelineNode.Purpose.CAPTURE,
                "postgres", "1.0", hash, new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1),
                io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(chain), chain, chain);
        var stalePrepared = new ConnectorRunBindings(SCOPE, 0, List.of(),
                new ConnectorRunBindings.Handoff(1, ConnectorRunBindings.Phase.PREPARED, List.of(candidate), List.of()));

        var intentStore = mock(PipelineIntentStore.class);
        var bindings = mock(ConnectorBindingStore.class);
        var srsViews = mock(SrsStoreViews.class);
        var srsStores = mock(SrsStores.class);
        var consumers = mock(SrsConsumerStore.class);
        var localConnectors = mock(io.tapstate.adapters.pdk.LocalConnectorArtifacts.class);
        when(intentStore.guardedBy(any())).thenReturn(intentStore);
        when(intentStore.connectorBindings()).thenReturn(bindings);
        when(bindings.load(SCOPE)).thenReturn(Optional.of(stalePrepared));
        when(srsViews.srs(eq(PipelineConnectorExecutions.business(SCOPE)), any())).thenReturn(srsStores);
        when(srsStores.consumers()).thenReturn(consumers);
        var consumerKey = new SrsConsumerKey(chain, SCOPE.pipelineId(), "input");
        when(consumers.findMembership(consumerKey)).thenReturn(Optional.empty());
        when(consumers.find(consumerKey)).thenThrow(
                new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", chain), null));

        var executions = new PipelineConnectorExecutions(intentStore, mock(CaptureStatePreparations.class),
                mock(RequiredNoteStore.class), srsViews, localConnectors, ignored -> false, Duration.ofSeconds(30));
        when(engine.captureRun("p")).thenReturn(Optional.empty());

        var actor = stopActuator(ports(executions));
        assertThat(actor.closeForStop("p", false)).isTrue();
        verify(consumers).findMembership(consumerKey);
        verify(consumers, never()).find(consumerKey);
        verify(consumers, never()).detach(any(), anyLong(), any());
        verify(bindings).abort(SCOPE, 1);
    }

}
