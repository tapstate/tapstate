package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.Observation;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.runtime.scheduler.LifecycleActuator;
import io.tapstate.runtime.scheduler.ObservationPublisher;
import io.tapstate.runtime.scheduler.PipelineConverger;
import io.tapstate.runtime.scheduler.RebuildAdmission;
import io.tapstate.spi.metrics.MetricsExport;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.ClusterMembership;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.ObservationStore;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineIntentStore;
import io.tapstate.spi.store.PipelineStoreViews;
import io.tapstate.spi.store.ResumeMetrics;
import io.tapstate.spi.store.StateStore;
import io.tapstate.spi.store.StopReservation;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SettledStopFastPathTest {
    private static final Instant T0 = Instant.parse("2026-12-20T00:00:00Z");
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster", 3, "cache-a", "orders", 2);
    private static final WorkloadOwner OWNER = new WorkloadOwner("node", "boot");
    private static final WorkloadClaimKey KEY = new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "orders");

    @Test
    void settledStoppedPipelineSkipsActuationClaimAndCachesTerminalHint() throws Exception {
        var fixture = new Fixture();
        try (var workers = new PipelineConvergences(1, 2);
                var driver = fixture.driver(workers)) {
            driver.schedule();
            Awaitility.await().until(() -> !workers.stopping("orders"));

            verify(fixture.ownership, never()).permit(any(PipelineIntentScope.class));
            verify(fixture.ownership, never()).permit(any(PipelineIntentScope.class), eq(true));
            assertThat(fixture.loads.get()).isEqualTo(1);
            assertThat(fixture.readStops.get()).isEqualTo(1);

            for (int i = 0; i < 5; i++) {
                driver.schedule();
                Awaitility.await().until(() -> !workers.stopping("orders"));
            }
            assertThat(fixture.loads.get()).isEqualTo(1);
            assertThat(fixture.readStops.get()).isEqualTo(1);

            fixture.nanoTime.addAndGet(Duration.ofSeconds(31).toNanos());
            driver.schedule();
            Awaitility.await().until(() -> !workers.stopping("orders"));
            assertThat(fixture.loads.get()).isEqualTo(2);
            assertThat(fixture.readStops.get()).isEqualTo(2);
            verify(fixture.ownership, never()).permit(any(PipelineIntentScope.class));

            fixture.intent.set(new PipelineIntentSnapshot(SCOPE, 5,
                    new DesiredState("orders", PipelineState.RUNNING, "original")));
            driver.schedule();
            Awaitility.await().until(() -> fixture.carrying.get());
            verify(fixture.ownership).permit(SCOPE, true);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"purge", "reassemble", "reservation", "not-idle", "local-ownership",
            "frequent-samples", "pending-stopped-alert", "missing-observation", "running-observation",
            "failed-observation", "synthetic-observation", "read-stop-error", "checkpoint-running",
            "non-stop-reservation-store", "idle-error", "null-reading", "post-check-busy"})
    void nonSettledOrUncertainStoppedPipelinesFallThroughToClaimPath(String mode) {
        var fixture = new Fixture();
        switch (mode) {
            case "purge" -> fixture.intent.set(new PipelineIntentSnapshot(SCOPE, 4,
                    new DesiredState("orders", PipelineState.STOPPED, "original", true)));
            case "reassemble" -> fixture.intent.set(new PipelineIntentSnapshot(SCOPE, 4,
                    new DesiredState("orders", PipelineState.STOPPED, "original", false, "asm", true, 2L)));
            case "reservation" -> fixture.reading.set(new StateStore.StopReservations.Reading(
                    new CheckpointDoc("orders", StateJson.of(PipelineState.STOPPED), 2, T0),
                    new StopReservation(new StopReservation.StopPermit(4, 3, UUID.randomUUID()),
                            new StopReservation.Subject(null, SCOPE, null), null, false)));
            case "not-idle" -> fixture.idle.set(false);
            case "local-ownership" -> when(fixture.ownership.hasLocalOwnershipState("orders")).thenReturn(true);
            case "frequent-samples" -> fixture.frequentSamples.set(true);
            case "pending-stopped-alert" -> fixture.pendingStoppedAlert.set(true);
            case "missing-observation" -> fixture.observations.delete("orders");
            case "running-observation" -> fixture.observations.save(new Observation("orders", PipelineState.RUNNING,
                    Map.of(), Map.of(), Map.of(), null, T0));
            case "failed-observation" -> fixture.observations.save(new Observation("orders", PipelineState.STOPPED,
                    Map.of(), Map.of(), Map.of(),
                    new io.tapstate.core.lifecycle.ObservationFailure("TS0440008", Map.of()), T0));
            case "synthetic-observation" -> fixture.observations.save(new Observation("orders", PipelineState.STOPPED,
                    Map.of(), Map.of(), Map.of(), null, null));
            case "read-stop-error" -> fixture.readStopFailure.set(
                    new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null));
            case "checkpoint-running" -> fixture.reading.set(new StateStore.StopReservations.Reading(
                    new CheckpointDoc("orders", StateJson.of(PipelineState.RUNNING), 2, T0), null));
            case "non-stop-reservation-store" -> fixture.stopReservationStore.set(false);
            case "idle-error" -> fixture.idleFailure.set(new IllegalStateException("cluster changing"));
            case "null-reading" -> fixture.reading.set(null);
            case "post-check-busy" -> fixture.flipFrequentOnIdleCheck.set(true);
            default -> throw new AssertionError("unexpected mode " + mode);
        }
        try (var driver = fixture.driver(null)) {
            driver.reconcile();
            verify(fixture.ownership).permit(SCOPE);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"empty-intent", "different-revision", "different-scope", "load-error"})
    void scheduledStopFastPathFallsThroughWhenIntentReloadDoesNotMatch(String mode) throws Exception {
        var fixture = new Fixture();
        switch (mode) {
            case "empty-intent" -> fixture.intentOverrideForLoad.set(Optional.empty());
            case "different-revision" -> fixture.intentOverrideForLoad.set(Optional.of(
                    new PipelineIntentSnapshot(SCOPE, 5, new DesiredState("orders", PipelineState.STOPPED, "original"))));
            case "different-scope" -> fixture.intentOverrideForLoad.set(Optional.of(
                    new PipelineIntentSnapshot(new PipelineIntentScope("cluster", 3, "cache-a", "orders", 3),
                            4, new DesiredState("orders", PipelineState.STOPPED, "original"))));
            case "load-error" -> fixture.loadFailure.set(new IllegalStateException("intent unavailable"));
            default -> throw new AssertionError("unexpected mode " + mode);
        }
        try (var workers = new PipelineConvergences(1, 2);
                var driver = fixture.driver(workers)) {
            driver.schedule();
            Awaitility.await().until(() -> !workers.stopping("orders") && fixture.permitCalls.get() > 0);
            verify(fixture.ownership).permit(any(PipelineIntentScope.class));
        }
    }

    @Test
    void inlineNonStopCandidateWhoseIntentIsSettledStoppedSkipsClaim() {
        var fixture = new Fixture();
        fixture.candidateOverride.set(new PipelineIntentStore.ScanCandidate("orders", 4, SCOPE, 4, PipelineState.RUNNING));
        try (var driver = fixture.driver(null)) {
            driver.reconcile();
            verify(fixture.ownership, never()).permit(any(PipelineIntentScope.class));
            verify(fixture.ownership, never()).permit(any(PipelineIntentScope.class), eq(true));
            assertThat(fixture.readStops.get()).isEqualTo(1);
        }
    }

    @Test
    void realOwnershipTracksHeldClaimAndLocalPass() {
        var claims = org.mockito.Mockito.spy(new InMemoryWorkloadClaimStore());
        org.mockito.Mockito.doAnswer(call -> claims.acquire(KEY, call.getArgument(1), call.getArgument(2), call.getArgument(3)))
                .when(claims).acquirePipeline(eq(SCOPE), any(), org.mockito.ArgumentMatchers.anyLong(), any());
        org.mockito.Mockito.doAnswer(call -> claims.read(KEY))
                .when(claims).readPipeline(SCOPE);
        var business = new CacheBusinessScope("cluster", 3, "cache-a");
        var membership = mock(ClusterMembershipGate.class);
        when(membership.businessEligible()).thenReturn(true);
        when(membership.committed()).thenReturn(new ClusterMembership("cluster", 1, Set.of("node")));
        var facade = new ClusterWorkloadClaims(claims, membership);
        var ownership = PipelineActuationOwnership.scoped(business, OWNER, membership, facade,
                Duration.ofSeconds(30), Duration.ofSeconds(10), System::nanoTime);

        assertThat(ownership.hasLocalOwnershipState("orders")).isFalse();
        try (var ignored = ownership.enterPass(SCOPE)) {
            assertThat(ownership.hasLocalOwnershipState("orders")).isTrue();
        }
        assertThat(ownership.hasLocalOwnershipState("orders")).isFalse();

        var permit = ownership.permit(SCOPE);
        assertThat(permit.granted()).isTrue();
        assertThat(ownership.hasLocalOwnershipState("orders")).isTrue();
        try (var control = ownership.control(SCOPE)) {
            control.endTenure();
        }
        assertThat(ownership.hasLocalOwnershipState("orders")).isFalse();
    }

    @Test
    @SuppressWarnings("unchecked")
    void noLivePlanAcceptsAbsentOrNonLiveSameBusinessPlanAndPropagatesErrors() {
        var member = mock(HazelcastInstance.class);
        IMap<Object, Object> map = mock(IMap.class);
        IMap<Object, Object> lastMap = mock(IMap.class);
        var backing = new ConcurrentHashMap<Object, Object>();
        var lastBacking = new ConcurrentHashMap<Object, Object>();
        when(member.getMap(HazelcastExecutionPlans.MAP_NAME)).thenReturn(map);
        when(member.getMap(HazelcastExecutionPlans.LAST_MAP_NAME)).thenReturn(lastMap);
        when(map.get(any())).thenAnswer(call -> backing.get(call.getArgument(0)));
        when(map.putIfAbsent(any(), any())).thenAnswer(call -> backing.putIfAbsent(call.getArgument(0), call.getArgument(1)));
        when(map.replace(any(), any(), any())).thenAnswer(call -> backing.replace(call.getArgument(0), call.getArgument(1), call.getArgument(2)));
        when(lastMap.get(any())).thenAnswer(call -> lastBacking.get(call.getArgument(0)));
        when(lastMap.putIfAbsent(any(), any())).thenAnswer(call -> lastBacking.putIfAbsent(call.getArgument(0), call.getArgument(1)));
        when(lastMap.replace(any(), any(), any())).thenAnswer(call -> lastBacking.replace(call.getArgument(0), call.getArgument(1), call.getArgument(2)));

        var plans = new HazelcastExecutionPlans(member);
        assertThat(plans.noLivePlan(SCOPE)).isTrue();

        var claim = new WorkloadClaimFence(KEY, OWNER, 1, 1, 1);
        var fence = new ExecutionFence(SCOPE, claim);
        var plan = mock(io.tapstate.core.lifecycle.ExecutionPlan.class);
        when(plan.pipelineId()).thenReturn("orders");
        when(plan.claimGeneration()).thenReturn(1L);
        when(plan.executionGeneration()).thenReturn(1L);
        when(plan.topologyRevision()).thenReturn(1L);
        plans.forRun(fence, () -> {}).record(plan);
        assertThat(plans.noLivePlan(SCOPE)).isFalse();

        plans.forRun(fence, () -> {}).forget("orders");
        assertThat(plans.noLivePlan(SCOPE)).isTrue();
        assertThat(plans.noLivePlan(new PipelineIntentScope("cluster", 3, "cache-b", "orders", 2))).isFalse();
        assertThat(plans.noLivePlan(new PipelineIntentScope("cluster", 3, "cache-a", "orders", 1))).isFalse();
        assertThat(plans.noLivePlan(new PipelineIntentScope("cluster", 3, "cache-a", "orders", 3))).isTrue();

        backing.put("orders", plan);
        assertThat(plans.noLivePlan(SCOPE)).isFalse();

        when(map.get("orders")).thenThrow(new IllegalStateException("cluster changing"));
        assertThatThrownBy(() -> plans.noLivePlan(SCOPE)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void nativeSettledStopIdleCheckRequiresIdleEngineActuatorCapturesAndPlans() {
        var engine = mock(io.tapstate.runtime.engine.Engine.class);
        var actuator = mock(EngineLifecycleActuator.class);
        var captures = mock(ScopedPipelineCaptureCoordinator.class);
        var plans = mock(HazelcastExecutionPlans.class);
        var check = NativeBusinessContext.Wiring.settledStopIdleCheck(engine, actuator, captures, plans);

        when(engine.isLost()).thenReturn(false);
        when(actuator.hasPendingSubmission("orders")).thenReturn(false);
        when(engine.captureRun("orders")).thenReturn(Optional.empty());
        when(captures.hasPipelineWork("orders")).thenReturn(false);
        when(captures.hasScope(SCOPE)).thenReturn(false);
        when(plans.noLivePlan(SCOPE)).thenReturn(true);
        assertThat(check.test(SCOPE)).isTrue();

        var terminalRun = mock(io.tapstate.runtime.engine.Engine.Run.class);
        when(terminalRun.status()).thenReturn(com.hazelcast.jet.core.JobStatus.FAILED);
        when(engine.captureRun("orders")).thenReturn(Optional.of(terminalRun));
        assertThat(check.test(SCOPE)).isTrue();

        var activeRun = mock(io.tapstate.runtime.engine.Engine.Run.class);
        when(activeRun.status()).thenReturn(com.hazelcast.jet.core.JobStatus.RUNNING);
        when(engine.captureRun("orders")).thenReturn(Optional.of(activeRun));
        assertThat(check.test(SCOPE)).isFalse();

        when(engine.captureRun("orders")).thenReturn(Optional.empty());
        when(engine.isLost()).thenReturn(true);
        assertThat(check.test(SCOPE)).isFalse();
        when(engine.isLost()).thenReturn(false);

        when(actuator.hasPendingSubmission("orders")).thenReturn(true);
        assertThat(check.test(SCOPE)).isFalse();
        when(actuator.hasPendingSubmission("orders")).thenReturn(false);

        when(captures.hasPipelineWork("orders")).thenReturn(true);
        assertThat(check.test(SCOPE)).isFalse();
        when(captures.hasPipelineWork("orders")).thenReturn(false);

        when(captures.hasScope(SCOPE)).thenReturn(true);
        assertThat(check.test(SCOPE)).isFalse();
        when(captures.hasScope(SCOPE)).thenReturn(false);

        when(plans.noLivePlan(SCOPE)).thenReturn(false);
        assertThat(check.test(SCOPE)).isFalse();
    }

    @Test
    void stoppedTerminalRecheckRequiresSingleNodeWithoutDiscoveryAndStableLocalEvidence() {
        var cluster = new ClusterProperties();
        var hz = new HazelcastProperties();
        var member = mock(HazelcastInstance.class);
        var hazelcastCluster = mock(com.hazelcast.cluster.Cluster.class);
        var localMember = mock(com.hazelcast.cluster.Member.class);
        var membership = mock(ClusterMembershipGate.class);
        var nativeRecheck = mock(StoppedTerminalRecheck.class);
        var intent = new PipelineIntentSnapshot(SCOPE, 4, new DesiredState("orders", PipelineState.STOPPED, "original"));
        var checkpoint = new CheckpointDoc("orders", StateJson.of(PipelineState.STOPPED), 2, T0);
        var fence = new WorkloadClaimFence(KEY, OWNER, 1, 1, 1);

        cluster.setProfile(ClusterProperties.Profile.PRODUCTION_HA);
        assertThat(NativeBusinessContext.Wiring.stoppedTerminalRecheck(cluster, hz, member, membership, nativeRecheck)).isNull();

        cluster.setProfile(ClusterProperties.Profile.SINGLE);
        hz.getDiscovery().setMode(HazelcastProperties.DiscoveryMode.TCP_IP);
        assertThat(NativeBusinessContext.Wiring.stoppedTerminalRecheck(cluster, hz, member, membership, nativeRecheck)).isNull();

        hz.getDiscovery().setMode(HazelcastProperties.DiscoveryMode.NONE);
        var recheck = NativeBusinessContext.Wiring.stoppedTerminalRecheck(cluster, hz, member, membership, nativeRecheck);
        assertThat(recheck).isNotNull();

        when(membership.committed()).thenReturn(null);
        assertThat(recheck.unchanged(intent, checkpoint, fence, StoppedTerminalRecheck.Tenure.HELD)).isFalse();

        when(membership.committed()).thenReturn(new ClusterMembership("cluster", 1, Set.of("node")));
        when(member.getCluster()).thenReturn(hazelcastCluster);
        when(hazelcastCluster.getMembers()).thenReturn(Set.of(localMember));
        when(localMember.isLiteMember()).thenReturn(false);
        when(localMember.localMember()).thenReturn(true);
        when(localMember.getAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE)).thenReturn("node");

        when(nativeRecheck.unchanged(intent, checkpoint, fence, StoppedTerminalRecheck.Tenure.HELD)).thenReturn(false);
        assertThat(recheck.unchanged(intent, checkpoint, fence, StoppedTerminalRecheck.Tenure.HELD)).isFalse();

        when(nativeRecheck.unchanged(intent, checkpoint, fence, StoppedTerminalRecheck.Tenure.HELD)).thenReturn(true);
        assertThat(recheck.unchanged(intent, checkpoint, fence, StoppedTerminalRecheck.Tenure.HELD)).isTrue();
    }

    @Test
    void verifyRetirementIdleRefusesActiveJobsMismatchedManifestsAndActiveCaptures() {
        var engine = mock(io.tapstate.runtime.engine.Engine.class);
        var captures = mock(ScopedPipelineCaptureCoordinator.class);
        var claim = new WorkloadClaimFence(KEY, OWNER, 1, 1, 1);
        var request = mock(io.tapstate.spi.store.PipelineRebuildRequest.class);
        when(request.originalScope()).thenReturn(SCOPE);
        when(request.originalClaim()).thenReturn(claim);

        var executionFence = new ExecutionFence(SCOPE, claim);
        var manifest = mock(io.tapstate.runtime.engine.OperatorRunManifest.class);
        when(manifest.executionIdentity()).thenReturn(executionFence);
        var otherManifest = mock(io.tapstate.runtime.engine.OperatorRunManifest.class);

        when(engine.captureRun("orders")).thenReturn(Optional.empty());
        when(captures.hasCaptureForRetirement(SCOPE, claim, executionFence)).thenReturn(false);
        NativeBusinessContext.Wiring.verifyRetirementIdle(() -> {}, engine, captures, request, Optional.empty());
        NativeBusinessContext.Wiring.verifyRetirementIdle(() -> {}, engine, captures, request, Optional.of(manifest));

        var runningJob = mock(io.tapstate.runtime.engine.Engine.Run.class);
        when(runningJob.isCarryingAJob()).thenReturn(true);
        when(engine.captureRun("orders")).thenReturn(Optional.of(runningJob));
        var manifestOpt = Optional.of(manifest);
        var emptyManifest = Optional.<io.tapstate.runtime.engine.OperatorRunManifest>empty();
        var otherManifestOpt = Optional.of(otherManifest);
        Runnable noOp = () -> {};
        assertThatThrownBy(() -> NativeBusinessContext.Wiring.verifyRetirementIdle(
                noOp, engine, captures, request, manifestOpt))
                .isInstanceOf(TapstateException.class);

        var stoppedJob = mock(io.tapstate.runtime.engine.Engine.Run.class);
        when(stoppedJob.isCarryingAJob()).thenReturn(false);
        when(stoppedJob.operatorManifest()).thenReturn(manifest);
        when(engine.captureRun("orders")).thenReturn(Optional.of(stoppedJob));
        assertThatThrownBy(() -> NativeBusinessContext.Wiring.verifyRetirementIdle(
                noOp, engine, captures, request, emptyManifest))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> NativeBusinessContext.Wiring.verifyRetirementIdle(
                noOp, engine, captures, request, otherManifestOpt))
                .isInstanceOf(TapstateException.class);

        NativeBusinessContext.Wiring.verifyRetirementIdle(noOp, engine, captures, request, manifestOpt);

        when(captures.hasCaptureForRetirement(SCOPE, claim, executionFence)).thenReturn(true);
        assertThatThrownBy(() -> NativeBusinessContext.Wiring.verifyRetirementIdle(
                noOp, engine, captures, request, manifestOpt))
                .isInstanceOf(TapstateException.class);
    }

    @Test
    void cachedClaimFreeHintWakesImmediatelyWhenStoppedAlertBecomesPending() throws Exception {
        var fixture = new Fixture();
        try (var workers = new PipelineConvergences(1, 2);
                var driver = fixture.driver(workers)) {
            driver.schedule();
            Awaitility.await().until(() -> !workers.stopping("orders") && fixture.loads.get() == 1);
            verify(fixture.ownership, never()).permit(any(PipelineIntentScope.class));

            fixture.pendingStoppedAlert.set(true);
            driver.schedule();
            Awaitility.await().until(() -> !workers.stopping("orders") && fixture.permitCalls.get() > 0);
            verify(fixture.ownership).permit(SCOPE);
        }
    }

    @Test
    void alertRuntimeTracksPendingStoppedLifecycleHeadsAcrossRefresh() {
        var alertTest = new PipelineAlertRuntimeTest();
        var catalog = io.tapstate.core.alerting.BuiltinAlarmTypes.catalog();
        var failedRule = AlertEvaluationHostTest.definition("pipeline.failed");
        var staleHeader = io.tapstate.core.alerting.AlertConfiguration.Header.create(
                io.tapstate.core.alerting.AlertConfiguration.Identity.create(
                        io.tapstate.core.alerting.AlertConfiguration.Kind.RULE,
                        failedRule.header().identity().scope(), "stale-rule"),
                io.tapstate.core.alerting.AlertChannelPolicy.Deployment.ON_PREM, T0, "admin");
        var staleRule = new io.tapstate.core.alerting.AlertConfiguration.Rule(
                staleHeader, "Stale", "pipeline.observation-stale", 1,
                new io.tapstate.core.alerting.AlertConfiguration.Resources(Set.of("pipeline"), true, Set.of()),
                Map.of(), null, true, null).validated(catalog);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var staleScope = new PipelineIntentScope("cluster", 1, "cache", "stale", 1);
        var otherScope = new PipelineIntentScope("cluster", 1, "cache", "other", 1);
        var removedResource = new io.tapstate.core.alerting.AlarmKey.Resource("pipeline", "removed", "1");

        var firingValid = alertHead(failedRule, "pipeline", "orders", "pipeline.failed",
                true, null, io.tapstate.core.alerting.AlertSnapshot.Quality.VALID);
        var retiredHead = alertHead(failedRule, "pipeline", "retired", "pipeline.failed",
                true, T0, io.tapstate.core.alerting.AlertSnapshot.Quality.VALID);
        var disabledHead = alertHead(failedRule, "pipeline", "disabled", "pipeline.failed",
                false, null, io.tapstate.core.alerting.AlertSnapshot.Quality.VALID);
        var removedHead = alertHead(failedRule, "pipeline", "removed", "pipeline.failed",
                true, null, io.tapstate.core.alerting.AlertSnapshot.Quality.VALID);
        var nonPipelineHead = alertHead(failedRule, "source", "src", "source.connection-failed",
                true, null, io.tapstate.core.alerting.AlertSnapshot.Quality.VALID);
        var otherPipelineTypeHead = alertHead(failedRule, "pipeline", "other-type", "validation.failed",
                true, null, io.tapstate.core.alerting.AlertSnapshot.Quality.VALID);
        var staleValid = alertHead(staleRule, "pipeline", "stale", "pipeline.observation-stale",
                true, null, io.tapstate.core.alerting.AlertSnapshot.Quality.VALID);
        var firingUnknown = alertHead(failedRule, "pipeline", "orders", "pipeline.failed",
                true, null, io.tapstate.core.alerting.AlertSnapshot.Quality.UNKNOWN);
        var cursor = firingValid.snapshot().rule().key();

        var host = new AlertEvaluationHost(alertTest.fixture.store, catalog,
                io.tapstate.core.alerting.AlertChannelPolicy.Deployment.ON_PREM,
                Clock.fixed(T0.plusSeconds(2), ZoneOffset.UTC), "owner", () -> {});
        when(alertTest.fixture.store.evaluationRules(any(), org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(new io.tapstate.spi.store.AlertStore.DefinitionPage(List.of(failedRule, staleRule), null));
        when(alertTest.fixture.store.evaluationStates(org.mockito.ArgumentMatchers.isNull(),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(new io.tapstate.spi.store.AlertStore.EvaluationPage(List.of(
                        new io.tapstate.spi.store.AlertStore.Stored<>(1, firingValid),
                        new io.tapstate.spi.store.AlertStore.Stored<>(1, retiredHead),
                        new io.tapstate.spi.store.AlertStore.Stored<>(1, disabledHead),
                        new io.tapstate.spi.store.AlertStore.Stored<>(1, removedHead),
                        new io.tapstate.spi.store.AlertStore.Stored<>(1, nonPipelineHead),
                        new io.tapstate.spi.store.AlertStore.Stored<>(1, otherPipelineTypeHead)),
                        cursor, Set.of(removedResource)));
        when(alertTest.fixture.store.evaluationStates(eq(cursor), org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(new io.tapstate.spi.store.AlertStore.EvaluationPage(
                        List.of(new io.tapstate.spi.store.AlertStore.Stored<>(1, staleValid)), null));

        PipelineAlertRuntime closedRuntime;
        try (var runtime = new PipelineAlertRuntime(
                () -> new PipelineAlertRuntime.Services(alertTest.fixture.store, host, catalog),
                mock(PipelineIntentStore.class), (s, c) -> Optional.of(() -> {}), () -> {},
                Clock.fixed(T0.plusSeconds(2), ZoneOffset.UTC))) {
            closedRuntime = runtime;
            assertThat(runtime.hasPendingStoppedAlert(scope)).isTrue();
            // First page carries a continuation cursor: pending set stays conservative until the scan completes.
            runtime.tick();
            Awaitility.await().until(() -> !runtime.needsFreshTerminalMetrics(scope)
                    && runtime.health().queuedInputs() == 0);
            assertThat(runtime.hasPendingStoppedAlert(otherScope)).isTrue();

            // Second page completes the scan: only orders and stale remain pending.
            runtime.tick();
            Awaitility.await().until(() -> !runtime.hasPendingStoppedAlert(otherScope)
                    && runtime.health().queuedInputs() == 0);
            assertThat(runtime.hasPendingStoppedAlert(scope)).isTrue();
            assertThat(runtime.hasPendingStoppedAlert(staleScope)).isTrue();
            assertThat(runtime.hasPendingStoppedAlert(new PipelineIntentScope("cluster", 1, "cache", "retired", 1))).isFalse();
            assertThat(runtime.hasPendingStoppedAlert(new PipelineIntentScope("cluster", 1, "cache", "disabled", 1))).isFalse();
            assertThat(runtime.hasPendingStoppedAlert(new PipelineIntentScope("cluster", 1, "cache", "removed", 1))).isFalse();
            assertThat(runtime.hasPendingStoppedAlert(new PipelineIntentScope("cluster", 1, "cache", "other-type", 1))).isFalse();

            // Once heads transition to UNKNOWN, no stopped lifecycle input is owed.
            when(alertTest.fixture.store.evaluationStates(any(), org.mockito.ArgumentMatchers.anyInt()))
                    .thenReturn(new io.tapstate.spi.store.AlertStore.EvaluationPage(
                            List.of(new io.tapstate.spi.store.AlertStore.Stored<>(2, firingUnknown)), null));
            runtime.tick();
            Awaitility.await().until(() -> !runtime.hasPendingStoppedAlert(scope)
                    && runtime.health().queuedInputs() == 0);
            assertThat(runtime.hasPendingStoppedAlert(staleScope)).isFalse();

            // A refresh failure clears the published pending set and fails safe to true.
            when(alertTest.fixture.store.evaluationStates(any(), org.mockito.ArgumentMatchers.anyInt()))
                    .thenThrow(new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null));
            runtime.tick();
            Awaitility.await().until(() -> runtime.hasPendingStoppedAlert(otherScope)
                    && runtime.health().queuedInputs() == 0);

            // With no matching lifecycle rules enabled, hasPendingStoppedAlert returns false.
            when(alertTest.fixture.store.evaluationRules(any(), org.mockito.ArgumentMatchers.anyInt()))
                    .thenReturn(new io.tapstate.spi.store.AlertStore.DefinitionPage(List.of(), null));
            org.mockito.Mockito.doReturn(new io.tapstate.spi.store.AlertStore.EvaluationPage(List.of(), null))
                    .when(alertTest.fixture.store).evaluationStates(any(), org.mockito.ArgumentMatchers.anyInt());
            runtime.tick();
            Awaitility.await().until(() -> !runtime.hasPendingStoppedAlert(scope)
                    && runtime.health().queuedInputs() == 0);
        }
        assertThat(closedRuntime.hasPendingStoppedAlert(scope)).isTrue();
    }

    private static io.tapstate.core.alerting.AlertStateRecord.Head alertHead(
            io.tapstate.core.alerting.AlertConfiguration.Rule rule, String kind, String resourceId,
            String typeId, boolean enabled, Instant retiredAt,
            io.tapstate.core.alerting.AlertSnapshot.Quality quality) {
        var key = new io.tapstate.core.alerting.AlarmKey(rule.header().identity().scope(),
                new io.tapstate.core.alerting.AlarmKey.Resource(kind, resourceId, "1"),
                typeId, rule.header().identity().incarnation());
        var alertRule = new io.tapstate.core.alerting.AlertRule(key, rule.evaluationRevision(), 1, "producer",
                Duration.ZERO, Duration.ZERO, Duration.ofSeconds(15), Duration.ofSeconds(5));
        var status = retiredAt == null
                ? io.tapstate.core.alerting.AlertSnapshot.Status.FIRING
                : io.tapstate.core.alerting.AlertSnapshot.Status.CLEAR;
        var episodeValue = retiredAt == null
                ? new io.tapstate.core.alerting.AlertSnapshot.Episode(1, T0,
                        io.tapstate.core.alerting.AlarmSeverity.MAJOR, null, null, null)
                : null;
        long episodeSeq = episodeValue == null ? 0 : 1;
        long sourceBindingRevision = kind.equals("source") ? 1 : 0;
        var binding = new io.tapstate.core.alerting.AlertIntent.Member(alertRule, episodeSeq, rule.header().identity(), sourceBindingRevision);
        var episode = episodeValue == null ? null : new io.tapstate.core.alerting.AlertStateRecord.Episode(alertRule, episodeValue,
                io.tapstate.core.alerting.AlertIntent.Policy.capture(
                        io.tapstate.core.alerting.AlertRetentionPolicy.defaults(
                                io.tapstate.core.alerting.AlertChannelPolicy.Deployment.ON_PREM)),
                io.tapstate.core.alerting.AlertStateRecord.Diagnostics.empty(true), false);
        return new io.tapstate.core.alerting.AlertStateRecord.Head(
                new io.tapstate.core.alerting.AlertSnapshot(alertRule, enabled,
                        status, quality, 1, T0, null, null, episodeSeq, episodeValue),
                io.tapstate.core.alerting.AlertChannelPolicy.Deployment.ON_PREM,
                io.tapstate.core.alerting.AlertOwnership.unclaimed(), retiredAt, false, episode, binding);
    }

    private static final class Fixture {
        private final InMemoryWorkloadClaimStore claims = new InMemoryWorkloadClaimStore();
        private final PipelineActuationOwnership ownership = mock(PipelineActuationOwnership.class);
        private final AtomicReference<PipelineIntentSnapshot> intent = new AtomicReference<>(
                new PipelineIntentSnapshot(SCOPE, 4, new DesiredState("orders", PipelineState.STOPPED, "original")));
        private final AtomicReference<PipelineIntentStore.ScanCandidate> candidateOverride = new AtomicReference<>();
        private final AtomicReference<StateStore.StopReservations.Reading> reading = new AtomicReference<>(
                new StateStore.StopReservations.Reading(new CheckpointDoc("orders", StateJson.of(PipelineState.STOPPED), 2, T0), null));
        private final AtomicReference<TapstateException> readStopFailure = new AtomicReference<>();
        private final AtomicReference<RuntimeException> idleFailure = new AtomicReference<>();
        private final AtomicReference<Optional<PipelineIntentSnapshot>> intentOverrideForLoad = new AtomicReference<>();
        private final AtomicReference<RuntimeException> loadFailure = new AtomicReference<>();
        private final AtomicBoolean flipFrequentOnIdleCheck = new AtomicBoolean();
        private final AtomicInteger permitCalls = new AtomicInteger();
        private final AtomicBoolean idle = new AtomicBoolean(true);
        private final AtomicBoolean frequentSamples = new AtomicBoolean();
        private final AtomicBoolean pendingStoppedAlert = new AtomicBoolean();
        private final AtomicBoolean stopReservationStore = new AtomicBoolean(true);
        private final AtomicBoolean carrying = new AtomicBoolean();
        private final AtomicInteger loads = new AtomicInteger();
        private final AtomicInteger readStops = new AtomicInteger();
        private final AtomicLong nanoTime = new AtomicLong();
        private final InMemoryStateStore stateStore = new InMemoryStateStore();
        private final InMemoryObservationStore observations = new InMemoryObservationStore();

        Fixture() {
            stateStore.create("orders", StateJson.of(PipelineState.STOPPED), T0);
            observations.save(new Observation("orders", PipelineState.STOPPED, Map.of(), Map.of(), Map.of(), null, T0));
            claims.acquire(KEY, OWNER, 1, Duration.ofMinutes(1));
            when(ownership.finishStoppedRelease(any())).thenReturn(true);
            when(ownership.enterPass(any())).thenReturn(mock(PipelineActuationOwnership.Pass.class));
            when(ownership.permit(any(PipelineIntentScope.class))).thenAnswer(call -> {
                permitCalls.incrementAndGet();
                return new PipelineActuationOwnership.Permit(true, claims.read(KEY).orElseThrow().claim());
            });
            when(ownership.permit(any(PipelineIntentScope.class), eq(true))).thenAnswer(call -> {
                permitCalls.incrementAndGet();
                return new PipelineActuationOwnership.Permit(true, claims.read(KEY).orElseThrow().claim());
            });
        }

        ConvergenceDriver driver(PipelineConvergences workers) {
            var intents = new PipelineIntentStore() {
                @Override public Optional<PipelineIntentSnapshot> load(String id) { return Optional.ofNullable(intent.get()); }
                @Override public Optional<PipelineIntentSnapshot> loadForActuation(String id) {
                    int call = loads.incrementAndGet();
                    var failure = loadFailure.getAndSet(null);
                    if (failure != null) throw failure;
                    var override = intentOverrideForLoad.get();
                    if (call == 1 && override != null) return override;
                    return Optional.ofNullable(intent.get());
                }
                @Override public List<String> pipelineIds() { return List.of("orders"); }
                @Override public List<ScanCandidate> scanCandidates() {
                    var override = candidateOverride.get();
                    if (override != null) return List.of(override);
                    var current = intent.get();
                    return List.of(new ScanCandidate("orders",
                            current.desired().targetState() == PipelineState.RUNNING ? current.intentRevision() : 0,
                            current.scope(), current.intentRevision(), current.desired().targetState()));
                }
                @Override public PipelineIntentStore guardedBy(Runnable active) { return this; }
                @Override public boolean compareAndSet(PipelineIntentScope scope, long revision, DesiredState desired) {
                    throw new AssertionError("read-only");
                }
                @Override public boolean remove(PipelineIntentScope scope, long revision) {
                    throw new AssertionError("read-only");
                }
            };
            var stopAwareStore = new StopAwareStateStore();
            var views = new PipelineStoreViews() {
                @Override public StateStore pipelineStates(PipelineIntentScope scope) {
                    return stopReservationStore.get() ? stopAwareStore : stateStore;
                }
                @Override public StateStore pipelineStates(PipelineIntentScope scope, WorkloadClaimFence original, Runnable active) {
                    return stateStore;
                }
                @Override public ObservationStore pipelineObservations(PipelineIntentScope scope) { return observations; }
                @Override public ObservationStore pipelineObservations(PipelineIntentScope scope, WorkloadClaimFence original, Runnable active) {
                    return observations;
                }
            };
            var alerts = new PipelineAlertFeed() {
                @Override public void expecting(PipelineConvergencePass pass) {}
                @Override public void published(PipelineConvergencePass pass, Observation value, Throwable failure) {}
                @Override public void unavailable(PipelineConvergencePass pass) {}
                @Override public void retain(java.util.Collection<String> ids) {}
                @Override public boolean needsFrequentTerminalSamples(PipelineIntentScope scope, PipelineState actual) {
                    return frequentSamples.get();
                }
                @Override public boolean hasPendingStoppedAlert(PipelineIntentScope scope) {
                    return pendingStoppedAlert.get();
                }
            };
            var bindings = new ConvergenceDriver.ScopedPorts(intents, views, () -> {}, pass -> new LifecycleActuator() {
                @Override public void start(String id) {
                    var current = stateStore.read(id).orElseThrow();
                    stateStore.compareAndSwap(id, current.epoch(), StateJson.of(PipelineState.RUNNING), T0);
                    carrying.set(true);
                }
                @Override public void pause(String id) { carrying.set(false); }
                @Override public void resume(String id) { carrying.set(true); }
                @Override public void stop(String id, boolean purge) { carrying.set(false); }
                @Override public Optional<Throwable> failure(String id) { return Optional.empty(); }
                @Override public Optional<Throwable> lost(String id) { return Optional.empty(); }
                @Override public boolean isCarryingAJob(String id) { return carrying.get(); }
            }, pass -> RebuildAdmission.never(), ignored -> {}, alerts);
            var poisonDesired = mock(io.tapstate.spi.store.DesiredStore.class);
            var converger = new PipelineConverger(poisonDesired, stateStore, mock(LifecycleActuator.class),
                    Clock.fixed(T0, ZoneOffset.UTC), RebuildAdmission.never());
            var publisher = new ObservationPublisher(stateStore, observations,
                    id -> java.util.OptionalLong.empty(), id -> Map.of(),
                    id -> io.tapstate.core.lifecycle.SnapshotReading.NONE);
            return ConvergenceDriver.scoped(converger, publisher, null, MetricsExport.none(),
                    () -> true, ownership, bindings, null, workers, nanoTime::get)
                    .withSettledStopCheck(ignored -> {
                        var failure = idleFailure.get();
                        if (failure != null) throw failure;
                        if (flipFrequentOnIdleCheck.getAndSet(false)) frequentSamples.set(true);
                        return idle.get();
                    });
        }

        private final class StopAwareStateStore implements StateStore, StateStore.StopReservations {
            @Override public Reading readStop(String pipelineId) {
                readStops.incrementAndGet();
                var failure = readStopFailure.get();
                if (failure != null) throw failure;
                return reading.get();
            }
            @Override public CasOutcome reserveStop(String pipelineId, Reading expected, StopReservation reservation,
                    ResumeMetrics.Transition continuation) { throw new AssertionError("unused"); }
            @Override public CasOutcome completeStop(String pipelineId, StopReservation.StopPermit permit, Instant at) {
                throw new AssertionError("unused");
            }
            @Override public boolean retireStop(String pipelineId, StopReservation expected) {
                throw new AssertionError("unused");
            }
            @Override public CasOutcome startAfterStop(String pipelineId, StopReservation expected, Instant at) {
                throw new AssertionError("unused");
            }
            @Override public Optional<CheckpointDoc> read(String pipelineId) { return stateStore.read(pipelineId); }
            @Override public void create(String pipelineId, String stateJson, Instant touchTime) {
                stateStore.create(pipelineId, stateJson, touchTime);
            }
            @Override public CasOutcome compareAndSwap(String pipelineId, long expectedEpoch, String nextStateJson, Instant touchTime) {
                return stateStore.compareAndSwap(pipelineId, expectedEpoch, nextStateJson, touchTime);
            }
            @Override public void delete(String pipelineId) { stateStore.delete(pipelineId); }
        }
    }
}
