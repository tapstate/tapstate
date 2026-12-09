package io.tapstate.runtime.scheduler;

import io.tapstate.spi.store.WorkloadOwner;

import io.tapstate.spi.store.WorkloadClaimType;

import io.tapstate.spi.store.WorkloadClaimKey;

import io.tapstate.spi.store.WorkloadClaimFence;

import io.tapstate.core.common.Severity;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.LifecycleError;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.ClusterMembershipStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PendingPipelineResume;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static io.tapstate.core.lifecycle.PipelineState.COMPLETED;
import static io.tapstate.core.lifecycle.PipelineState.FAILED;
import static io.tapstate.core.lifecycle.PipelineState.NEW;
import static io.tapstate.core.lifecycle.PipelineState.PAUSED;
import static io.tapstate.core.lifecycle.PipelineState.RUNNING;
import static io.tapstate.core.lifecycle.PipelineState.STOPPED;
import static io.tapstate.runtime.scheduler.ConvergeStatus.CONVERGED;
import static io.tapstate.runtime.scheduler.ConvergeStatus.NOTHING_TO_DO;
import static io.tapstate.runtime.scheduler.ConvergeStatus.RECOVERING;
import static io.tapstate.runtime.scheduler.ConvergeStatus.SUPERSEDED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The convergence loop: it reads the desired intent, seeds the actual checkpoint when a pipeline
 * first appears, and drives the actual state toward the target through the fencing compare-and-swap,
 * rebasing on a fenced write. The artificial-failover cases stage a competing writer to prove the
 * single-node fencing contract — strictly-monotonic epoch, one winner per race — that a real
 * multi-node failover would otherwise be needed to witness.
 */
class PipelineConvergerTest {

    private static final Instant T0 = Instant.parse("2026-07-01T00:00:00Z");
    private static final String REV = "rev-1";

    private final InMemoryDesiredStore desired = new InMemoryDesiredStore();
    private final InMemoryStateStore state = new InMemoryStateStore();
    private final RecordingActuator actuator = new RecordingActuator();
    private final PipelineConverger converger =
            new PipelineConverger(desired, state, actuator, Clock.fixed(T0, ZoneOffset.UTC));

    @Test void aJobThatFailsDuringThePresenceReadKeepsItsOriginalFailureWithoutRestarting() {
        var original = new TapstateException(new StubCode("test.original-failure"), Map.of("pipeline", "p1"), null);
        ConvergeResult result = convergeWhenJobEndsDuringPresenceRead(() -> actuator.failWith(original));

        assertThat(result.failure()).containsSame(original);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(FAILED));
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
    }

    @Test void aBoundedJobThatCompletesDuringThePresenceReadIsNeverRestarted() {
        ConvergeResult result = convergeWhenJobEndsDuringPresenceRead(actuator::finishBoundedRun);

        assertThat(result.checkpoint().orElseThrow().stateJson()).isEqualTo(StateJson.of(COMPLETED));
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
    }

    private ConvergeResult convergeWhenJobEndsDuringPresenceRead(Runnable finishJob) {
        desired.save(new DesiredState("p1", RUNNING, REV));
        state.create("p1", StateJson.of(RUNNING), T0);
        var interleaving = new LifecycleActuator() {
            @Override public void start(String id) { actuator.start(id); }
            @Override public void pause(String id) { actuator.pause(id); }
            @Override public void resume(String id) { actuator.resume(id); }
            @Override public void stop(String id, boolean purge) { actuator.stop(id, purge); }
            @Override public Optional<Throwable> failure(String id) { return actuator.failure(id); }
            @Override public Optional<Throwable> lost(String id) { return actuator.lost(id); }
            @Override public boolean completed(String id) { return actuator.completed(id); }
            @Override public boolean isCarryingAJob(String id) {
                finishJob.run();
                return false;
            }
        };
        return new PipelineConverger(desired, state, interleaving, Clock.fixed(T0, ZoneOffset.UTC)).converge("p1");
    }

    @Test void aDurableRecoveryWithALostSubmissionResponseObservesTheSameSuccessor() {
        desired.save(new DesiredState("p1", RUNNING, REV));
        state.create("p1", StateJson.of(FAILED), T0);
        var submitted = new AtomicBoolean();
        var lostResponse = new TapstateException(new StubCode("test.submission-response-lost"), Map.of(), null);
        var recovery = new RebuildAdmission() {
            @Override public boolean durable() { return true; }
            @Override public boolean admits(String id) { return !submitted.get(); }
            @Override public boolean observingSuccessor(String id) { return submitted.get(); }
        };
        var nativeEngine = new LifecycleActuator() {
            @Override public void start(String id) {
                assertThat(submitted.compareAndSet(false, true)).as("native submission is issued once").isTrue();
                actuator.start(id);
                throw lostResponse;
            }
            @Override public boolean recoveredJobRunning(String id) { return submitted.get(); }
            @Override public boolean isCarryingAJob(String id) { return submitted.get(); }
            @Override public void pause(String id) { throw new AssertionError("unexpected pause"); }
            @Override public void resume(String id) { throw new AssertionError("unexpected resume"); }
            @Override public void stop(String id, boolean purge) { throw new AssertionError("unexpected stop"); }
            @Override public Optional<Throwable> failure(String id) { return Optional.empty(); }
            @Override public Optional<Throwable> lost(String id) { return Optional.empty(); }
        };
        var driver = new PipelineConverger(desired, state, nativeEngine, Clock.fixed(T0, ZoneOffset.UTC), recovery);
        var scope = new io.tapstate.spi.store.PipelineIntentScope("cluster", 1, "cache", "p1", 1);
        var intent = new io.tapstate.spi.store.PipelineIntentSnapshot(scope, 1, desired.read("p1").orElseThrow());
        var first = driver.convergeScoped(intent, state, nativeEngine, recovery, ignored -> {}, () -> true);
        assertThat(first.failure()).containsSame(lostResponse);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(FAILED));
        var next = driver.convergeScoped(intent, state, nativeEngine, recovery, ignored -> {}, () -> true);
        assertThat(next.checkpoint().orElseThrow().stateJson()).isEqualTo(StateJson.of(RUNNING));
        assertThat(actuator.calls()).containsExactly("start:p1");
    }

    @Test void aResumeCheckpointIsPublishedBeforeItsOriginalJobCanContinue() {
        var intent = pausedIntent();
        var resume = pendingResume(intent);
        actuator.resumeWith(resume, captured -> {
            var checkpoint = state.read("p1").orElseThrow();
            assertThat(checkpoint.epoch()).isEqualTo(resume.acceptedEpoch());
            assertThat(checkpoint.stateJson()).isEqualTo(StateJson.of(RUNNING));
            assertThat(state.pendingResume(checkpoint)).contains(captured);
            return LifecycleActuator.ResumeProgress.WAITING;
        });

        assertThat(convergeResume(intent, () -> true).status()).isEqualTo(RECOVERING);
        var accepted = state.read("p1").orElseThrow();
        actuator.resumeWith(resume, captured -> {
            assertThat(captured).isEqualTo(resume);
            return LifecycleActuator.ResumeProgress.PROVED;
        });

        assertThat(convergeResume(intent, () -> true).status()).isEqualTo(CONVERGED);
        assertThat(state.read("p1")).contains(accepted);
        assertThat(state.pendingResume(accepted)).isEmpty();
        assertThat(actuator.calls()).isEmpty();
    }

    @Test void aDifferentIntentCannotAcknowledgeTheOldResumeProof() {
        var intent = pausedIntent();
        var resume = pendingResume(intent);
        var current = new AtomicBoolean(true);
        actuator.resumeWith(resume, ignored -> {
            current.set(false);
            return LifecycleActuator.ResumeProgress.PROVED;
        });

        assertThat(convergeResume(intent, current::get).status()).isEqualTo(SUPERSEDED);
        assertThat(state.pendingResume(state.read("p1").orElseThrow())).contains(resume);
        assertThat(actuator.calls()).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = IoError.class, names = {"WORKLOAD_CLAIM_FENCED", "STORE_UNAVAILABLE", "PIPELINE_INTENT_FENCED"})
    void aTemporaryAuthorityFailureLeavesTheAcceptedResumeForTheCurrentOwner(IoError error) {
        var intent = pausedIntent();
        var resume = pendingResume(intent);
        actuator.resumeWith(resume, ignored -> { throw new TapstateException(error, Map.of(), null); });

        assertThat(convergeResume(intent, () -> true).status()).isEqualTo(RECOVERING);
        assertThat(state.pendingResume(state.read("p1").orElseThrow())).contains(resume);
        assertThat(actuator.calls()).isEmpty();
    }

    private PipelineIntentSnapshot pausedIntent() {
        state.create("p1", StateJson.of(PAUSED), T0);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "p1", 1);
        return new PipelineIntentSnapshot(scope, 2, new DesiredState("p1", RUNNING, REV));
    }

    private PendingPipelineResume pendingResume(PipelineIntentSnapshot intent) {
        var original = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "p1"),
                new WorkloadOwner("node", "boot"), 1, 1, 1);
        var cohort = List.of(new ClusterMembershipStore.NativeMember("node", "boot", "native", "host:5711"));
        return new PendingPipelineResume(state.read("p1").orElseThrow().epoch() + 1, intent.intentRevision(),
                intent.desired(), original, REV, 1, 100, 101, cohort, false, 0);
    }

    private ConvergeResult convergeResume(PipelineIntentSnapshot intent, java.util.function.BooleanSupplier current) {
        return converger.convergeScoped(intent, state, actuator, RebuildAdmission.never(), ignored -> {}, current);
    }

    @ParameterizedTest
    @CsvSource({"WAIT, RECOVERING", "REBUILD, CONVERGED"})
    void anAbsentDurableRunUsesTheRecoveryQueueBeforeTryingToStart(RebuildAdmission.Orphan orphan, ConvergeStatus expected) {
        var intent = new PipelineIntentSnapshot(new PipelineIntentScope("cluster", 1, "cache", "p1", 1),
                2, new DesiredState("p1", RUNNING, REV));
        state.create("p1", StateJson.of(RUNNING), T0);
        var checkpoint = state.read("p1").orElseThrow();
        actuator.carryingNothing();
        var recovery = new RebuildAdmission() {
            @Override public boolean durable() { return true; }
            @Override public boolean admits(String id) { return false; }
            @Override public Orphan orphan(String id, CheckpointDoc current) {
                assertThat(current).isEqualTo(checkpoint);
                return orphan;
            }
        };

        assertThat(converger.convergeScoped(intent, state, actuator, recovery, ignored -> {}, () -> true).status())
                .isEqualTo(expected);
        assertThat(actuator.calls()).isEqualTo(orphan == RebuildAdmission.Orphan.REBUILD ? List.of("start:p1") : List.of());
        assertThat(state.read("p1")).contains(checkpoint);
    }

    @ParameterizedTest
    @CsvSource({"PIPELINE_INTENT_FENCED, SUPERSEDED", "WORKLOAD_CLAIM_FENCED, RECOVERING", "STORE_UNAVAILABLE, RECOVERING"})
    void aRefusedDurableStartKeepsTheOriginalCheckpoint(IoError error, ConvergeStatus expected) {
        var intent = new PipelineIntentSnapshot(new PipelineIntentScope("cluster", 1, "cache", "p1", 1),
                2, new DesiredState("p1", RUNNING, REV));
        state.create("p1", StateJson.of(RUNNING), T0);
        var checkpoint = state.read("p1").orElseThrow();
        actuator.carryingNothing();
        actuator.refuseStartWith(new TapstateException(error, Map.of(), null));
        var recovery = new RebuildAdmission() {
            @Override public boolean durable() { return true; }
            @Override public boolean admits(String id) { return false; }
            @Override public Orphan orphan(String id, CheckpointDoc current) { return Orphan.REBUILD; }
        };

        assertThat(converger.convergeScoped(intent, state, actuator, recovery, ignored -> {}, () -> true).status())
                .isEqualTo(expected);
        assertThat(actuator.calls()).containsExactly("start:p1");
        assertThat(state.read("p1")).contains(checkpoint);
    }

    @Test void failureOfAnIssuedSuccessorKeepsTheCurrentFailedCheckpoint() {
        var intent = new PipelineIntentSnapshot(new PipelineIntentScope("cluster", 1, "cache", "p1", 1),
                2, new DesiredState("p1", RUNNING, REV));
        state.create("p1", StateJson.of(FAILED), T0);
        var checkpoint = state.read("p1").orElseThrow();
        var failure = new TapstateException(new StubCode("test.successor-failed"), Map.of(), null);
        actuator.failWith(failure);
        var recorded = new java.util.ArrayList<Throwable>();
        var recovery = new RebuildAdmission() {
            @Override public boolean durable() { return true; }
            @Override public boolean observingSuccessor(String id) { return true; }
            @Override public boolean admits(String id) { throw new AssertionError("successor already issued"); }
            @Override public void recordFailure(String id, Throwable cause) { recorded.add(cause); }
        };

        var result = converger.convergeScoped(intent, state, actuator, recovery, ignored -> {}, () -> true);

        assertThat(result.failure()).containsSame(failure);
        assertThat(recorded).containsExactly(failure);
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
        assertThat(state.read("p1")).contains(checkpoint);
    }

    @Test void sinkVerifiedBoundedCompletionStopsTheRunAndNeverRestartsIt() {
        desired.save(new DesiredState("p1",RUNNING,REV));converger.converge("p1");actuator.reset();
        converger.converge("p1");assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(RUNNING));
        actuator.completeLoad();converger.converge("p1");
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(COMPLETED));
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");actuator.reset();
        converger.converge("p1");assertThat(actuator.calls()).isEmpty();
        assertThat(desired.read("p1").orElseThrow().targetState()).isEqualTo(RUNNING);
    }

    @Test void initialBoundedCompletionKeepsItsDurableResultWhenCleanupNeedsRetry() {
        desired.save(new DesiredState("p1",RUNNING,REV));converger.converge("p1");actuator.completeLoad();
        var refused=new TapstateException(new StubCode("test.cleanup-refused"),Map.of(),null);
        actuator.refuseStopWith(refused);
        assertThatThrownBy(() -> converger.converge("p1")).isSameAs(refused);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(COMPLETED));
    }

    @Test void completedCheckpointFinishesInterruptedCleanupWithoutRestarting() {
        desired.save(new DesiredState("p1",RUNNING,REV));converger.converge("p1");actuator.reset();
        var running=state.read("p1").orElseThrow();
        actuator.finishBoundedRun();
        state.applySwap("p1",running.epoch(),StateJson.of(COMPLETED),T0);
        converger.converge("p1");converger.converge("p1");
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(COMPLETED));
    }

    @Test void boundedCompletionConcedesToAConcurrentStop() {
        desired.save(new DesiredState("p1",RUNNING,REV));converger.converge("p1");actuator.reset();actuator.completeLoad();
        state.onBeforeSwap(() -> {
            var current=state.read("p1").orElseThrow();
            state.applySwap("p1",current.epoch(),StateJson.of(STOPPED),T0);
        });
        assertThat(converger.converge("p1").status()).isEqualTo(SUPERSEDED);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(STOPPED));
        assertThat(actuator.calls()).isEmpty();
    }

    @Test
    @DisplayName("with no desired intent there is nothing to converge and no checkpoint is written")
    void noDesiredIsANoOp() {
        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(NOTHING_TO_DO);
        assertThat(state.read("p1")).isEmpty();
    }

    @Test
    void aSuccessfulBoundedRunCompletesOnceWithoutRestartingUnderRunningIntent() {
        converge(RUNNING);
        actuator.reset();
        actuator.finishBoundedRun();

        converger.converge("p1");
        converger.converge("p1");

        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(COMPLETED));
        assertThat(desired.read("p1").orElseThrow().targetState()).isEqualTo(RUNNING);
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
    }

    @Test
    void anExplicitStopAfterCompletionStillDrivesItsRetentionChoice() {
        for (boolean purge : List.of(false, true)) {
            String id = "completed-" + purge;
            state.create(id, StateJson.of(COMPLETED), T0);
            desired.save(new DesiredState(id, STOPPED, REV, purge));
            actuator.reset();

            converger.converge(id);

            assertThat(state.read(id).orElseThrow().stateJson()).isEqualTo(StateJson.of(STOPPED));
            assertThat(actuator.calls()).containsExactly("stop:" + id + (purge ? ":purge" : ":keep"));
        }
    }

    @Test
    void completionCannotConsumeAClearingRestartAcceptedDuringItsCompareAndSwap() {
        converge(RUNNING);
        actuator.finishBoundedRun();
        long oldEpoch = state.read("p1").orElseThrow().epoch();
        AtomicBoolean accepted = new AtomicBoolean();
        state.onBeforeSwap(() -> {
            if (accepted.compareAndSet(false, true)) {
                desired.save(new DesiredState("p1", RUNNING, REV, true, null, true, oldEpoch));
            }
        });

        converger.converge("p1");
        actuator.reset();
        converger.converge("p1");
        converger.converge("p1");
        assertThat(actuator.calls()).containsExactly("stop:p1:purge", "start:p1");
        actuator.finishBoundedRun();
        converger.converge("p1");
        converger.converge("p1");
        assertThat(actuator.calls()).containsExactly("stop:p1:purge", "start:p1", "stop:p1:keep");
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(COMPLETED));
    }

    @Test
    void anUnscopedStopAdmissionDoesNotConsumeAConcurrentRestart() {
        converge(RUNNING);
        long epoch = state.read("p1").orElseThrow().epoch();
        actuator.reset();
        desired.save(new DesiredState("p1", STOPPED, REV));
        AtomicBoolean accepted = new AtomicBoolean();
        state.onBeforeSwap(() -> {
            if (accepted.compareAndSet(false, true)) {
                desired.save(new DesiredState("p1", RUNNING, REV, true, null, true, epoch));
            }
        });

        assertThat(converger.converge("p1").status()).isEqualTo(SUPERSEDED);
        assertThat(state.read("p1").orElseThrow().epoch()).isEqualTo(epoch + 1);
        assertThat(actuator.calls()).isEmpty();

        var successor = new PipelineConverger(desired, state, actuator, Clock.fixed(T0, ZoneOffset.UTC));
        assertThat(successor.converge("p1").status()).isEqualTo(CONVERGED);
        assertThat(successor.converge("p1").status()).isEqualTo(CONVERGED);
        assertThat(actuator.calls()).containsExactly("stop:p1:purge", "start:p1");
        assertThat(state.read("p1").orElseThrow().epoch()).isEqualTo(epoch + 2);
    }

    @Test
    void anOldCleanupFailureCannotFailOrStopTheReplacement() {
        converge(RUNNING);
        actuator.reset();
        actuator.finishBoundedRun();
        actuator.onComplete = () -> {
            long completedEpoch = state.read("p1").orElseThrow().epoch();
            state.applySwap("p1", completedEpoch, StateJson.of(RUNNING), T0.plusSeconds(1));
            throw new TapstateException(new StubCode("test.cleanup-refused"), Map.of(), null);
        };

        assertThatThrownBy(() -> converger.converge("p1")).isInstanceOf(TapstateException.class);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(RUNNING));
        assertThat(actuator.calls()).isEmpty();
    }

    @Test
    void cleanupFailureCannotConsumeAStartAcceptedAfterCompletion() {
        converge(RUNNING);
        actuator.finishBoundedRun();
        actuator.onComplete = () -> {
            long completedEpoch = state.read("p1").orElseThrow().epoch();
            desired.save(new DesiredState("p1", RUNNING, REV, true, null, true, completedEpoch));
            throw new TapstateException(new StubCode("test.cleanup-refused"), Map.of(), null);
        };
        assertThatThrownBy(() -> converger.converge("p1")).isInstanceOf(TapstateException.class);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(COMPLETED));
        actuator.onComplete = () -> { };
        actuator.reset();

        converger.converge("p1");
        converger.converge("p1");
        assertThat(actuator.calls()).containsExactly("stop:p1:purge", "start:p1");
    }

    @Test
    void aCompletionThatLosesItsCheckpointRaceCannotStopTheReplacementRun() {
        converge(RUNNING);
        actuator.reset();
        actuator.finishBoundedRun();
        long oldEpoch = state.read("p1").orElseThrow().epoch();
        AtomicBoolean fired = new AtomicBoolean();
        state.onBeforeSwap(() -> {
            if (fired.compareAndSet(false, true)) {
                state.applySwap("p1", oldEpoch, StateJson.of(RUNNING), T0.plusSeconds(1));
            }
        });

        assertThat(converger.converge("p1").status()).isEqualTo(SUPERSEDED);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(RUNNING));
        assertThat(actuator.calls()).isEmpty();
    }

    @Test
    void anExplicitStartAfterCompletionRunsOnceAndCanCompleteAgain() {
        converge(RUNNING);
        actuator.finishBoundedRun();
        converger.converge("p1");
        long completedAt = state.read("p1").orElseThrow().epoch();
        desired.save(new DesiredState("p1", RUNNING, REV, false, null, true, completedAt));
        actuator.reset();

        converger.converge("p1");
        converger.converge("p1");
        assertThat(actuator.calls()).containsExactly("stop:p1:keep", "start:p1");
        actuator.finishBoundedRun();
        converger.converge("p1");
        converger.converge("p1");
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(COMPLETED));
        assertThat(actuator.calls()).containsExactly("stop:p1:keep", "start:p1", "stop:p1:keep");
    }

    @Test
    void aReplacementDriverFencesAnOldCompletionEvenWhenTheStateWasAlreadyRunning() {
        converge(RUNNING);
        actuator.reset();
        var fence = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster",
                        WorkloadClaimType.PIPELINE_ACTUATION, "p1"),
                new WorkloadOwner("node", "boot"), 1L, 1L, 1L);
        actuator.finishBoundedRun(fence);
        state.liveFence = fence;
        RecordingActuator replacement = new RecordingActuator();
        replacement.carryingNothing();
        PipelineConverger newDriver = new PipelineConverger(desired, state, replacement,
                Clock.fixed(T0, ZoneOffset.UTC));
        AtomicBoolean replaced = new AtomicBoolean();
        state.onBeforeSwap(() -> {
            if (replaced.compareAndSet(false, true)) {
                state.liveFence = new WorkloadClaimFence(
                        fence.key(), fence.owner(), 1L, 2L, 1L);
                newDriver.converge("p1");
            }
        });

        assertThat(converger.converge("p1").status()).isEqualTo(SUPERSEDED);
        assertThat(actuator.calls()).isEmpty();
        assertThat(replacement.calls()).containsExactly("start:p1");
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(RUNNING));
    }

    @Test
    @DisplayName("a first convergence seeds the checkpoint and drives it to the desired state")
    void firstConvergenceSeedsAndDrives() {
        desired.save(new DesiredState("p1", RUNNING, REV));

        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(CONVERGED);
        CheckpointDoc actual = state.read("p1").orElseThrow();
        assertThat(actual.stateJson()).isEqualTo(StateJson.of(RUNNING));
        assertThat(actual.epoch()).isEqualTo(1); // 0 = NEW seed, 1 = first transition
    }

    @Test
    @DisplayName("converging an already-converged pipeline writes nothing and leaves the epoch alone")
    void convergenceIsIdempotent() {
        desired.save(new DesiredState("p1", RUNNING, REV));
        converger.converge("p1");
        long epochAfterFirst = state.read("p1").orElseThrow().epoch();

        ConvergeResult again = converger.converge("p1");

        assertThat(again.status()).isEqualTo(CONVERGED);
        assertThat(state.read("p1").orElseThrow().epoch()).isEqualTo(epochAfterFirst);
    }

    @Test
    @DisplayName("the epoch advances strictly monotonically across a start/pause/resume/stop sequence")
    void epochIsMonotonicAcrossTheVerbSequence() {
        converge(RUNNING);
        converge(PAUSED);
        converge(RUNNING);
        converge(STOPPED);

        CheckpointDoc actual = state.read("p1").orElseThrow();
        assertThat(actual.stateJson()).isEqualTo(StateJson.of(STOPPED));
        assertThat(actual.epoch()).isEqualTo(5); // STOP admits teardown at 4 and completes at 5.
    }

    @Test
    @DisplayName("a fenced converger re-reads the fresh epoch and its retry wins; the epoch advances once per write")
    void artificialFailoverRebasesAndWins() {
        state.create("p1", StateJson.of(NEW), T0); // seed at epoch 0
        desired.save(new DesiredState("p1", RUNNING, REV));

        // A competing owner writes PAUSED at epoch 0 just before the converger's first swap, fencing it.
        AtomicBoolean fired = new AtomicBoolean(false);
        state.onBeforeSwap(() -> {
            if (fired.compareAndSet(false, true)) {
                state.applySwap("p1", 0L, StateJson.of(PAUSED), T0);
            }
        });

        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(CONVERGED);
        CheckpointDoc actual = state.read("p1").orElseThrow();
        assertThat(actual.stateJson()).isEqualTo(StateJson.of(RUNNING));
        assertThat(actual.epoch()).isEqualTo(2); // 0 seed -> 1 competitor(PAUSED) -> 2 converger(RUNNING)
        assertThat(state.swapAttempts()).isEqualTo(2); // one fenced, one applied
        // The rebased write it won was PAUSED -> RUNNING, so the actuation it drove is a resume.
        assertThat(actuator.calls()).containsExactly("resume:p1");
    }

    @Test
    @DisplayName("a fenced converger concedes without re-swapping when a competitor already reached its target")
    void fencedConvergerConcedesWhenACompetitorReachedTheTarget() {
        state.create("p1", StateJson.of(NEW), T0); // seed at epoch 0
        desired.save(new DesiredState("p1", RUNNING, REV));

        // A competitor writes the converger's OWN target (RUNNING) at epoch 0, just before its swap.
        AtomicBoolean fired = new AtomicBoolean(false);
        state.onBeforeSwap(() -> {
            if (fired.compareAndSet(false, true)) {
                state.applySwap("p1", 0L, StateJson.of(RUNNING), T0);
            }
        });

        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(CONVERGED);
        CheckpointDoc actual = state.read("p1").orElseThrow();
        assertThat(actual.stateJson()).isEqualTo(StateJson.of(RUNNING));
        assertThat(actual.epoch()).isEqualTo(1); // the competitor's write; the converger did not bump it again
        assertThat(state.swapAttempts()).isEqualTo(1); // one fenced attempt, then it conceded — no redundant re-swap
        // It conceded the transition, so it must not drive the job side: actuation fires only on a won CAS.
        assertThat(actuator.calls()).isEmpty();
    }

    @Test
    @DisplayName("a relentlessly fenced converger gives up after a bounded number of retries rather than spinning")
    void boundedRetriesGiveUpWhenPersistentlyFenced() {
        state.create("p1", StateJson.of(NEW), T0);
        desired.save(new DesiredState("p1", RUNNING, REV));

        // A competitor bumps the epoch before every converger swap, so the converger is always stale.
        state.onBeforeSwap(() -> {
            long current = state.read("p1").orElseThrow().epoch();
            state.applySwap("p1", current, StateJson.of(PAUSED), T0);
        });

        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(SUPERSEDED);
        assertThat(state.swapAttempts()).isEqualTo(PipelineConverger.MAX_CAS_ATTEMPTS);
        // It never won a swap, so it never actuated: no job side is driven for a superseded pass.
        assertThat(actuator.calls()).isEmpty();
    }

    @Test
    @DisplayName("a dead job is not recorded as failed over a stop another writer has already landed")
    void failedIsNotDrivenOverACompetingStop() {
        // Two writers of one pipeline's actual state is what a handover looks like from in here: the
        // member letting go of it is mid-pass while the member taking it over is already driving. This
        // pass has read a dead job and concluded FAILED; by the time it writes, the pipeline has been
        // stopped. Recording FAILED anyway states something nobody found -- and actuates a second stop
        // for it -- before the next pass undoes it, which is a tick of a pipeline reading failed that no
        // reader can tell from one that did.
        state.create("p1", StateJson.of(RUNNING), T0);
        desired.save(new DesiredState("p1", RUNNING, REV));
        actuator.failWith(new IllegalStateException("the job died"));
        AtomicBoolean fired = new AtomicBoolean(false);
        state.onBeforeSwap(() -> {
            if (fired.compareAndSet(false, true)) {
                state.applySwap("p1", 0L, StateJson.of(STOPPED), T0);
            }
        });

        converger.converge("p1");

        assertThat(state.read("p1").orElseThrow().stateJson())
                .as("nobody failed this pipeline; it was stopped").isEqualTo(StateJson.of(STOPPED));
        assertThat(actuator.calls())
                .as("and the stop the other writer drove is not driven a second time").isEmpty();
    }

    @Test
    @DisplayName("a run that reached the end of its source is not started again by the next pass")
    void completedIsNotDraggedBackTowardARunningIntent() {
        // Nobody writes an intent to say a bounded run has finished -- the desired state still says
        // RUNNING, because that is what was asked for and it was carried out. So the pass that follows
        // the completion is looking at a terminal actual state under a live intent, and driving it would
        // start the whole run again, on that tick and on every tick after it.
        desired.save(new DesiredState("p1", RUNNING, REV));
        converger.converge("p1");
        converger.markCompleted("p1");
        actuator.reset();

        converger.converge("p1");

        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(COMPLETED));
        assertThat(actuator.calls()).as("a completed run is over; it is not re-run").isEmpty();
    }

    @Test
    @DisplayName("markCompleted drives a running pipeline to the terminal COMPLETED state")
    void markCompletedDrivesToCompleted() {
        converge(RUNNING); // actual now RUNNING

        ConvergeResult result = converger.markCompleted("p1");

        assertThat(result.status()).isEqualTo(CONVERGED);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(COMPLETED));
    }

    @Test
    @DisplayName("markCompleted on a pipeline that has never run is a no-op")
    void markCompletedWithoutACheckpointIsANoOp() {
        ConvergeResult result = converger.markCompleted("p1");

        assertThat(result.status()).isEqualTo(NOTHING_TO_DO);
        assertThat(state.read("p1")).isEmpty();
    }

    @Test
    @DisplayName("driving a fresh pipeline to RUNNING starts its data-plane job")
    void startingActuatesStart() {
        desired.save(new DesiredState("p1", RUNNING, REV));

        converger.converge("p1");

        assertThat(actuator.calls()).containsExactly("start:p1");
    }

    @Test
    @DisplayName("a failed run the admission allows is replaced; the state is recorded failed first")
    void anAdmittedFailedRunIsRebuiltRatherThanLeftFailed() {
        RecordingAdmission admission = new RecordingAdmission();
        PipelineConverger rebuilding = new PipelineConverger(
                desired, state, actuator, Clock.fixed(T0, ZoneOffset.UTC), admission);
        converge(RUNNING);
        actuator.failWith(new IllegalStateException("its member left"));
        rebuilding.converge("p1");
        assertThat(StateJson.parse(state.read("p1").orElseThrow().stateJson()))
                .as("the death is recorded and publishable before anything is decided about replacing it")
                .isEqualTo(FAILED);
        assertThat(admission.recorded())
                .as("the failure context is recorded on the pass that first writes FAILED")
                .containsExactly("p1");
        actuator.reset();

        admission.answer(true);
        ConvergeResult rebuilt = rebuilding.converge("p1");

        assertThat(actuator.calls())
                .as("the dead run is ended and a fresh one begun -- one stop, one start, nothing repeated")
                .containsExactly("stop:p1:keep", "start:p1");
        assertThat(rebuilt.status()).isEqualTo(CONVERGED);
        assertThat(StateJson.parse(state.read("p1").orElseThrow().stateJson())).isEqualTo(RUNNING);
        assertThat(admission.asked())
                .as("asked once, on the pass that found it failed -- not on the pass that failed it")
                .containsExactly("p1");
    }

    @Test
    @DisplayName("a failed run the admission refuses stays failed and is not re-driven every tick")
    void aRefusedFailedRunStaysFailed() {
        RecordingAdmission admission = new RecordingAdmission();
        PipelineConverger rebuilding = new PipelineConverger(
                desired, state, actuator, Clock.fixed(T0, ZoneOffset.UTC), admission);
        converge(RUNNING);
        actuator.failWith(new IllegalStateException("the connector gave up"));
        rebuilding.converge("p1");
        actuator.reset();

        rebuilding.converge("p1");
        rebuilding.converge("p1");

        assertThat(actuator.calls())
                .as("nothing is actuated for a death this loop is not allowed to answer")
                .isEmpty();
        assertThat(StateJson.parse(state.read("p1").orElseThrow().stateJson())).isEqualTo(FAILED);
    }

    @Test
    @DisplayName("a start that threw is driven again next pass, not left as RUNNING over no job")
    void aStartThatThrewOnOnePassIsDrivenAgainOnTheNext() {
        desired.save(new DesiredState("p1", RUNNING, REV));
        actuator.carryingNothing();
        actuator.refuseStartWith(new IllegalStateException("the engine could not submit this job"));

        assertThatThrownBy(() -> converger.converge("p1"))
                .as("an uncoded throw from the job side is a defect of this process, not a state of "
                        + "this pipeline, so it is not laundered into FAILED")
                .isInstanceOf(IllegalStateException.class);
        assertThat(StateJson.parse(state.read("p1").orElseThrow().stateJson()))
                .as("the state is recorded before the job side is driven, which is where the drift starts")
                .isEqualTo(RUNNING);

        actuator.reset();
        actuator.stopRefusingStart();
        ConvergeResult second = converger.converge("p1");

        assertThat(actuator.calls())
                .as("the next pass reads RUNNING with nothing carrying it and puts a job behind it, "
                        + "rather than reading the matching state as converged and actuating nothing")
                .containsExactly("start:p1");
        assertThat(second.status()).isEqualTo(CONVERGED);
        assertThat(actuator.isCarryingAJob("p1")).isTrue();
    }

    @Test
    @DisplayName("pausing a running pipeline suspends its job, and resuming it resumes the job")
    void pauseThenResumeActuatesSuspendThenResume() {
        converge(RUNNING);
        converge(PAUSED);
        converge(RUNNING);

        assertThat(actuator.calls()).containsExactly("start:p1", "pause:p1", "resume:p1");
    }

    @Test
    @DisplayName("stopping a pipeline cancels its job")
    void stoppingActuatesStop() {
        converge(RUNNING);
        converge(STOPPED);

        assertThat(actuator.calls()).containsExactly("start:p1", "stop:p1:keep");
    }

    @Test
    void aStopKeepsTheActualCheckpointRunningUntilItsActuatorCompletes() {
        converge(RUNNING);
        long runningEpoch = state.read("p1").orElseThrow().epoch();
        desired.save(new DesiredState("p1", STOPPED, REV));
        actuator.reset();
        var observingStop = new LifecycleActuator() {
            @Override public void start(String id) { actuator.start(id); }
            @Override public void pause(String id) { actuator.pause(id); }
            @Override public void resume(String id) { actuator.resume(id); }
            @Override public Optional<Throwable> failure(String id) { return actuator.failure(id); }
            @Override public Optional<Throwable> lost(String id) { return actuator.lost(id); }
            @Override public boolean isCarryingAJob(String id) { return actuator.isCarryingAJob(id); }

            @Override public void stop(String id, boolean purge) {
                var duringStop = state.read(id).orElseThrow();
                assertThat(duringStop.epoch()).as("checkpoint fence before teardown").isGreaterThan(runningEpoch);
                assertThat(StateJson.parse(duringStop.stateJson()))
                        .as("actual checkpoint before teardown completes").isEqualTo(RUNNING);
                actuator.stop(id, purge);
            }
        };
        var stoppingConverger = new PipelineConverger(desired, state, observingStop, Clock.fixed(T0, ZoneOffset.UTC));

        assertThat(stoppingConverger.converge("p1").status()).isEqualTo(CONVERGED);
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
        assertThat(StateJson.parse(state.read("p1").orElseThrow().stateJson())).isEqualTo(STOPPED);
    }

    @Test
    void aFalseStopWaitKeepsTheCheckpointRunningAndTheNextPassCanFinish() {
        converge(RUNNING);
        long runningEpoch = state.read("p1").orElseThrow().epoch();
        var intent = new DesiredState("p1", STOPPED, REV);
        desired.save(intent);
        var attempts = new AtomicInteger();
        var waiting = new LifecycleActuator() {
            @Override public void start(String id) { throw new AssertionError("unexpected start"); }
            @Override public void pause(String id) { throw new AssertionError("unexpected pause"); }
            @Override public void resume(String id) { throw new AssertionError("unexpected resume"); }
            @Override public void stop(String id, boolean purge) { throw new AssertionError("unbounded stop"); }
            @Override public Optional<Throwable> failure(String id) { return Optional.empty(); }
            @Override public Optional<Throwable> lost(String id) { return Optional.empty(); }
            @Override public boolean isCarryingAJob(String id) { return attempts.get() < 2; }
            @Override public boolean closeForStop(String id, boolean purge) {
                int attempt = attempts.incrementAndGet();
                var admitted = state.read(id).orElseThrow();
                assertThat(admitted.epoch()).as("one admission CAS per attempt").isEqualTo(runningEpoch + attempt);
                assertThat(admitted.stateJson()).isEqualTo(StateJson.of(RUNNING));
                return attempt == 2;
            }
        };
        var stopping = new PipelineConverger(desired, state, waiting, Clock.fixed(T0, ZoneOffset.UTC));

        var pending = stopping.converge("p1");
        var afterTimeout = state.read("p1").orElseThrow();
        assertThat(pending.status()).isEqualTo(ConvergeStatus.STOP_PENDING);
        assertThat(pending.checkpoint()).contains(afterTimeout);
        assertThat(afterTimeout.stateJson()).isEqualTo(StateJson.of(RUNNING));
        assertThat(afterTimeout.epoch()).isEqualTo(runningEpoch + 1);

        var completed = stopping.converge("p1");
        var afterCompletion = state.read("p1").orElseThrow();
        assertThat(completed.status()).isEqualTo(CONVERGED);
        assertThat(completed.checkpoint()).contains(afterCompletion);
        assertThat(afterCompletion.stateJson()).isEqualTo(StateJson.of(STOPPED));
        assertThat(attempts.get()).isEqualTo(2);
        assertThat(afterCompletion.epoch()).as("two admissions and one completion CAS").isEqualTo(runningEpoch + 3);
        assertThat(desired.read("p1")).contains(intent);
    }

    @Test
    @DisplayName("a re-dig — stop then start — cancels the job then submits a fresh one")
    void rewindActuatesStopThenStart() {
        converge(RUNNING);
        converge(STOPPED);
        converge(RUNNING);

        assertThat(actuator.calls()).containsExactly("start:p1", "stop:p1:keep", "start:p1");
    }

    @Test
    @DisplayName("a converge pass that changes no state actuates nothing")
    void idempotentConvergeActuatesNothing() {
        converge(RUNNING);
        actuator.reset();

        converger.converge("p1"); // already RUNNING: no transition, no actuation

        assertThat(actuator.calls()).isEmpty();
    }

    @Test
    @DisplayName("marking a pipeline completed stops its job")
    void markCompletedActuatesStop() {
        converge(RUNNING);
        actuator.reset();

        converger.markCompleted("p1");

        // :keep, and that is the assertion. A source running out is not somebody asking for the
        // pipeline's progress to be thrown away, and the completed pipeline is startable again.
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
    }

    @Test
    @DisplayName("a start refused with a coded reason converges to FAILED and carries that reason")
    void aCodedRefusalToStartConvergesToFailed() {
        // A job that never started is not the same event as a job that died, and it used to be handled
        // as no event at all: the throw escaped the pass, so nothing was published, and the pipeline sat
        // at the last state anyone had observed while the loop retried it every tick. Observed against a
        // real unreachable store, where the diagnosis existed and reached only the server log.
        TapstateException refusal = new TapstateException(
                new StubCode("actuation.view-store-unreachable"), Map.of("store", "views"), null);
        actuator.refuseStartWith(refusal);
        desired.save(new DesiredState("p1", RUNNING, REV));

        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(ConvergeStatus.FAILED);
        // The cause has to travel, not just the status: what the publisher renders as the observation's
        // coded failure is this object, so a pass that reported FAILED with nothing attached would leave
        // the read face saying the pipeline is broken and not saying why -- which is the whole defect.
        assertThat(result.failure()).contains(refusal);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(FAILED));
    }

    @Test
    @DisplayName("a start that throws an uncoded fault is left to escape, not laundered into FAILED")
    void anUncodedFaultStillEscapes() {
        // Coded refusals are conditions an operator acts on; an uncoded throw is a defect in this
        // process, and recording it as the pipeline's own failure would file a bug report under the
        // user's name. It keeps crashing the pass, which is what makes it visible as a bug.
        actuator.refuseStartWith(new IllegalStateException("a bug in the builder"));
        desired.save(new DesiredState("p1", RUNNING, REV));

        assertThatThrownBy(() -> converger.converge("p1"))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("a running pipeline whose job has died converges to FAILED, carries the cause, and stops it")
    void aDeadJobConvergesToFailed() {
        converge(RUNNING); // actual now RUNNING
        actuator.reset();
        RuntimeException cause = new RuntimeException("sink write failed");
        actuator.failWith(cause);

        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(ConvergeStatus.FAILED);
        assertThat(result.failure()).contains(cause);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(FAILED));
        // The dead job's capture is torn down: driving to FAILED actuates a stop over it -- and with
        // :keep, so the position it died at is still there for the run that recovers from this.
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
    }

    /**
     * A process that comes up to a checkpoint saying RUNNING has to put a job behind it. This is the
     * restart case, and every signal the loop had before this one reads healthy in it: the desired
     * intent says RUNNING, the recorded state already says RUNNING, and nothing has failed - because
     * from this process's point of view nothing has happened at all. It never ran the job, so it has no
     * failure to report about one.
     *
     * <p>What it costs to miss: the loop converges, the read faces answer RUNNING with no errors, and
     * no job reads the source or writes a sink. The pipeline is stopped in every way except the one a
     * user or an operator can see. Measured in an end-to-end restart, where the second process
     * published observations for three minutes over a data plane that never started.
     */
    @Test
    @DisplayName("a process that comes up to a RUNNING checkpoint with no job behind it starts one")
    void aRunningCheckpointWithNoJobBehindItIsActuated() {
        converge(RUNNING); // a previous process left the checkpoint at RUNNING
        actuator.reset();
        actuator.carryingNothing(); // this process has never run it: no job, and no failure to report

        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(CONVERGED);
        assertThat(state.read("p1").orElseThrow().stateJson())
                .as("the pipeline is still meant to be running, so its recorded state does not move")
                .isEqualTo(StateJson.of(RUNNING));
        assertThat(actuator.calls())
                .as("a job has to be put behind the checkpoint, or nothing is carrying this pipeline")
                .containsExactly("start:p1");
    }

    /**
     * The restart road reaches the same refusal as the CAS road, and it used to escape here. A store
     * that is unreachable when a process comes up is exactly the condition this refusal exists for --
     * the previous process left a RUNNING checkpoint, this one cannot put a job behind it, and the
     * pipeline is not going to run. Letting the throw out leaves the checkpoint saying RUNNING while
     * the loop retries every tick, which is the same state the coded refusal was introduced to remove
     * on the other road: the read face says healthy and the reason lives in the server log alone.
     */
    @Test
    @DisplayName("a restart whose start is refused with a coded reason converges to FAILED, not RUNNING")
    void aCodedRefusalOnTheRestartRoadConvergesToFailed() {
        converge(RUNNING); // a previous process left the checkpoint at RUNNING
        actuator.carryingNothing(); // and this process has no job behind it
        TapstateException refusal = new TapstateException(
                new StubCode("actuation.view-store-unreachable"), Map.of("store", "views"), null);
        actuator.refuseStartWith(refusal);

        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(ConvergeStatus.FAILED);
        assertThat(result.failure()).contains(refusal);
        // The recorded state is the half that matters most here: a checkpoint left at RUNNING is what
        // makes every read face keep answering healthy over a data plane that does not exist.
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(FAILED));
    }

    /**
     * An uncoded throw on the restart road stays a defect, same as on the other one. Recording it as
     * the pipeline's failure would file a bug in this process under the user's name.
     */
    @Test
    @DisplayName("an uncoded fault on the restart road still escapes")
    void anUncodedFaultOnTheRestartRoadStillEscapes() {
        converge(RUNNING);
        actuator.carryingNothing();
        actuator.refuseStartWith(new IllegalStateException("a bug in the builder"));

        assertThatThrownBy(() -> converger.converge("p1"))
                .isInstanceOf(IllegalStateException.class);
    }

    /**
     * And the tick after that one does not submit a second time. The guard is "no job is carrying it",
     * not "this process did not start it": once one is, the loop has nothing left to do, or every tick
     * would re-submit for the life of the pipeline.
     */
    @Test
    @DisplayName("once a job is carrying it again, later ticks actuate nothing")
    void aRestartedJobIsNotSubmittedOnEveryTick() {
        converge(RUNNING);
        actuator.carryingNothing();
        converger.converge("p1"); // puts a job behind it
        actuator.reset();

        ConvergeResult again = converger.converge("p1");

        assertThat(again.status()).isEqualTo(CONVERGED);
        assertThat(actuator.calls()).isEmpty();
    }

    @Test
    @DisplayName("a failed pipeline is not re-driven toward a still-RUNNING target, so a dead job is not restarted")
    void aFailedPipelineIsNotRestarted() {
        converge(RUNNING);
        actuator.failWith(new RuntimeException("sink write failed"));
        converger.converge("p1"); // drives to FAILED
        actuator.reset();

        ConvergeResult again = converger.converge("p1"); // desired still RUNNING, job still failed

        assertThat(again.status()).isEqualTo(CONVERGED);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(FAILED));
        assertThat(actuator.calls()).isEmpty(); // no restart of the dead job on every tick
    }

    /**
     * A paused pipeline's job is held on the data plane, and goes with it. Nothing is left for a resume to
     * continue, so reading PAUSED from then on would be answering for a job that no longer exists.
     */
    @Test
    @DisplayName("a paused pipeline whose job was lost with the data plane converges to FAILED, carries the cause, and stops it")
    void aPausedPipelineWhoseJobWasLostConvergesToFailed() {
        converge(RUNNING);
        converge(PAUSED);
        actuator.reset();
        RuntimeException cause = new RuntimeException("the engine ran out of memory and shut down");
        actuator.loseWith(cause);

        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(ConvergeStatus.FAILED);
        assertThat(result.failure()).contains(cause);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(FAILED));
        // With :keep, as for a running job that died: nobody asked for its position to be thrown away.
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
    }

    /**
     * Its intent still says PAUSED. Driving toward it again would ask every tick to hold a job that is gone,
     * be refused, and fail the pipeline again, writing its state twice a tick and replacing the cause it
     * failed with by whatever that refusal says.
     */
    @Test
    @DisplayName("a failed pipeline is not re-driven toward a still-PAUSED target either")
    void aFailedPipelineIsNotReDrivenTowardAPausedTarget() {
        converge(RUNNING);
        converge(PAUSED);
        actuator.loseWith(new RuntimeException("the engine ran out of memory and shut down"));
        converger.converge("p1"); // drives to FAILED
        long failedAt = state.read("p1").orElseThrow().epoch();
        actuator.reset();

        ConvergeResult again = converger.converge("p1"); // desired still PAUSED

        assertThat(again.status()).isEqualTo(CONVERGED);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(FAILED));
        assertThat(state.read("p1").orElseThrow().epoch()).isEqualTo(failedAt);
        assertThat(actuator.calls()).isEmpty();
    }

    /**
     * Only losing the held job fails a paused pipeline. What {@code failure} reports, a capture that died
     * behind the held job among it, is still found once the pipeline is meant to run again.
     */
    @Test
    @DisplayName("a paused pipeline is not failed over what failure() reports while its job is still held")
    void aPausedPipelineIsNotFailedOverAFailureWhileItsJobIsHeld() {
        converge(RUNNING);
        converge(PAUSED);
        actuator.reset();
        actuator.failWith(new RuntimeException("cdc tail died"));

        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(CONVERGED);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(PAUSED));
        assertThat(actuator.calls()).isEmpty();
    }

    @Test
    @DisplayName("stopping a failed pipeline clears it to STOPPED so a fresh start can run it again")
    void stoppingAFailedPipelineRecoversIt() {
        converge(RUNNING);
        actuator.failWith(new RuntimeException("sink write failed"));
        converger.converge("p1"); // drives to FAILED
        actuator.reset();

        converge(STOPPED); // user stop: desired -> STOPPED

        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(STOPPED));
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
    }

    @Test
    @DisplayName("a stop that asked to clear the pipeline's state drives the stop with that answer")
    void aStopAskedToPurgeDrivesItThrough() {
        converge(RUNNING);
        actuator.reset();

        convergeStopping(true);

        assertThat(actuator.calls()).containsExactly("stop:p1:purge");
    }

    @Test
    @DisplayName("what the user asked reaches the actuator, and nothing else decides it")
    void aStopAskedToKeepDrivesTheKeepingAnswer() {
        converge(RUNNING);
        actuator.reset();

        convergeStopping(false);

        // The pair is the point. Both land the pipeline in STOPPED and both actuate a stop, so a case
        // asserting one alone would pass over an actuator that ignored the answer and always did one.
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
    }

    @Test
    @DisplayName("a job dying under a stop that asked to clear does not carry that answer into the failure")
    void aDeadJobIsDrivenToFailedWithoutPurgingWhateverTheLastIntentSaid() {
        converge(RUNNING);
        // The intent now says RUNNING with nothing to purge, but a stop-with-purge earlier in this
        // pipeline's life must not leak into the converge-side transition below.
        desired.save(new DesiredState("p1", RUNNING, REV, true));
        actuator.reset();
        actuator.failWith(new RuntimeException("sink write failed"));

        converger.converge("p1");

        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(FAILED));
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
    }

    /**
     * An intent asking to be re-assembled tears the held job down and submits a fresh one, in one pass.
     *
     * <p>Both halves here rather than as two intents: this side reads the latest intent rather than
     * consuming every one written, so a stop written and immediately overwritten by a start is never
     * observed at all -- neither half would happen, and the pipeline would carry on with the assembly it
     * already had while the store said otherwise.
     */
    @Test
    @DisplayName("an intent that asks to be re-assembled stops the held job and starts a fresh one")
    void reassemblingFromPausedStopsThenStarts() {
        converge(RUNNING);
        converge(PAUSED);
        actuator.reset();

        desired.save(new DesiredState("p1", RUNNING, "rev-2", false, "assembly-1", true));
        converger.converge("p1");

        assertThat(actuator.calls()).containsExactly("stop:p1:keep", "start:p1");
    }

    /**
     * And it keeps everything the pipeline has. Clearing would be the opposite of what was asked for: the
     * point of re-assembling rather than re-reading is to carry on from the recorded position. A `:purge`
     * here would look like success and silently make the next run read the whole source again.
     */
    @Test
    @DisplayName("re-assembling never clears what the pipeline has")
    void reassemblingKeepsThePosition() {
        converge(RUNNING);
        converge(PAUSED);
        actuator.reset();

        desired.save(new DesiredState("p1", RUNNING, "rev-2", false, "assembly-1", true));
        converger.converge("p1");

        assertThat(actuator.calls()).doesNotContain("stop:p1:purge");
    }

    @Test
    void anOwedRerunClearsBeforeStartingWhenThePreviousJobIsAbsent() {
        converge(RUNNING);
        long epoch = state.read("p1").orElseThrow().epoch();
        desired.save(new DesiredState("p1", RUNNING, REV, true, null, true, epoch));
        actuator.carryingNothing();
        actuator.reset();

        converger.converge("p1");

        assertThat(actuator.calls()).containsExactly("stop:p1:purge", "start:p1");
        assertThat(state.read("p1").orElseThrow().epoch()).isEqualTo(epoch + 1);
        actuator.reset();
        converger.converge("p1");
        assertThat(actuator.calls()).as("the accepted rerun is carried out once").isEmpty();
    }

    @Test
    void anOwedRestartThatKeepsStateReplacesThePreviousFailedRun() {
        converge(RUNNING);
        long epoch = state.read("p1").orElseThrow().epoch();
        desired.save(new DesiredState("p1", RUNNING, REV, false, null, true, epoch));
        actuator.failWith(new TapstateException(
                LifecycleError.PIPELINE_NOT_RUNNABLE, Map.of("pipeline", "p1"), null));
        actuator.reset();

        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(CONVERGED);
        assertThat(result.failure()).isEmpty();
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(RUNNING));
        assertThat(actuator.calls()).containsExactly("stop:p1:keep", "start:p1");
    }

    @Test
    void aFailureAfterTheAcceptedRestartIsCarriedOutStillFailsTheNewRun() {
        converge(RUNNING);
        long epoch = state.read("p1").orElseThrow().epoch();
        desired.save(new DesiredState("p1", RUNNING, REV, true, null, true, epoch));
        converger.converge("p1");
        TapstateException cause = new TapstateException(
                LifecycleError.PIPELINE_NOT_RUNNABLE, Map.of("pipeline", "p1"), null);
        actuator.failWith(cause);
        actuator.reset();

        ConvergeResult result = converger.converge("p1");

        assertThat(result.status()).isEqualTo(ConvergeStatus.FAILED);
        assertThat(result.failure()).contains(cause);
        assertThat(state.read("p1").orElseThrow().stateJson()).isEqualTo(StateJson.of(FAILED));
        assertThat(actuator.calls()).containsExactly("stop:p1:keep");
        actuator.reset();
        converger.converge("p1");
        assertThat(actuator.calls()).as("a spent restart cannot restart a new failure on every tick").isEmpty();
    }

    /** Without it, a resume is still a resume -- the held job is continued, not rebuilt. */
    @Test
    @DisplayName("an ordinary resume still continues the held job rather than rebuilding it")
    void anOrdinaryResumeStillResumes() {
        converge(RUNNING);
        converge(PAUSED);
        actuator.reset();

        converge(RUNNING);

        assertThat(actuator.calls()).containsExactly("resume:p1");
    }

    private void converge(io.tapstate.core.lifecycle.PipelineState target) {
        desired.save(new DesiredState("p1", target, REV));
        converger.converge("p1");
    }

    private void convergeStopping(boolean purgeState) {
        desired.save(new DesiredState("p1", STOPPED, REV, purgeState));
        converger.converge("p1");
    }
    /** A code whose only job is to carry a name: this test is about the path, not the catalog. */
    private record StubCode(String code) implements TapstateErrorCode {

        @Override
        public Severity severity() {
            return Severity.ERROR;
        }

        @Override
        public Set<String> placeholders() {
            return Set.of("store");
        }
    }

    /** An admission a test drives, recording what it was asked about so the loop's own half is visible. */
    private static final class RecordingAdmission implements RebuildAdmission {

        private final java.util.List<String> asked = new java.util.ArrayList<>();
        private final java.util.List<String> recorded = new java.util.ArrayList<>();
        private boolean answer;

        @Override
        public void recordFailure(String pipelineId) {
            recorded.add(pipelineId);
        }

        @Override
        public boolean admits(String pipelineId) {
            asked.add(pipelineId);
            return answer;
        }

        void answer(boolean admits) {
            this.answer = admits;
        }

        java.util.List<String> asked() {
            return java.util.List.copyOf(asked);
        }

        java.util.List<String> recorded() {
            return java.util.List.copyOf(recorded);
        }
    }
}
