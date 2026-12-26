package io.tapstate.runtime.scheduler;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.*;
import io.tapstate.spi.store.StopReservation.StopPermit;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

class DurableStopTest {
    private static final Instant NOW = Instant.parse("2026-11-18T12:00:00Z");
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
    private static final String ID = SCOPE.pipelineId();
    private static final WorkloadClaimFence CLAIM = new WorkloadClaimFence(
            new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, ID),
            new WorkloadOwner("node", "boot"), 1, 1, 1);
    private static final StopReservation.Subject ORIGINAL = new StopReservation.Subject(12L, SCOPE, CLAIM);

    private final List<String> calls = new ArrayList<>();
    private final Cache cache = new Cache();
    private final Config config = new Config();
    private final Runtime runtime = new Runtime();
    private final PipelineConverger converger = new PipelineConverger(new InMemoryDesiredStore(), cache, runtime,
            Clock.fixed(NOW, ZoneOffset.UTC));

    @Test
    void aTimedOutCloseReusesItsReservationAndCommitsBeforeReleasingConfig() {
        runtime.ready = false;
        var stop = intent(PipelineState.STOPPED);

        assertThat(converge(stop).status()).isEqualTo(ConvergeStatus.STOP_PENDING);
        var held = cache.retained;
        assertThat(held.subject()).isEqualTo(ORIGINAL);
        assertThat(cache.checkpoint).isEqualTo(checkpoint(PipelineState.RUNNING, 4));
        assertThat(config.permit).isNull();
        assertThat(calls).containsExactly("reserve", "bind", "close");

        calls.clear();
        runtime.ready = true;
        assertThat(converge(stop).status()).isEqualTo(ConvergeStatus.CONVERGED);
        assertThat(calls).containsExactly("bind", "close", "acquire", "complete", "release", "retire");
        assertThat(runtime.subject).isEqualTo(held.subject());
        assertThat(cache.checkpoint).isEqualTo(checkpoint(PipelineState.STOPPED, 5));
        assertThat(cache.retained).isNull();
        assertThat(config.permit).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRecoveredPermitCompletesOrReplaysCacheWithoutClosingTheOriginalAgain(boolean alreadyCommitted) {
        retain(2, alreadyCommitted);
        config.permit = cache.retained.permit();
        runtime.binding = () -> { throw new IllegalStateException("original engine is unavailable"); };

        assertThat(converge(intent(PipelineState.STOPPED)).status()).isEqualTo(ConvergeStatus.CONVERGED);

        assertThat(calls).containsExactly("complete", "release", "retire");
        assertThat(cache.checkpoint).isEqualTo(checkpoint(PipelineState.STOPPED, 5));
        assertThat(config.permit).isNull();
    }

    @Test
    void aMismatchedPermitIsFencedAndReleasedWithoutTouchingTheReplacement() {
        retain(2, false);
        var replacement = cache.retained;
        config.permit = permit(2);

        assertThat(converge(intent(PipelineState.STOPPED)).status()).isEqualTo(ConvergeStatus.SUPERSEDED);

        assertThat(calls).containsExactly("complete", "release");
        assertThat(cache.retained).isEqualTo(replacement);
        assertThat(cache.checkpoint).isEqualTo(checkpoint(PipelineState.RUNNING, 4));
        assertThat(config.permit).isNull();
    }

    @Test
    void aRefusedCloseReportsTheFailureAndRetainsTheOriginalReservationForRetry() {
        var stop = intent(PipelineState.STOPPED);
        var refusal = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
        runtime.closing = () -> { throw refusal; };

        var failed = converge(stop);

        assertThat(failed.status()).isEqualTo(ConvergeStatus.STOP_PENDING);
        assertThat(failed.failure()).contains(refusal);
        assertThat(failed.checkpoint()).contains(checkpoint(PipelineState.RUNNING, 4));
        assertThat(cache.retained.completed()).isFalse();
        assertThat(config.permit).isNull();
        assertThat(calls).containsExactly("reserve", "bind", "close");

        calls.clear();
        runtime.closing = () -> {};
        assertThat(converge(stop).status()).isEqualTo(ConvergeStatus.CONVERGED);
        assertThat(calls).containsExactly("bind", "close", "acquire", "complete", "release", "retire");
    }

    @Test
    void aStartAcceptedDuringClosePreventsTheOldStopFromPublishingCompletion() {
        runtime.closing = () -> config.authorize = false;

        assertThat(converge(intent(PipelineState.STOPPED)).status()).isEqualTo(ConvergeStatus.SUPERSEDED);

        assertThat(calls).containsExactly("reserve", "bind", "close", "acquire");
        assertThat(cache.checkpoint).isEqualTo(checkpoint(PipelineState.RUNNING, 4));
        assertThat(cache.retained.completed()).isFalse();
    }

    @Test
    void aReplacementStartClosesTheRetainedSubjectBeforeStartingAndUsesItsOwnPermit() {
        retain(1, false);
        var older = cache.retained.permit();

        var start = trackedStart();
        assertThat(converge(start).status()).isEqualTo(ConvergeStatus.CONVERGED);

        assertThat(cache.admitted).isEqualTo(start.runAttempt());
        assertThat(calls).containsExactly("reserve", "bind", "close", "acquire", "complete", "release", "replace", "start");
        assertThat(config.acquired).hasSize(1).first().satisfies(permit -> {
            assertThat(permit).isNotEqualTo(older);
            assertThat(permit.intentRevision()).isEqualTo(2);
        });
        assertThat(runtime.subject).isEqualTo(ORIGINAL);
        assertThat(cache.checkpoint).isEqualTo(checkpoint(PipelineState.RUNNING, 7));
    }

    @Test
    void aCompletedOlderReservationIsRetiredWithoutReplayingItsShutdown() {
        retain(1, true);

        assertThat(converge(intent(PipelineState.STOPPED)).status()).isEqualTo(ConvergeStatus.CONVERGED);

        assertThat(calls).containsExactly("retire");
        assertThat(cache.checkpoint).isEqualTo(checkpoint(PipelineState.STOPPED, 5));
        assertThat(cache.retained).isNull();
    }

    @Test
    void aStopWithStateClearingDoesNotClearUntilThePermitIsReleased() {
        var stop = new PipelineIntentSnapshot(SCOPE, 2, new DesiredState(ID, PipelineState.STOPPED, "revision", true));
        assertThat(converge(stop).status()).isEqualTo(ConvergeStatus.CONVERGED);
        assertThat(calls).containsExactly("reserve", "bind", "close", "acquire", "complete", "release", "retire", "clear");
    }

    @Test
    void aColdResumeCarriesItsMeasurementThroughTheReservation() {
        cache.checkpoint = checkpoint(PipelineState.PAUSED, 3);
        runtime.resume = new ResumeMetrics.Transition(ResumeMetrics.Action.REBUILD, 2, 12L, List.of());

        assertThat(converge(intent(PipelineState.RUNNING)).status()).isEqualTo(ConvergeStatus.CONVERGED);

        assertThat(calls).containsExactly("reserve", "bind", "close", "acquire", "complete", "release", "replace", "start");
        assertThat(cache.continuation).isEqualTo(runtime.resume);
        assertThat(cache.checkpoint).isEqualTo(checkpoint(PipelineState.RUNNING, 6));
    }

    @Test
    void anOrdinaryClusterResumeKeepsItsAcceptedOriginalBeforeTeardown() {
        cache.checkpoint = checkpoint(PipelineState.PAUSED, 3);
        var resumeIntent = trackedStart();
        var member = new ClusterMembershipStore.NativeMember("node", "boot", "member", "address");
        runtime.resume = new ResumeMetrics.Transition(ResumeMetrics.Action.REBUILD, 2, 12L, List.of());
        runtime.pending = new PendingPipelineResume(4, 2, resumeIntent.desired(), CLAIM, "revision", 1,
                12, 42, List.of(member), true, 0);

        assertThat(converge(resumeIntent).status()).isEqualTo(ConvergeStatus.RECOVERING);

        assertThat(cache.admitted).isEqualTo(resumeIntent.runAttempt());
        assertThat(calls).containsExactly("prepareResume", "acceptResume", "continueResume");
        assertThat(cache.retained).isNull();
        assertThat(config.acquired).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = PipelineState.class, names = {"COMPLETED", "FAILED"})
    void aRebuildingResumeLeavesTheReplacementTerminal(PipelineState terminal) {
        cache.checkpoint = checkpoint(PipelineState.PAUSED, 3);
        var resume = new PipelineIntentSnapshot(SCOPE, 2,
                new DesiredState(ID, PipelineState.RUNNING, "edited", false, null, true));

        assertThat(converge(resume).status()).isEqualTo(ConvergeStatus.CONVERGED);
        assertThat(calls).containsExactly("reserve", "bind", "close", "acquire", "complete", "release", "replace", "start");
        assertThat(cache.retained).isNull();

        calls.clear();
        var finished = checkpoint(terminal, 7);
        cache.checkpoint = finished;
        assertThat(converge(resume).checkpoint()).contains(finished);
        assertThat(cache.checkpoint).isEqualTo(finished);
        assertThat(calls).containsExactly(terminal == PipelineState.COMPLETED ? "retryCompletion" : "admitRebuild");
    }

    @Test
    void aLatePermitIsReleasedAfterTheRebuiltRunCompletes() {
        cache.checkpoint = checkpoint(PipelineState.PAUSED, 3);
        var resume = new PipelineIntentSnapshot(SCOPE, 2,
                new DesiredState(ID, PipelineState.RUNNING, "edited", false, null, true));

        assertThat(converge(resume).status()).isEqualTo(ConvergeStatus.CONVERGED);
        assertThat(cache.retained).isNull();
        var completed = checkpoint(PipelineState.COMPLETED, 7);
        cache.checkpoint = completed;
        config.permit = config.acquired.getFirst();
        calls.clear();

        converge(resume);

        assertThat(config.permit).isNull();
        assertThat(calls).containsExactly("complete", "release");
        assertThat(cache.checkpoint).isEqualTo(completed);
        assertThat(converge(resume).checkpoint()).contains(completed);
        assertThat(calls).endsWith("retryCompletion");
    }

    @Test
    void aStartStillOwedAtTheCurrentEpochReplacesTheRunningJob() {
        var start = new PipelineIntentSnapshot(SCOPE, 2,
                new DesiredState(ID, PipelineState.RUNNING, "revision", false, null, true, 3L));

        assertThat(converge(start).status()).isEqualTo(ConvergeStatus.CONVERGED);
        assertThat(calls).containsExactly("reserve", "bind", "close", "acquire", "complete", "release", "replace", "start");
        assertThat(cache.checkpoint).isEqualTo(checkpoint(PipelineState.RUNNING, 6));
    }

    @Test
    void aClaimLostDuringReservationCannotCloseTheOriginalOrAcquireConfig() {
        cache.fenced = true;

        assertThat(converge(intent(PipelineState.STOPPED)).status()).isEqualTo(ConvergeStatus.SUPERSEDED);

        assertThat(calls).containsExactly("reserve");
        assertThat(cache.checkpoint).isEqualTo(checkpoint(PipelineState.RUNNING, 3));
        assertThat(config.permit).isNull();
    }

    private ConvergeResult converge(PipelineIntentSnapshot intent) {
        var state = new ScopedPipelineStateStore(intent, () -> CLAIM, new PipelineStoreViews() {
            @Override public StateStore pipelineStates(PipelineIntentScope scope) { return cache; }
            @Override public StateStore pipelineStates(PipelineIntentScope scope, WorkloadClaimFence claim, Runnable active) {
                return pipelineStates(scope, claim, active, null);
            }
            @Override public StateStore pipelineStates(PipelineIntentScope scope, WorkloadClaimFence claim,
                    Runnable active, PipelineRunAttempt attempt) {
                cache.writerAttempt = attempt;
                assertThat(scope).isEqualTo(SCOPE);
                assertThat(claim).isEqualTo(CLAIM);
                return cache;
            }
            @Override public ObservationStore pipelineObservations(PipelineIntentScope scope) { throw new AssertionError(); }
            @Override public ObservationStore pipelineObservations(PipelineIntentScope scope, WorkloadClaimFence claim,
                    Runnable active) { throw new AssertionError(); }
        }, () -> {});
        var rebuilds = new RebuildAdmission() {
            @Override public boolean durable() { return runtime.pending != null; }
            @Override public boolean admits(String id) {
                calls.add("admitRebuild");
                return false;
            }
        };
        return converger.convergeScoped(intent, state, runtime, rebuilds, id -> {}, () -> true,
                true, failure -> { throw new AssertionError(failure); }, config);
    }

    private void retain(long revision, boolean completed) {
        cache.retained = new StopReservation(permit(revision), ORIGINAL, null, completed);
        cache.checkpoint = completed ? checkpoint(PipelineState.STOPPED, 5) : checkpoint(PipelineState.RUNNING, 4);
    }

    private static StopPermit permit(long revision) { return new StopPermit(revision, 4, UUID.randomUUID()); }
    private static PipelineIntentSnapshot trackedStart() {
        return new PipelineIntentSnapshot(SCOPE, 2, new DesiredState(ID, PipelineState.RUNNING, "revision"),
                PipelineRunAttempt.started(NOW, null));
    }
    private static PipelineIntentSnapshot intent(PipelineState target) {
        return new PipelineIntentSnapshot(SCOPE, 2, new DesiredState(ID, target, "revision"));
    }
    private static CheckpointDoc checkpoint(PipelineState state, long epoch) {
        return new CheckpointDoc(ID, StateJson.of(state), epoch, NOW);
    }

    private final class Cache implements StateStore, StateStore.MetricReader, StateStore.StopReservations {
        private CheckpointDoc checkpoint = checkpoint(PipelineState.RUNNING, 3);
        private StopReservation retained;
        private ResumeMetrics.Transition continuation;
        private PipelineRunAttempt writerAttempt;
        private PipelineRunAttempt admitted;
        private PendingPipelineResume pending;
        private boolean fenced;

        @Override public Optional<CheckpointDoc> read(String id) { return Optional.of(checkpoint); }
        @Override public Optional<ResumeMetrics.Checkpoint> readForMetrics(String id) {
            return Optional.of(new ResumeMetrics.Checkpoint(checkpoint, null, 0, null, null, pending, retained));
        }
        @Override public CasOutcome acceptResume(String id, long epoch, Instant at, ResumeMetrics.Transition metrics,
                PendingPipelineResume resume) {
            admitted = writerAttempt;
            calls.add("acceptResume");
            assertThat(epoch).isEqualTo(checkpoint.epoch());
            assertThat(metrics).isEqualTo(runtime.resume);
            pending = resume;
            checkpoint = checkpoint(PipelineState.RUNNING, epoch + 1);
            return new CasOutcome.Applied(checkpoint);
        }
        @Override public Reading readStop(String id) { return new Reading(checkpoint, retained); }
        @Override public CasOutcome reserveStop(String id, Reading expected, StopReservation next,
                ResumeMetrics.Transition continuation) {
            calls.add("reserve");
            if (fenced) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            assertThat(expected).isEqualTo(readStop(id));
            assertThat(next.permit().checkpointEpoch()).isEqualTo(checkpoint.epoch() + 1);
            this.continuation = continuation;
            retained = next;
            checkpoint = checkpoint(StateJson.parse(checkpoint.stateJson()), next.permit().checkpointEpoch());
            return new CasOutcome.Applied(checkpoint);
        }
        @Override public CasOutcome completeStop(String id, StopPermit permit, Instant at) {
            calls.add("complete");
            assertThat(permit).isEqualTo(config.permit);
            if (retained == null || !retained.permit().equals(permit)) return new CasOutcome.Fenced(checkpoint.epoch());
            if (!retained.completed()) {
                checkpoint = checkpoint(PipelineState.STOPPED, permit.checkpointEpoch() + 1);
                retained = new StopReservation(permit, retained.subject(), retained.rebuildStamp(), true);
            }
            return new CasOutcome.Applied(checkpoint);
        }
        @Override public boolean retireStop(String id, StopReservation expected) {
            calls.add("retire");
            assertThat(expected).isEqualTo(retained);
            assertThat(config.permit).isNull();
            retained = null;
            return true;
        }
        @Override public CasOutcome startAfterStop(String id, StopReservation expected, Instant at) {
            admitted = writerAttempt;
            calls.add("replace");
            assertThat(expected).isEqualTo(retained);
            assertThat(expected.completed()).isTrue();
            retained = null;
            checkpoint = checkpoint(PipelineState.RUNNING, checkpoint.epoch() + 1);
            return new CasOutcome.Applied(checkpoint);
        }
        @Override public CasOutcome compareAndSwap(String id, long epoch, String next, Instant at) { throw new AssertionError(); }
        @Override public void create(String id, String next, Instant at) { throw new AssertionError(); }
        @Override public void delete(String id) { throw new AssertionError(); }
    }

    private final class Config implements PipelineIntentStore {
        private StopPermit permit;
        private boolean authorize = true;
        private final List<StopPermit> acquired = new ArrayList<>();
        @Override public Optional<StopPermit> stopCompletionPermit(PipelineIntentSnapshot original) {
            return Optional.ofNullable(permit);
        }
        @Override public boolean acquireStopCompletion(PipelineIntentSnapshot original, StopPermit requested) {
            calls.add("acquire");
            assertThat(requested.intentRevision()).isEqualTo(original.intentRevision());
            assertThat(requested).isEqualTo(cache.retained.permit());
            if (!authorize) return false;
            acquired.add(requested);
            permit = requested;
            return true;
        }
        @Override public void releaseStopCompletion(PipelineIntentSnapshot original, StopPermit released) {
            calls.add("release");
            assertThat(released).isEqualTo(permit);
            permit = null;
        }
        @Override public PipelineIntentStore guardedBy(Runnable active) { throw new AssertionError(); }
        @Override public Optional<PipelineIntentSnapshot> load(String id) { throw new AssertionError(); }
        @Override public boolean compareAndSet(PipelineIntentScope scope, long revision, DesiredState desired) { throw new AssertionError(); }
        @Override public boolean remove(PipelineIntentScope scope, long revision) { throw new AssertionError(); }
        @Override public List<String> pipelineIds() { throw new AssertionError(); }
    }

    private final class Runtime implements LifecycleActuator {
        private boolean ready = true;
        private Runnable closing = () -> {};
        private Runnable binding = () -> {};
        private StopReservation.Subject subject;
        private ResumeMetrics.Transition resume;
        private PendingPipelineResume pending;
        @Override public Optional<PendingPipelineResume> prepareResume(CheckpointDoc paused) {
            if (pending != null) calls.add("prepareResume");
            return Optional.ofNullable(pending);
        }
        @Override public ResumeProgress continueResume(PendingPipelineResume accepted) {
            calls.add("continueResume");
            assertThat(cache.pending).isEqualTo(accepted);
            return ResumeProgress.WAITING;
        }
        @Override public ResumeMetrics.Transition resumeMetricTransition(PipelineState from, PipelineState to) {
            return resume;
        }
        @Override public StopReservation.Subject stopSubject(String id) { return ORIGINAL; }
        @Override public void bindStopSubject(String id, StopReservation.Subject value) {
            calls.add("bind");
            binding.run();
            subject = value;
        }
        @Override public boolean closeForStop(String id, boolean purge) {
            calls.add("close");
            assertThat(subject).isEqualTo(ORIGINAL);
            assertThat(cache.checkpoint.stateJson()).isIn(StateJson.of(PipelineState.RUNNING), StateJson.of(PipelineState.PAUSED));
            assertThat(config.permit).isNull();
            closing.run();
            return ready;
        }
        @Override public void clearStopped(String id) { calls.add("clear"); }
        @Override public void start(String id) {
            calls.add("start");
            assertThat(cache.checkpoint.stateJson()).isEqualTo(StateJson.of(PipelineState.RUNNING));
            assertThat(config.permit).isNull();
        }
        @Override public void pause(String id) { throw new AssertionError(); }
        @Override public void resume(String id) { throw new AssertionError(); }
        @Override public void stop(String id, boolean purge) { throw new AssertionError(); }
        @Override public void retryCompletion(String id) { calls.add("retryCompletion"); }
        @Override public Optional<Throwable> failure(String id) { return Optional.empty(); }
        @Override public Optional<Throwable> lost(String id) { return Optional.empty(); }
        @Override public boolean isCarryingAJob(String id) { return false; }
    }
}
