package io.tapstate.runtime.scheduler;

import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineIntentStore;
import io.tapstate.spi.store.ResumeMetrics;
import io.tapstate.spi.store.StateStore.StopReservations.Reading;
import io.tapstate.spi.store.StopReservation;
import io.tapstate.spi.store.StopReservation.StopPermit;

import java.time.Clock;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;

/** Keeps teardown outside both transactions. The CONFIG permit orders the CACHE write with new intent. */
final class DurableStop {
    private final PipelineIntentSnapshot intent;
    private final ScopedPipelineStateStore state;
    private final LifecycleActuator actuator;
    private final PipelineIntentStore intents;
    private final BooleanSupplier currentIntent;
    private final Clock clock;

    DurableStop(PipelineIntentSnapshot intent, ScopedPipelineStateStore state, LifecycleActuator actuator,
            PipelineIntentStore intents, BooleanSupplier currentIntent, Clock clock) {
        this.intent = intent;
        this.state = state;
        this.actuator = actuator;
        this.intents = intents;
        this.currentIntent = currentIntent;
        this.clock = clock;
    }

    /** Returns null when the ordinary convergence path should handle this intent. */
    ConvergeResult drive(CheckpointDoc checkpoint, boolean rebuild, boolean rebuildOwed, boolean durableClusterResume,
            BiFunction<CheckpointDoc, TapstateException, ConvergeResult> startRefused) {
        String id = intent.scope().pipelineId();
        var command = intent.desired();
        var target = command.targetState();
        var actual = StateJson.parse(checkpoint.stateJson());
        var retained = state.retainedStop(checkpoint);
        boolean stopping = target == PipelineState.STOPPED;
        boolean acceptsOriginalResume = durableClusterResume && target == PipelineState.RUNNING
                && actual == PipelineState.PAUSED && !command.purgeState() && command.rebuiltAtStateEpoch() == null;
        ResumeMetrics.Transition continuation = null;
        if (retained == null && target == PipelineState.RUNNING && actual == PipelineState.PAUSED
                && !acceptsOriginalResume && !rebuild && !command.purgeState()) {
            var resume = actuator.resumeMetricTransition(actual, target);
            if (resume != null && resume.action() == ResumeMetrics.Action.REBUILD) continuation = resume;
        }
        // The cluster resume CAS records the original execution before it can be torn down.
        boolean replacing = target == PipelineState.RUNNING && (retained != null || !acceptsOriginalResume && (continuation != null
                || actual == PipelineState.PAUSED && actuator.requiresResumeTeardown(id)
                || rebuild && (rebuildOwed
                        || (actual != PipelineState.RUNNING && actual != PipelineState.COMPLETED
                                && actual != PipelineState.FAILED))));
        // A rebuilding RUNNING intent can still hold a late permit after its replacement settles.
        if (retained == null && !stopping && target != PipelineState.RUNNING) return null;
        var permission = intents.stopCompletionPermit(intent);
        if (permission.isEmpty() && retained == null && !replacing && !stopping) return null;
        if (!currentIntent.getAsBoolean()) return ConvergeResult.superseded();
        if (permission.isPresent() && (retained == null || !permission.get().equals(retained.permit()))) {
            // The CACHE token no longer matches. Prove the old completion is fenced before releasing CONFIG.
            return finish(id, permission.orElseThrow());
        }

        if (!stopping && !replacing || retained != null && retained.completed()
                && retained.permit().intentRevision() != intent.intentRevision()) {
            return state.retireStop(id, retained) ? null : ConvergeResult.superseded();
        }

        if (retained == null || retained.permit().intentRevision() != intent.intentRevision()) {
            if (retained == null && actual == PipelineState.STOPPED) {
                if (command.purgeState()) actuator.clearStopped(id);
                return null;
            }
            var subject = retained == null ? actuator.stopSubject(id) : retained.subject();
            var token = new StopPermit(intent.intentRevision(), checkpoint.epoch() + 1, UUID.randomUUID());
            var admission = new StopReservation(token, subject, command.rebuiltAtStateEpoch(), false);
            var outcome = state.reserveStop(id, new Reading(checkpoint, retained), admission, continuation);
            if (!(outcome instanceof CasOutcome.Applied opened)) return ConvergeResult.superseded();
            retained = admission;
            checkpoint = opened.next();
        }

        if (!retained.completed() && permission.isEmpty()) {
            if (!currentIntent.getAsBoolean()) return ConvergeResult.superseded();
            try {
                actuator.bindStopSubject(id, retained.subject());
                if (!actuator.closeForStop(id, false)) return ConvergeResult.stopPending(checkpoint);
            } catch (TapstateException refused) {
                if (refused.code() == IoError.PIPELINE_INTENT_FENCED || refused.code() == IoError.WORKLOAD_CLAIM_FENCED)
                    throw refused;
                if (!currentIntent.getAsBoolean() || state.read(id).filter(checkpoint::equals).isEmpty())
                    return ConvergeResult.superseded();
                return ConvergeResult.stopPending(checkpoint, actuator.actuationFailureFact(id, refused));
            }
            if (!intents.acquireStopCompletion(intent, retained.permit())) return ConvergeResult.superseded();
        }
        if (!retained.completed() || permission.isPresent()) {
            var result = finish(id, retained.permit());
            if (result.status() != ConvergeStatus.CONVERGED) return result;
            checkpoint = result.checkpoint().orElseThrow();
            retained = new StopReservation(retained.permit(), retained.subject(), retained.rebuildStamp(), true);
        }

        if (!currentIntent.getAsBoolean()) return ConvergeResult.superseded();
        if (stopping || command.purgeState()) {
            if (!state.retireStop(id, retained)) return ConvergeResult.superseded();
            if (command.purgeState()) actuator.clearStopped(id);
            return ConvergeResult.converged(checkpoint);
        }
        var start = state.startAfterStop(id, retained, clock.instant());
        if (!(start instanceof CasOutcome.Applied applied) || !currentIntent.getAsBoolean()) {
            return ConvergeResult.superseded();
        }
        state.read(id);
        try {
            actuator.start(id);
        } catch (TapstateException refused) {
            if (!currentIntent.getAsBoolean()) return ConvergeResult.superseded();
            return startRefused.apply(applied.next(), refused);
        }
        return ConvergeResult.converged(applied.next());
    }

    private ConvergeResult finish(String id, StopPermit permit) {
        var outcome = state.completeStop(id, permit, clock.instant());
        intents.releaseStopCompletion(intent, permit);
        return outcome instanceof CasOutcome.Applied settled
                ? ConvergeResult.converged(settled.next()) : ConvergeResult.superseded();
    }
}
