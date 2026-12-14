package io.tapstate.runtime.scheduler;

import io.tapstate.spi.store.WorkloadClaimFence;

import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.EpochCas;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.PendingPipelineResume;
import io.tapstate.spi.store.ResumeMetrics;
import io.tapstate.spi.store.StateStore;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * A faithful in-memory {@link StateStore} double for the converge-loop tests: it applies the pure
 * {@link EpochCas} exactly as the Mongo adapter applies it atomically, so the converger's fencing and
 * rebase behaviour is exercised against real fencing semantics rather than a mock. A {@code beforeSwap}
 * hook lets a test slip a competing writer in just before a compare-and-swap, staging the artificial
 * failover that a single node never produces on its own.
 */
final class InMemoryStateStore implements StateStore, StateStore.UnscopedStopAdmissions {
    @Override
    public void delete(String pipelineId) {
        throw new UnsupportedOperationException("removal is not exercised by this double");
    }


    private final Map<String, CheckpointDoc> docs = new HashMap<>();
    private final Map<String, PendingPipelineResume> resumes = new HashMap<>();
    private final Map<String, Long> stopAdmissions = new HashMap<>();
    private Runnable beforeSwap = () -> {};
    private int swapAttempts = 0;
    WorkloadClaimFence liveFence;

    @Override
    public Optional<CheckpointDoc> read(String pipelineId) {
        return Optional.ofNullable(docs.get(pipelineId));
    }

    @Override
    public Optional<Reading> readForStopAdmission(String pipelineId) {
        return read(pipelineId).map(checkpoint -> new Reading(checkpoint, stopAdmissions.get(pipelineId)));
    }

    @Override
    public CasOutcome admitStop(Reading original, Instant at) {
        var checkpoint = original.checkpoint();
        String id = checkpoint.pipelineId();
        var outcome = compareAndSwap(id, checkpoint.epoch(), checkpoint.stateJson(), at);
        if (outcome instanceof CasOutcome.Applied) {
            long first = original.firstAdmissionEpoch() == null ? checkpoint.epoch() : original.firstAdmissionEpoch();
            stopAdmissions.put(id, first);
        }
        return outcome;
    }

    @Override
    public void create(String pipelineId, String stateJson, Instant touchTime) {
        if (docs.containsKey(pipelineId)) {
            throw new IllegalStateException("create on an already-seeded pipeline " + pipelineId);
        }
        docs.put(pipelineId, CheckpointDoc.initial(pipelineId, stateJson, touchTime));
    }

    @Override
    public CasOutcome compareAndSwap(String pipelineId, long expectedEpoch, String nextStateJson, Instant touchTime) {
        swapAttempts++;
        beforeSwap.run();
        return applySwap(pipelineId, expectedEpoch, nextStateJson, touchTime);
    }

    @Override
    public CasOutcome compareAndSwap(String pipelineId, long expectedEpoch, String nextStateJson,
            Instant touchTime, WorkloadClaimFence fence) {
        swapAttempts++;
        beforeSwap.run();
        return fence.equals(liveFence) ? applySwap(pipelineId, expectedEpoch, nextStateJson, touchTime)
                : new CasOutcome.Fenced(docs.get(pipelineId).epoch());
    }

    /** Applies the fence without running the {@code beforeSwap} hook — the seam a competitor writes through. */
    CasOutcome applySwap(String pipelineId, long expectedEpoch, String nextStateJson, Instant touchTime) {
        CheckpointDoc current = docs.get(pipelineId);
        if (current == null) {
            throw new IllegalStateException("compareAndSwap on an unseeded pipeline " + pipelineId);
        }
        CasOutcome outcome = EpochCas.swap(current, expectedEpoch, nextStateJson, touchTime);
        if (outcome instanceof CasOutcome.Applied applied) {
            docs.put(pipelineId, applied.next());
            stopAdmissions.remove(pipelineId);
        }
        return outcome;
    }

    @Override public CasOutcome acceptResume(String id, long epoch, Instant at, ResumeMetrics.Transition metrics,
            PendingPipelineResume resume) {
        var result = compareAndSwap(id, epoch, StateJson.of(PipelineState.RUNNING), at);
        if (result instanceof CasOutcome.Applied) resumes.put(id, resume);
        return result;
    }

    @Override public Optional<PendingPipelineResume> pendingResume(CheckpointDoc expected) {
        return Optional.ofNullable(resumes.get(expected.pipelineId()))
                .filter(resume -> resume.acceptedEpoch() == expected.epoch() && expected.equals(docs.get(expected.pipelineId())));
    }

    @Override public boolean acknowledgeResume(String id, PendingPipelineResume resume) {
        var current = docs.get(id);
        return current != null && current.epoch() == resume.acceptedEpoch() && resumes.remove(id, resume);
    }

    @Override public CasOutcome recordLeaseRecovery(String id, CheckpointDoc expected,
            CheckpointDoc.LeaseRecovery recovery, Instant at) {
        var old = docs.get(id);
        if (!old.equals(expected)) return new CasOutcome.Fenced(old.epoch());
        var next = new CheckpointDoc(id, old.stateJson(), old.epoch(), old.touchTime(), recovery);
        docs.put(id, next);
        return new CasOutcome.Applied(next);
    }

    void onBeforeSwap(Runnable hook) {
        this.beforeSwap = hook;
    }

    /** How many times the converger has called {@link #compareAndSwap} — the retry count under test. */
    int swapAttempts() {
        return swapAttempts;
    }
}
