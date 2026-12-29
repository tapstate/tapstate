package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineRunAttempt;
import io.tapstate.spi.store.StateStore;
import io.tapstate.spi.store.StopReservation;
import io.tapstate.spi.store.StopReservation.StopPermit;
import io.tapstate.spi.store.ResumeMetrics;
import org.bson.Document;

import java.time.Instant;
import java.util.Map;
import java.util.List;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.TreeSet;
import java.util.Objects;
import java.util.WeakHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.Optional;

/** Writes the native checkpoint within each caller's original CACHE transaction. */
final class MongoCachePipelineStateStore implements StateStore, StateStore.MetricReader, StateStore.StopReservations,
        PipelineRunAttempt.TerminalSource {
    private static final String TOUCH_MILLIS = "touchMillis";
    private static final String LEASE_RECOVERY = "leaseRecovery";
    private static final String STATE_JSON = "stateJson";
    private static final int MAX_CALLERS = 1024;
    private static final class Lane {
        private final String pipeline;
        private final ReentrantLock transaction = new ReentrantLock(true);
        private int users;
        private Lane(String pipeline) { this.pipeline = pipeline; }
    }

    private static final class Writer {
        private final Semaphore capacity = new Semaphore(MAX_CALLERS);
        private final Map<String, Lane> lanes = new HashMap<>();

        private synchronized boolean ownsAll(List<String> pipelines) {
            return pipelines.stream().allMatch(pipeline -> {
                Lane lane = lanes.get(pipeline);
                return lane != null && lane.transaction.isHeldByCurrentThread();
            });
        }

        private synchronized List<Lane> retain(List<String> pipelines) {
            var retained = new ArrayList<Lane>(pipelines.size());
            for (String pipeline : pipelines) {
                Lane lane = lanes.computeIfAbsent(pipeline, Lane::new);
                lane.users++;
                retained.add(lane);
            }
            return retained;
        }

        private synchronized void release(List<Lane> retained) {
            for (Lane lane : retained) {
                if (--lane.users == 0) lanes.remove(lane.pipeline);
            }
        }
    }

    private static final Map<MongoClient, Writer> WRITERS = new WeakHashMap<>();

    /** Admit a Pipeline write before its transaction while preserving independent Pipeline progress. */
    static <T> T writeTransaction(MongoClient client, String pipeline, Supplier<T> operation) {
        return writeOrderedTransaction(client, List.of(pipeline), null, operation);
    }

    /** The original pin budget includes waiting for the checkpoint writer. */
    static <T> T writeTransaction(MongoClient client, String pipeline, MongoReadBudget budget, Supplier<T> operation) {
        return writeOrderedTransaction(client, List.of(pipeline), Objects.requireNonNull(budget, "budget"), operation);
    }

    /** A transaction touching several Pipelines acquires their lanes in one stable order. */
    static <T> T writeTransaction(MongoClient client, Collection<String> pipelines, Supplier<T> operation) {
        return writeOrderedTransaction(client, List.copyOf(new TreeSet<>(pipelines)), null, operation);
    }

    private static <T> T writeOrderedTransaction(MongoClient client, List<String> selected, MongoReadBudget budget, Supplier<T> operation) {
        if (budget != null) budget.requireRemaining();
        if (selected.isEmpty()) return operation.get();
        Writer writer;
        synchronized (WRITERS) {
            writer = WRITERS.computeIfAbsent(client, ignored -> new Writer());
        }
        if (writer.ownsAll(selected)) return operation.get();
        if (!writer.capacity.tryAcquire()) throw unavailable("checkpoint writer capacity exhausted");
        try {
            List<Lane> retained = writer.retain(selected);
            int acquired = 0;
            try {
                for (Lane lane : retained) {
                    if (budget == null) lane.transaction.lockInterruptibly();
                    else if (!lane.transaction.tryLock(budget.remainingMillis(), java.util.concurrent.TimeUnit.MILLISECONDS))
                        throw unavailable("checkpoint writer deadline exceeded");
                    acquired++;
                }
                if (budget != null) budget.requireRemaining();
                return operation.get();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw unavailable("checkpoint writer interrupted");
            } finally {
                for (int index = acquired - 1; index >= 0; index--) retained.get(index).transaction.unlock();
                writer.release(retained);
            }
        } finally {
            writer.capacity.release();
        }
    }

    private static TapstateException unavailable(String detail) {
        return new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", detail), null);
    }

    private final MongoCachePipelineAccess access;
    private final MongoStructureProof structures;
    private final PipelineRunAttempt runAttempt;
    private final MongoPipelineRunAttempt.Observations observedStarts;
    private record TerminalSnapshot(CheckpointDoc checkpoint, Supplier<PipelineRunAttempt.Terminal> read) {}
    private final AtomicReference<TerminalSnapshot> observedTerminal = new AtomicReference<>();

    @Override public PipelineRunAttempt.Terminal terminalFor(CheckpointDoc checkpoint) {
        var captured = observedTerminal.get();
        // Only the exact object returned by this operation can consume its snapshot.
        return captured != null && captured.checkpoint() == checkpoint ? captured.read().get() : null;
    }

    MongoCachePipelineStateStore(MongoCachePipelineAccess access, MongoStructureProof structures) {
        this(access, structures, null, null);
    }

    MongoCachePipelineStateStore(MongoCachePipelineAccess access, MongoStructureProof structures,
            PipelineRunAttempt runAttempt, MongoPipelineRunAttempt.Observations observedStarts) {
        this.observedStarts = observedStarts;
        this.access = access;
        this.structures = structures;
        this.runAttempt = runAttempt;
    }

    static void advanceFence(MongoDatabase database, ClientSession session, Document current,
            Document values, boolean advanceEpoch) {
        advanceFence(database, session, current, values, advanceEpoch, new Document());
    }

    static void advanceFence(MongoDatabase database, ClientSession session, Document current,
            Document values, boolean advanceEpoch, Document removed) {
        long revision = current.getLong("runtimeWriteFence");
        if (revision == Long.MAX_VALUE - 1
                || (advanceEpoch && current.getLong("epoch") == Long.MAX_VALUE - 1))
            throw MongoCachePipelineAccess.fenced();
        Document increments = new Document("runtimeWriteFence", 1L);
        if (advanceEpoch) increments.append("epoch", 1L);
        Document changes = new Document("$inc", increments);
        if (!values.isEmpty()) changes.append("$set", values);
        if (!removed.isEmpty()) changes.append("$unset", removed);
        if (!update(database, session, current, changes))
            throw new IllegalStateException("Pipeline state changed within its transaction snapshot");
    }

    static boolean update(MongoDatabase database, ClientSession session, Document current, Document changes) {
        return SystemCollections.CACHE_PIPELINE_STATE.on(database).updateOne(session, version(current), changes)
                .getMatchedCount() == 1;
    }

    static boolean seed(MongoDatabase database, ClientSession session, Document initial, Document retired) {
        var rows = SystemCollections.CACHE_PIPELINE_STATE.on(database);
        if (retired == null) {
            rows.insertOne(session, initial);
            return true;
        }
        return rows.replaceOne(session, version(retired), initial).getMatchedCount() == 1;
    }

    private static Document version(Document row) {
        return new Document("_id", row.get("_id")).append("scope", row.get("scope"))
                .append("epoch", row.get("epoch")).append("runtimeWriteFence", row.get("runtimeWriteFence"));
    }

    @Override public Optional<CheckpointDoc> read(String pipelineId) {
        access.requirePipeline(pipelineId);
        return Optional.of(access.readCheckpoint(structures));
    }

    @Override public Optional<ResumeMetrics.Checkpoint> readForMetrics(String pipelineId) {
        access.requirePipeline(pipelineId);
        return Optional.of(access.readCheckpoint(structures, true, (row, claim) -> {
            var reading = MongoResumeWindow.checkpoint(access, row);
            var checkpoint = reading.state();
            String state = checkpoint.stateJson();
            observedTerminal.set(StateJson.of(PipelineState.FAILED).equals(state) || StateJson.of(PipelineState.COMPLETED).equals(state)
                    ? new TerminalSnapshot(checkpoint, () -> MongoCachePipelineAccess.terminalAnalytics(row, claim, checkpoint))
                    : null);
            return reading;
        }));
    }

    @Override public Reading readStop(String pipelineId) {
        access.requirePipeline(pipelineId);
        return access.readCheckpoint(structures, false, MongoCachePipelineStateStore::stopReading);
    }

    @Override public CasOutcome reserveStop(String pipelineId, Reading expected, StopReservation reservation,
            ResumeMetrics.Transition continuation) {
        access.requirePipeline(pipelineId);
        if (reservation.completed() || reservation.permit().checkpointEpoch() != Math.addExact(expected.checkpoint().epoch(), 1))
            throw new IllegalArgumentException("invalid Stop reservation epoch");
        if (!MongoStopReservation.subjectBelongsTo(reservation.subject().scope(), access.scope))
            throw MongoCachePipelineAccess.fenced();
        return access.checkpointWithPreparedState((session, row) -> {
            access.proveClaim(session, true);
            var current = stopReading(row);
            if (!current.equals(expected)) return new CasOutcome.Fenced(current.checkpoint().epoch());
            var values = new Document(MongoStopReservation.RESERVATION, MongoStopReservation.encode(reservation));
            if (continuation != null) MongoResumeMetrics.transition(access, session, row, values, continuation);
            if (row.get(MongoTerminalFailure.FIELD) instanceof Document failure
                    && Long.valueOf(current.checkpoint().epoch()).equals(failure.get("epoch"))) {
                values.append(MongoTerminalFailure.FIELD, new Document(failure)
                        .append("epoch", reservation.permit().checkpointEpoch()));
            } else if (MongoTerminalFailure.replicaLoss(row)) {
                // An inconsistent failure must not become current when STOP advances the epoch.
                values.append(MongoTerminalFailure.FIELD, null);
            }
            access.updateState(session, row, values, true);
            return new CasOutcome.Applied(new CheckpointDoc(pipelineId, current.checkpoint().stateJson(),
                    reservation.permit().checkpointEpoch(), current.checkpoint().touchTime(), current.checkpoint().leaseRecovery()));
        });
    }

    @Override public CasOutcome completeStop(String pipelineId, StopPermit permit, Instant at) {
        access.requirePipeline(pipelineId);
        return access.checkpointWithPreparedState((session, row) -> {
            access.proveClaim(session, true);
            var current = stopReading(row);
            var held = current.reservation();
            if (held == null || !held.permit().equals(permit)) return new CasOutcome.Fenced(current.checkpoint().epoch());
            if (held.completed()) return new CasOutcome.Applied(current.checkpoint());

            var closed = new StopReservation(permit, held.subject(), held.rebuildStamp(), true);
            var next = StateJson.of(PipelineState.STOPPED);
            var values = new Document(STATE_JSON, next).append(TOUCH_MILLIS, at.toEpochMilli())
                    .append(MongoStopReservation.RESERVATION, MongoStopReservation.encode(closed));
            if (row.get(MongoTerminalFailure.FIELD) != null) {
                // Keep only the stopped epoch's evidence for explicit Join retirement. The
                // original execution must still match when the signed request is consumed.
                Document proof = null;
                if (StateJson.of(PipelineState.FAILED).equals(current.checkpoint().stateJson())
                        && MongoTerminalFailure.replicaLoss(row)) {
                    proof = MongoTerminalFailure.stoppedSummary(row, permit.checkpointEpoch());
                }
                values.append(MongoTerminalFailure.FIELD, proof);
            }
            if (current.checkpoint().leaseRecovery() != null) values.append(LEASE_RECOVERY, null);
            access.updateState(session, row, values, true);
            return new CasOutcome.Applied(new CheckpointDoc(pipelineId, next, permit.checkpointEpoch() + 1,
                    Instant.ofEpochMilli(at.toEpochMilli())));
        });
    }

    @Override public boolean retireStop(String pipelineId, StopReservation expected) {
        access.requirePipeline(pipelineId);
        return access.checkpointWithPreparedState((session, row) -> {
            access.proveClaim(session, true);
            if (!expected.equals(MongoStopReservation.read(row))) return false;
            access.retireStopReservation(session, row);
            return true;
        });
    }

    @Override public CasOutcome startAfterStop(String pipelineId, StopReservation expected, Instant at) {
        access.requirePipeline(pipelineId);
        if (!expected.completed()) throw new IllegalArgumentException("replacement requires a completed Stop");
        CasOutcome outcome = access.checkpointWithPreparedState((session, row) -> {
            access.proveClaim(session, true);
            var current = stopReading(row);
            if (!expected.equals(current.reservation())) return new CasOutcome.Fenced(current.checkpoint().epoch());
            var next = StateJson.of(PipelineState.RUNNING);
            var values = new Document(STATE_JSON, next).append(TOUCH_MILLIS, at.toEpochMilli());
            if (MongoTerminalFailure.replicaLoss(row)) values.append(MongoTerminalFailure.FIELD, null);
            MongoResumeMetrics.keepOnlyRevision(row, values, expected.permit().intentRevision());
            access.retireStopReservation(session, row, values, true);
            return new CasOutcome.Applied(new CheckpointDoc(pipelineId, next, current.checkpoint().epoch() + 1,
                    Instant.ofEpochMilli(at.toEpochMilli())));
        });
        return trackTransition(outcome, true, false);
    }

    private static Reading stopReading(Document row) {
        return new Reading(MongoStateStore.toCheckpoint(row), MongoStopReservation.read(row));
    }

    @Override public void create(String pipelineId, String stateJson, Instant touchTime) {
        access.requirePipeline(pipelineId);
        throw MongoCachePipelineAccess.fenced();
    }

    @Override public CasOutcome compareAndSwap(String pipelineId, long expectedEpoch, String nextStateJson, Instant touchTime) {
        return transitionMetrics(pipelineId, expectedEpoch, nextStateJson, touchTime, null);
    }

    @Override public CasOutcome transitionMetrics(String pipelineId, long expectedEpoch, String nextStateJson,
            Instant touchTime, ResumeMetrics.Transition transition) {
        return transition(pipelineId, expectedEpoch, nextStateJson, touchTime, transition, null, null);
    }

    @Override public CasOutcome acceptResume(String pipelineId, long epoch, Instant at, ResumeMetrics.Transition metrics,
            io.tapstate.spi.store.PendingPipelineResume resume) {
        return transition(pipelineId, epoch, StateJson.of(PipelineState.RUNNING), at, metrics, null, resume);
    }

    @Override public CasOutcome fail(String pipelineId, long expectedEpoch, Instant touchTime, ObservationFailure failure) {
        return transition(pipelineId, expectedEpoch, StateJson.of(PipelineState.FAILED), touchTime, null, failure, null);
    }

    private CasOutcome transition(String pipelineId, long expectedEpoch, String nextStateJson,
            Instant touchTime, ResumeMetrics.Transition transition, ObservationFailure failure,
            io.tapstate.spi.store.PendingPipelineResume resume) {
        access.requirePipeline(pipelineId); Objects.requireNonNull(nextStateJson, STATE_JSON); Objects.requireNonNull(touchTime, "touchTime");
        if (expectedEpoch < 0) throw new IllegalArgumentException("expected epoch must be nonnegative");
        boolean failed = StateJson.of(PipelineState.FAILED).equals(nextStateJson);
        boolean completed = StateJson.of(PipelineState.COMPLETED).equals(nextStateJson);
        record Transition(CasOutcome outcome, boolean admitted, TerminalSnapshot terminal) {}
        var observed = failed || completed ? terminalObservation() : null;
        var result = access.checkpointWithPreparedState(observed != null && observed.needsProgress(), (session, current) -> {
            access.proveClaim(session, true);
            long epoch = current.getLong("epoch");
            if (epoch != expectedEpoch || MongoStopReservation.read(current) != null) {
                return new Transition(new CasOutcome.Fenced(epoch), false, null);
            }
            boolean admitted = StateJson.of(PipelineState.RUNNING).equals(nextStateJson)
                    && !nextStateJson.equals(current.get(STATE_JSON));
            var values = new Document(STATE_JSON, nextStateJson).append(TOUCH_MILLIS, touchTime.toEpochMilli());
            recordResume(pipelineId, current, epoch, values, resume);
            recordFailure(current, values, epoch, failure);
            var previous = MongoStateStore.leaseRecovery(current);
            recordTerminal(current, values, epoch, touchTime, completed, observed);
            if (previous != null && !failed) values.append(LEASE_RECOVERY, null);
            MongoResumeMetrics.transition(access, session, current, values, transition);
            access.updateState(session, current, values, true);
            var next = new CheckpointDoc(pipelineId, nextStateJson, epoch + 1,
                    Instant.ofEpochMilli(touchTime.toEpochMilli()), failed ? previous : null);
            var terminal = values.get(MongoPipelineRunAttempt.TERMINAL_FIELD, Document.class);
            var snapshot = terminal == null ? null : new TerminalSnapshot(next,
                    () -> MongoPipelineRunAttempt.terminalEvidence(runAttempt, failure == null ? null : failure.code(), terminal));
            return new Transition(new CasOutcome.Applied(next), admitted, snapshot);
        });
        observedTerminal.set(result.terminal());
        return trackTransition(result.outcome(), result.admitted(), failed || completed);
    }

    private void recordFailure(Document current, Document values, long epoch, ObservationFailure failure) {
        if (failure != null) {
            values.append(MongoTerminalFailure.FIELD, MongoTerminalFailure.encode(epoch + 1, access.originalClaim(), failure));
        } else if (current.get(MongoTerminalFailure.FIELD) != null) {
            values.append(MongoTerminalFailure.FIELD, null);
        }
    }

    private CasOutcome trackTransition(CasOutcome outcome, boolean admitted, boolean terminal) {
        if (!(outcome instanceof CasOutcome.Applied) || runAttempt == null) return outcome;
        if (admitted) observedStarts.observe(access.scope, access.originalClaim(), runAttempt, null);
        if (terminal) observedStarts.committed(access.scope, access.originalClaim(), runAttempt);
        return outcome;
    }

    private void recordResume(String pipelineId, Document current, long epoch, Document values,
            io.tapstate.spi.store.PendingPipelineResume resume) {
        if (resume != null) {
            if (resume.acceptedEpoch() != epoch + 1 || !resume.original().equals(access.originalClaim())
                    || !StateJson.of(PipelineState.PAUSED).equals(current.get(STATE_JSON))
                    || !pipelineId.equals(resume.intent().pipelineId())) throw MongoCachePipelineAccess.fenced();
            values.append(MongoPendingPipelineResume.FIELD, MongoPendingPipelineResume.encode(resume));
        } else if (current.get(MongoPendingPipelineResume.FIELD) != null) {
            values.append(MongoPendingPipelineResume.FIELD, null);
        }
    }

    private MongoPipelineRunAttempt.Evidence terminalObservation() {
        return runAttempt == null || runAttempt.stoppedAfterFailure() ? null
                : observedStarts.evidence(access.scope, access.originalClaim(), runAttempt);
    }

    private void recordTerminal(Document current, Document values, long epoch, Instant touchTime, boolean completed,
            MongoPipelineRunAttempt.Evidence observed) {
        if (observed != null) {
            var terminal = MongoPipelineRunAttempt.terminal(runAttempt, epoch + 1, access.originalClaim());
            // A signal may arrive while the terminal writer waits for the checkpoint lock.
            var latest = observed.at() == null ? observedStarts.evidence(access.scope, access.originalClaim(), runAttempt) : observed;
            MongoPipelineRunAttempt.writeTerminalProof(terminal, current, runAttempt, completed, touchTime, latest);
            values.append(MongoPipelineRunAttempt.TERMINAL_FIELD, terminal);
        } else if (current.get(MongoPipelineRunAttempt.TERMINAL_FIELD) != null) {
            values.append(MongoPipelineRunAttempt.TERMINAL_FIELD, null);
        }
    }

    @Override public boolean acknowledgeResume(String pipelineId, io.tapstate.spi.store.PendingPipelineResume resume) {
        access.requirePipeline(pipelineId);
        return access.checkpointTransaction(session -> {
            var current = access.state(session, true);
            if (!resume.equals(MongoPendingPipelineResume.read(current))) return false;
            long execution = resume.successor() == 0 ? resume.original().executionGeneration() : resume.successor();
            if (access.originalClaim().executionGeneration() != execution) throw MongoCachePipelineAccess.fenced();
            access.proveClaim(session, true);
            access.updateState(session, current, new Document(MongoPendingPipelineResume.FIELD, null), false);
            return true;
        });
    }
    @Override public CasOutcome recordLeaseRecovery(String pipelineId, CheckpointDoc expected,
            CheckpointDoc.LeaseRecovery recovery, Instant at) {
        access.requirePipeline(pipelineId);
        return access.checkpointTransaction(session -> {
            Document current = access.state(session, true);
            var checkpoint = MongoStateStore.toCheckpoint(current);
            if (checkpoint.epoch() != expected.epoch()
                    || !Objects.equals(checkpoint.leaseRecovery(), expected.leaseRecovery()))
                return new CasOutcome.Fenced(checkpoint.epoch());
            access.proveClaim(session, true);
            var value = new Document("intentRevision", recovery.intentRevision())
                    .append("failedExecution", recovery.failedExecution()).append("attempts", recovery.attempts())
                    .append("retryAfter", recovery.retryAfter().toEpochMilli());
            access.updateState(session, current, new Document(LEASE_RECOVERY, value), false);
            return new CasOutcome.Applied(new CheckpointDoc(pipelineId, checkpoint.stateJson(), checkpoint.epoch(),
                    checkpoint.touchTime(), recovery));
        });
    }

    @Override public void delete(String pipelineId) {
        access.requirePipeline(pipelineId);
        throw MongoCachePipelineAccess.fenced();
    }
}
