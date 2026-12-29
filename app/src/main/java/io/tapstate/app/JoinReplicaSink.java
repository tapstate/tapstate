package io.tapstate.app;

import com.hazelcast.function.SupplierEx;
import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoJoinResultStore;
import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.RowValueError;
import io.tapstate.runtime.engine.EngineError;
import io.tapstate.runtime.srs.RowKeyV1;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.runtime.engine.join.JoinStoresBinding;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.store.IoError;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** A direct current-result writer. Only original stream coordinates travel with the job. */
record JoinReplicaSink(String step, JoinPlan plan, List<String> factKeys,
        Map<String, JoinReplicaPreparation.Input> inputs, JoinStoresBinding stores,
        List<Output> current) implements SupplierEx<SinkWriter> {
    record Output(PdkSinkWriterFactory sink, String fingerprint) implements java.io.Serializable {
        JoinReplicaPreparation.Target target(String step) {
            return new JoinReplicaPreparation.Target(sink.config(), sink.targets().get(step), fingerprint);
        }
    }

    JoinReplicaSink(String step, JoinPlan plan, List<String> factKeys, Map<String, JoinReplicaPreparation.Input> inputs,
            JoinStoresBinding stores, PdkSinkWriterFactory sink, String fingerprint) {
        this(step, plan, factKeys, inputs, stores, List.of(new Output(sink, fingerprint)));
    }

    static final String STORE = "tapstate.join.snapshot";

    interface Admission {
        Optional<JoinReplicaPreparation.Authorized> prepare(String step, JoinPlan plan,
                Map<String, JoinReplicaPreparation.Input> inputs, JoinReplicaPreparation.Target target, Runnable guard);
    }

    @Override public SinkWriter getEx() {
        var member = PdkSinkWriterFactory.localMember();
        if (!(member.getUserContext().get(STORE) instanceof Admission admission)) throw ThreeLayerStorePort.refused();
        var run = inputs.get(plan.factSource().name()).binding().run();
        var authorization = ExecutionAuthorization.of(member);
        var fence = new ExecutionFence(run.scope(), run.originalClaim());
        Runnable guard = () -> {
            if (!run.originalClaim().equals(authorization.require(fence))) throw ThreeLayerStorePort.refused();
        };
        guard.run();
        var target = current.getFirst().target(step);
        return new Writer(member, admission, target, guard);
    }

    // Snapshot models can be published after the DAG starts. Do not acquire the external writer
    // until the first fact or empty-scan boundary, when the capture owes its pinned models.
    private final class Writer implements SinkWriter {
        private final HazelcastInstance member;
        private final Admission admission;
        private final JoinReplicaPreparation.Target target;
        private final Runnable guard;
        private final JoinReplicaPreparation.Input fact = inputs.get(plan.factSource().name());
        private JoinReplicaFullLoad load;
        private JoinReplicaChanges changes;
        private long scan;
        private boolean complete;

        Writer(HazelcastInstance member, Admission admission, JoinReplicaPreparation.Target target, Runnable guard) {
            this.member = member;
            this.admission = admission;
            this.target = target;
            this.guard = guard;
        }

        private JoinReplicaPreparation.Authorized await(JoinReplicaPreparation.Target target) {
            guard.run();
            var ready = admission.prepare(step, plan, inputs, target, guard);
            while (ready.isEmpty()) {
                if (Thread.currentThread().isInterrupted()) throw ThreeLayerStorePort.refused();
                java.util.concurrent.locks.LockSupport.parkNanos(250_000_000L);
                guard.run();
                ready = admission.prepare(step, plan, inputs, target, guard);
            }
            return ready.orElseThrow();
        }

        private void open() {
            if (load != null) return;
            var authorized = await(target);
            var prepared = authorized.prepared();
            var proof = authorized.proof();
            var state = stores.bind(member, prepared.pipeline(), step);
            var candidate = prepared.openHandle(target, current.getFirst().sink().joinPort(member),
                    java.util.concurrent.ForkJoinPool.commonPool(), state);
            var peers = new java.util.ArrayList<JoinReplicaFullLoad>();
            boolean coordinated = false;
            try {
                var others = new java.util.ArrayList<JoinReplicaPreparation.Authorized>();
                for (var output : current.subList(1, current.size())) {
                    var next = await(output.target(step));
                    if (!next.prepared().anchors().equals(prepared.anchors()))
                        throw NativeJoinTargetApplications.refused(prepared.pipeline());
                    others.add(next);
                    peers.add(next.prepared().openHandle(next.target(), output.sink().joinPort(member),
                            java.util.concurrent.ForkJoinPool.commonPool(), state));
                }
                guard.run();
                MongoJoinResultStore.Checkpoint checkpoint;
                if (others.isEmpty()) {
                    checkpoint = prepared.results().admit(proof.challenge(), proof.receipt(), target.contract(), prepared.anchors());
                } else {
                    var roster = new java.util.ArrayList<MongoJoinResultStore.Admission>();
                    roster.add(new MongoJoinResultStore.Admission(prepared.results(), proof.challenge(), proof.receipt(),
                            target.contract(), prepared.anchors()));
                    for (var next : others) {
                        var submitted = next.proof();
                        roster.add(new MongoJoinResultStore.Admission(next.prepared().results(), submitted.challenge(),
                                submitted.receipt(), next.target().contract(), next.prepared().anchors()));
                    }
                    checkpoint = prepared.results().admitTogether(roster);
                }
                candidate.coordinate(peers);
                coordinated = true;
                candidate.onFailure(fact -> targetFailure = fact);
                complete = checkpoint.complete();
                changes = new JoinReplicaChanges(prepared, candidate, state, plan.factSource().name(),
                        factKeys, this::identity, guard);
                var interrupted = complete ? changes.interrupted() : Optional.<Envelope>empty();
                if (complete && checkpoint.fact() != null && interrupted.isEmpty())
                    throw NativeJoinTargetApplications.refused(prepared.pipeline());
                scan = candidate.beginScan(factKeys);
                interrupted.ifPresent(changes::accept);
                load = candidate;
            } catch (RuntimeException | Error failed) {
                if (!coordinated) peers.forEach(peer -> closeAfterFailure(peer, failed));
                closeAfterFailure(candidate, failed);
                throw failed;
            }
        }

        private static void closeAfterFailure(JoinReplicaFullLoad handle, Throwable failure) {
            try {
                handle.close();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
        }

        private static final Set<TapstateErrorCode> REFUSALS = Set.of(
                IoError.JOIN_RESULT_KEY_CONFLICT, IoError.JOIN_STATE_REBUILD_REQUIRED, IoError.JOIN_REPLICA_REBUILD_REQUIRED,
                IoError.JOIN_TARGET_UNPROVEN, IoError.JOIN_STAGING_CAPACITY, IoError.DOCUMENT_TOO_LARGE,
                IoError.DOCUMENT_UNREADABLE, IoError.DOCUMENT_INVALID,
                RowValueError.INTEGER_NOT_EXACT, RowValueError.DECIMAL_NOT_EXACT);
        private TapstateException refusal;
        private FailureFact targetFailure;

        @Override public FailureFact failureFact(Throwable failure) {
            return targetFailure != null && targetFailure.cause() == failure
                    ? targetFailure : SinkWriter.super.failureFact(failure);
        }

        @Override public CompletionStage<WriteResult> write(List<Envelope> records) {
            if (refusal != null) return CompletableFuture.failedFuture(refusal);
            try {
                return deliver(records);
            } catch (TapstateException failure) {
                // The sink processor records failed stages before Jet discards the typed cause.
                return CompletableFuture.failedFuture(recordRefusal(failure));
            }
        }

        private TapstateException recordRefusal(TapstateException failure) {
            if (targetFailure != null && targetFailure.cause() == failure) {
                // Jet logs and serializes the failure, including the connector's cause.
                // Keep the owner's redacted trace and expose only its catalog parameters.
                var safe = targetFailure.publicFailure().params();
                var args = new java.util.LinkedHashMap<String, Object>();
                failure.code().placeholders().forEach(key ->
                        args.put(key, safe.getOrDefault(key, "[diagnostic unavailable]")));
                refusal = failure.withoutCause(args);
                targetFailure = new FailureFact(refusal, targetFailure.diagnostic(), targetFailure.publicFailure());
            } else if (REFUSALS.contains(failure.code()) || failedFenceCleanup(failure)) {
                // A failed rollback can attach raw connector text to an otherwise safe refusal.
                refusal = failure.getSuppressed().length == 0 ? failure : failure.withoutCause(failure.args());
            } else {
                throw failure;
            }
            return refusal;
        }

        // Preserve synchronous admission refusals. A failed rollback at the final
        // fence must reach the failure registry without its suppressed connector text.
        private static boolean failedFenceCleanup(TapstateException failure) {
            return failure.getSuppressed().length != 0 && (failure.code() == EngineError.EXECUTION_NOT_AUTHORIZED
                    || failure.code() == IoError.WORKLOAD_CLAIM_FENCED);
        }

        private CompletionStage<WriteResult> deliver(List<Envelope> records) {
            open();
            long written = 0;
            boolean changed = false;
            for (var record : records) {
                if (record.position() != null) {
                    if (!complete) throw ThreeLayerStorePort.refused();
                    changes.accept(record);
                    changed = true;
                } else {
                    if (!step.equals(record.src()) || record.after() == null) throw ThreeLayerStorePort.refused();
                    if (complete) continue;
                    if (!load.fact(identity(record.after()), record.after()))
                        throw new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE,
                                Map.of("chain", fact.binding().run().miningChainId()), null);
                }
                written++;
            }
            if (changed) load.scheduleCleanup();
            return CompletableFuture.completedFuture(new WriteResult(written, records.size()));
        }

        private String identity(Map<String, Object> image) {
            var values = factKeys.stream().map(image::get).toList();
            if (values.stream().anyMatch(value -> ConvertedValue.unwrap(value) == null))
                throw NativeJoinTargetApplications.refused(fact.binding().run().scope().pipelineId());
            try {
                return fact.binding().snapshotEpoch() + "/" + java.util.Base64.getUrlEncoder()
                        .withoutPadding().encodeToString(RowKeyV1.encode(Map.of("key", values)));
            } catch (RowKeyV1.UnsupportedValueException unsupported) {
                throw new TapstateException(IoError.DOCUMENT_INVALID,
                        Map.of("id", fact.binding().run().scope().pipelineId(), "field", "join-fact-key"), unsupported);
            }
        }

        @Override public void snapshotDelivered(String stream) {
            if (refusal != null) throw refusal;
            // Only the driving stream owns the scan. A dimension bound cannot retire unseen facts.
            if (!fact.stream().equals(stream)) return;
            try {
                open();
                if (!complete) {
                    load.covered(scan);
                    complete = true;
                }
            } catch (TapstateException failure) {
                throw recordRefusal(failure);
            }
        }

        @Override public void close() {
            if (load != null) load.close();
        }
    }
}
