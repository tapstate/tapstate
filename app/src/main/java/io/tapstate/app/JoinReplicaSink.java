package io.tapstate.app;

import com.hazelcast.function.SupplierEx;
import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.runtime.srs.RowKeyV1;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.runtime.engine.join.JoinStoresBinding;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.store.IoError;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** A direct current-result writer. Only original stream coordinates travel with the job. */
record JoinReplicaSink(String step, JoinPlan plan, List<String> factKeys,
        Map<String, JoinReplicaPreparation.Input> inputs, JoinStoresBinding stores,
        PdkSinkWriterFactory sink, String fingerprint) implements SupplierEx<SinkWriter> {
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
        var target = new JoinReplicaPreparation.Target(sink.config(), sink.targets().get(step), fingerprint);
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
        private long scan;
        private boolean complete;

        Writer(HazelcastInstance member, Admission admission, JoinReplicaPreparation.Target target, Runnable guard) {
            this.member = member;
            this.admission = admission;
            this.target = target;
            this.guard = guard;
        }

        private void open() {
            if (load != null) return;
            guard.run();
            var ready = admission.prepare(step, plan, inputs, target, guard);
            while (ready.isEmpty()) {
                if (Thread.currentThread().isInterrupted()) throw ThreeLayerStorePort.refused();
                java.util.concurrent.locks.LockSupport.parkNanos(250_000_000L);
                guard.run();
                ready = admission.prepare(step, plan, inputs, target, guard);
            }
            var authorized = ready.orElseThrow();
            var prepared = authorized.prepared();
            var proof = authorized.proof();
            var state = stores.bind(member, prepared.pipeline(), step);
            var candidate = prepared.openHandle(target, sink.joinPort(member),
                    java.util.concurrent.ForkJoinPool.commonPool(), state);
            try {
                guard.run();
                var checkpoint = prepared.results().admit(proof.challenge(), proof.receipt(), target.contract(), prepared.anchors());
                scan = candidate.beginScan();
                complete = checkpoint.complete();
                load = candidate;
            } catch (RuntimeException | Error failed) {
                candidate.close();
                throw failed;
            }
        }

        @Override public CompletionStage<WriteResult> write(List<Envelope> records) {
            open();
            for (var record : records) {
                if (!step.equals(record.src()) || record.after() == null) throw ThreeLayerStorePort.refused();
                // A completed scan can owe the outer consumer its final bound after a crash.
                // Only rows from the exact pinned snapshot reach this private edge.
                if (complete) continue;
                var values = factKeys.stream().map(record.after()::get).toList();
                if (values.stream().anyMatch(value -> ConvertedValue.unwrap(value) == null))
                    throw NativeJoinTargetApplications.refused(fact.binding().run().scope().pipelineId());
                String instance;
                try {
                    instance = fact.binding().snapshotEpoch() + "/" + java.util.Base64.getUrlEncoder()
                            .withoutPadding().encodeToString(RowKeyV1.encode(Map.of("key", values)));
                } catch (RowKeyV1.UnsupportedValueException unsupported) {
                    throw new TapstateException(IoError.DOCUMENT_INVALID,
                            Map.of("id", fact.binding().run().scope().pipelineId(), "field", "join-fact-key"), unsupported);
                }
                if (!load.fact(instance, record.after())) throw new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE,
                        Map.of("chain", fact.binding().run().miningChainId()), null);
            }
            return CompletableFuture.completedFuture(new WriteResult(complete ? 0 : records.size(), records.size()));
        }

        @Override public void snapshotDelivered(String stream) {
            if (inputs.values().stream().noneMatch(input -> input.stream().equals(stream))) return;
            open();
            if (!complete) {
                load.covered(scan);
                complete = true;
            }
        }

        @Override public void close() {
            if (load != null) load.close();
        }
    }
}
