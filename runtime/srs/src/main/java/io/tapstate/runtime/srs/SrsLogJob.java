package io.tapstate.runtime.srs;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.config.JobConfig;
import com.hazelcast.jet.config.ProcessingGuarantee;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.runtime.engine.StageTimer;
import io.tapstate.spi.store.IoError;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** One capture-owned, member-local Jet Job for a physical shared log chain. */
public final class SrsLogJob {
    private static final String PREFIX = "tapstate.srs.log.";
    private static final String REGISTRATION = "srs-log-registration";
    private final Job job;
    private final Opening opening;

    private SrsLogJob(Job job, Opening opening) {
        this.job = job;
        this.opening = opening;
    }

    public static SrsLogJob submit(HazelcastInstance member, String chain, Supplier<NativeSrsCaptureRunUnit.Tail> source) {
        String name = PREFIX + chain;
        String key = name + "/" + UUID.randomUUID();
        var opening = new Opening(source);
        var address = member.getCluster().getLocalMember().getAddress();
        var graph = new DAG();
        graph.newVertex("capture-log", ProcessorMetaSupplier.forceTotalParallelismOne(new LocalSupplier(key), address))
                .localParallelism(1);
        var config = new JobConfig().setName(name).setArgument(REGISTRATION, key)
                .setProcessingGuarantee(ProcessingGuarantee.NONE).setAutoScaling(false).setSuspendOnFailure(false);
        member.getUserContext().put(key, opening);
        try {
            var submitted = submitOrReadBack(member, graph, config);
            if (!key.equals(submitted.getConfig().getArgument(REGISTRATION))) throw fenced();
            submitted.getFuture().whenComplete((ignored, failure) -> {
                member.getUserContext().remove(key, opening);
                opening.jobCompleted(failure);
            });
            return new SrsLogJob(submitted, opening);
        } catch (RuntimeException | Error failure) {
            opening.stopping.set(true);
            member.getUserContext().remove(key, opening);
            throw failure;
        }
    }

    private static Job submitOrReadBack(HazelcastInstance member, DAG graph, JobConfig config) {
        try {
            return member.getJet().newJobIfAbsent(graph, config);
        } catch (RuntimeException failure) {
            var observed = member.getJet().getJob(config.getName());
            if (observed != null && config.getArgument(REGISTRATION).equals(observed.getConfig().getArgument(REGISTRATION))) {
                return observed;
            }
            throw failure;
        }
    }

    public Job job() { return job; }

    /** Jet tried to run this registration again without an explicit stop by the owner. */
    public boolean restarted() { return opening.restarted && !opening.stopping.get(); }

    public NativeSrsCaptureRunUnit.Tail opened() {
        try {
            return opening.started.join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            if (failure.getCause() instanceof Error error) throw error;
            throw failure;
        }
    }

    /** Stops the admitted reader and releases the name after the original reader has exited. */
    public void stop() {
        opening.stopping.set(true);
        if (!job.getFuture().isDone()) job.cancel();
        job.getFuture().handle((ignored, failure) -> null).join();
    }

    static final class Opening {
        private Supplier<NativeSrsCaptureRunUnit.Tail> source;
        private long currentExecution;
        private long openerExecution;
        private boolean claimed;
        private final AtomicBoolean stopping = new AtomicBoolean();
        final CompletableFuture<NativeSrsCaptureRunUnit.Tail> started = new CompletableFuture<>();
        private volatile boolean restarted;

        Opening(Supplier<NativeSrsCaptureRunUnit.Tail> source) { this.source = source; }

        synchronized void initialized(long execution) {
            currentExecution = execution;
        }

        synchronized Supplier<NativeSrsCaptureRunUnit.Tail> takeSource(long execution) {
            if (execution != currentExecution) return null;
            if (claimed) {
                if (execution != openerExecution) restarted = true;
                return null;
            }
            // Each factory holds one epoch and start position. Only one execution may use it.
            claimed = true;
            openerExecution = execution;
            var first = source;
            source = null;
            return first;
        }

        synchronized void executionClosed(long execution) {
            // Jet closes the old processor before running a replacement. Complete any
            // abandoned result at that boundary while preserving a still-running opener.
            if (claimed && execution == openerExecution && !started.isDone())
                started.completeExceptionally(fenced());
        }

        void jobCompleted(Throwable failure) {
            if (failure != null) started.completeExceptionally(failure);
            // A restart only releases the job name. The first opener still owns its result or failure.
            else if (!restarted || stopping.get()) started.completeExceptionally(fenced());
        }
    }

    private static final class LocalSupplier implements ProcessorSupplier {
        private final String registration;
        private transient Opening opening;
        private transient long execution;

        LocalSupplier(String registration) { this.registration = registration; }

        @Override public void init(Context context) {
            if (!(context.hazelcastInstance().getUserContext().get(registration) instanceof Opening local)) throw fenced();
            opening = local;
            execution = context.executionId();
            opening.initialized(execution);
        }

        @Override public Collection<? extends Processor> get(int count) {
            if (count != 1 || opening == null) throw fenced();
            return List.of(new LogProcessor(opening, execution));
        }
    }

    private static final class LogProcessor extends AbstractProcessor implements Staged {
        private final Opening opening;
        private final long execution;
        private NativeSrsCaptureRunUnit.Tail tail;
        private StageTimer timer;

        LogProcessor(Opening opening, long execution) {
            this.opening = opening;
            this.execution = execution;
        }

        @Override public Stage stage() { return Stage.SOURCE; }

        @Override protected void init(Context context) {
            timer = StageTimer.of(stage(), context);
        }

        @Override public boolean isCooperative() { return false; }

        @Override public boolean complete() {
            if (opening.stopping.get()) return true;
            if (tail == null) {
                var source = opening.takeSource(execution);
                if (source == null) return true; // Release the job name for recovery from the current checkpoint.
                try {
                    // Time opening the physical reader once. The tail runs outside this processor.
                    long started = timer.begin();
                    tail = source.get();
                    timer.end(started);
                    opening.started.complete(tail);
                } catch (RuntimeException | Error failure) {
                    opening.started.completeExceptionally(failure);
                    throw failure;
                }
            }
            return false;
        }

        @Override public void close() {
            try {
                if (tail != null) tail.close();
            } finally {
                opening.executionClosed(execution);
            }
        }
    }

    private static TapstateException fenced() {
        return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }
}
