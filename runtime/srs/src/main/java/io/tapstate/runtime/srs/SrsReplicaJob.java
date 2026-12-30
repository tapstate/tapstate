package io.tapstate.runtime.srs;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.config.JobConfig;
import com.hazelcast.jet.config.ProcessingGuarantee;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.runtime.engine.StageTimer;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsReplicaControl;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;

/** Member-local Jet vertices for replica tables. Durable table authority is supplied by the caller. */
public final class SrsReplicaJob {
    private static final String PREFIX = "tapstate.srs.replica.";
    private final Job job;
    private final Map<String, Slot> slots;

    private SrsReplicaJob(Job job, Map<String, Slot> slots) {
        this.job = job;
        this.slots = slots;
    }

    /** Only an opaque local registration key travels in Jet's graph. Factories may contain connector resources. */
    public static SrsReplicaJob submit(HazelcastInstance member, Map<String, Supplier<SrsReplicaTableRun>> tables) {
        return submit(member, tables, () -> {});
    }

    /** Check local storage availability even between remote authority reads on empty tables. */
    public static SrsReplicaJob submit(HazelcastInstance member, Map<String, Supplier<SrsReplicaTableRun>> tables,
            Runnable requireActive) {
        Objects.requireNonNull(member, "member");
        Objects.requireNonNull(requireActive, "requireActive");
        if (tables.isEmpty()) throw new IllegalArgumentException("replica job requires a table");
        String registration = PREFIX + UUID.randomUUID();
        var address = member.getCluster().getLocalMember().getAddress();
        var slots = new LinkedHashMap<String, Slot>();
        var dag = new DAG();
        tables.forEach((table, factory) -> {
            if (table == null || table.isBlank()) throw new IllegalArgumentException("replica table is blank");
            slots.put(table, new Slot(factory, requireActive));
            dag.newVertex("replica." + table, ProcessorMetaSupplier.forceTotalParallelismOne(
                    new LocalSupplier(registration, table), address)).localParallelism(1);
        });
        var original = new Registry(Map.copyOf(slots));
        var context = member.getUserContext();
        context.put(registration, original);
        Runnable cleanup = () -> {
            context.remove(registration, original);
            original.slots().values().forEach(Slot::end);
        };
        try {
            Job submitted = member.getJet().newJob(dag, new JobConfig().setName(registration)
                    .setProcessingGuarantee(ProcessingGuarantee.NONE).setAutoScaling(false)
                    .setSuspendOnFailure(false));
            submitted.getFuture().whenComplete((ignored, failure) -> cleanup.run());
            return new SrsReplicaJob(submitted, original.slots());
        } catch (RuntimeException | Error failure) {
            cleanup.run();
            throw failure;
        }
    }

    public Job job() { return job; }

    public boolean hasTable(String table) { return slots.containsKey(table); }

    /** Pause this vertex after settling its in-flight write and transferring the table's durable authority. */
    public CompletableFuture<SrsReplicaControl> handoff(String table, String successor) {
        return slot(table).request(Objects.requireNonNull(successor, "successor"));
    }

    /** Retain the vertex for later hand-back while releasing the original drained writer. */
    public CompletableFuture<SrsReplicaControl> pause(String table) {
        return slot(table).request(null);
    }

    /** Wake an original idle vertex with the newly assigned table authority. */
    public void attach(String table, Supplier<SrsReplicaTableRun> factory) {
        slot(table).attach(factory);
    }

    public Optional<Throwable> failure(String table) { return slot(table).failure(); }

    /** Exact drained control eligible for one reattachment at this replay position. */
    public Optional<SrsReplicaControl> retryableRejection(String table) {
        return slot(table).retryableRejection();
    }

    private Slot slot(String table) {
        Slot found = slots.get(table);
        if (found == null) throw new IllegalArgumentException("replica vertex is absent");
        return found;
    }

    private record Registry(Map<String, Slot> slots) {
    }

    private record Handoff(String successor, CompletableFuture<SrsReplicaControl> result) {
    }

    private static final class Slot {
        private final Runnable requireActive;
        private Supplier<SrsReplicaTableRun> next;
        private boolean active;
        private boolean ended;
        private Throwable failure;
        private SrsReplicaControl retryable;
        private SrsReplicaControl lastRetry;
        private Handoff handoff;

        private Slot(Supplier<SrsReplicaTableRun> factory, Runnable requireActive) {
            this.requireActive = requireActive;
            next = factory; // A restored home DAG can retain an idle table vertex during its rebuild.
        }

        synchronized Supplier<SrsReplicaTableRun> take() {
            Supplier<SrsReplicaTableRun> selected = next;
            next = null;
            active = selected != null;
            return selected;
        }

        synchronized void attach(Supplier<SrsReplicaTableRun> factory) {
            if (ended || active || next != null) throw fenced();
            if (retryable != null) lastRetry = retryable;
            retryable = null;
            failure = null;
            next = Objects.requireNonNull(factory, "factory");
        }

        synchronized CompletableFuture<SrsReplicaControl> request(String successor) {
            if (ended || !active || handoff != null) return CompletableFuture.failedFuture(fenced());
            var result = new CompletableFuture<SrsReplicaControl>();
            handoff = new Handoff(successor, result);
            return result;
        }

        synchronized Handoff pendingHandoff() { return handoff; }

        synchronized Optional<Throwable> failure() { return Optional.ofNullable(failure); }

        synchronized Optional<SrsReplicaControl> retryableRejection() {
            return Optional.ofNullable(retryable);
        }

        synchronized void drained(SrsReplicaControl result) {
            Handoff request = handoff;
            handoff = null;
            active = false;
            request.result().complete(result);
        }

        synchronized void failed(Throwable cause, SrsReplicaControl drained) {
            if (cause instanceof io.tapstate.spi.sink.SinkWriteNotApplied && drained != null
                    && drained.writer() == null && drained.pendingWrite() == null
                    && (drained.phase() == SrsReplicaControl.Phase.CATCHING_UP || drained.phase() == SrsReplicaControl.Phase.READY)
                    && (lastRetry == null || drained.generation() != lastRetry.generation()
                            || drained.acknowledgedThrough() != lastRetry.acknowledgedThrough())) {
                retryable = drained;
            }
            Handoff request = handoff;
            handoff = null;
            active = false;
            failure = cause;
            if (request != null) request.result().completeExceptionally(cause);
        }

        synchronized void end() {
            ended = true;
            if (handoff != null) failed(fenced(), null);
            next = null;
        }
    }

    private static final class LocalSupplier implements com.hazelcast.jet.core.ProcessorSupplier {
        private final String registration;
        private final String table;
        private transient Slot slot;

        private LocalSupplier(String registration, String table) {
            this.registration = registration;
            this.table = table;
        }

        @Override public void init(Context context) {
            Object local = context.hazelcastInstance().getUserContext().get(registration);
            if (!(local instanceof Registry registry)) throw fenced();
            slot = registry.slots().get(table);
            if (slot == null) throw fenced();
        }

        @Override public Collection<? extends Processor> get(int count) {
            if (count != 1 || slot == null) throw fenced();
            return List.of(new TableProcessor(slot));
        }
    }

    private static final class TableProcessor extends AbstractProcessor implements Staged {
        private final Slot slot;
        private SrsReplicaTableRun run;
        private CompletableFuture<SrsReplicaControl> work;
        private StageTimer timer;
        private long workStarted;
        private long workRevision;
        private int acknowledgementRetries;

        private TableProcessor(Slot slot) {
            this.slot = slot;
        }

        @Override public Stage stage() { return Stage.SINK; }

        @Override protected void init(Context context) {
            timer = StageTimer.of(stage(), context);
        }

        @Override public boolean isCooperative() { return false; }

        @Override public boolean complete() {
            advance();
            // A drained vertex stays available for the next table attachment until the job is cancelled.
            return false;
        }

        private void advance() {
            try {
                if (run == null) {
                    Supplier<SrsReplicaTableRun> factory = slot.take();
                    if (factory == null) return;
                    run = Objects.requireNonNull(factory.get(), "table run");
                }
                if (!settled()) return;
                Handoff handoff = slot.pendingHandoff();
                if (handoff != null && run.hasCompletedOperation()) {
                    workRevision = run.control().revision();
                    workStarted = timer.begin();
                    work = run.acknowledgeCompletedOperation().toCompletableFuture();
                    return;
                }
                if (handoff == null) {
                    if (run.idle(System.nanoTime(), slot.requireActive)) return;
                    workRevision = run.control().revision();
                    workStarted = timer.begin();
                    work = run.pump().toCompletableFuture();
                    return;
                }
                SrsReplicaControl transferred = handoff.successor() == null ? run.pause() : run.handoff(handoff.successor());
                closeRun();
                slot.drained(transferred);
            } catch (RuntimeException failure) {
                // Retain the original local completion receipt when only its CACHE acknowledgement failed.
                if (run != null && run.hasCompletedOperation() && acknowledgementRetries++ < 3) {
                    work = null;
                    return;
                }
                failRun(failure);
            }
        }

        private boolean settled() {
            if (work == null) return true;
            if (!work.isDone()) return false;
            var completed = work.join();
            work = null;
            // An empty replay poll leaves the replica revision unchanged.
            if (completed.revision() != workRevision) timer.end(workStarted);
            acknowledgementRetries = 0;
            return true;
        }

        private void failRun(Throwable cause) {
            while (cause instanceof CompletionException && cause.getCause() != null) cause = cause.getCause();
            SrsReplicaControl drained = null;
            try {
                var failedRun = run;
                closeRun();
                if (failedRun != null) drained = failedRun.control();
            } catch (RuntimeException closeFailure) {
                if (closeFailure != cause) cause.addSuppressed(closeFailure);
            }
            slot.failed(cause, drained);
        }

        @Override public void close() {
            try {
                closeRun();
            } finally {
                slot.end();
            }
        }

        private void closeRun() {
            SrsReplicaTableRun original = run;
            run = null;
            work = null;
            acknowledgementRetries = 0;
            if (original != null) original.close();
        }
    }

    private static TapstateException fenced() {
        return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }
}
