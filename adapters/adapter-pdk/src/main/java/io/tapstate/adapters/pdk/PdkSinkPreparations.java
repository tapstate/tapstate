package io.tapstate.adapters.pdk;

import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.sink.OnFullLoad;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.internal.PreparedTargetReader;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SinkPreparationStore;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.core.common.TapstateException;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/** One sink's immutable target inputs over the coordinator's already frozen complete roster. */
public final class PdkSinkPreparations {
    private final SinkPreparationStore store;
    private final PipelineIntentScope scope;
    private final PipelineNode node;
    private final PipelineNode.Purpose purpose;
    private final OnFullLoad policy;
    private final boolean fullLoad;
    /** Compact the immutable submission between planning and member opens. */
    public record FrozenTargets(Map<String, TargetTable> logical, Map<String, TargetIdentityPlan> physical) {
        public static FrozenTargets of(Map<String, TargetTable> logical, Map<String, TargetIdentityPlan> physical) {
            return PdkWriterModels.compact(logical, physical);
        }
    }

    /** Member-local immutable projections for a single sink and original execution. */
    public static final class RunModels implements AutoCloseable {
        final PdkRuntimeModels cache = new PdkRuntimeModels();
        private final Map<PdkWriterModels.Version, PdkRuntimeModels.Entry<PdkWriterModels.Model>> models =
                new java.util.HashMap<>();
        private boolean closed;

        synchronized PdkRuntimeModels.Entry<PdkWriterModels.Model> bind(PdkWriterModels.Version key,
                byte[] body, PdkWriterModels.Model initial) {
            if (closed) return null;
            return models.computeIfAbsent(key, ignored -> cache.seed(body, initial,
                    models.size() < 2 ? java.util.concurrent.ForkJoinPool.commonPool() : null));
        }

        @Override public synchronized void close() {
            closed = true;
            models.clear();
            cache.close();
        }
    }

    RunModels runModels() { return opening.models; }

    public static final class OpeningFacts {
        private final RunModels models;
        public OpeningFacts() { this(null); }
        public OpeningFacts(RunModels models) { this.models = models; }

        private record Read(SinkPreparationStore.Input input, WorkloadClaimFence execution) {}
        private final Map<SinkPreparationStore.Input, Boolean> ready = new ConcurrentHashMap<>();
        private final Map<Read, CompletableFuture<byte[]>> reading = new ConcurrentHashMap<>();

        // Share only overlapping misses in this writer group. Later misses must verify the receipt again.
        CompletableFuture<byte[]> load(SinkPreparationStore.Input input, WorkloadClaimFence execution, Supplier<byte[]> read) {
            var key = new Read(input, execution);
            var current = new CompletableFuture<byte[]>();
            var pending = reading.putIfAbsent(key, current);
            if (pending != null) return pending;
            try {
                current.complete(read.get());
            } catch (RuntimeException | Error failure) {
                current.completeExceptionally(failure);
                throw failure;
            } finally {
                reading.remove(key, current);
            }
            return current;
        }

        private final java.util.concurrent.atomic.AtomicReference<SharedSinkConnectors.NoteIdentity> notes =
                new java.util.concurrent.atomic.AtomicReference<>();
    }
    private final OpeningFacts opening;
    private final WorkloadClaimFence execution;
    public PdkSinkPreparations(SinkPreparationStore store,PipelineIntentScope scope,PipelineNode node,
            PipelineNode.Purpose purpose,OnFullLoad policy,boolean fullLoad) {
        this(store, scope, node, purpose, policy, fullLoad, new OpeningFacts());
    }
    public PdkSinkPreparations(SinkPreparationStore store,PipelineIntentScope scope,PipelineNode node,
            PipelineNode.Purpose purpose,OnFullLoad policy,boolean fullLoad,OpeningFacts opening) {
        this(store, scope, node, purpose, policy, fullLoad, opening, null);
    }

    private PdkSinkPreparations(SinkPreparationStore store, PipelineIntentScope scope, PipelineNode node,
            PipelineNode.Purpose purpose, OnFullLoad policy, boolean fullLoad, OpeningFacts opening,
            WorkloadClaimFence execution) {
        this.store=Objects.requireNonNull(store,"store");this.scope=Objects.requireNonNull(scope,"scope");
        this.node=Objects.requireNonNull(node,"node");this.purpose=Objects.requireNonNull(purpose,"purpose");
        this.policy=Objects.requireNonNull(policy,"policy");this.fullLoad=fullLoad;
        this.opening=Objects.requireNonNull(opening,"opening");
        this.execution = execution;
        if (!scope.pipelineId().equals(node.pipelineId())) throw new IllegalArgumentException("sink node belongs to another Pipeline");
    }
    PdkSinkPreparations forExecution(WorkloadClaimFence original) {
        if(original.key().type()!=io.tapstate.spi.store.WorkloadClaimType.PIPELINE_ACTUATION || original.executionGeneration()<1
                || !scope.clusterId().equals(original.key().clusterId()) || !scope.pipelineId().equals(original.key().resourceId()))throw fenced();
        if (execution != null) {
            if (!execution.equals(original)) throw fenced();
            return this;
        }
        return new PdkSinkPreparations(store, scope, node, purpose, policy, fullLoad, opening, original);
    }

    boolean canAwait(SinkPreparationStore.Snapshot pending) {
        return execution != null && execution.equals(pending.originalClaim());
    }
    void requireInputs(PipelineNode actualNode,PipelineNode.Purpose actualPurpose,OnFullLoad actualPolicy,boolean actualFullLoad) {
        if(!node.equals(actualNode) || purpose!=actualPurpose || policy!=actualPolicy || fullLoad!=actualFullLoad)throw fenced();
    }
    /** Internal transport through connector catch boundaries; the public boundary restores the original host failure. */
    static final class HostInvariant extends RuntimeException {
        final RuntimeException original;
        HostInvariant(RuntimeException original){super(null,null,false,false);this.original=original;}
    }
    static <T>T host(java.util.function.Supplier<T> action) {
        try{return action.get();}catch(TapstateException coded){throw coded;}catch(RuntimeException invariant){throw new HostInvariant(invariant);}
    }
    private static TapstateException fenced(){return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null);}
    SinkPreparationStore.Snapshot load(TargetTable target){if(target==null)throw new TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED,Map.of("pipeline",scope.pipelineId()),null);return store.load(input(target));}
    SinkPreparationStore.Attempt begin(TargetTable target){return store.begin(input(target));}
    void complete(SinkPreparationStore.Attempt original,boolean created){store.complete(original,new SinkPreparationStore.Result(created));}
    void requireReady(TargetTable target){if(load(target).phase()!=SinkPreparationStore.Phase.READY)throw new TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED,Map.of("pipeline",scope.pipelineId()),null);}
    java.util.Set<String> readyTables(java.util.Collection<TargetTable> targets) {
        var inputs = targets.stream().map(this::input).distinct().toList();
        var ready = new java.util.HashSet<String>();
        for (var receipt : store.loadMany(inputs)) {
            if (receipt.phase() == SinkPreparationStore.Phase.READY) ready.add(receipt.input().key().target());
        }
        return ready;
    }
    void requireReady(java.util.Collection<TargetTable> targets) {
        var inputs = targets.stream().map(this::input).distinct().filter(input -> !opening.ready.containsKey(input)).toList();
        if (inputs.isEmpty()) return;
        var batch = store instanceof PreparedTargetReader reader ? reader.readReceipts(inputs)
                : new PreparedTargetReader.Batch(store.loadMany(inputs), java.util.Set.of());
        var snapshots = batch.receipts();
        if (snapshots.size() != inputs.size() || snapshots.stream().anyMatch(row -> row.phase() != SinkPreparationStore.Phase.READY))
            throw new TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED,Map.of("pipeline",scope.pipelineId()),null);
        inputs.forEach(input -> opening.ready.put(input, batch.modeled().contains(input)));
    }
    SharedSinkConnectors.NoteIdentity openedNotes() { return opening.notes.get(); }
    void rememberOpenedNotes(SharedSinkConnectors.NoteIdentity notes) { opening.notes.set(notes); }
    java.util.function.Supplier<byte[]> reload(TargetTable target, java.util.function.Supplier<FrozenModel> fallback) {
        if (!(store instanceof PreparedTargetReader reader) || target.hasDeferredDecimal()) return fallback.get();
        var expected = input(target);
        if (!Boolean.TRUE.equals(opening.ready.get(expected))) return fallback.get();
        return () -> {
            try {
                return opening.load(expected, execution, () -> host(() -> reader.readPreparedTarget(expected).orElseThrow(() ->
                        new TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED, Map.of("pipeline", scope.pipelineId()), null)))).join();
            } catch (CompletionException failure) {
                if (failure.getCause() instanceof RuntimeException cause) throw cause;
                if (failure.getCause() instanceof Error cause) throw cause;
                throw failure;
            }
        };
    }

    private SinkPreparationStore.Input input(TargetTable target){return input(scope,node,purpose,policy,fullLoad,target);}
    public static SinkPreparationStore.Input input(PipelineIntentScope scope,PipelineNode node,PipelineNode.Purpose purpose,
            OnFullLoad policy,boolean fullLoad,TargetTable target) {
        if(!scope.pipelineId().equals(node.pipelineId()))throw new IllegalArgumentException("sink node belongs to another Pipeline");
        return new SinkPreparationStore.Input(new SinkPreparationStore.Key(scope,purpose,node.nodeId(),target.name()),modelHash(target),
                io.tapstate.core.model.OnFullLoad.valueOf(policy.name()), fullLoad,
                target.matchFields() == null ? java.util.List.of() : target.matchFields(), target.matchOriginHash());
    }
    /** The original encoding and hash are shared with storage without an adapter dependency. */
    public static io.tapstate.core.common.PreparedTargetModel model(TargetTable target) {
        return new io.tapstate.core.common.PreparedTargetModel(target.name(),target.fields().stream().map(field ->
                new io.tapstate.core.common.PreparedTargetModel.Field(field.name(),field.type(),field.primaryKey(),field.inferredType(),field.numericType(),field.stringType())).toList(),
                target.indexes().stream().map(index -> new io.tapstate.core.common.PreparedTargetModel.Index(index.fields(),index.unique(),index.constrainsEveryRow())).toList());
    }
    public static String modelHash(TargetTable target) { return model(target).modelHash(); }
    public static TargetTable target(byte[] canonical,io.tapstate.spi.sink.UnwindIdentity identity) {
        var model=io.tapstate.core.common.PreparedTargetModel.decode(canonical);
        return new TargetTable(model.name(),model.fields().stream().map(field -> new io.tapstate.spi.sink.TargetField(
                field.name(),field.type(),field.primaryKey(),field.inferredType(),field.numericType(),field.stringType())).toList(),
                model.indexes().stream().map(index -> new io.tapstate.spi.sink.TargetIndex(index.fields(),index.unique(),index.constrainsEveryRow())).toList(),identity);
    }
    public static SinkPreparationStore.Prepared prepared(PipelineIntentScope scope,PipelineNode node,PipelineNode.Purpose purpose,
            OnFullLoad policy,boolean fullLoad,TargetTable target) {
        return new SinkPreparationStore.Prepared(input(scope,node,purpose,policy,fullLoad,target),model(target).canonical());
    }
}
