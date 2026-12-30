package io.tapstate.adapters.pdk;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.spi.sink.internal.DocumentIdentity;
import io.tapstate.spi.sink.internal.SourceNumbers;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.sink.OnFullLoad;
import io.tapstate.spi.store.KeyedStateStore;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.SinkWriteNotApplied;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetTable;
import io.tapdata.pdk.apis.functions.connector.target.CreateIndexFunction;
import io.tapdata.pdk.apis.functions.connector.target.QueryByAdvanceFilterFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionBeginFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionCommitFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionRollbackFunction;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.sink.WriteResult;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.value.ByteData;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.function.Supplier;

/**
 * A write session over one sink connector, opened once and held across batches. Each write encodes the
 * row envelopes back to PDK record events and drives the connector's write function; the returned
 * stage completes with the count the target accepted, or exceptionally with a coded write failure.
 *
 * <p>The write intent is enforced here: append mode reforges updates and deletes into inserts (an
 * append-only stream), while upsert mode passes them through keyed. A schema-change event is handled by
 * the ddl policy — {@code fail} rejects the batch with a code, {@code ignore} drops it; applying a
 * schema change to the target is a later slice, so {@code apply} drops it for now.
 *
 * <p>The connector is driven against the resolved target table model — its columns and the primary key
 * an upsert matches on. When no model was resolved the connector is handed a bare table id and left to
 * infer structure and keying itself.
 *
 * <p>Writes run off the caller's thread so the call does not block; how many writes are in flight and
 * the backpressure that bounds them belong to the runtime, not this writer.
 */
final class PdkSinkWriter implements SinkWriter, io.tapstate.spi.sink.internal.NestDeleteWriter {

    // PDK alternatives and target transactions can be keyed by thread name on a shared connector.
    private static final ThreadFactory WRITER_THREADS =
            Thread.ofPlatform().daemon().name("tapstate-sink-write-", 1).factory();
    private static final String PARAM_CONNECTOR = "connector";
    private static final String PARAM_TABLE = "table";
    private static final String PARAM_DETAIL = "detail";
    private static final String DOCUMENT_ID = "_id";

    private final PdkConnector connector;
    private final WriteRecordFunction write;
    private final WriteMode mode;
    private final Map<String,String> writeAlternatives;
    private final DdlPolicy ddl;
    private Map<String, TargetTable> targets;
    private PdkSinkPreparations receipts;
    private final PdkTargetPreparation preparation;
    private Map<String, TargetIdentityPlan> identities = Map.of();
    private SinkConfig identityConfig;
    private boolean identityPrepared;
    private final Set<String> verifiedDeferredIdentities = new HashSet<>();
    private final Set<String> verifiedDeferredSelectedKeys = new HashSet<>();
    private MongoCatalogFallback catalogFallback;
    // What closing this writer does to its connector: stops and closes it, or - where the connector is shared
    // by the writers of one sink - lets go of this writer's hold on it.
    private final Runnable letGo;

    /** Immutable references to the resolved PDK descriptors shared by all batches of this stream. */
    record TableDescriptors(TapTable structure, TapTable write, boolean deferredDecimal) { }
    private final PdkWriterModels tableModels = new PdkWriterModels();
    private boolean bound;
    // Blocking connector calls must leave the shared async pool available for engine lifecycle callbacks.
    // Publishes worker identity for self-join avoidance; Thread manages its mutable state.
    @SuppressWarnings("java:S3077")
    private volatile Thread writeThread;
    private boolean delivering;
    private final ExecutorService writes = Executors.newSingleThreadExecutor(task -> {
        Thread thread = WRITER_THREADS.newThread(task);
        writeThread = thread;
        return thread;
    });
    private final Object lifecycle = new Object();
    private final Set<CompletableFuture<?>> pending = new HashSet<>();
    private boolean closed;
    private final java.util.concurrent.CountDownLatch closeFinished = new java.util.concurrent.CountDownLatch(1);

    PdkSinkWriter(PdkConnector connector, WriteRecordFunction write, WriteMode mode, DdlPolicy ddl, TargetTable target) {
        this(connector, write, mode, ddl, target == null ? Map.of() : Map.of(target.name(), target));
    }

    PdkSinkWriter(
            PdkConnector connector, WriteRecordFunction write, WriteMode mode, DdlPolicy ddl,
            Map<String, TargetTable> targets) {
        this(connector, write, mode, ddl, targets, (CreateIndexFunction) null);
    }

    PdkSinkWriter(
            PdkConnector connector, WriteRecordFunction write, WriteMode mode, DdlPolicy ddl,
            Map<String, TargetTable> targets, CreateIndexFunction createIndex) {
        this(connector, write, mode, ddl, targets, new PdkTargetPreparation(connector.context(),
                new ConnectorFunctions().supportCreateIndex(createIndex), OnFullLoad.APPEND, true, null, null));
    }

    PdkSinkWriter(PdkConnector connector, WriteRecordFunction write, SinkConfig config,
            Map<String, TargetTable> targets, KeyedStateStore stateStore) {
        this(connector, write, config, targets, stateStore, false);
    }

    /** As above, and where {@code preparedAhead}, a writer of tables prepared already, which prepares nothing. */
    PdkSinkWriter(PdkConnector connector, WriteRecordFunction write, SinkConfig config,
            Map<String, TargetTable> targets, KeyedStateStore stateStore, boolean preparedAhead) {
        this(connector, write, config, targets, stateStore, preparedAhead, null);
    }

    /**
     * As above, over a connector other writers share, which closing this one lets go of through {@code letGo}
     * rather than stopping; null for a connector of this writer's own.
     */
    PdkSinkWriter(PdkConnector connector, WriteRecordFunction write, SinkConfig config,
            Map<String, TargetTable> targets, KeyedStateStore stateStore, boolean preparedAhead, Runnable letGo) {
        this(connector, write, config, targets, stateStore, preparedAhead, letGo,
                io.tapstate.core.model.PipelineNode.Purpose.SYNC);
    }

    PdkSinkWriter(PdkConnector connector, WriteRecordFunction write, SinkConfig config,
            Map<String, TargetTable> targets, KeyedStateStore stateStore, boolean preparedAhead, Runnable letGo,
            io.tapstate.core.model.PipelineNode.Purpose purpose) {
        this(connector,write,config,targets,stateStore,preparedAhead,letGo,purpose,null);
    }

    PdkSinkWriter(PdkConnector connector,WriteRecordFunction write,SinkConfig config,
            Map<String,TargetTable> targets,KeyedStateStore stateStore,boolean preparedAhead,Runnable letGo,
            io.tapstate.core.model.PipelineNode.Purpose purpose,PdkSinkPreparations receipts) {
        this(connector,write,config,targets,stateStore,preparedAhead,letGo,purpose,receipts,null);
    }

    PdkSinkWriter(PdkConnector connector,WriteRecordFunction write,SinkConfig config,
            Map<String,TargetTable> targets,KeyedStateStore stateStore,boolean preparedAhead,Runnable letGo,
            io.tapstate.core.model.PipelineNode.Purpose purpose,PdkSinkPreparations receipts,
            Map<String,TargetIdentityPlan> plannedIdentities) {
        this(connector,write,config,targets,stateStore,preparedAhead,letGo,purpose,receipts,plannedIdentities,io.tapstate.spi.capture.SourceOperationObserver.NONE);
    }
    PdkSinkWriter(PdkConnector connector,WriteRecordFunction write,SinkConfig config,
            Map<String,TargetTable> targets,KeyedStateStore stateStore,boolean preparedAhead,Runnable letGo,
            io.tapstate.core.model.PipelineNode.Purpose purpose,PdkSinkPreparations receipts,
            Map<String,TargetIdentityPlan> plannedIdentities,io.tapstate.spi.capture.SourceOperationObserver observer) {
        this(connector, write, config.writeMode(), config.ddl(), targets,
                new PdkTargetPreparation(connector.connectorId(), connector.context(), connector.functions(),
                        config.onFullLoad(), config.fullLoad(), config.node(), stateStore, preparedAhead, purpose, connector::requireActive,receipts), letGo);
        withOperationObserver(observer);
        this.receipts = receipts;
        identityConfig = config;
        identities = PdkTargetIdentityPlanner.assess(connector, config, this.targets,observer);
        identities.values().forEach(TargetIdentityProjection::requireUsable);
        PdkTargetIdentityPlanner.requireSame(config, plannedIdentities, identities);
    }

    private PdkSinkWriter(PdkConnector connector, WriteRecordFunction write, WriteMode mode, DdlPolicy ddl,
            Map<String, TargetTable> targets, PdkTargetPreparation preparation) {
        this(connector, write, mode, ddl, targets, preparation, null);
    }

    private PdkSinkWriter(PdkConnector connector, WriteRecordFunction write, WriteMode mode, DdlPolicy ddl,
            Map<String, TargetTable> targets, PdkTargetPreparation preparation, Runnable letGo) {
        this.letGo = letGo != null ? letGo : () -> {
            connector.stopQuietly();
            connector.close();
        };
        this.connector = connector;
        this.writeAlternatives=connector.writeAlternatives(mode);
        this.write = write;
        this.mode = mode;
        this.ddl = ddl;
        this.targets = targets == null ? Map.of() : Map.copyOf(targets);
        this.preparation = preparation;
    }

    /** Prepare selected tables even when their source snapshot contains no rows. */
    void prepareTargets() throws Throwable {
        prepareTargets(true);
    }

    private void bindModels() {
        if (bound) return;
        targets.forEach((stream, target) -> tableModels.bind(stream, target, identities.get(stream), receipts, connector.connectorId()));
        targets = tableModels.targets();
        if (!identities.isEmpty()) identities = tableModels.identities();
        bound = true;
    }

    private void prepareTargets(boolean opening) throws Throwable {
        bindModels();
        connector.underLoader(() -> {
            for (Map.Entry<String, TargetTable> entry : targets.entrySet()) {
                TargetTable target = projectedTarget(entry.getKey(), entry.getValue());
                PdkSinkKeyConstraints.validateMatchFieldNames(connector.connectorId(), target);
                if (target.hasDeferredDecimal()) continue;
                TapTable table = tableModel(entry.getKey(), target).structure();
                if (opening) preparation.prepareAtOpen(target, table);
                else preparation.prepare(target, table);
            }
            if (identityConfig != null) {
                PdkTargetIdentityPlanner.verifyEagerTargets(connector, identityConfig, targets, identities, operationObserver);
                identityPrepared = true;
            }
            return null;
        });
    }

    private TableDescriptors tableModel(String stream, TargetTable target) {
        bindModels();
        return tableModels.descriptors(stream, () -> descriptors(target));
    }

    private TableDescriptors descriptors(TargetTable target) {
        TapTable resolved = TargetTapTable.build(target);
        connector.resolveTargetTypes(resolved);
        boolean deferredDecimal = target.hasDeferredDecimal();
        if (target.matchFields() == null) return new TableDescriptors(resolved, resolved, deferredDecimal);
        TapTable writeTable = TargetTapTable.buildForWrite(target);
        connector.resolveTargetTypes(writeTable);
        return new TableDescriptors(resolved, writeTable, deferredDecimal);
    }

    /** The connector this writer drives, and the state scope it was opened under. */
    PdkConnector connector() {
        return connector;
    }

    private boolean replicaWriteEvidence;
    private PdkValueConversions replicaConversions;
    private Map<String, String> replicaAlternatives;

    PdkSinkWriter withReplicaWriteEvidence() {
        replicaWriteEvidence = connector.verifiedMongoArtifact();
        replicaConversions = new PdkValueConversions(connector.codecs(), true);
        return this;
    }

    private io.tapstate.spi.capture.SourceOperationObserver operationObserver=io.tapstate.spi.capture.SourceOperationObserver.NONE;
    PdkSinkWriter withOperationObserver(io.tapstate.spi.capture.SourceOperationObserver observer){operationObserver=java.util.Objects.requireNonNull(observer);preparation.withOperationObserver(observer);return this;}
    PdkSinkWriter withCatalogFallback(MongoCatalogFallback fallback){catalogFallback=fallback;return this;}
    private void operation(String table,Throwable failure){
        try{operationObserver.completed(table,io.tapstate.spi.capture.SourceOperationObserver.Capability.TARGET_WRITE,failure);}
        catch(RuntimeException unavailable){org.slf4j.LoggerFactory.getLogger(getClass()).warn("Target operation collection is degraded");}
    }
    @Override
    public CompletionStage<WriteResult> write(List<Envelope> records) {
        // A cancelled stage releases the caller's batch even while its interrupted callback unwinds.
        List<Envelope> batch = List.copyOf(records);
        return submit(() -> deliver(batch));
    }

    @Override
    public CompletionStage<WriteResult> deleteNestRoot(Envelope row, boolean replay, List<String> ownerFields,
            io.tapstate.spi.sink.internal.NestDeleteWriter.Receipt receipt) {
        return submit(() -> {
            var target = projectedTarget(row.src(), targets.get(row.src()));
            if (!PdkNestDelete.supported(connector, target, ownerFields) || identityConfig == null
                    || identityConfig.node() == null || !PdkNestDelete.readsPrimary(identityConfig.settings())) {
                if (!replay) return deliver(List.of(row));
                throw new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                        Map.of(PARAM_CONNECTOR, connector.connectorId(), PARAM_TABLE,
                                target == null ? row.src() : target.name(), PARAM_DETAIL,
                                "Root delete replay needs original document ownership. Preserve the checkpoint and reconcile the target."),
                        null);
            }
            try {
                var result = connector.underLoader(() -> {
                    var encoded = (TapDeleteRecordEvent) encode(row, target);
                    return new PdkNestDelete(connector, target, identityConfig.node().nodeId())
                            .execute(row, encoded.getBefore(), replay, ownerFields, receipt);
                });
                operation(target.name(), null);
                return result;
            } catch (TapstateException coded) {
                operation(target.name(), coded);
                throw coded;
            } catch (PdkNestDelete.Unproven unproven) {
                operation(target.name(), unproven);
                throw identityCheckFailed(target, "Root delete could not confirm ownership. Preserve the checkpoint "
                        + "and reconcile the target. " + unproven.getMessage());
            } catch (Throwable failure) {
                operation(target.name(), failure);
                throw writeFailed(connector.connectorId(), failure);
            }
        });
    }

    private <T> CompletableFuture<T> submit(Supplier<T> delivery) {
        synchronized (lifecycle) {
            if (closed) {
                throw new IllegalStateException("write called after the sink writer was closed");
            }
            CompletableFuture<T> result = CompletableFuture.supplyAsync(() -> {
                synchronized (lifecycle) {
                    if (closed) throw new java.util.concurrent.CancellationException("the sink writer was closed");
                    delivering = true;
                }
                try { return delivery.get(); }
                finally { delivering = false; }
            }, writes);
            pending.add(result);
            result.whenComplete((accepted, failure) -> {
                synchronized (lifecycle) {
                    pending.remove(result);
                }
            });
            return result;
        }
    }

    @Override
    public io.tapstate.core.common.FailureFact failureFact(Throwable failure) {
        return connector.failureFact(failure);
    }

    @Override
    public Map<String, Object> diagnostic(Throwable failure) {
        return connector.diagnostic(failure);
    }

    @Override
    public void snapshotDelivered(String stream) {
        TargetTable target = projectedTarget(stream, targets.get(stream));
        if (target == null || !target.hasDeferredDecimal()) return;
        try {
            submit(() -> {
                prepareSnapshotTarget(stream, target);
                return null;
            }).join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            if (failure.getCause() instanceof Error invariant) throw invariant;
            throw failure;
        }
    }

    private void prepareSnapshotTarget(String stream, TargetTable target) {
        try {
            connector.underLoader(() -> {
                prepareDeferredTarget(stream, target, tableModel(stream, target).structure());
                return null;
            });
        } catch (TapstateException failure) {
            throw failure;
        } catch (Throwable failure) {
            throw writeFailed(connector.connectorId(), failure);
        }
    }

    private void prepareDeferredTarget(String stream, TargetTable target, TapTable table) throws Throwable {
        preparation.prepareForWrite(target, table);
        TargetIdentityPlan identity = identities.get(stream);
        if (identity != null && !verifiedDeferredIdentities.contains(stream)) {
            PdkTargetIdentityPlanner.verifyPrepared(connector, identityConfig, targets.get(stream), identity, operationObserver);
            verifiedDeferredIdentities.add(stream);
        }
        if (selectedUniqueDocumentKey(target) && !verifiedDeferredSelectedKeys.contains(stream)) {
            PdkSinkKeyConstraints.verifyDeferredSelectedTarget(connector, target, catalogFallback);
            verifiedDeferredSelectedKeys.add(stream);
        }
    }

    private synchronized WriteResult deliver(List<Envelope> records) {
        try {
            return connector.underLoader(() -> {
                List<PreparedRow> prepared = prepareBatchRows(records);
                if (prepared.isEmpty()) {
                    return new WriteResult(0, 0);
                }
                if (mode == WriteMode.APPEND && distinctStreamCount(prepared) > 1) {
                    // Reject before the first write so a retry cannot duplicate an earlier table.
                    throw writeFailed(connector.connectorId(), new IllegalStateException(
                            "append mode rejects a multi-table batch before any connector write"));
                }
                verifyBatchIdentities(collectBatchDocumentKeys(prepared));
                List<BatchOp> plan = buildBatchPlan(prepared);
                return executeBatchPlan(plan);
            });
        } catch (TapstateException e) {
            throw e;
        } catch (Throwable t) {
            throw writeFailed(connector.connectorId(), t);
        }
    }

    private void verifyBatchIdentities(Map<String, List<Map<String, Object>>> keys) throws Throwable {
        if (keys.isEmpty()) {
            return;
        }
        if (!identityPrepared) prepareTargets(false);
        for (String stream : keys.keySet()) {
            TargetTable target = projectedTarget(stream, targets.get(stream));
            if (target.hasDeferredDecimal()) {
                prepareDeferredTarget(stream, target, tableModel(stream, target).structure());
            }
        }
        keys.forEach((stream, streamKeys) -> PdkMongoIdentityGuard.verify(connector, identities.get(stream), streamKeys));
    }

    private record UniqueMove(TapDeleteRecordEvent delete, TapUpdateRecordEvent upsert, Set<String> removed) { }

    private record PreparedRow(Envelope row, TargetIdentityPlan identity, TargetTable target,
            TapRecordEvent encoded, UniqueMove move) { }

    private sealed interface BatchOp permits WriteChunk, MoveOp, GuardedDelete { }

    private record WriteChunk(String stream, TargetTable target, TapTable table,
            List<TapRecordEvent> rows, int logicalRows) implements BatchOp { }

    private record GuardedDelete(WriteChunk chunk, TapTable lookup, Map<String, Object> before) implements BatchOp { }

    private record MoveOp(PreparedRow item, TapTable table, WriteChunk preFlush) implements BatchOp { }

    private static int distinctStreamCount(List<PreparedRow> prepared) {
        Set<String> streams = new LinkedHashSet<>();
        for (PreparedRow item : prepared) {
            streams.add(item.row().src());
        }
        return streams.size();
    }

    private static Map<String, List<Map<String, Object>>> collectBatchDocumentKeys(List<PreparedRow> prepared) {
        Map<String, List<Map<String, Object>>> keys = new LinkedHashMap<>();
        for (PreparedRow item : prepared) {
            collectDocumentKeys(item.identity(), item.row(), keys);
        }
        return keys;
    }

    /** Encodes and verifies every row in the batch before any identity check, table prep, flush, or key move writes. */
    private List<PreparedRow> prepareBatchRows(List<Envelope> records) {
        List<PreparedRow> prepared = new ArrayList<>(records.size());
        for (Envelope env : records) {
            if (env.op() == Op.DDL) {
                handleDdlEvent();
                continue;
            }
            prepared.add(prepareRow(env));
        }
        return prepared;
    }

    private PreparedRow prepareRow(Envelope env) {
        TargetIdentityPlan identity = identities.get(env.src());
        Envelope row = identity == null ? env : TargetIdentityProjection.apply(identity, env);
        TargetTable target = projectedTarget(row.src(), targets.get(row.src()));
        PdkSinkKeyConstraints.validateMatchFieldNames(connector.connectorId(), target);
        if (!env.deleteOwnerFields().isEmpty()) {
            if (target == null) throw identityCheckFailed(env.src(), "delete replay requires a resolved target");
            if (mode != WriteMode.UPSERT || !target.uniqueMatchKey() || row != env
                    || connector.functions().getQueryByAdvanceFilterFunction() == null) {
                throw identityCheckFailed(target, "delete replay requires a queryable unique direct upsert target");
            }
        }
        if (mode == WriteMode.APPEND) {
            TapRecordEvent encoded = encode(asInsert(row), target);
            verifyDocumentKeys(identity, row, encoded);
            return new PreparedRow(row, identity, target, encoded, null);
        }
        if (selectedDocumentKey(target)) {
            requireImmutableDocumentId(target, row);
        }
        if (target != null && target.hasDeferredDecimal()) {
            var declared = tableModel(row.src(), target).write().getNameFieldMap();
            PdkDeferredDecimal.fields(target, declared, row.before());
            PdkDeferredDecimal.fields(target, declared, row.after());
        }
        if (target != null && target.matchFields() != null) {
            if (!target.uniqueMatchKey()) {
                return prepareNonUniqueMatchRow(row, identity, target);
            }
            if (row.op() == Op.UPDATE) {
                return prepareUniqueMatchKeyUpdate(row, identity, target);
            }
        }
        TapRecordEvent encoded = encode(row, target);
        verifyDocumentKeys(identity, row, encoded);
        return new PreparedRow(row, identity, target, encoded, null);
    }

    private PreparedRow prepareNonUniqueMatchRow(Envelope row, TargetIdentityPlan identity, TargetTable target) {
        List<String> matchFields = Objects.requireNonNull(target.matchFields(), "matchFields");
        if (row.op() == Op.DELETE) {
            validateNonUniqueDelete(target, matchFields, row.before());
            TapRecordEvent encoded = encode(row, target);
            verifyDocumentKeys(identity, row, encoded);
            return new PreparedRow(row, identity, target, encoded, null);
        }
        Map<String, Object> after = resolveNonUniqueAfter(target, matchFields, row);
        Envelope normalized = normalizeNonUniqueWriteRow(row, after);
        var models = tableModel(row.src(), target);
        TapRecordEvent encoded = encode(normalized, target, models);
        if (selectedDocumentKey(target) && encoded instanceof TapUpdateRecordEvent update
                && row.before() != null && row.before().containsKey(DOCUMENT_ID)
                && update.getAfter().containsKey(DOCUMENT_ID)) {
            // Non-unique upserts omit the before image. Convert only its identifier for validation.
            Map<String, io.tapdata.entity.schema.TapField> fields = models.write().getNameFieldMap();
            var id = java.util.Collections.singletonMap(DOCUMENT_ID, row.before().get(DOCUMENT_ID));
            if (models.deferredDecimal()) fields = PdkDeferredDecimal.fields(target, fields, id);
            requireNativeDocumentId(target, TapEventCodec.mutable(id, connector.conversions(), fields), update.getAfter());
        }
        verifyDocumentKeys(identity, normalized, encoded);
        return new PreparedRow(row, identity, target, encoded, null);
    }

    private PreparedRow prepareUniqueMatchKeyUpdate(Envelope row, TargetIdentityPlan identity, TargetTable target) {
        // The preview and both halves of a move must use the same conversion fields.
        var models = tableModel(row.src(), target);
        TapRecordEvent preview = encode(row, target, models);
        if (preview instanceof TapUpdateRecordEvent update)
            requireNativeDocumentId(target, update.getBefore(), update.getAfter());
        verifyDocumentKeys(identity, row, preview);
        TargetTable requiredTarget = Objects.requireNonNull(target, "target");
        if (preview instanceof TapUpdateRecordEvent update && matchFieldsChanged(requiredTarget, update)) {
            if (connector.functions().getQueryByAdvanceFilterFunction() == null) {
                throw identityCheckFailed(requiredTarget,
                        "unique match_fields key move requires query support to verify destination key");
            }
            // Split provably unique key changes into DELETE(old_key) + UPSERT(new_key) via writeRecord
            // only after confirming the destination key is not owned by an unrelated row.
            Envelope deleteEnv = Envelope.delete(row.ts(), row.src(), row.before(), row.schema());
            Set<String> removed = removedAbsentFromAfter(row, row.after());
            Envelope upsertEnv = Envelope.update(row.ts(), row.src(), null, row.after(), row.schema())
                    .withRemoved(removed);
            TapDeleteRecordEvent delete = (TapDeleteRecordEvent) encode(deleteEnv, requiredTarget, models);
            TapUpdateRecordEvent upsert = (TapUpdateRecordEvent) encode(upsertEnv, requiredTarget, models);
            requireNativeDocumentId(requiredTarget, delete.getBefore(), upsert.getAfter());
            verifyDocumentKeys(identity, deleteEnv, delete);
            verifyDocumentKeys(identity, upsertEnv, upsert);
            return new PreparedRow(row, identity, requiredTarget, null, new UniqueMove(delete, upsert, removed));
        }
        return new PreparedRow(row, identity, requiredTarget, preview, null);
    }

    /** Prepares every write table for pre-move flushes, moves, and tail writes before the first connector write. */
    private List<BatchOp> buildBatchPlan(List<PreparedRow> prepared) throws Throwable {
        List<BatchOp> plan = new ArrayList<>();
        Map<String, TargetTable> bufferedTargets = new LinkedHashMap<>();
        Map<String, List<TapRecordEvent>> rowsByTable = new LinkedHashMap<>();
        Map<String, List<Envelope>> envelopesByTable = new LinkedHashMap<>();
        for (PreparedRow item : prepared) {
            Envelope row = item.row();
            String stream = row.src();
            if (!row.deleteOwnerFields().isEmpty()) {
                var previous = drainBufferedChunk(stream, bufferedTargets, rowsByTable, envelopesByTable);
                if (previous != null) plan.add(previous);
                plan.add(prepareGuardedDelete(item));
                continue;
            }
            if (item.move() != null) {
                WriteChunk preFlush = drainBufferedChunk(stream, bufferedTargets, rowsByTable, envelopesByTable);
                TapTable moveTable = prepareTargetTableForWrite(
                        stream, Objects.requireNonNull(item.target(), "target"), List.of(row));
                plan.add(new MoveOp(item, moveTable, preFlush));
                continue;
            }
            bufferedTargets.putIfAbsent(stream, item.target());
            rowsByTable.computeIfAbsent(stream, ignored -> new ArrayList<>()).add(item.encoded());
            envelopesByTable.computeIfAbsent(stream, ignored -> new ArrayList<>()).add(row);
        }
        for (String stream : List.copyOf(rowsByTable.keySet())) {
            plan.add(Objects.requireNonNull(
                    drainBufferedChunk(stream, bufferedTargets, rowsByTable, envelopesByTable), "tail"));
        }
        return plan;
    }

    private WriteChunk drainBufferedChunk(String stream, Map<String, TargetTable> bufferedTargets,
            Map<String, List<TapRecordEvent>> rowsByTable, Map<String, List<Envelope>> envelopesByTable)
            throws Throwable {
        List<TapRecordEvent> buffered = rowsByTable.remove(stream);
        if (buffered == null) {
            return null;
        }
        TargetTable target = bufferedTargets.remove(stream);
        List<Envelope> envelopes = Objects.requireNonNull(envelopesByTable.remove(stream), "envelopes");
        TapTable table = prepareTableForWrite(stream, target, buffered, envelopes);
        return new WriteChunk(stream, target, table, buffered, envelopes.size());
    }

    private GuardedDelete prepareGuardedDelete(PreparedRow item) throws Throwable {
        var target = item.target();
        var row = item.row();
        var before = ((TapDeleteRecordEvent) item.encoded()).getBefore();
        var names = new LinkedHashSet<>(target.matchFields());
        names.addAll(row.deleteOwnerFields());
        if (names.stream().anyMatch(field -> before.get(field) == null)
                || !target.fields().stream().map(TargetField::name).toList().containsAll(names)) {
            throw identityCheckFailed(target, "delete replay is missing key or owner fields");
        }
        var lookup = prepareTargetTableForWrite(row.src(), target, List.of(row));
        // The read diagnoses reuse. The delete itself must still match the owner if it changes after the read.
        // Keep the extra predicate local to this write, never on the cached table or the target schema.
        var guarded = new TargetTable(target.name(), target.fields(), target.indexes(), target.unwindIdentity(),
                List.copyOf(names), target.matchOriginHash(), true, false);
        var table = TargetTapTable.buildForWrite(guarded);
        connector.resolveTargetTypes(table);
        table = PdkDeferredDecimal.writeTable(guarded, table, List.of(row), connector::resolveTargetTypes);
        return new GuardedDelete(new WriteChunk(row.src(), target, table, List.of(item.encoded()), 1),
                lookup, new LinkedHashMap<>(before));
    }

    private WriteResult executeGuardedDelete(GuardedDelete op) throws Throwable {
        var target = op.chunk().target();
        var query = connector.functions().getQueryByAdvanceFilterFunction();
        var found = lookupStoredRows(op.lookup(), target.matchFields(), op.before(), query);
        if (found.size() > 1 || !found.isEmpty()
                && !op.chunk().table().primaryKeys(true).stream().allMatch(field ->
                        sameDeleteField(field, found.getFirst().get(field), op.before().get(field)))) {
            throw identityCheckFailed(target, "delete replay cannot verify original owner");
        }
        WriteResult result = writeChunk(op.chunk(), false);
        if (result.acknowledgedRows() != 1
                || !lookupStoredRows(op.lookup(), target.matchFields(), op.before(), query).isEmpty()) {
            throw identityCheckFailed(target, "delete replay could not confirm removal");
        }
        return result;
    }

    // Only compare representations that retain the full owner identity. In particular,
    // decoding every scalar to its portable payload could equate an ObjectId with text.
    private boolean sameDeleteField(String field, Object stored, Object encoded) {
        if (stored == null || encoded == null) return false;
        if (encoded instanceof ByteData || encoded instanceof Bytes) {
            var expected = binaryValue(encoded);
            if (stored instanceof ByteData || stored instanceof Bytes) return expected.equals(binaryValue(stored));
            var decoded = TapEventCodec.row(Map.of(field, stored), connector.conversions(), PdkRowSchema.EMPTY);
            return expected.equals(ConvertedValue.unwrap(decoded.get(field)));
        }
        if (encoded instanceof java.math.BigDecimal amount && stored instanceof java.math.BigDecimal actual)
            return amount.compareTo(actual) == 0;
        return Objects.deepEquals(normalizeKeyComponent(stored), normalizeKeyComponent(encoded));
    }

    private static Bytes binaryValue(Object value) {
        if (value instanceof Bytes bytes) return bytes;
        var data = (ByteData) value;
        return new Bytes(data.getType(), data.getValue());
    }

    private WriteResult executeBatchPlan(List<BatchOp> plan) throws Throwable {
        long written = 0;
        long acknowledgedRows = 0;
        for (BatchOp op : plan) {
            WriteResult step = switch (op) {
                case WriteChunk chunk -> writeChunk(chunk, replicaWriteEvidence && plan.size() == 1);
                case MoveOp move -> executeUniqueKeyMove(move);
                case GuardedDelete deletion -> executeGuardedDelete(deletion);
            };
            written += step.written();
            acknowledgedRows += step.acknowledgedRows();
        }
        return new WriteResult(written, acknowledgedRows);
    }

    private void validateNonUniqueDelete(TargetTable target, List<String> matchFields, Map<String, Object> before) {
        if (before == null) {
            throw identityCheckFailed(target, "delete is missing non-unique match field " + matchFields.getFirst());
        }
        for (String field : matchFields) {
            if (!before.containsKey(field)) {
                throw identityCheckFailed(target, "delete is missing non-unique match field " + field);
            }
            if (ConvertedValue.unwrap(before.get(field)) == null) {
                throw identityCheckFailed(target, "delete has null non-unique match field " + field);
            }
        }
    }

    private Map<String, Object> resolveNonUniqueAfter(TargetTable target, List<String> matchFields, Envelope row) {
        Map<String, Object> after = row.after();
        if (after == null) {
            throw identityCheckFailed(target,
                    "missing after image for non-unique match field " + matchFields.getFirst());
        }
        Map<String, Object> copy = null;
        for (String field : matchFields) {
            if (after.containsKey(field)) {
                continue;
            }
            if (row.op() == Op.UPDATE && row.before() != null && row.before().containsKey(field)
                    && !row.removed().contains(field)) {
                if (copy == null) {
                    copy = new LinkedHashMap<>(after);
                }
                copy.put(field, row.before().get(field));
                continue;
            }
            throw identityCheckFailed(target, "missing non-unique match field " + field);
        }
        return copy == null ? after : copy;
    }

    private void handleDdlEvent() {
        if (ddl == DdlPolicy.FAIL) {
            throw writeFailed(connector.connectorId(),
                    new IllegalStateException("schema change reached a sink whose ddl policy is fail"));
        }
        // ignore: drop the schema change. apply: applying it to the target is a later slice, so drop it too.
    }

    private static Envelope normalizeNonUniqueWriteRow(Envelope row, Map<String, Object> after) {
        if (row.op() == Op.UPDATE) {
            // Non-unique match fields upsert strictly by after; never filter or delete by before.
            return Envelope.update(row.ts(), row.src(), null, after, row.schema())
                    .withRemoved(removedAbsentFromAfter(row, after));
        }
        return row;
    }

    private enum BufferedKeyState { NONE, CREATED, UPDATED, DELETED }

    private WriteResult executeUniqueKeyMove(MoveOp moveOp) throws Throwable {
        PreparedRow item = moveOp.item();
        Envelope row = item.row();
        TargetTable target = Objects.requireNonNull(item.target(), "target");
        UniqueMove move = Objects.requireNonNull(item.move(), "move");
        TapDeleteRecordEvent delete = move.delete();
        TapUpdateRecordEvent upsert = move.upsert();
        List<String> matchFields = Objects.requireNonNull(target.matchFields(), "matchFields");
        QueryByAdvanceFilterFunction query = Objects.requireNonNull(
                connector.functions().getQueryByAdvanceFilterFunction(), "query");
        TapTable writeTable = moveOp.table();
        long written = 0;
        long acknowledgedRows = 0;
        WriteChunk preFlush = moveOp.preFlush();
        if (preFlush != null) {
            // Before flushing buffered deletes that vacate the destination key, confirm the source key
            // exists unless an earlier buffered insert in this batch creates it. Otherwise a replay of
            // [delete(new), move(old->new)] or [update(old), delete(new), move(old->new)] would delete
            // the already-moved row and drop untouched fields.
            if (bufferedKeyState(preFlush.rows(), matchFields, upsert.getAfter()) == BufferedKeyState.DELETED
                    && bufferedKeyState(preFlush.rows(), matchFields, delete.getBefore()) != BufferedKeyState.CREATED) {
                List<Map<String, Object>> oldBeforeFlush = lookupStoredRows(writeTable, matchFields, delete.getBefore(), query);
                if (oldBeforeFlush.isEmpty()
                        && !lookupStoredRows(writeTable, matchFields, upsert.getAfter(), query).isEmpty()) {
                    throw identityCheckFailed(target,
                            "unique match_fields key move cannot delete occupied destination when source row is absent");
                }
            }
            WriteResult partial = writeChunk(preFlush, false);
            if (partial.acknowledgedRows() != preFlush.logicalRows()) {
                throw identityCheckFailed(target,
                        "prior batch writes were not acknowledged before key move lookup");
            }
            written += partial.written();
            acknowledgedRows += partial.acknowledgedRows();
        }
        List<Map<String, Object>> oldFound = lookupStoredRows(writeTable, matchFields, delete.getBefore(), query);
        if (oldFound.size() > 1) {
            throw identityCheckFailed(target,
                    "unique match_fields key move matched multiple stored rows for " + matchFields);
        }
        Map<String, Object> oldStored = oldFound.isEmpty() ? null : oldFound.getFirst();
        List<Map<String, Object>> newFound = lookupStoredRows(writeTable, matchFields, upsert.getAfter(), query);
        if (!newFound.isEmpty()) {
            throw identityCheckFailed(target,
                    "unique match_fields key move destination already exists for " + matchFields);
        }
        if (oldStored != null) {
            mergeStoredFields(row, oldStored, upsert, move.removed());
        } else {
            String omitted = firstOmittedDeclaredField(target, Objects.requireNonNull(row.after(), "after"), move.removed());
            if (omitted != null) {
                throw identityCheckFailed(target,
                        "unique match_fields key move cannot reconstruct omitted field " + omitted
                                + " when source row is absent");
            }
        }
        WriteResult moved = writeUniqueKeyMove(row, target, matchFields, writeTable, delete, upsert, oldStored, query);
        return new WriteResult(written + moved.written(), acknowledgedRows + moved.acknowledgedRows());
    }

    private String firstOmittedDeclaredField(TargetTable target, Map<String, Object> after, Set<String> removed) {
        boolean flexible = PdkTargetIdentityPlanner.hasFlexibleColumns(connector.connectorId());
        for (TargetField field : target.fields()) {
            String name = field.name();
            if (flexible && DOCUMENT_ID.equals(name)) {
                continue;
            }
            if (!after.containsKey(name) && !removed.contains(name)) {
                return name;
            }
        }
        return null;
    }

    private WriteResult writeUniqueKeyMove(Envelope row, TargetTable target, List<String> matchFields, TapTable writeTable,
            TapDeleteRecordEvent delete, TapUpdateRecordEvent upsert, Map<String, Object> oldStored,
            QueryByAdvanceFilterFunction query) throws Throwable {
        var functions = connector.functions();
        TransactionBeginFunction begin = functions.getTransactionBeginFunction();
        TransactionCommitFunction commit = functions.getTransactionCommitFunction();
        TransactionRollbackFunction rollback = functions.getTransactionRollbackFunction();
        WriteChunk moveChunk = new WriteChunk(row.src(), target, writeTable, List.of(delete, upsert), 1);
        if (begin != null && commit != null && rollback != null) {
            connector.requireActive();
            begin.begin(connector.context());
            try {
                WriteResult partial = writeChunk(moveChunk, false);
                if (partial.acknowledgedRows() != 1L) {
                    throw identityCheckFailed(target,
                            "unique match_fields key move was not acknowledged by target");
                }
                connector.requireActive();
                commit.commit(connector.context());
                return partial;
            } catch (Throwable failure) {
                try {
                    rollback.rollback(connector.context());
                } catch (Throwable rollbackFailure) {
                    failure.addSuppressed(rollbackFailure);
                }
                throw failure;
            }
        }
        try {
            WriteResult partial = writeChunk(moveChunk, false);
            if (partial.acknowledgedRows() != 1L) {
                throw identityCheckFailed(target,
                        "unique match_fields key move was not acknowledged by target");
            }
            return partial;
        } catch (Throwable failure) {
            if (oldStored != null) {
                compensateFailedKeyMove(row, target, matchFields, writeTable, delete, upsert, oldStored, query, failure);
            }
            throw failure;
        }
    }

    private void compensateFailedKeyMove(Envelope row, TargetTable target, List<String> matchFields, TapTable writeTable,
            TapDeleteRecordEvent delete, TapUpdateRecordEvent upsert, Map<String, Object> oldStored,
            QueryByAdvanceFilterFunction query, Throwable failure) {
        try {
            if (!lookupStoredRows(writeTable, matchFields, delete.getBefore(), query).isEmpty()
                    || !lookupStoredRows(writeTable, matchFields, upsert.getAfter(), query).isEmpty()) {
                return;
            }
            TapInsertRecordEvent restore = TapInsertRecordEvent.create()
                    .table(target.name())
                    .referenceTime(row.ts())
                    .after(new LinkedHashMap<>(oldStored));
            writeAlternatives.forEach(connector.context().getConnectorCapabilities()::alternative);
            connector.requireActive();
            var outcome = new BatchOutcome();
            write.writeRecord(connector.context(), List.of(restore), writeTable, outcome::accept);
            if (outcome.failure != null) {
                throw outcome.failure;
            }
            if (!outcome.reported) {
                throw identityCheckFailed(target,
                        "source row restore after failed key move was not acknowledged");
            }
        } catch (Throwable compensationFailure) {
            failure.addSuppressed(compensationFailure);
        }
    }

    private static BufferedKeyState bufferedKeyState(List<TapRecordEvent> buffered, List<String> matchFields,
            Map<String, Object> keyImage) {
        BufferedKeyState state = BufferedKeyState.NONE;
        for (TapRecordEvent event : buffered) {
            if (event instanceof TapDeleteRecordEvent del && sameMatchKey(matchFields, del.getBefore(), keyImage)) {
                state = BufferedKeyState.DELETED;
            } else if (event instanceof TapInsertRecordEvent ins && sameMatchKey(matchFields, ins.getAfter(), keyImage)) {
                state = BufferedKeyState.CREATED;
            } else if (event instanceof TapUpdateRecordEvent upd && sameMatchKey(matchFields, upd.getAfter(), keyImage)
                    && state != BufferedKeyState.CREATED) {
                state = BufferedKeyState.UPDATED;
            }
        }
        return state;
    }

    private static boolean sameMatchKey(List<String> matchFields, Map<String, Object> left, Map<String, Object> right) {
        if (left == null || right == null) {
            return false;
        }
        for (String field : matchFields) {
            if (!Objects.deepEquals(
                    normalizeKeyComponent(left.get(field)),
                    normalizeKeyComponent(right.get(field)))) {
                return false;
            }
        }
        return true;
    }

    private void mergeStoredFields(Envelope row, Map<String, Object> stored, TapUpdateRecordEvent upsert,
            Set<String> removed) {
        boolean flexible = PdkTargetIdentityPlanner.hasFlexibleColumns(connector.connectorId());
        Map<String, Object> merged = new LinkedHashMap<>(stored);
        if (flexible && (row.after() == null || !row.after().containsKey(DOCUMENT_ID))) {
            merged.remove(DOCUMENT_ID);
        }
        removed.forEach(path -> removeStoredField(merged, path));
        if (upsert.getAfter() != null) {
            merged.putAll(upsert.getAfter());
        }
        upsert.setAfter(merged);
        if (upsert.getRemovedFields() != null && !upsert.getRemovedFields().isEmpty()) {
            List<String> remaining = new ArrayList<>(upsert.getRemovedFields().size());
            for (String path : upsert.getRemovedFields()) {
                int dot = path.indexOf('.');
                if (dot <= 0 || !merged.containsKey(path.substring(0, dot))) {
                    remaining.add(path);
                }
            }
            upsert.setRemovedFields(remaining.isEmpty() ? null : remaining);
        }
    }

    @SuppressWarnings("unchecked")
    private static void removeStoredField(Map<String, Object> container, String path) {
        int dot = path.indexOf('.');
        if (dot <= 0) {
            container.remove(path);
            return;
        }
        String head = path.substring(0, dot);
        Object nested = container.get(head);
        if (nested instanceof Map<?, ?> map) {
            Map<String, Object> copy = new LinkedHashMap<>((Map<String, Object>) map);
            removeStoredField(copy, path.substring(dot + 1));
            container.put(head, copy);
        }
    }

    private List<Map<String, Object>> lookupStoredRows(TapTable writeTable, List<String> matchFields,
            Map<String, Object> keyImage, QueryByAdvanceFilterFunction query) throws Throwable {
        DataMap match = DataMap.create();
        for (String field : matchFields) {
            match.put(field, keyImage == null ? null : keyImage.get(field));
        }
        TapAdvanceFilter filter = TapAdvanceFilter.create().match(match).limit(2).batchSize(2);
        List<Map<String, Object>> found = new ArrayList<>(2);
        Throwable[] failure = new Throwable[1];
        connector.requireActive();
        // PDK QueryByAdvanceFilterFunction connectors invoke the consumer only for non-empty batches
        // and make zero callbacks when zero rows match. Guard against silent early exit from a
        // stopped, fenced, or interrupted connector by rechecking activity and liveness on return.
        query.query(connector.context(), filter, writeTable, results -> collectKeyMoveLookup(results, found, failure));
        if (failure[0] != null) {
            throw failure[0];
        }
        connector.requireActive();
        if (!connector.isAlive()) {
            throw new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                    Map.of(PARAM_CONNECTOR, connector.connectorId(), PARAM_TABLE, writeTable.getId(),
                            PARAM_DETAIL, "unique match_fields key move lookup did not complete on an active connector"),
                    null);
        }
        return found;
    }

    private static void collectKeyMoveLookup(FilterResults results, List<Map<String, Object>> found,
            Throwable[] failure) {
        if (failure[0] != null || results == null) {
            return;
        }
        if (results.getError() != null) {
            failure[0] = results.getError();
            return;
        }
        if (results.getResults() == null) {
            return;
        }
        for (Map<String, Object> row : results.getResults()) {
            if (row != null && found.size() < 2) {
                found.add(row);
            }
        }
    }

    private TapstateException identityCheckFailed(TargetTable target, String detail) {
        return identityCheckFailed(target.name(), detail);
    }

    private TapstateException identityCheckFailed(String table, String detail) {
        return new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                Map.of(PARAM_CONNECTOR, connector.connectorId(), PARAM_TABLE, table,
                        PARAM_DETAIL, detail), null);
    }

    private static boolean documentIdentity(TargetIdentityPlan identity) {
        return identity.isAutomatic() && identity.requireDocumentKeys();
    }

    private static void collectDocumentKeys(TargetIdentityPlan identity, Envelope row,
            Map<String, List<Map<String, Object>>> keys) {
        if (identity == null || !documentIdentity(identity)) return;
        List<Map<String, Object>> streamKeys = keys.computeIfAbsent(row.src(), ignored -> new ArrayList<>());
        if (row.before() != null) streamKeys.add(MongoIdentityKeys.key(identity, row.before()));
        if (row.after() != null) streamKeys.add(MongoIdentityKeys.key(identity, row.after()));
    }

    private void verifyDocumentKeys(TargetIdentityPlan identity, Envelope row, TapRecordEvent encoded) {
        if (identity != null && documentIdentity(identity)) MongoIdentityKeys.verifyEncoded(connector.conversions(), identity, row, encoded);
    }

    private WriteResult writeChunk(WriteChunk chunk, boolean allowNegativeReceipt) throws Throwable {
        List<TapRecordEvent> rows = chunk.rows();
        TargetTable target = chunk.target();
        TapTable table = chunk.table();
        if (target != null) {
            // The connector receives both a table model and record events; its write path may
            // route by the event table id, so both must name the resolved target collection.
            rows.forEach(row -> row.setTableId(target.name()));
        }
        // A connector may report the batch in several flushes, one callback each; accumulate.
        // The frozen PDK API stores alternatives by the current thread name.
        var alternatives = writeAlternatives;
        if (replicaConversions != null && rows.stream().anyMatch(TapUpdateRecordEvent.class::isInstance)) {
            if (replicaAlternatives == null) replicaAlternatives = connector.replicaAlternatives();
            alternatives = replicaAlternatives;
        }
        alternatives.forEach(connector.context().getConnectorCapabilities()::alternative);
        connector.requireActive();
        var outcome = new BatchOutcome();
        try {
            write.writeRecord(connector.context(), rows, table, outcome::accept);
            if (outcome.failure != null) throw outcome.failure;
        } catch (Throwable failure) {
            operation(table.getId(), failure);
            if (allowNegativeReceipt && rows.size() == 1 && !outcome.reported
                    && MongoNoWriteEvidence.isSettledRejection(rows.getFirst(), failure)) {
                throw new SinkWriteNotApplied(writeFailed(connector.connectorId(), failure));
            }
            throw failure;
        }
        operation(table.getId(), null);
        // The synchronous writer completed this table's submitted envelopes without errors.
        // Physical change counts can be lower for no-ops or higher when a unique key change splits.
        return new WriteResult(outcome.written, outcome.reported ? chunk.logicalRows() : 0L);
    }

    private TargetTable projectedTarget(String stream, TargetTable original) {
        TargetIdentityPlan plan = identities.get(stream);
        return plan == null ? original : plan.target();
    }

    private static final class BatchOutcome {
        private long written;
        private boolean reported;
        private Throwable failure;

        void accept(WriteListResult<TapRecordEvent> result) {
            var errors = result.getErrorMap();
            if (failure == null && errors != null && !errors.isEmpty()) {
                failure = errors.values().iterator().next();
                if (failure == null) failure = new IllegalStateException("Connector rejected a row without a cause");
            }
            written += result.getInsertedCount() + result.getModifiedCount() + result.getRemovedCount();
            reported = true;
        }
    }

    private boolean selectedDocumentKey(TargetTable target) {
        return target != null && target.matchFields() != null && PdkTargetIdentityPlanner.hasFlexibleColumns(connector.connectorId());
    }

    private boolean selectedUniqueDocumentKey(TargetTable target) {
        return selectedDocumentKey(target) && target.uniqueMatchKey();
    }

    private boolean matchFieldsChanged(TargetTable target, TapUpdateRecordEvent update) {
        Map<String, Object> before = update.getBefore();
        Map<String, Object> after = update.getAfter();
        if (before == null || after == null) {
            return false;
        }
        boolean changed = false;
        for (String field : target.matchFields()) {
            Object oldVal = normalizeKeyComponent(before.get(field));
            Object newVal = normalizeKeyComponent(after.get(field));
            if (oldVal == null || newVal == null) {
                if (selectedUniqueDocumentKey(target)) {
                    throw identityCheckFailed(target, "missing match_fields value for field " + field);
                }
                return false;
            }
            if (!Objects.deepEquals(oldVal, newVal)) {
                changed = true;
            }
        }
        return changed;
    }

    private static Object normalizeKeyComponent(Object value) {
        if (value instanceof java.time.ZonedDateTime zoned) return zoned.toInstant();
        if (value instanceof java.time.OffsetDateTime offset) return offset.toInstant();
        if (value instanceof java.util.Date date
                && (date.getClass() == java.util.Date.class || date instanceof java.sql.Timestamp))
            return date.toInstant();
        return value instanceof Number number ? SourceNumbers.logical(number) : value;
    }

    private static Set<String> removedAbsentFromAfter(Envelope row, Map<String, Object> after) {
        if (row.removed().isEmpty() || after == null || after.isEmpty()) {
            return row.removed();
        }
        Set<String> filtered = new LinkedHashSet<>(row.removed());
        filtered.removeAll(after.keySet());
        return filtered;
    }

    private TapRecordEvent encode(Envelope env, TargetTable target) {
        return encode(env, target, target == null ? null : tableModel(env.src(), target));
    }

    private TapRecordEvent encode(Envelope env, TargetTable target, TableDescriptors models) {
        if (selectedDocumentKey(target)) {
            requireImmutableDocumentId(target, env);
        }
        var fields = models == null ? Map.<String, io.tapdata.entity.schema.TapField>of()
                : models.write().getNameFieldMap();
        var conversions = replicaConversions == null ? connector.conversions() : replicaConversions;
        if (models != null && models.deferredDecimal()) {
            return (TapRecordEvent) TapEventCodec.encode(env, conversions,
                    PdkDeferredDecimal.fields(target, fields, env.before()),
                    PdkDeferredDecimal.fields(target, fields, env.after()));
        }
        return (TapRecordEvent) TapEventCodec.encode(env, conversions, fields);
    }

    private void requireNativeDocumentId(TargetTable target, Map<String, Object> before, Map<String, Object> after) {
        if (selectedDocumentKey(target) && before != null && after != null
                && before.containsKey(DOCUMENT_ID) && after.containsKey(DOCUMENT_ID)
                && !DocumentIdentity.same(before.get(DOCUMENT_ID), after.get(DOCUMENT_ID), PdkSinkWriter::nativeIdScalar))
            throw identityCheckFailed(target, "cannot change or remove immutable _id");
    }

    private static Object nativeIdScalar(Object value) {
        return value instanceof ByteData ? binaryValue(value) : normalizeKeyComponent(value);
    }

    /** Validate the whole batch before the connector can apply the preceding writes or modifier. */
    private void requireImmutableDocumentId(TargetTable target, Envelope row) {
        boolean changesId = row.op() == Op.UPDATE && row.before() != null && row.after() != null
                && row.before().containsKey(DOCUMENT_ID) && row.after().containsKey(DOCUMENT_ID)
                && !DocumentIdentity.same(row.before().get(DOCUMENT_ID), row.after().get(DOCUMENT_ID));
        if (!changesId && (row.op() == Op.DELETE || row.removed().isEmpty()
                || row.removed().stream().noneMatch(field -> field.equals(DOCUMENT_ID) || field.startsWith(DOCUMENT_ID + ".")))) return;
        throw identityCheckFailed(target, "cannot change or remove immutable _id");
    }

    /** Reforge a row envelope into an insert (append mode): the row's payload becomes an inserted row. */
    private static Envelope asInsert(Envelope env) {
        Map<String, Object> row = env.after() != null ? env.after() : env.before();
        return Envelope.insert(env.ts(), env.src(), row, env.schema());
    }

    static TapstateException writeFailed(String connectorId, Throwable cause) {
        if(cause instanceof Error invariant)throw invariant;
        if(cause instanceof PdkSinkPreparations.HostInvariant host)throw host.original;
        return new TapstateException(ConnectorError.WRITE_FAILED,
                Map.of(PARAM_CONNECTOR, connectorId, PARAM_DETAIL, detail(cause)), cause);
    }

    private TapTable prepareTableForWrite(String stream, TargetTable target, List<TapRecordEvent> rows,
            List<Envelope> envelopes) throws Throwable {
        if (target == null) {
            TapTable bare = TargetTapTable.bare(rows.get(0).getTableId());
            preparation.prepareForWrite(null, bare);
            return bare;
        }
        return prepareTargetTableForWrite(stream, target, envelopes);
    }

    private TapTable prepareTargetTableForWrite(String stream, TargetTable target, List<Envelope> envelopes)
            throws Throwable {
        var models = tableModel(stream, target);
        if (target.hasDeferredDecimal()) {
            prepareDeferredTarget(stream, target, models.structure());
        } else {
            preparation.prepareForWrite(target, models.structure());
        }
        return PdkDeferredDecimal.writeTable(target, models.write(), envelopes, connector::resolveTargetTypes);
    }

    private static String detail(Throwable t) {
        return t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
    }

    @Override
    public void close() {
        if (Thread.currentThread() == writeThread && delivering) {
            throw new IllegalStateException("a target callback cannot close its active writer");
        }
        List<CompletableFuture<?>> abandoned;
        boolean first;
        synchronized (lifecycle) {
            first = !closed;
            closed = true;
            abandoned = first ? List.copyOf(pending) : List.of();
        }
        if (!first) {
            // A completion callback has left deliver already; waiting here could cycle with another close.
            if (Thread.currentThread() == writeThread) return;
            awaitClosed();
            return;
        }
        try {
            operationObserver.close();
        } finally {
            releaseWriter(abandoned);
        }
    }

    private void releaseWriter(List<CompletableFuture<?>> abandoned) {
        writes.shutdownNow();
        try {
            // A blocked target call can need its connector stopped before it can exit.
            letGo.run();
        } finally {
            try {
                // Jet may swallow close failures. Never leave it while an original callback can still write.
                // Completion callbacks on our worker run after deliver; queued target calls are refused.
                if (Thread.currentThread() != writeThread) awaitWrites();
                abandoned.forEach(result -> result.cancel(false));
            } finally {
                tableModels.close();
                closeFinished.countDown();
            }
        }
    }

    private void awaitWrites() {
        boolean interrupted = false;
        try {
            while (!writes.isTerminated()) {
                try { writes.awaitTermination(1, java.util.concurrent.TimeUnit.DAYS); }
                catch (InterruptedException stopping) { interrupted = true; }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private void awaitClosed() {
        boolean interrupted = false;
        try {
            for (;;) {
                try { closeFinished.await(); return; }
                catch (InterruptedException stopping) { interrupted = true; }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

}
