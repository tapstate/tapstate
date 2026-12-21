package io.tapstate.adapters.pdk;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.sink.SinkPort;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.store.KeyedStateStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimType;
import java.util.Objects;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.TargetKeyConstraints;
import java.util.List;
import java.util.Map;

/**
 * The PDK implementation of the write-side sink port: it provisions a connector, refuses it with a
 * code if its declared API level is incompatible, opens the target once, and yields a writer that
 * encodes tapstate envelopes back to PDK record events. Asking a connector for a write capability it
 * does not provide is a caller invariant violation (the DSL validated the connector's capabilities
 * upstream) and crashes bare rather than being laundered into a code.
 */
public final class PdkSinkPort implements SinkPort {

    private final ConnectorProvisioner provisioner;
    private final KeyedStateStore stateStore;
    private final SharedSinkConnectors sharing;
    private final PipelineNode.Purpose purpose;
    private final ConnectorNoteScopes noteScopes;
    private final WorkloadClaimFence execution;
    private final PdkSinkPreparations preparations;
    private final Map<String, TargetIdentityPlan> plannedIdentities;

    private io.tapstate.spi.capture.SourceOperationObserver operationObserver=io.tapstate.spi.capture.SourceOperationObserver.NONE;
    private java.util.function.Supplier<io.tapstate.spi.capture.SourceOperationObserver> sharedInitialization=()->operationObserver;
    private MongoCatalogFallback catalogFallback;
    private java.util.Set<String> unionAppendTables = java.util.Set.of();

    /** Only destinations shared by explicit Union branches require this append check. */
    public PdkSinkPort withUnionAppendTables(java.util.Set<String> tables) {
        unionAppendTables = java.util.Set.copyOf(tables);
        return this;
    }

    public PdkSinkPort withSharedInitialization(java.util.function.Supplier<io.tapstate.spi.capture.SourceOperationObserver> observer){sharedInitialization=Objects.requireNonNull(observer);return this;}
    public PdkSinkPort withOperationObserver(io.tapstate.spi.capture.SourceOperationObserver observer){operationObserver=Objects.requireNonNull(observer);return this;}
    /** Fallback catalog reader used when a MongoDB server restricts {@code $listCatalog}. */
    public PdkSinkPort withCatalogFallback(MongoCatalogFallback fallback){catalogFallback=fallback;return this;}
    private void operation(io.tapstate.spi.capture.SourceOperationObserver.Capability capability,Throwable failure){report(operationObserver,capability,failure);}
    private void report(io.tapstate.spi.capture.SourceOperationObserver observer,io.tapstate.spi.capture.SourceOperationObserver.Capability capability,Throwable failure){
        try{observer.completed(capability,failure);}catch(RuntimeException unavailable){org.slf4j.LoggerFactory.getLogger(getClass()).warn("Target operation collection is degraded");}
    }
    private void initialize(PdkConnector connector) throws Throwable {
        try {connector.connector().init(connector.context());}
        catch(Throwable failure){operation(io.tapstate.spi.capture.SourceOperationObserver.Capability.INITIALIZE,failure);throw failure;}
        operation(io.tapstate.spi.capture.SourceOperationObserver.Capability.INITIALIZE,null);
    }
    /** The exact assessed models frozen into this run's preparation roster, separate from input lineage. */
    public PdkSinkPort withTargetIdentities(Map<String, TargetIdentityPlan> identities) {
        return new PdkSinkPort(provisioner, stateStore, sharing, purpose, noteScopes, execution, preparations,
                Objects.requireNonNull(identities, "identities")).withOperationObserver(operationObserver)
                .withSharedInitialization(sharedInitialization).withCatalogFallback(catalogFallback);
    }

    /** Configured writes use already prepared CONFIG notes and the caller's fixed run authority. */
    public static PdkSinkPort withRequiredNotes(ConnectorProvisioner provisioner, KeyedStateStore stateStore,
            SharedSinkConnectors sharing, PipelineNode.Purpose purpose, ConnectorNoteScopes noteScopes,
            WorkloadClaimFence execution) {
        return new PdkSinkPort(provisioner, stateStore, sharing, purpose,
                Objects.requireNonNull(noteScopes, "noteScopes"), Objects.requireNonNull(execution, "execution"));
    }

    /** Native configured writes keep target receipts in CACHE and necessary connector notes in CONFIG. */
    public static PdkSinkPort withScopedState(ConnectorProvisioner provisioner,SharedSinkConnectors sharing,
            PipelineNode.Purpose purpose,ConnectorNoteScopes noteScopes,WorkloadClaimFence execution,
            PdkSinkPreparations preparations) {
        return new PdkSinkPort(provisioner,null,sharing,purpose,Objects.requireNonNull(noteScopes,"noteScopes"),
                Objects.requireNonNull(execution,"execution"),Objects.requireNonNull(preparations,"preparations"));
    }

    /** Exact Copy requires a bound target. The loader owns compatibility across builds. */
    public static String verifiedFieldRemovalKey(String connector, String artifactHash) {
        return artifactHash == null || artifactHash.isBlank() ? null : MongoUpdateEvidence.removalWriteKey(connector);
    }

    /** For drives with no persistent connector notes. */
    public PdkSinkPort(ConnectorProvisioner provisioner) {
        this(provisioner, null);
    }

    public PdkSinkPort(ConnectorProvisioner provisioner, KeyedStateStore stateStore) {
        this(provisioner, stateStore, null);
    }

    /**
     * As above, sharing one connector among the writers of a sink where its artifact is certified for that, as
     * {@code sharing} keeps them on this member; null opens one per writer whatever the artifact.
     */
    public PdkSinkPort(ConnectorProvisioner provisioner, KeyedStateStore stateStore, SharedSinkConnectors sharing) {
        this(provisioner, stateStore, sharing, PipelineNode.Purpose.SYNC);
    }

    public PdkSinkPort(ConnectorProvisioner provisioner, KeyedStateStore stateStore, SharedSinkConnectors sharing,
            PipelineNode.Purpose purpose) {
        this(provisioner, stateStore, sharing, purpose, null, null);
    }

    private PdkSinkPort(ConnectorProvisioner provisioner, KeyedStateStore stateStore, SharedSinkConnectors sharing,
            PipelineNode.Purpose purpose, ConnectorNoteScopes noteScopes, WorkloadClaimFence execution) {
        this(provisioner,stateStore,sharing,purpose,noteScopes,execution,null);
    }

    private PdkSinkPort(ConnectorProvisioner provisioner,KeyedStateStore stateStore,SharedSinkConnectors sharing,
            PipelineNode.Purpose purpose,ConnectorNoteScopes noteScopes,WorkloadClaimFence execution,PdkSinkPreparations preparations) {
        this(provisioner,stateStore,sharing,purpose,noteScopes,execution,preparations,null);
    }

    private PdkSinkPort(ConnectorProvisioner provisioner,KeyedStateStore stateStore,SharedSinkConnectors sharing,
            PipelineNode.Purpose purpose,ConnectorNoteScopes noteScopes,WorkloadClaimFence execution,
            PdkSinkPreparations preparations,Map<String,TargetIdentityPlan> plannedIdentities) {
        this.plannedIdentities=plannedIdentities==null?null:Map.copyOf(plannedIdentities);
        this.preparations = preparations == null ? null : preparations.forExecution(execution);
        if (purpose != PipelineNode.Purpose.VIEW && purpose != PipelineNode.Purpose.SYNC) {
            throw new IllegalArgumentException("sink purpose must be view or sync");
        }
        this.purpose = purpose;
        this.noteScopes = noteScopes;
        this.execution = execution;
        this.provisioner = provisioner;
        this.stateStore = stateStore;
        this.sharing = sharing;
    }

    @Override
    public SinkWriter open(SinkConfig config) {
        Map<String, TargetTable> targets = config.target() == null ? Map.of() : Map.of(config.target().name(), config.target());
        return open(config, targets);
    }

    public SinkWriter open(SinkConfig config, Map<String, TargetTable> targets) {
        requireInputs(config);requireActive();
        requireDeferredSupport(config, targets);
        ConnectorRef ref = provisioner.resolve(config.connectorId());
        return open(config, ref, targets, false, configuredDrive(config, ref));
    }

    /**
     * Opens a writer after checking the receipts for the tables prepared by {@link #prepare}.
     * Deferred tables use the same scoped receipts at the first write or delivered snapshot boundary.
     *
     * <p>Each opens a connector of its own, unless the artifact is certified to be shared: then the writers of a
     * sink on this member share one, started by the first of them and stopped by the last.
     */
    public SinkWriter openPrepared(SinkConfig config, Map<String, TargetTable> targets) {
        return preparedWriter(config, targets);
    }

    private PdkSinkWriter preparedWriter(SinkConfig config, Map<String, TargetTable> targets) {
        return preparedWriter(config, targets, null);
    }

    private PdkSinkWriter preparedWriter(SinkConfig config, Map<String, TargetTable> targets, ConnectorRef exclusive) {
        requireInputs(config);requireActive();
        requireDeferredSupport(config, targets);
        if(preparations!=null) {
            if(plannedIdentities!=null && !plannedIdentities.keySet().equals(targets.keySet()))
                throw new IllegalArgumentException("frozen identities must cover every input stream");
            var physical=plannedIdentities==null?targets.values():plannedIdentities.values().stream().map(TargetIdentityPlan::target).toList();
            preparations.requireReady(physical.stream().filter(target -> !target.hasDeferredDecimal()).toList());
        }
        ConnectorRef ref = exclusive == null ? provisioner.resolve(config.connectorId()) : exclusive;
        ConfiguredDrive drive = configuredDrive(config, ref, true);
        SharedSinkConnectors.NoteIdentity identity = drive.identity();
        if(preparations==null)PdkTargetPreparation.requirePrepared(config.node(), stateStore, targets.values(), purpose);
        if (exclusive != null || sharing == null || config.node() == null || !ref.shareSafe()) {
            return open(config, ref, targets, true, drive);
        }
        PdkConnector connector = sharing.acquire(config.node(), purpose, config.connectorId(), ref, identity,
                () -> started(config, ref, drive));
        var released = new java.util.concurrent.atomic.AtomicBoolean();
        Runnable letGo = () -> {
            if (released.compareAndSet(false, true)) {
                sharing.release(config.node(), purpose, config.connectorId(), ref, identity);
            }
        };
        try {
            return writerOver(connector, config, targets, letGo);
        } catch (Throwable t) {
            // However the writer failed to open, it lets go of the hold it took: the last hold stops the connector.
            letGo.run();
            throw t;
        }
    }

    /** Opens an isolated handle for a previously admitted physical current-result destination. */
    public PdkJoinWriter openPreparedJoin(SinkConfig config, TargetTable target, List<String> keys) {
        requireInputs(config);
        requireActive();
        var ref = joinArtifact(config, target);
        if (preparations != null) return existingJoin(config, target, keys, ref);
        return standaloneJoin(config, target, keys, ref);
    }

    private ConnectorRef joinArtifact(SinkConfig config, TargetTable target) {
        var ref = provisioner.resolve(config.connectorId());
        if (ref.contentHash() == null
                || !java.util.Set.of("34def7fca33fdf80f9d7e5561b2a2d9b7a2733fd06da9974359bbb77066ca0e2",
                        "7fbdbf1ef2965053c9c5e6d28c0c21c3aa2818938ab758b965cc278d61e0c7b4")
                        .contains(ref.contentHash())) {
            throw new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                    Map.of("connector", config.connectorId(), "table", target.name(),
                            "detail", "unverified Join artifact"), null);
        }
        return ref;
    }

    /** Read-only admission before capture. Never prepare, truncate or create a target here. */
    public void checkJoinTarget(SinkConfig config, TargetTable target, boolean firstUse) {
        checkJoinTargets(config, Map.of(target, firstUse));
    }

    /** Reuse the read-only connector for tables on the same captured connection. */
    public void checkJoinTargets(SinkConfig config, Map<TargetTable, Boolean> tables) {
        var target = tables.keySet().iterator().next();
        var ref = joinArtifact(config, target);
        var connector = started(config, ref, configuredDrive(config, ref));
        try {
            connector.underLoader(() -> {
                for (var entry : tables.entrySet()) {
                    var model = entry.getKey();
                    var table = TargetTapTable.buildForWrite(model);
                    connector.fillFieldTypes(table);
                    var writer = new PdkJoinWriter(connector, table,
                            model.fields().stream().map(field -> field.name()).toList(), model.writeKey(), () -> {});
                    writer.checkTarget(model, entry.getValue(), catalogFallback);
                }
                return null;
            });
        } catch (TapstateException coded) {
            throw coded;
        } catch (Throwable failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                    Map.of("connector", config.connectorId(), "table", target.name(),
                            "detail", "cannot verify prepared Join table and constraints"), failure);
        } finally {
            try { connector.stopQuietly(); connector.close(); }
            finally { operationObserver.close(); }
        }
    }

    private PdkJoinWriter standaloneJoin(SinkConfig config, TargetTable target, List<String> keys, ConnectorRef ref) {
        var owner = preparedWriter(config, Map.of(target.name(), target), ref);
        try {
            var connector = owner.connector();
            var table = TargetTapTable.buildForWrite(target);
            connector.underLoader(() -> {
                connector.context().getConnectorCapabilities().alternative("dml_insert_policy", "just_insert");
                connector.fillFieldTypes(table);
                return null;
            });
            return new PdkJoinWriter(connector, table, target.fields().stream().map(field -> field.name()).toList(),
                    keys, owner::close);
        } catch (Throwable failure) {
            owner.close();
            throw failure instanceof TapstateException coded ? coded : PdkSinkWriter.writeFailed(config.connectorId(), failure);
        }
    }

    /** The administrator prepared the physical table. Check the pinned connector without
     * issuing create, clear, index, or row writes before the allocation CAS. */
    private PdkJoinWriter existingJoin(SinkConfig config, TargetTable target, List<String> keys, ConnectorRef ref) {
        var connector = started(config, ref, configuredDrive(config, ref, true));
        Runnable close = () -> {
            try { connector.stopQuietly(); connector.close(); }
            finally { operationObserver.close(); }
        };
        try {
            var writer = connector.underLoader(() -> {
                var table = TargetTapTable.buildForWrite(target);
                connector.context().getConnectorCapabilities().alternative("dml_insert_policy", "just_insert");
                connector.fillFieldTypes(table);
                return new PdkJoinWriter(connector, table, target.fields().stream().map(field -> field.name()).toList(),
                        keys, close);
            });
            requireActive();
            var retained = preparations.load(target);
            if (retained.phase() != io.tapstate.spi.store.SinkPreparationStore.Phase.READY) {
                var original = preparations.begin(target);
                preparations.complete(original, false);
            }
            preparations.requireReady(target);
            return writer;
        } catch (Throwable failure) {
            close.run();
            throw failure instanceof TapstateException coded ? coded : PdkSinkWriter.writeFailed(config.connectorId(), failure);
        }
    }

    /** Replica writers may settle an intent with a proven negative connector receipt. */
    public SinkWriter openPreparedReplica(SinkConfig config, Map<String, TargetTable> targets) {
        return preparedWriter(config, targets).withReplicaWriteEvidence();
    }

    /** A writer over {@code connector}, which the writers of its sink share; closing it runs {@code letGo}. */
    private PdkSinkWriter writerOver(PdkConnector connector, SinkConfig config, Map<String, TargetTable> targets,
            Runnable letGo) {
        WriteRecordFunction write = requireWriteFunction(connector.functions().getWriteRecordFunction());
        PdkSinkWriter writer = new PdkSinkWriter(connector, write, config, targets, stateStore, true, letGo, purpose,preparations,plannedIdentities,operationObserver);
        try {
            writer.withCatalogFallback(catalogFallback);
            writer.prepareTargets();
            return writer;
        } catch (Throwable t) {
            throw closeOnOpenFailure(connector, writer, t);
        }
    }

    private static TapstateException closeOnOpenFailure(PdkConnector connector, PdkSinkWriter writer, Throwable t) {
        Throwable primary = t;
        try {
            TapstateException failure = t instanceof TapstateException e
                    ? e : PdkSinkWriter.writeFailed(connector.connectorId(), t);
            primary = failure;
            return failure;
        } catch (Throwable unwrapped) {
            primary = unwrapped;
            throw unwrapped;
        } finally {
            try {
                writer.close();
            } catch (RuntimeException closeFailure) {
                primary.addSuppressed(closeFailure);
            }
        }
    }

    /** A connector opened and started for the writers that will share it, stopped again if it fails to start. */
    private PdkConnector started(SinkConfig config, ConnectorRef ref, ConfiguredDrive drive) {
        PdkConnector connector = PdkConnector.open(
                config.connectorId(), ref, config.settings(), config.node(), stateStore, null, drive.scopes(), purpose);
        var initializing=sharedInitialization.get();
        try {
            connector.underLoader(() -> {
                try {connector.connector().init(connector.context());}
                catch(Throwable failure){report(initializing,io.tapstate.spi.capture.SourceOperationObserver.Capability.INITIALIZE,failure);throw failure;}
                report(initializing,io.tapstate.spi.capture.SourceOperationObserver.Capability.INITIALIZE,null);
                return null;
            });
            return connector;
        } catch (Throwable t) {
            connector.stopQuietly();
            connector.close();
            throw t instanceof TapstateException coded
                    ? coded : PdkSinkWriter.writeFailed(connector.connectorId(), t);
        }finally{if(initializing!=operationObserver)initializing.close();}
    }

    /**
     * Prepares each of {@code targets} for the writers that will write it - created where it is missing, cleared
     * or checked as the full-load policy says, indexed - on a connector opened for that alone and closed again.
     * A table prepared before, as its receipt says, is not cleared again. A failure is coded as a write failure,
     * as it was when each writer prepared its own tables.
     */
    public void prepare(SinkConfig config, Map<String, TargetTable> targets) {
        prepare(config, targets, Map.of());
    }

    /** Verify selected keys on existing tables before performing any full-load preparation. */
    public void prepare(SinkConfig config, Map<String, TargetTable> targets,
            Map<String, java.util.function.Consumer<TargetKeyConstraints>> selectedKeys) {
        prepare(config, targets, selectedKeys, java.util.Set.of(), PreparationPass.COMPLETE);
    }

    /** Whether this connector can inspect target unique indexes for explicit unique match_fields. */
    public static boolean supportsSelectedKeyVerification(String connectorId) {
        return connectorId != null
                && (PdkTargetIdentityPlanner.hasFlexibleColumns(connectorId)
                        || PdkIdentityIndexes.supports(connectorId));
    }

    /** Creates and verifies missing selected tables; leaves all existing data in place. */
    public java.util.Set<String> verifySelectedTables(SinkConfig config, Map<String, TargetTable> targets,
            Map<String, java.util.function.Consumer<TargetKeyConstraints>> selectedKeys) {
        return prepare(config, targets, selectedKeys, java.util.Set.of(), PreparationPass.VERIFY);
    }

    /** A table created during cross-sink verification must never subsequently be treated as due for a clear. */
    public void finishVerifiedPreparation(SinkConfig config, Map<String, TargetTable> targets,
            Map<String, java.util.function.Consumer<TargetKeyConstraints>> selectedKeys, java.util.Set<String> created) {
        prepare(config, targets, selectedKeys, created, PreparationPass.FINISH);
    }

    private enum PreparationPass { COMPLETE, VERIFY, FINISH }

    private java.util.Set<String> prepare(SinkConfig config, Map<String, TargetTable> targets,
            Map<String, java.util.function.Consumer<TargetKeyConstraints>> selectedKeys,
            java.util.Set<String> alreadyPrepared, PreparationPass pass) {
        requireInputs(config);requireActive();
        requireDeferredSupport(config, targets);
        ConnectorRef ref = provisioner.resolve(config.connectorId());
        PdkWritePolicies.select(config.connectorId(),ref.spec(),config.writeMode());
        ConfiguredDrive drive = configuredDrive(config, ref);
        PdkConnector connector = PdkConnector.open(
                config.connectorId(), ref, config.settings(),
                config.node(), stateStore, null, drive.scopes(), purpose);
        try {
            return connector.underLoader(() -> {
                initialize(connector);
                PdkTargetPreparation preparation = new PdkTargetPreparation(connector.connectorId(),
                        connector.context(), connector.functions(), config.onFullLoad(), config.fullLoad(),
                        config.node(), stateStore, false, purpose, connector::requireActive,preparations).withOperationObserver(operationObserver);
                Map<String, TargetIdentityPlan> identities = PdkTargetIdentityPlanner.assess(connector, config, targets,operationObserver);
                identities.values().forEach(TargetIdentityProjection::requireUsable);
                if (!unionAppendTables.isEmpty()) {
                    for (var target : targets.values().stream().distinct().toList()) {
                        if (!unionAppendTables.contains(target.name())) continue;
                        try {
                            PdkTargetIdentityPlanner.requireAppendable(connector, target);
                        } catch (TapstateException failure) {
                            if (failure.code() != ConnectorError.UNION_APPEND_CONFLICT) throw failure;
                            // Only the connector owner can redact identifiers before they leave this scope.
                            var safe = connector.failureFact(failure).publicFailure().params();
                            throw failure.withoutCause(Map.of("table", safe.getOrDefault("table", "[diagnostic unavailable]"),
                                    "fields", safe.getOrDefault("fields", "[diagnostic unavailable]")));
                        }
                    }
                }
                PdkTargetIdentityPlanner.requireSame(config, plannedIdentities, identities);
                targets.values().forEach(target -> PdkSinkKeyConstraints.validateMatchFieldNames(connector.connectorId(), target));
                var missing = selectedKeys.isEmpty() ? java.util.Set.<String>of()
                        : PdkSinkKeyConstraints.checkExisting(connector, targets, selectedKeys, preparations,
                                pass == PreparationPass.FINISH, catalogFallback);
                if (pass != PreparationPass.FINISH && !selectedKeys.isEmpty()
                        && PdkTargetIdentityPlanner.hasFlexibleColumns(connector.connectorId())
                        && !(config.fullLoad() && config.onFullLoad() == io.tapstate.spi.sink.OnFullLoad.CLEAR)) {
                    var existing = selectedKeys.keySet().stream().map(targets::get)
                            .filter(target -> target.matchFields() != null && !missing.contains(target.name()))
                            .distinct().toList();
                    PdkSinkKeyConstraints.verifyStoredKeys(connector, existing, preparations);
                }
                var created = new java.util.HashSet<String>();
                if (!missing.isEmpty()) {
                    for (var identity : identities.values()) {
                        var target = identity.target();
                        if (missing.contains(target.name()) && !target.hasDeferredDecimal()) {
                            prepareTable(connector, preparation, target, true);
                            created.add(target.name());
                        }
                    }
                    if (!created.isEmpty()) {
                        PdkSinkKeyConstraints.checkCatalogs(connector, targets, selectedKeys, created::contains, catalogFallback);
                    }
                }
                if (pass == PreparationPass.VERIFY) return java.util.Set.copyOf(created);
                for (var identity : identities.values()) {
                    var target = identity.target();
                    if (!missing.contains(target.name()) && !alreadyPrepared.contains(target.name())) {
                        prepareTable(connector, preparation, target, false);
                    }
                }
                PdkTargetIdentityPlanner.verifyEagerTargets(connector, config, targets, identities, operationObserver);
                return java.util.Set.copyOf(created);
            });
        } catch (TapstateException e) {
            throw e;
        } catch (Throwable t) {
            throw PdkSinkWriter.writeFailed(connector.connectorId(), t);
        } finally {
            try {connector.stopQuietly();connector.close();}finally{operationObserver.close();}
        }
    }

    private static void prepareTable(PdkConnector connector, PdkTargetPreparation preparation,
            TargetTable target, boolean wasMissing) throws Throwable {
        if (target.hasDeferredDecimal()) return;
        TapTable table = TargetTapTable.build(target);
        connector.resolveTargetTypes(table);
        if (wasMissing) preparation.prepareMissing(target, table);
        else preparation.prepare(target, table);
    }

    private void requireDeferredSupport(SinkConfig config, Map<String, TargetTable> targets) {
        if (targets.values().stream().anyMatch(TargetTable::hasDeferredDecimal)
                && (preparations == null || !PdkTargetIdentityPlanner.hasFlexibleColumns(config.connectorId()))) {
            throw PdkSinkWriter.writeFailed(config.connectorId(), new IllegalStateException(
                    "an undecided script decimal requires a flexible target and scoped preparation"));
        }
    }

    /** Reads each physical catalog once and checks equality against each stream's own model. */
    public Map<String, TargetKeyConstraints> inspectTargetConstraints(
            SinkConfig config, Map<String, TargetTable> targets) {
        return inspectTargetConstraints(config, targets, null);
    }

    public Map<String, TargetKeyConstraints> inspectTargetConstraints(
            SinkConfig config, Map<String, TargetTable> targets, String exactCopyKey) {
        requireInputs(config);
        requireActive();
        var ref = provisioner.resolve(config.connectorId());
        var drive = configuredDrive(config, ref);
        var connector = PdkConnector.open(config.connectorId(), ref, config.settings(), config.node(),
                stateStore, null, drive.scopes(), purpose);
        try {
            return connector.underLoader(() -> {
                initialize(connector);
                var byTable = new java.util.LinkedHashMap<String, Object>();
                var byStream = new java.util.LinkedHashMap<String, TargetKeyConstraints>();
                for (var entry : targets.entrySet()) {
                    TargetTable target = entry.getValue();
                    TargetKeyConstraints inspected;
                    try {
                        inspected = PdkSinkKeyConstraints.inspect(connector, target, byTable, catalogFallback);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw interrupted;
                    } catch (Exception unavailable) {
                        // Unsupported server catalogs provide no proof to the ordering protocol.
                        inspected = TargetKeyConstraints.unknown();
                    }
                    if (inspected.uniqueKeys().isEmpty() && exactCopyKey != null
                            && exactCopyKey.equals(verifiedFieldRemovalKey(config.connectorId(), ref.contentHash()))) {
                        try {
                            inspected = PdkSinkKeyConstraints.inspectPrimaryOnly(connector, target, exactCopyKey);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw interrupted;
                        } catch (Exception unavailable) {
                            inspected = TargetKeyConstraints.unknown();
                        }
                    }
                    connector.requireActive();
                    byStream.put(entry.getKey(), inspected);
                }
                return Map.copyOf(byStream);
            });
        } catch (TapstateException coded) {
            throw coded;
        } catch (Throwable failure) {
            throw PdkSinkWriter.writeFailed(connector.connectorId(), failure);
        } finally {
            try { connector.stopQuietly(); connector.close(); }
            finally { operationObserver.close(); }
        }
    }

    /** Read-only assessment under the configured note scopes and exact artifact, before the roster is frozen. */
    public Map<String, TargetIdentityPlan> assessTargets(SinkConfig config, Map<String, TargetTable> targets) {
        requireInputs(config);requireActive();
        if(targets.values().stream().noneMatch(target -> target.unwindIdentity()!=null)) {
            var unchanged=new java.util.LinkedHashMap<String,TargetIdentityPlan>();
            targets.forEach((stream,target) -> unchanged.put(stream,PdkTargetIdentityPlanner.unchanged(target)));
            return Map.copyOf(unchanged);
        }
        var ref=provisioner.resolve(config.connectorId());
        var drive=configuredDrive(config,ref);
        var connector=PdkConnector.open(config.connectorId(),ref,config.settings(),config.node(),stateStore,null,drive.scopes(),purpose);
        try {
            return connector.underLoader(() -> {
                initialize(connector);
                var identities=PdkTargetIdentityPlanner.assess(connector,config,targets,operationObserver);
                identities.values().forEach(TargetIdentityProjection::requireUsable);
                connector.requireActive();
                return Map.copyOf(identities);
            });
        } catch(TapstateException coded) {
            throw coded;
        } catch(Throwable failure) {
            throw PdkSinkWriter.writeFailed(config.connectorId(),failure);
        } finally {
            try {connector.stopQuietly();connector.close();}finally{operationObserver.close();}
        }
    }

    private PdkSinkWriter open(SinkConfig config, ConnectorRef ref, Map<String, TargetTable> targets,
            boolean preparedAhead, ConfiguredDrive drive) {
        PdkConnector connector = PdkConnector.open(config.connectorId(), ref, config.settings(), config.node(),
                stateStore, null, drive.scopes(), purpose);
        WriteRecordFunction write;
        try {
            write = requireWriteFunction(connector.functions().getWriteRecordFunction());
        } catch (RuntimeException e) {
            connector.close();
            throw e;
        }
        PdkSinkWriter writer;
        try {
            connector.underLoader(() -> {
                initialize(connector);
                return null;
            });
            writer = new PdkSinkWriter(connector, write, config, targets, stateStore, preparedAhead, null, purpose,preparations,plannedIdentities,operationObserver);
        } catch (Throwable t) {
            operationObserver.close();
            connector.stopQuietly();
            connector.close();
            if (t instanceof TapstateException e) throw e;
            throw PdkSinkWriter.writeFailed(connector.connectorId(), t);
        }
        try {
            writer.withCatalogFallback(catalogFallback);
            writer.prepareTargets();
            return writer;
        } catch (Throwable t) {
            throw closeOnOpenFailure(connector, writer, t);
        }
    }

    private void requireInputs(SinkConfig config) {
        if(preparations!=null)preparations.requireInputs(config.node(),purpose,config.onFullLoad(),config.fullLoad());
    }

    private void requireActive() {
        if (noteScopes != null) noteScopes.requireActive();
    }

    private record ConfiguredDrive(SharedSinkConnectors.NoteIdentity identity, ConnectorNoteScopes scopes) { }

    private ConfiguredDrive configuredDrive(SinkConfig config, ConnectorRef ref) {
        return configuredDrive(config, ref, false);
    }

    private ConfiguredDrive configuredDrive(SinkConfig config, ConnectorRef ref, boolean writerOpening) {
        if (noteScopes == null) return new ConfiguredDrive(null, null);
        requireActive();
        if (config.node() == null || execution.key().type() != WorkloadClaimType.PIPELINE_ACTUATION
                || execution.executionGeneration() < 1 || !config.node().pipelineId().equals(execution.key().resourceId())) {
            throw new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
        }
        var primary = noteScopes.open(ConnectorStateNamespace.of(config.node(), purpose));
        var global = noteScopes.open(ConnectorStateNamespace.GLOBAL);
        if (primary.owner().kind() != RequiredNoteOwner.Kind.PIPELINE
                || !primary.owner().ownerId().equals(config.node().pipelineId()) || !primary.owner().hasPurpose(purpose)
                || global.owner().kind() != RequiredNoteOwner.Kind.GLOBAL
                || !global.owner().ownerId().equals(execution.key().clusterId())
                || primary.owner().bindingVersion() != global.owner().bindingVersion()) {
            throw new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
        }
        var prior = writerOpening && preparations != null ? preparations.openedNotes() : null;
        var origin = prior != null && prior.execution().equals(execution)
                && prior.primary().equals(primary) && prior.global().equals(global)
                ? prior.origin() : noteScopes.store().origin(primary);
        if (!origin.equals(ConnectorNoteOrigin.capture(config.connectorId(), ref.contentHash(), config.settings()))) {
            throw new TapstateException(IoError.NOTE_ORIGIN_MISMATCH, Map.of(), null);
        }
        requireActive();
        var identity = new SharedSinkConnectors.NoteIdentity(execution, primary, global, origin);
        if (writerOpening && preparations != null) preparations.rememberOpenedNotes(identity);
        ConnectorNoteScopes fixed = ConnectorNoteScopes.forBoundRun(noteScopes.store(),
                ConnectorStateNamespace.of(config.node(), purpose), primary, global, noteScopes::requireActive);
        return new ConfiguredDrive(identity, fixed);
    }

    private static WriteRecordFunction requireWriteFunction(WriteRecordFunction function) {
        if (function == null) {
            throw new IllegalStateException("connector does not provide a write capability");
        }
        return function;
    }
}
