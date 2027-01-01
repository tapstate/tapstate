package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.adapters.pdk.PdkSinkPort;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.runtime.srs.SrsReplicaJob;
import io.tapstate.runtime.srs.SrsReplicaRows;
import io.tapstate.runtime.srs.SrsReplicaTableRun;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.store.*;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/** CONFIG expresses desired replicas. Only their fixed CACHE control records grant PDK write authority. */
final class NativeSrsReplicaCoordinator implements AutoCloseable {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(NativeSrsReplicaCoordinator.class);
    private final MongoConfigurationDomain configuration;
    private final StorageRuntime.Bound bound;
    private final ThreeLayerStorePort port;
    private final HazelcastInstance member;
    private final ConnectorProvisioner connectors;
    private final Runnable active;
    private final Map<SrsReplicaId, SrsReplicaJob> running = new HashMap<>();
    private final Map<String, SrsReplicaJob> jobs = new HashMap<>();
    private final Map<SrsReplicaId, String> homes = new HashMap<>();
    private final Map<SrsReplicaId, TapstateException> placementFailures = new HashMap<>();
    private final Map<SrsReplicaId, SrsReplicaControl.Write> orphanedWrites = new HashMap<>();
    private final Map<SrsReplicaId, CompletableFuture<SrsReplicaControl>> handoffs = new HashMap<>();

    NativeSrsReplicaCoordinator(MongoConfigurationDomain configuration, StorageRuntime.Bound bound, ThreeLayerStorePort port,
            HazelcastInstance member, ConnectorProvisioner connectors, Runnable active) {
        this.configuration = configuration;
        this.bound = bound;
        this.port = port;
        this.member = member;
        this.connectors = connectors;
        this.active = active;
    }

    void request(SourceResource source, CapturePreparation capture, SourceTable table) {
        if (!source.srsEnabled()) throw ThreeLayerStorePort.refused();
        var settings = configuration.srsReplicaSettings();
        var id = NativeSrsManagement.identity(source, capture.captureId(), table.name());
        long revision = settings.configurationRevision();
        var existing = settings.get(id).orElse(null);
        if (existing != null && existing.enabled()) return;
        var key = existing == null ? discoveredKey(source, table) : existing.rowKey();
        requireImageAdmission(id, key);
        if (settings.compareAndSave(id, revision, true, key).isEmpty()) throw ThreeLayerStorePort.refused();
    }

    Optional<java.util.function.BooleanSupplier> pinSnapshot(OperatorCoordinatePlan.SnapshotChild root, PipelineCaptureBindings.LoggedSource logged,
            SrsConsumerProgress consumer, List<ScopedNestReplicaLookups.SnapshotInput> children, Runnable current, SrsConsumerStore consumers) {
        var replicas = new TreeMap<String, io.tapstate.adapters.mongostore.MongoNestFullLoadStore.Replica>();
        for (var child : children) {
            replicas.put(child.replica().table(), new io.tapstate.adapters.mongostore.MongoNestFullLoadStore.Replica(
                    child.generation(), child.replica().keyVersion()));
        }
        var store = bound.cache().nestFullLoad(logged.run(), root.step(), root.rootTable(), current);
        if (!store.pin(logged.captureId(), consumer, replicas)) return Optional.empty();
        return Optional.of(() -> store.retireChanges(consumers.progress(logged.run().context())
                .orElseThrow(ThreeLayerStorePort::refused)));
    }

    ScopedNestReplicaLookups.SnapshotInput prepareSnapshot(OperatorCoordinatePlan.SnapshotChild child,
            SourceResource source, SourceTable model, PipelineCaptureBindings.LoggedSource logged, Runnable current) {
        var identity = NativeSrsManagement.identity(source, logged.captureId(), child.table());
        var setting = configuration.srsReplicaSettings().get(identity).filter(SrsReplicaSettingsStore.Settings::enabled)
                .orElseThrow(ThreeLayerStorePort::refused);
        requireImageAdmission(identity, setting.rowKey());
        var floor = logged.recoveryAfter().get(child.table());
        if (floor == null) throw ThreeLayerStorePort.refused();
        var input = new ScopedNestReplicaLookups.Input(logged.run(), identity.sourceId(), identity.binding(),
                identity.database(), identity.schema(), identity.table(), floor, setting.keyVersion(),
                setting.rowKey().fields(), replicaSourceIdField(model));
        var controls = bound.cache().srsReplicaControls(input.run().cacheScope(), current);
        for (;;) {
            current.run();
            requireHealthy(input.id(), logged.run().miningChainId());
            var control = controls.load(input.id()).orElse(null);
            if (control != null && control.pendingWrite() == null
                    && control.canRead(control.generation(), input.keyVersion(), floor)) {
                var projection = target(model, setting.rowKey(), control.collection());
                var index = child.association().stream().map(projection.rows()::lookupField).toList();
                if (!index.equals(List.of("_id")) && projection.model().indexes().stream().noneMatch(i -> i.fields().equals(index))) {
                    bound.cache().prepareReplicaLookupIndex(control, index, floor, current);
                }
                return new ScopedNestReplicaLookups.SnapshotInput(input, child.ordinal(), child.stream(),
                        control.generation(), logged.snapshotEpoch(), child.maxRows(), ScopedNestReplicaLookups.TREE_BYTES,
                        int32Associations(model, child.association()));
            }
            if (configuration.srsReplicaSettings().get(identity).filter(SrsReplicaSettingsStore.Settings::enabled)
                    .map(SrsReplicaSettingsStore.Settings::keyVersion).orElse(-1L) != input.keyVersion()
                    || control != null && control.keyVersion() > input.keyVersion()) throw ThreeLayerStorePort.refused();
            try {
                Thread.sleep(100);
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                throw ThreeLayerStorePort.refused();
            }
        }
    }

    synchronized void reconcile(SourceResource source, CapturePreparation capture, CaptureConfig config,
            SourceModel discovered, PdkCapturePort sourcePort, Runnable requireSource) {
        requireSource.run();
        resumePositionPauses(capture.captureId());
        var scope = bound.preparation().businessScope();
        var configured = configuration.srsReplicaSettings().configured(source.id(), capture.captureId());
        var enabled = configured.stream().filter(SrsReplicaSettingsStore.Settings::enabled).toList();
        var ids = enabled.stream().map(setting -> replica(scope, setting.identity())).toList();
        var controls = bound.cache().srsReplicaControls(scope, active);
        var held = new HashMap<>(controls.loadAll(configured.stream()
                .map(setting -> replica(scope, setting.identity())).toList()));
        held.forEach(this::observePendingWrite);
        // Do not assign any new Job placement while a legacy writer for this Source still has authority.
        if (held.values().stream().anyMatch(value -> value.placement() == null && value.writer() != null)) return;
        boolean firstPlacement = held.values().stream().noneMatch(value -> value.placement() != null);
        String sourceJob = CanonicalHash.ofText(scope.cacheIncarnation() + "/" + source.id() + "/" + capture.captureId());
        if (!placeNewTables(controls, held, enabled, ids, sourceJob, firstPlacement)) return;
        var slots = new LinkedHashMap<String, Map<SrsReplicaId, Supplier<SrsReplicaTableRun>>>();
        held.forEach((id, record) -> {
            if (record.placement() != null)
                slots.computeIfAbsent(record.placement().homeJob(), unused -> new LinkedHashMap<>()).put(id, null);
        });
        var runtimeStores = bound.cache().runtimeSrs(scope, active);
        var targetPort = new PdkSinkPort(connectors);
        var nativeTable = new NativeSrsReplicaTable(member, runtimeStores, controls, sourcePort, targetPort);
        var cache = ((NativeSrsManagement) port.srsManagement()).cacheConnection();
        jobs.values().removeIf(job -> job.job().getFuture().isDone());
        stopWhere(id -> id.sourceId().equals(source.id()) && id.captureBinding().equals(capture.captureId()) && !ids.contains(id));
        for (int index = 0; index < enabled.size(); index++) {
            var setting = enabled.get(index);
            var id = ids.get(index);
            var table = discovered.tables().stream().filter(value -> value.name().equals(id.table())).findFirst().orElse(null);
            if (table == null) continue;
            try {
                requireSource.run();
                requireImageAdmission(setting.identity(), setting.rowKey());
                var record = held.get(id);
                if (record == null) continue;
                homes.put(id, record.placement().homeJob());
                var home = slots.computeIfAbsent(record.placement().homeJob(), unused -> new LinkedHashMap<>());
                home.put(id, null);
                var previous = running.get(id);
                boolean live = previous != null && !previous.job().getFuture().isDone();
                var failure = live ? previous.failure(id.table()).orElse(null) : null;
                var initialization = failure instanceof InitializationFailed failed ? failed : null;
                if (initialization != null && initialization.owned.equals(record)) {
                    // A transient failure during factory cleanup can leave the same drained writer in CACHE.
                    var drained = record.release(record.writer());
                    if (!controls.replace(record, drained)) continue;
                    record = drained;
                }
                boolean retryInitialization = initialization != null && !initialization.missingTarget();
                boolean waitingForInitialAnchor = failure instanceof SrsReplicaControlStore.InitialBuildDeferred
                        && record.phase() == SrsReplicaControl.Phase.RESERVED;
                boolean replayPhase = record.phase() == SrsReplicaControl.Phase.CATCHING_UP
                        || record.phase() == SrsReplicaControl.Phase.READY;
                // A live Job may have already handed back this table or released its grant.
                boolean expired = replayPhase && (!live || failure != null || record.handoffPending() || record.writer() == null)
                        && record.nextSequence() <= runtimeStores.log().bounds(
                                io.tapstate.runtime.srs.SrsRingbuffer.ringName(capture.chainId(), id.table())).trimmedThrough();
                boolean replace = record.keyVersion() != setting.keyVersion() || expired;
                boolean canFencePrevious = !live && record.writer() != null && record.pendingWrite() == null
                        && !record.handoffPending();
                boolean interruptedBuild = record.phase() == SrsReplicaControl.Phase.CLEARING
                        || record.phase() == SrsReplicaControl.Phase.BUILDING;
                boolean revokeGrant = replace && record.handoffPending() && record.pendingWrite() == null;
                if (revokeGrant || canFencePrevious && (interruptedBuild || replace && replayPhase)) {
                    // A competing write intent and the revocation both use the same control CAS.
                    requireSource.run();
                    var drained = record.release(record.writer());
                    if (!controls.replace(record, drained)) continue;
                    record = drained;
                }
                boolean recoverWriter = canFencePrevious && !replace && replayPhase;
                if (!record.handoffPending() && record.writer() != null && !recoverWriter) {
                    if (live && replace) previous.pause(id.table());
                    else if (live && record.placement().rebuilding() && record.phase() == SrsReplicaControl.Phase.READY) {
                        handoffs.compute(id, (ignored, prior) -> prior == null || prior.isCompletedExceptionally()
                                ? previous.handoff(id.table(), "handoff:" + UUID.randomUUID()) : prior);
                    }
                    continue;
                }
                boolean retryRejected = failure instanceof io.tapstate.spi.sink.SinkWriteNotApplied
                        && previous.retryableRejection(id.table()).filter(record::equals).isPresent();
                if (record.pendingWrite() != null || live && !replace && !record.handoffPending()
                        && !waitingForInitialAnchor && !retryInitialization && !retryRejected) continue;
                if (replace && !record.placement().rebuilding()) {
                    String rebuild = CanonicalHash.ofText(record.placement().homeJob() + "/" + id.table() + "/" + (record.generation() + 1));
                    var assigned = record.place(new SrsReplicaControl.Placement(record.placement().homeJob(), rebuild));
                    if (!controls.replace(record, assigned)) continue;
                    record = assigned;
                }
                var input = new NativeSrsReplicaTable.ReplicaSource(capture.chainId(), table.name(), config);
                var output = new NativeSrsReplicaTable.ReplicaSink(cache.connectorId(), cache.settings(),
                        name -> target(table, setting.rowKey(), name));
                nativeTable.requireCheckpoint(id, input);
                var original = record;
                var assignedJob = record.placement().activeJob();
                slots.computeIfAbsent(assignedJob, unused -> new LinkedHashMap<>()).put(id, () -> {
                    requireSource.run();
                    var writer = UUID.randomUUID().toString();
                    SrsReplicaControl owned;
                    if (original.handoffPending()) {
                        owned = original.acceptHandoff(writer);
                        if (!controls.replace(original, owned)) throw ThreeLayerStorePort.refused();
                    } else if (recoverWriter) {
                        owned = original.recoverWriter(writer);
                        if (!controls.replace(original, owned)) throw ThreeLayerStorePort.refused();
                    } else if (replace || original.phase() == SrsReplicaControl.Phase.RESERVED
                            || original.phase() == SrsReplicaControl.Phase.BUILDING
                            || original.phase() == SrsReplicaControl.Phase.CLEARING) {
                        owned = nativeTable.beginBuild(original, writer, setting.keyVersion(), input);
                    } else {
                        owned = original.resume(writer, setting.keyVersion());
                        if (!controls.replace(original, owned)) throw ThreeLayerStorePort.refused();
                    }
                    return openOwned(controls, owned, nativeTable.factory(owned, input, output,
                            (event, sequence) -> requireSource.run(), active, 128));
                });
            } catch (RuntimeException unavailable) {
                LOG.debug("Replica for Source {} table {} is unavailable", source.id(), id.table(), unavailable);
            }
        }
        slots.forEach((logicalJob, tables) -> admitSlots(nativeTable, logicalJob, tables));
    }

    static SrsReplicaTableRun openOwned(SrsReplicaControlStore controls, SrsReplicaControl owned,
            Supplier<SrsReplicaTableRun> factory) {
        try {
            return factory.get();
        } catch (RuntimeException failure) {
            // Factory construction precedes the first row write intent. Release only this exact revision.
            try {
                controls.replace(owned, owned.release(owned.writer()));
            } catch (RuntimeException cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw new InitializationFailed(owned, failure);
        }
    }

    private static final class InitializationFailed extends RuntimeException {
        private final transient SrsReplicaControl owned; // The Jet slot retains this proof locally.

        private InitializationFailed(SrsReplicaControl owned, RuntimeException failure) {
            super(failure);
            this.owned = owned;
        }

        private boolean missingTarget() {
            return getCause() instanceof TapstateException coded && coded.code() == IoError.DOCUMENT_UNREADABLE
                    && "collection".equals(coded.args().get("field"));
        }
    }

    private boolean placeNewTables(SrsReplicaControlStore controls, Map<SrsReplicaId, SrsReplicaControl> held,
            List<SrsReplicaSettingsStore.Settings> enabled, List<SrsReplicaId> ids, String sourceJob, boolean firstPlacement) {
        var placements = new LinkedHashMap<SrsReplicaControl, SrsReplicaControl>();
        for (int index = 0; index < ids.size(); index++) {
            var id = ids.get(index);
            var record = held.get(id);
            if (record == null) {
                try {
                    record = controls.reserveFirst(id, enabled.get(index).keyVersion());
                } catch (TapstateException unproved) {
                    if (unproved.code() != IoError.DOCUMENT_UNREADABLE || !"collection".equals(unproved.args().get("field")))
                        throw unproved;
                    placementFailures.putIfAbsent(id, unproved);
                    continue;
                }
            }
            placementFailures.remove(id);
            if (record.placement() != null) {
                held.put(id, record);
                continue;
            }
            if (record.writer() != null || record.pendingWrite() != null) return false;
            String home = firstPlacement ? sourceJob : CanonicalHash.ofText(sourceJob + "/" + id.table());
            var placed = record.place(new SrsReplicaControl.Placement(home, home));
            placements.put(record, placed);
            held.put(id, placed);
        }
        return controls.placeDrained(placements);
    }

    private void admitSlots(NativeSrsReplicaTable table, String logicalJob,
            Map<SrsReplicaId, Supplier<SrsReplicaTableRun>> slots) {
        if (slots.values().stream().noneMatch(Objects::nonNull)) return;
        var job = jobs.get(logicalJob);
        if (job == null) {
            var vertices = new LinkedHashMap<String, Supplier<SrsReplicaTableRun>>();
            slots.forEach((id, factory) -> vertices.put(id.table(), factory));
            job = table.submit(vertices, active);
            jobs.put(logicalJob, job);
            for (var entry : slots.entrySet()) {
                if (entry.getValue() != null) assignJob(entry.getKey(), job);
            }
            return;
        }
        for (var entry : slots.entrySet()) {
            var id = entry.getKey();
            if (entry.getValue() == null) continue;
            try {
                job.attach(id.table(), entry.getValue());
                assignJob(id, job);
            } catch (RuntimeException unavailable) {
                LOG.debug("Replica Job cannot yet attach table {}", id.table(), unavailable);
            }
        }
    }

    private void assignJob(SrsReplicaId id, SrsReplicaJob current) {
        positionPauses.remove(id);
        var previous = running.put(id, current);
        handoffs.remove(id);
        if (previous != null && previous != current && !running.containsValue(previous)
                && homes.values().stream().noneMatch(home -> jobs.get(home) == previous)) previous.job().cancel();
    }

    static SrsReplicaRows.Evidence evidence(io.tapstate.runtime.srs.SrsItem event, long generation, long sequence,
            Set<String> declaredColumns) {
        if (event.rowDelta() != null && event.rowDelta().completeImages()) {
            return SrsReplicaRows.Evidence.complete(generation, sequence);
        }
        var after = SrsReplicaRows.Image.UNKNOWN;
        if (event.op() == Op.INSERT) {
            after = SrsReplicaRows.Image.COMPLETE;
        } else if (event.op() == Op.UPDATE && event.rowDelta() == null && event.after() != null
                && !declaredColumns.isEmpty() && declaredColumns.containsAll(event.after().keySet())
                && event.after().keySet().stream().noneMatch(name -> name.isBlank() || name.contains(".")
                        || name.contains("$") || name.indexOf(0) >= 0)) {
            // Only physical columns in the event's fixed model are assignments. This says nothing
            // about image completeness or the old values required by other consumers.
            after = SrsReplicaRows.Image.ASSIGNMENTS;
        }
        return new SrsReplicaRows.Evidence(generation, sequence, SrsReplicaRows.Image.UNKNOWN, after,
                SrsReplicaRows.KeyChange.UNKNOWN, null);
    }

    static Set<String> int32Associations(SourceTable model, List<String> association) {
        var fields = new HashSet<String>();
        for (var field : model.fields()) {
            if (field.type() == TapstateType.INT64 && field.numericType() != null
                    && Integer.valueOf(32).equals(field.numericType().bit()) && association.contains(field.name())) {
                fields.add(field.name());
            }
        }
        return fields;
    }

    static String replicaSourceIdField(SourceTable table) {
        var existing = table.fields().stream().map(SourceField::name).collect(java.util.stream.Collectors.toSet());
        String escape = "_srs_source_id";
        while (existing.contains(escape)) escape += "_";
        return escape;
    }

    static NativeSrsReplicaTable.PhysicalTarget target(SourceTable table, SrsReplicaSettingsStore.RowKey key, String name) {
        var rows = new SrsReplicaRows(name, key.fields(), "_id", replicaSourceIdField(table), table.primaryKey());
        var fields = new ArrayList<TargetField>();
        if (!key.fields().equals(List.of("_id"))) fields.add(new TargetField("_id", null, true));
        for (var field : table.fields()) {
            String projected = rows.lookupField(field.name());
            fields.add(new TargetField(projected, field.dataType(), projected.equals("_id"),
                    field.type(), field.numericType(), field.stringType()));
        }
        var indexes = TargetModelResolver.toTargetTable(table).indexes().stream().map(index ->
                new io.tapstate.spi.sink.TargetIndex(index.fields().stream().map(rows::lookupField).toList(),
                        index.unique(), index.constrainsEveryRow())).toList();
        return new NativeSrsReplicaTable.PhysicalTarget(new TargetTable(name, fields, indexes), rows);
    }

    private static SrsReplicaSettingsStore.RowKey discoveredKey(SourceResource source, SourceTable table) {
        if (table.primaryKey().isEmpty()) throw new TapstateException(IoError.SRS_REPLICA_KEY_REQUIRED,
                Map.of("source", source.id(), "table", table.name()), null);
        return new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.DISCOVERED, table.primaryKey());
    }

    static void requireImageAdmission(SrsReplicaSettingsStore.Identity id, SrsReplicaSettingsStore.RowKey key) {
        if (key.kind() == SrsReplicaSettingsStore.KeyKind.KEYLESS)
            throw new TapstateException(IoError.SRS_REPLICA_IMAGE_UNPROVEN, Map.of("source", id.sourceId(), "table", id.table()), null);
    }

    private static SrsReplicaId replica(CacheBusinessScope scope, SrsReplicaSettingsStore.Identity id) {
        return new SrsReplicaId(scope, id.sourceId(), id.binding(), id.database(), id.schema(), id.table());
    }

    Set<String> enabledTables(String source, String capture) {
        return configuration.srsReplicaSettings().enabled(source, capture).stream()
                .map(setting -> setting.identity().table()).collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    boolean retainsLog(String source, String capture) {
        // A disabled replica can still hold a replay anchor, even after its Source stops owning the log.
        return !enabledTables(source, capture).isEmpty()
                || bound.cache().hasSrsReplicaControl(bound.preparation().businessScope(), capture, active);
    }

    private void observePendingWrite(SrsReplicaId id, SrsReplicaControl control) {
        var job = running.get(id);
        if (control.pendingWrite() != null && (job == null || job.job().getFuture().isDone())) {
            orphanedWrites.put(id, control.pendingWrite());
        } else {
            orphanedWrites.remove(id);
        }
    }

    private TapstateException blockingControlFailure(SrsReplicaId id) {
        var placement = placementFailures.get(id);
        if (placement != null) return placement;
        var orphaned = orphanedWrites.get(id);
        if (orphaned == null) return null;
        var current = bound.cache().srsReplicaControls(id.scope(), active).load(id).orElse(null);
        // Recheck the original intent. A late acknowledgement may have settled this write.
        if (current == null || !orphaned.equals(current.pendingWrite())) return null;
        return new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE,
                Map.of("chain", current.replayAnchor().model().miningChainId()), null);
    }

    private Optional<Throwable> jobFailure(SrsReplicaId id) {
        var job = running.get(id);
        return job == null ? Optional.empty() : job.failure(id.table())
                .filter(cause -> !(cause instanceof io.tapstate.spi.sink.SinkWriteNotApplied)
                        || job.retryableRejection(id.table()).isEmpty())
                .filter(cause -> !(cause instanceof SrsReplicaControlStore.InitialBuildDeferred))
                .filter(cause -> !(cause instanceof InitializationFailed initialization) || initialization.missingTarget());
    }

    private java.util.function.BiConsumer<SrsReplicaId, String> replicaHealth = this::requireLocalHealthy;

    void withHealthRouting(ScopedSrsReplicaHealth health) {
        replicaHealth = health::requireHealthy;
    }

    void requireHealthy(SrsReplicaId id, String chain) {
        replicaHealth.accept(id, chain);
    }

    synchronized void requireLocalHealthy(SrsReplicaId id, String chain) {
        var blocked = blockingControlFailure(id);
        if (blocked != null) throw blocked;
        jobFailure(id).ifPresent(failure -> {
            Throwable cause = failure instanceof InitializationFailed initialization ? initialization.getCause() : failure;
            if (cause instanceof TapstateException coded) throw coded;
            throw new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", chain), cause);
        });
    }

    synchronized io.tapstate.core.lifecycle.ObservationFailure failure(SrsReplicaId id) {
        var blocked = blockingControlFailure(id);
        if (blocked != null) return PipelineFailures.of(id.sourceId(), blocked, Map.of("truncated", true));
        return jobFailure(id).map(failure -> {
            Throwable cause = failure instanceof InitializationFailed initialization ? initialization.getCause() : failure;
            if (cause instanceof TapstateException rejected && (SrsReplicaRows.isImageFailure(rejected.code())
                    || failure instanceof InitializationFailed initialization && initialization.missingTarget())) {
                // Render the replica projection's named facts without exposing the original connector failure.
                return PipelineFailures.of(id.sourceId(), rejected, Map.of("truncated", true));
            }
            var fact = io.tapstate.core.common.FailureFact.unavailable(cause);
            return PipelineFailures.of(id.sourceId(), cause, fact.diagnostic(), fact.publicFailure());
        }).orElse(null);
    }

    synchronized void stopCapture(String capture) { stopWhere(id -> id.captureBinding().equals(capture)); }

    private record PositionPause(SrsReplicaJob job, CompletableFuture<SrsReplicaControl> receipt) {}
    private final Map<SrsReplicaId, PositionPause> positionPauses = new HashMap<>();

    /** Keep every original handle until its writer has acknowledged the position-edit pause. */
    void drainCaptureForPosition(String capture, String chain) {
        List<SrsReplicaId> selected;
        synchronized (this) {
            selected = running.keySet().stream().filter(id -> id.captureBinding().equals(capture)).toList();
        }
        for (var id : selected) {
            PositionPause pause;
            synchronized (this) {
                var job = running.get(id);
                if (job == null) throw ThreeLayerStorePort.refused();
                // Reconciliation attaches under this monitor and clears the failed-slot observation.
                if (!positionPauses.containsKey(id) && !handoffs.containsKey(id) && job.failure(id.table()).isPresent()
                        && bound.cache().srsReplicaControls(id.scope(), active).load(id)
                                .filter(control -> control.writer() == null && control.pendingWrite() == null).isPresent()) continue;
                pause = positionPauses.computeIfAbsent(id, ignored -> {
                    var existing = handoffs.get(id);
                    return new PositionPause(job, existing == null ? job.pause(id.table()) : existing);
                });
            }
            try { awaitPositionPause(pause.receipt(), chain); }
            catch (RuntimeException | Error failure) {
                synchronized (this) {
                    if (pause.receipt().isCompletedExceptionally()) positionPauses.remove(id, pause);
                }
                throw failure;
            }
            synchronized (this) {
                if (running.get(id) != pause.job()) throw ThreeLayerStorePort.refused();
            }
        }
        var unused = unusedPositionJobs(id -> id.captureBinding().equals(capture));
        for (var job : unused) if (!job.job().getFuture().isDone()) job.job().cancel();
        synchronized (this) {
            stopWhere(id -> id.captureBinding().equals(capture), true);
            selected.forEach(positionPauses::remove);
        }
    }

    private synchronized Set<SrsReplicaJob> unusedPositionJobs(java.util.function.Predicate<SrsReplicaId> selected) {
        var unused = new HashSet<SrsReplicaJob>();
        running.forEach((id, job) -> { if (selected.test(id)) unused.add(job); });
        homes.forEach((id, home) -> { if (selected.test(id) && jobs.get(home) != null) unused.add(jobs.get(home)); });
        running.forEach((id, job) -> { if (!selected.test(id)) unused.remove(job); });
        homes.forEach((id, home) -> { if (!selected.test(id)) unused.remove(jobs.get(home)); });
        return unused;
    }

    private void resumePositionPauses(String capture) {
        if (positionPauses.isEmpty()) return;
        var drained = new HashSet<SrsReplicaId>();
        var completed = new HashMap<SrsReplicaId, PositionPause>();
        positionPauses.forEach((id, pause) -> {
            if (!id.captureBinding().equals(capture) || !pause.receipt().isDone()) return;
            completed.put(id, pause);
            if (!pause.receipt().isCompletedExceptionally() && running.get(id) == pause.job()) drained.add(id);
        });
        if (completed.isEmpty()) return;
        var unused = unusedPositionJobs(drained::contains);
        // Keep the receipts and registry intact if cancellation fails, so the next reconciliation can retry.
        for (var job : unused) if (!job.job().getFuture().isDone()) job.job().cancel();
        jobs.values().removeIf(unused::contains);
        completed.forEach((id, pause) -> {
            if (drained.contains(id)) {
                running.remove(id, pause.job());
                homes.remove(id);
                handoffs.remove(id);
            }
            positionPauses.remove(id, pause);
        });
    }

    private static void awaitPositionPause(CompletableFuture<SrsReplicaControl> pause, String chain) {
        try { pause.get(30, java.util.concurrent.TimeUnit.SECONDS); }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new TapstateException(io.tapstate.control.core.ControlError.STORAGE_UNAVAILABLE, Map.of(), interrupted);
        } catch (java.util.concurrent.ExecutionException failed) {
            if (failed.getCause() instanceof TapstateException coded) throw coded;
            if (failed.getCause() instanceof Error bug) throw bug;
            throw new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", chain), failed.getCause());
        } catch (java.util.concurrent.TimeoutException timeout) {
            throw new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", chain), timeout);
        }
    }

    private void stopWhere(java.util.function.Predicate<SrsReplicaId> filter) {
        stopWhere(filter, false);
    }

    private void stopWhere(java.util.function.Predicate<SrsReplicaId> filter, boolean drained) {
        placementFailures.keySet().removeIf(filter);
        orphanedWrites.keySet().removeIf(filter);
        var stopped = new HashSet<>(running.keySet());
        stopped.addAll(homes.keySet());
        var unusedHomes = new HashSet<String>();
        for (var id : stopped) {
            if (!filter.test(id)) continue;
            var previousHome = homes.remove(id);
            if (previousHome != null) unusedHomes.add(previousHome);
            var job = running.remove(id);
            positionPauses.remove(id);
            handoffs.remove(id);
            if (job == null || job.job().getFuture().isDone()) continue;
            if (running.containsValue(job) || homes.values().stream().anyMatch(home -> jobs.get(home) == job)) {
                if (!drained) job.pause(id.table());
            } else if (!drained) {
                job.job().cancel();
            }
        }
        for (String home : unusedHomes) {
            if (homes.containsValue(home)) continue;
            var job = jobs.remove(home);
            if (!drained && job != null && !running.containsValue(job) && !job.job().getFuture().isDone()) job.job().cancel();
        }
    }

    @Override public synchronized void close() { stopWhere(id -> true); }
}
