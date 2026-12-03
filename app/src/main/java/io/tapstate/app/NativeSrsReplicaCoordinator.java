package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.adapters.pdk.PdkSinkPort;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.SourceResource;
import io.tapstate.runtime.srs.SrsReplicaJob;
import io.tapstate.runtime.srs.SrsReplicaRows;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.store.*;

import java.util.*;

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

    synchronized void reconcile(SourceResource source, CapturePreparation capture, CaptureConfig config,
            SourceModel discovered, PdkCapturePort sourcePort, Runnable requireSource) {
        var settings = configuration.srsReplicaSettings();
        var enabled = settings.enabled(source.id(), capture.captureId());
        var wanted = new HashSet<SrsReplicaId>();
        var scope = bound.preparation().businessScope();
        for (var setting : enabled) {
            var id = replica(scope, setting.identity());
            wanted.add(id);
            try {
                requireSource.run();
                var table = discovered.tables().stream().filter(value -> value.name().equals(id.table())).findFirst().orElse(null);
                if (table == null) continue;
                var controls = bound.cache().srsReplicaControls(scope, active);
                var previous = running.get(id);
                var held = controls.load(id).orElse(null);
                var runtimeStores = bound.cache().runtimeSrs(scope, active);
                boolean expired = held != null && (held.phase() == SrsReplicaControl.Phase.CATCHING_UP
                        || held.phase() == SrsReplicaControl.Phase.READY) && (previous == null || previous.failure(id.table()).isPresent())
                        && held.nextSequence() <= runtimeStores.log().bounds(io.tapstate.runtime.srs.SrsRingbuffer.ringName(capture.chainId(), id.table())).trimmedThrough();
                if (previous != null && !previous.job().getFuture().isDone()) {
                    if (held != null && (expired || held.keyVersion() != setting.keyVersion())) {
                        if (held.writer() == null) previous.job().cancel();
                        else previous.pause(id.table());
                    }
                    continue;
                }
                if (held == null) held = controls.reserveFirst(id, setting.keyVersion());
                if (held.writer() != null || held.pendingWrite() != null) continue;
                requireImageAdmission(setting.identity(), setting.rowKey());
                if (previous != null && !expired && held.keyVersion() == setting.keyVersion() && previous.failure(id.table()).isPresent()) continue;
                var targetPort = new PdkSinkPort(connectors);
                var nativeTable = new NativeSrsReplicaTable(member, runtimeStores, controls, sourcePort, targetPort);
                var input = new NativeSrsReplicaTable.ReplicaSource(capture.chainId(), table.name(), config);
                var cache = ((NativeSrsManagement) port.srsManagement()).cacheConnection();
                var output = new NativeSrsReplicaTable.ReplicaSink(cache.connectorId(), cache.settings(),
                        name -> target(table, setting.rowKey(), name));
                String writer = UUID.randomUUID().toString();
                SrsReplicaControl owned;
                if (!expired && (held.phase() == SrsReplicaControl.Phase.READY || held.phase() == SrsReplicaControl.Phase.CATCHING_UP)
                        && held.keyVersion() == setting.keyVersion()) {
                    owned = held.resume(writer, setting.keyVersion());
                    if (!controls.replace(held, owned)) continue;
                } else {
                    owned = nativeTable.beginBuild(held, writer, setting.keyVersion(), input);
                }
                var factory = nativeTable.factory(owned, input, output, (event, sequence) -> requireSource.run(),
                        NativeSrsReplicaCoordinator::evidence, () -> active.run(), 128);
                running.put(id, nativeTable.submit(Map.of(table.name(), factory)));
            } catch (RuntimeException unavailable) {
                LOG.debug("Replica for Source {} table {} is unavailable", source.id(), id.table(), unavailable);
            }
        }
        stopWhere(id -> id.sourceId().equals(source.id()) && id.captureBinding().equals(capture.captureId()) && !wanted.contains(id));
    }

    private static SrsReplicaRows.Evidence evidence(io.tapstate.runtime.srs.SrsItem event, long generation, long sequence) {
        // An insert has a complete new row. The generic CDC envelope alone proves neither an
        // event-specific update image nor that a chosen business key is immutable.
        return new SrsReplicaRows.Evidence(generation, sequence, SrsReplicaRows.Image.UNKNOWN,
                event.op() == Op.INSERT ? SrsReplicaRows.Image.COMPLETE : SrsReplicaRows.Image.UNKNOWN,
                SrsReplicaRows.KeyChange.UNKNOWN, null);
    }

    private static NativeSrsReplicaTable.PhysicalTarget target(SourceTable table, SrsReplicaSettingsStore.RowKey key, String name) {
        var existing = table.fields().stream().map(SourceField::name).collect(java.util.stream.Collectors.toSet());
        String escape = "_srs_source_id";
        while (existing.contains(escape)) escape += "_";
        var rows = new SrsReplicaRows(name, key.fields(), "_id", escape);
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

    synchronized io.tapstate.core.lifecycle.ObservationFailure failure(SrsReplicaId id) {
        var job = running.get(id);
        if (job == null) return null;
        return job.failure(id.table()).map(cause -> {
            var fact = io.tapstate.core.common.FailureFact.unavailable(cause);
            return PipelineFailures.of(id.sourceId(), cause, fact.diagnostic(), fact.publicFailure());
        }).orElse(null);
    }

    synchronized void stopCapture(String capture) { stopWhere(id -> id.captureBinding().equals(capture)); }

    private void stopWhere(java.util.function.Predicate<SrsReplicaId> filter) {
        var stopped = running.keySet().stream().filter(filter).toList();
        for (var id : stopped) {
            var job = running.get(id);
            if (!job.job().getFuture().isDone()) job.job().cancel();
            running.remove(id);
        }
    }

    @Override public synchronized void close() { stopWhere(id -> true); }
}
