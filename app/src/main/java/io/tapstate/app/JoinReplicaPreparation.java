package io.tapstate.app;

import io.tapstate.adapters.mongostore.JoinTargetAllocation;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoJoinResultStore;
import io.tapstate.adapters.pdk.PdkSinkPort;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsReplicaId;
import io.tapstate.spi.store.SrsReplicaScan;
import io.tapstate.spi.store.SrsReplicaSettingsStore;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.function.BiConsumer;

/** Resolve only this pipeline's pinned snapshot and its original capture coordinates. */
record JoinReplicaPreparation(JoinReplicaMatches matches, MongoJoinResultStore results,
        Map<String, String> anchors, String pipeline, Map<String, Input> inputs,
        io.tapstate.spi.store.SrsStores stores, io.tapstate.spi.store.SrsReplicaControlStore controls) {
    record Input(PipelineCaptureBindings.LoggedSource binding, String sourceId, String database, String schema,
            String table, String stream, DimensionKey replayKey, boolean sampled) implements java.io.Serializable {
        Input(PipelineCaptureBindings.LoggedSource binding, String sourceId, String database, String schema,
                String table, String stream) {
            this(binding, sourceId, database, schema, table, stream, null, false);
        }

        SrsReplicaSettingsStore.Identity identity() {
            return new SrsReplicaSettingsStore.Identity(sourceId, binding.captureId(), database, schema, table);
        }

        Input pin(DimensionKey key) {
            return new Input(binding, sourceId, database, schema, table, stream, key, sampled);
        }

        Input(PipelineCaptureBindings.LoggedSource binding, SourceResource source, String table, String stream, boolean sampled) {
            this(binding, source.id(), source.config().get("database") instanceof String value ? value : "",
                    source.config().get("schema") instanceof String value ? value : "", table, stream, null, sampled);
        }
    }

    // RowDelta attests exactly one stable column. A different or composite key stays guarded.
    record DimensionKey(String field, long version) implements java.io.Serializable {
        static DimensionKey proven(List<String> primary, SrsReplicaSettingsStore.Settings settings) {
            return primary.size() == 1 && settings != null && settings.enabled()
                    && primary.equals(settings.rowKey().fields())
                    ? new DimensionKey(primary.getFirst(), settings.keyVersion()) : null;
        }
    }

    record Target(SinkConfig config, TargetTable table, String bindingFingerprint) {
        String contract() {
            return CanonicalHash.ofText(JsonWriter.write(List.of(bindingFingerprint, config.connectorId(),
                    config.writeMode().name(), table.name(), table.fields().stream().map(field -> field.name()).toList(),
                    table.writeKey())));
        }
    }

    record Authorized(JoinReplicaPreparation prepared, MongoJoinResultStore.Submission proof, Target target) {
        JoinReplicaFullLoad open(PdkSinkPort sinks, Executor cleanup, io.tapstate.runtime.engine.join.JoinStores state) {
            return prepared.open(proof.challenge(), proof.receipt(), target, sinks, cleanup, state);
        }
    }

    static Optional<Authorized> submitted(MongoCacheDomain cache, SrsReplicaSettingsStore settings,
            String step, JoinPlan plan, Map<String, Input> inputs, Target target, java.security.PublicKey publicKey,
            BiConsumer<SrsReplicaId, String> requireHealthy, Runnable active) {
        var run = inputs.get(plan.factSource().name()).binding().run();
        var proof = cache.submittedJoinTarget(run.scope(), run.originalClaim(), step, target.contract(), publicKey, active);
        return prepare(cache, settings, step, plan, inputs, proof.challenge().destination(), proof.authority(),
                target.table().writeKey(), requireHealthy, active)
                .map(prepared -> new Authorized(prepared, proof, target));
    }

    static Optional<JoinReplicaPreparation> prepare(MongoCacheDomain cache, SrsReplicaSettingsStore settings,
            String step, JoinPlan plan, Map<String, Input> inputs, String destination,
            JoinTargetAllocation authority, List<String> selected, BiConsumer<SrsReplicaId, String> requireHealthy,
            Runnable active) {
        var fact = inputs.get(plan.factSource().name()).binding().run();
        var stores = cache.runtimeSrs(fact.cacheScope(), active);
        var controls = cache.srsReplicaControls(fact.cacheScope(), active);
        var results = cache.joinResults(fact.scope(), fact.originalClaim(), step, destination, authority, active);
        var original = results.completedAnchors();
        var dimensions = new LinkedHashMap<String, JoinReplicaMatches.Dimension>();
        var associations = io.tapstate.runtime.engine.join.JoinDag.retainedKeyColumns(plan, List.of(), Map.of());
        var primaryKeys = new LinkedHashMap<String, List<String>>();
        var anchors = new LinkedHashMap<String, String>();
        for (var alias : plan.from().sources()) {
            if (alias.alternativeOf() != null) continue;
            var input = inputs.get(alias.name());
            var run = input.binding().run();
            String table = input.table();
            if (!run.scope().equals(fact.scope()) || !run.originalClaim().equals(fact.originalClaim())
                    || !stores.consumers().attached(run, table)) throw unavailable(run.miningChainId());
            var chain = stores.chains().load(run.miningChainId()).orElseThrow(() -> unavailable(run.miningChainId()));
            var progress = stores.consumers().snapshotResumeProgress(run.context())
                    .orElseThrow(() -> unavailable(run.miningChainId()));
            var snapshot = progress.snapshot();
            if (snapshot == null || snapshot.snapshotEpoch() != input.binding().snapshotEpoch()
                    || run.membershipRevision() != progress.membershipRevision()
                    || !snapshot.models().containsKey(table) || !input.binding().recoveryAfter().containsKey(table))
                throw unavailable(run.miningChainId());
            var model = stores.models().require(snapshot.models().get(table));
            primaryKeys.put(alias.name(), model.table().primaryKey());
            long floor = input.binding().recoveryAfter().get(table);
            var identity = new SrsReplicaSettingsStore.Identity(input.sourceId(), chain.captureId(),
                    input.database(), input.schema(), table);
            long generation = 0;
            long keyVersion = 0;
            if (!alias.equals(plan.factSource())) {
                var configured = settings.get(identity).filter(SrsReplicaSettingsStore.Settings::enabled);
                if (configured.isEmpty()) throw unavailable(run.miningChainId());
                if (input.replayKey() != null && (!identity.equals(input.identity())
                        || !input.replayKey().equals(DimensionKey.proven(model.table().primaryKey(), configured.get()))))
                    throw unavailable(run.miningChainId());
                var key = configured.get().rowKey();
                NativeSrsReplicaCoordinator.requireImageAdmission(identity, key);
                var id = new SrsReplicaId(fact.cacheScope(), identity.sourceId(), identity.binding(),
                        identity.database(), identity.schema(), table);
                var current = controls.load(id).orElse(null);
                keyVersion = configured.get().keyVersion();
                if (current == null || !current.canRead(current.generation(), keyVersion, floor)
                        || current.pendingWrite() != null) {
                    requireHealthy.accept(id, run.miningChainId());
                    return Optional.empty();
                }
                generation = current.generation();
                var rows = NativeSrsReplicaCoordinator.target(model.table(), key, current.collection()).rows();
                var scan = new SrsReplicaScan.Table(id, generation, keyVersion, floor,
                        input.sampled() || needsNumericProof(plan, alias.name(), associations, key.fields(), selected,
                                model.table().fields()));
                scan.requireCompatible(current);
                dimensions.put(alias.name(), new JoinReplicaMatches.Dimension(
                        scan, rows, run.miningChainId(),
                        controls, () -> requireHealthy.accept(id, run.miningChainId())));
            }
            // Keep the original anchor in the admission CAS. Only the per-table reader advances.
            long pinnedFloor = floor;
            if (original.containsKey(alias.name())) {
                var pin = io.tapstate.core.common.JsonReader.parseUnique(original.get(alias.name()));
                if (!(pin instanceof List<?> parts) || parts.size() != 13 || !(parts.get(10) instanceof Number start)
                        || start.longValue() > floor) throw unavailable(run.miningChainId());
                pinnedFloor = start.longValue();
            }
            anchors.put(alias.name(), JsonWriter.write(List.of(identity.sourceId(), chain.captureId(), identity.database(),
                    identity.schema(), table, run.miningChainId(), model.key().captureEpoch(), model.key().modelVersion(),
                    snapshot.snapshotEpoch(), snapshot.sourcePosition(), pinnedFloor, generation, keyVersion)));
        }
        var lookup = (SrsReplicaScan) cache.srsReplicaLookup(fact.cacheScope(), active);
        var matches = new JoinReplicaMatches(plan, dimensions, lookup, new SrsReplicaScan.Budget(256, 1024L * 1024), primaryKeys);
        if (!matches.prepare()) {
            dimensions.values().forEach(dimension -> dimension.requireHealthy().run());
            return Optional.empty();
        }
        return Optional.of(new JoinReplicaPreparation(matches, results, Map.copyOf(anchors),
                fact.scope().pipelineId(), Map.copyOf(inputs), stores, controls));
    }

    JoinReplicaFullLoad open(MongoJoinResultStore.Challenge challenge, JoinTargetAllocation.Receipt receipt,
            Target target, PdkSinkPort sinks, Executor cleanup, io.tapstate.runtime.engine.join.JoinStores privateState) {
        if (target.config().writeMode() != WriteMode.UPSERT || target.bindingFingerprint().isBlank()
                || results.pendingRequest().isEmpty())
            throw new TapstateException(IoError.JOIN_TARGET_UNPROVEN, Map.of("pipeline", pipeline), null);
        var candidate = openHandle(target, sinks, cleanup, privateState);
        try {
            results.admit(challenge, receipt, target.contract(), anchors);
            return candidate;
        } catch (RuntimeException | Error failed) {
            candidate.close();
            throw failed;
        }
    }

    JoinReplicaFullLoad openHandle(Target target, PdkSinkPort sinks, Executor cleanup,
            io.tapstate.runtime.engine.join.JoinStores privateState) {
        var keys = target.table().writeKey();
        var writer = sinks.openPreparedJoin(target.config(), target.table(), keys);
        return new JoinReplicaFullLoad(pipeline, matches, results, keys, writer, cleanup, privateState);
    }

    /**
     * Publish only the original writer's snapshot bounds. Other targets report independently
     * through the existing roster. A crash after finishScan can publish the same bounds again.
     */
    void acknowledge(long scan, io.tapstate.runtime.engine.SinkAck sink) {
        var saved = results.checkpoint();
        if (!saved.complete() || saved.scan() != scan)
            throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
        for (var input : inputs.values()) {
            sink.bounded(input.stream(), io.tapstate.core.event.SourceOrder.snapshotRow(input.binding().snapshotEpoch()),
                    input.binding().run().originalClaim());
        }
        sink.flush(true);
    }

    // A disjunction can reference more than one column on the same physical dimension.
    // Any numeric input to a lookup or result key needs a proven conversion version.
    private static boolean needsNumericProof(JoinPlan plan, String alias, Map<String, List<String>> associations,
            List<String> identity, List<String> selected, List<io.tapstate.spi.store.SourceField> fields) {
        // A collapsed physical row key can erase a row even when the lookup uses only text.
        var keys = new java.util.LinkedHashSet<>(identity);
        keys.addAll(JoinReplicaMatches.selectedInputs(plan, selected, alias));
        for (var branch : plan.from().sources()) {
            if (branch.declared().equals(alias)) keys.addAll(associations.get(branch.name()));
        }
        for (String column : keys) {
            var field = fields.stream().filter(candidate -> candidate.name().equals(column)).findFirst();
            if (field.isEmpty()) return true;
            switch (field.get().type()) {
                case STRING, BOOLEAN, BINARY, DATE, TIME, DATETIME -> { }
                default -> { return true; }
            }
        }
        return false;
    }

    private static TapstateException unavailable(String chain) {
        return new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", chain), null);
    }
}
