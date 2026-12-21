package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoTargetCatalogProbe;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.PdkSinkPort;
import io.tapstate.adapters.pdk.PdkValidationReads;
import io.tapstate.core.model.PipelineConnectorNodes;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.ValidationFailureLatch;
import io.tapstate.core.validation.ValidationKeyBinding;
import io.tapstate.runtime.engine.SinkTarget;
import io.tapstate.runtime.engine.validation.ValidationLocalBudget;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.sink.TargetKeyConstraints;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.ConnectionConfig;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.ValidationRowCursor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;

/** Check every destination of one output stream against the same projected rows. */
final class StoppedSyncTargets implements AutoCloseable {
    private final List<Table> tables = new ArrayList<>();

    private StoppedSyncTargets() {}

    private record Table(TargetRead read, StoppedKeyPairs pairs) {}

    // Rechecks retain only the read description and digest, never the sorts or staged rows.
    private record TargetRead(Destination destination, TargetKeyConstraints initial,
            ConnectionConfig connection, ConnectorRef connector, String hash, PdkValidationReads.Binding binding,
            List<ValidationKeyBinding.Component> keys, List<String> fields) {
        @Override public String toString() { return "StoppedSyncTarget[" + destination.previous().node() + "]"; }

        void requireIndexes(String pipeline, Runnable guard, ValidationMemberResources.Member resources) {
            if (!initial.equals(destination.requireIndexes(pipeline, connection, connector, guard, resources))) {
                throw StoreBackedDagSource.unverifiedSelection(pipeline, destination.previous().node(), destination.target().name());
            }
        }

        Runnable verify(String pipeline, Runnable guard, ValidationMemberResources.Member resources, StoppedKeyPairs pairs) {
            var before = read(guard, resources, pairs::verify);
            return () -> {
                var after = read(guard, resources, rows -> {
                    for (var next = rows.next(); next.isPresent(); next = rows.next()) {
                        try (var row = next.orElseThrow()) { guard.run(); }
                    }
                });
                if (!Arrays.equals(before, after)) {
                    throw StoreBackedDagSource.unverifiedSelection(pipeline, destination.previous().node(), destination.target().name());
                }
                requireIndexes(pipeline, guard, resources);
            };
        }

        private byte[] read(Runnable guard, ValidationMemberResources.Member resources, Consumer<ValidationRowCursor> consume) {
            guard.run();
            var probe = resources.admitRead(false, NativeValidationPdkRows.rowReadBytes(connector));
            byte[] digest;
            try (probe) {
                var reader = PdkValidationReads.scanTargetIdentity(connection, connector, hash, destination.target().name(),
                        binding, keys, guard, probe.queryExecutor(), probe.decodeExecutor(), 2, StoppedKeyPairs.LIMITS);
                try (reader) {
                    probe.retain(reader, reader.workersExited(), CompletableFuture.allOf(
                            reader.rowsReleased().toCompletableFuture(),
                            PdkValidationReads.cleanupCompleted(reader).toCompletableFuture()));
                    var fingerprint = new StoppedTargetFingerprint(reader, fields);
                    consume.accept(fingerprint);
                    digest = fingerprint.finish();
                }
            }
            probe.released().toCompletableFuture().join();
            return digest;
        }
    }

    @Override public void close() {
        var failures = new ValidationFailureLatch();
        for (var table : tables) {
            try { table.pairs().close(); }
            catch (RuntimeException | Error failed) { failures.record(failed); }
        }
        if (failures.get() instanceof Error fatal) throw fatal;
        if (failures.get() instanceof RuntimeException failed) throw failed;
    }

    static Map<OperatorPlacement, Long> verify(StoppedNestOutputs plan, PipelineResource pipeline, ArtifactStore artifacts,
            PipelineConnectorExecutions.StoppedArtifacts connectors, ValidationMemberResources.Member resources,
            StoreBackedDagSource.StoppedNestCandidate candidate, NativeStoppedTerminalRecheck.Scan scan, Runnable guard,
            List<Runnable> rechecks, java.util.function.BiConsumer<String, byte[]> staging) {
        var candidates = candidate.tables();
        var outputs = plan.compiled().outputs();
        if (outputs.isEmpty() || candidates.size() != outputs.size()
                || outputs.stream().anyMatch(output -> !candidates.containsKey(output.node())
                        || !output.table().equals(candidates.get(output.node()).target().name()))) {
            throw ThreeLayerStorePort.refused();
        }
        var destinations = outputs.stream().map(output -> new Destination(
                new StoppedKeyPairs.Identity(output.node(), output.table(), output.key(), output.conflicts()),
                candidates.get(output.node()).target())).toList();
        return compare(pipeline, artifacts, connectors, resources, destinations, guard, rechecks, accept ->
                plan.candidates(scan, (key, stored) -> {
                    stored.candidateImage().ifPresent(accept);
                    if (staging != null) staging.accept(key, candidate.inferred()
                            ? stored.prepareInferred(candidate.outputs()) : stored.prepare(candidate.outputs()));
                }));
    }

    static void requireNestIndexes(PipelineResource pipeline, ArtifactStore artifacts,
            PipelineConnectorExecutions.StoppedArtifacts connectors, ValidationMemberResources.Member resources,
            StoreBackedDagSource.StoppedNestCandidate candidate, Runnable guard, List<Runnable> rechecks) {
        var sync = ((ServeBlock.Inline) pipeline.serve()).sync();
        for (var writer : sync) {
            var node = PipelineConnectorNodes.syncNodeId(writer);
            var target = candidate.tables().get(node).target();
            var resource = StoredArtifacts.requireSource(artifacts, writer.source());
            var connector = connectors.target(node);
            var connection = NativeValidationPdkRows.rowConnection(resource, connector);
            var destination = new Destination(new StoppedKeyPairs.Identity(node, target.name(),
                    target.writeKey(), List.of()), target);
            var initial = destination.requireIndexes(pipeline.id(), connection, connector, guard, resources);
            rechecks.add(() -> {
                if (!initial.equals(destination.requireIndexes(pipeline.id(), connection, connector, guard, resources))) {
                    throw StoreBackedDagSource.unverifiedSelection(pipeline.id(), node, target.name());
                }
            });
        }
    }

    record Destination(StoppedKeyPairs.Identity previous, TargetTable target) {
        TargetKeyConstraints requireIndexes(String pipeline, ConnectionConfig connection, ConnectorRef connector,
                Runnable guard, ValidationMemberResources.Member resources) {
            guard.run();
            requireUniqueCandidate(pipeline);
            var budget = new ValidationLocalBudget.Amount(NativeValidationPdkRows.rowReadBytes(connector), 0, 1, 1);
            try (var reservation = resources.reserve(budget, 0)) {
                var port = new PdkSinkPort(id -> connector).withCatalogFallback(MongoTargetCatalogProbe::read);
                var config = new SinkConfig(connection.connectorId(), connection.settings(), WriteMode.UPSERT, DdlPolicy.FAIL);
                var node = previous.node();
                // Inspect all physical unique indexes even when the new writer falls back to its primary key.
                // The actual writer and its preparation receipt keep their inferred-key configuration.
                var inspected = target.matchFields() != null ? target : new TargetTable(target.name(), target.fields(),
                        target.indexes(), target.unwindIdentity(), target.writeKey());
                var facts = port.inspectTargetConstraints(config, Map.of(node, inspected)).get(node);
                verifyUniqueIndexes(pipeline, facts);
                return facts;
            }
        }

        void verifyUniqueIndexes(String pipeline, TargetKeyConstraints facts) {
            requireUniqueCandidate(pipeline);
            var node = previous.node();
            new SinkTarget(target.name(), previous.key(), SinkTarget.MatchMode.COORDINATED_UNIQUE)
                    .requireSelectedKey(node, target.name(), facts);
            new SinkTarget(target.name(), target.writeKey(), SinkTarget.MatchMode.COORDINATED_UNIQUE)
                    .requireSelectedKey(node, target.name(), facts);
        }

        private void requireUniqueCandidate(String pipeline) {
            if (target.matchFields() != null && !target.uniqueMatchKey()) {
                throw StoreBackedDagSource.unverifiedSelection(pipeline, previous.node(), target.name());
            }
        }

        StoppedKeyPairs.Identity comparisonIdentity(TargetKeyConstraints facts) {
            var conflicts = new LinkedHashSet<>(previous.conflicts());
            for (var columns : facts.uniqueKeys()) {
                if (facts.generatedDocumentIdentity() && columns.equals(List.of("_id"))) continue;
                conflicts.addAll(columns);
            }
            return new StoppedKeyPairs.Identity(previous.node(), previous.table(), previous.key(), List.copyOf(conflicts));
        }
    }

    static <T> T compare(PipelineResource pipeline, ArtifactStore artifacts, PipelineConnectorExecutions.StoppedArtifacts connectors,
            ValidationMemberResources.Member resources, List<Destination> destinations, Runnable guard,
            List<Runnable> rechecks, Function<Consumer<Map<String, Object>>, T> readRows) {
        if (destinations.isEmpty()) throw ThreeLayerStorePort.refused();
        // Expected pairs share a single traversal. Only the current writer needs two additional sorts.
        var budget = new ValidationLocalBudget.Amount((destinations.size() + 2L) * ValidationSortedRows.WORK_BYTES, 1, 0, 0);
        var sync = ((ServeBlock.Inline) pipeline.serve()).sync();
        try (var reservation = resources.reserve(budget, 0); var batch = new StoppedSyncTargets()) {
            for (var destination : destinations) {
                var output = destination.previous();
                guard.run();
                var writer = sync.stream().filter(s -> PipelineConnectorNodes.syncNodeId(s).equals(output.node()))
                        .findFirst().orElseThrow(ThreeLayerStorePort::refused);
                var resource = StoredArtifacts.requireSource(artifacts, writer.source());
                var connector = connectors.target(output.node());
                var connection = NativeValidationPdkRows.rowConnection(resource, connector);
                var hash = CanonicalHash.of(resource);
                var target = destination.target();
                var proposed = target.writeKey();
                var facts = destination.requireIndexes(pipeline.id(), connection, connector, guard, resources);
                var identity = destination.comparisonIdentity(facts);
                var fields = PdkValidationReads.targetIdentityFields(connector, StoppedKeyPairs.historyColumns(identity, proposed));
                PdkValidationReads.Metadata metadata;
                var probe = resources.admitRead(false, NativeValidationPdkRows.rowReadBytes(connector));
                try (probe; var read = PdkValidationReads.inspect(connection, connector, hash, output.table(),
                        fields, PdkValidationReads.ModelScope.STRUCTURAL, guard,
                        probe.queryExecutor(), probe.decodeExecutor(), StoppedKeyPairs.LIMITS)) {
                    probe.retain(read, read.workersExited(), CompletableFuture.allOf(
                            read.rowsReleased().toCompletableFuture(), read.cleanupCompleted().toCompletableFuture()));
                    metadata = read.result();
                }
                probe.released().toCompletableFuture().join();
                var pairs = new StoppedKeyPairs(pipeline.id(), identity, proposed, metadata.model(), guard,
                        ValidationSortedRows.CHUNK_BYTES / destinations.size());
                var read = new TargetRead(destination, facts, connection, connector, hash, metadata.binding(), pairs.projection(), fields);
                batch.tables.add(new Table(read, pairs));
            }
            var result = readRows.apply(image -> {
                for (var table : batch.tables) table.pairs().accept(image);
            });
            for (var table : batch.tables) {
                rechecks.add(table.read().verify(pipeline.id(), guard, resources, table.pairs()));
            }
            for (var table : batch.tables) table.read().requireIndexes(pipeline.id(), guard, resources);
            return result;
        }
    }
}
