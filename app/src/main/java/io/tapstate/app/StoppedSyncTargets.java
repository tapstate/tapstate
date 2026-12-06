package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.PdkSinkPort;
import io.tapstate.adapters.pdk.PdkValidationReads;
import io.tapstate.core.model.PipelineConnectorNodes;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.ValidationFailureLatch;
import io.tapstate.runtime.engine.SinkTarget;
import io.tapstate.runtime.engine.validation.ValidationLocalBudget;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.ConnectionConfig;
import io.tapstate.spi.store.OperatorPlacement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;

/** Check every destination of one output stream against the same projected rows. */
final class StoppedSyncTargets implements AutoCloseable {
    private final List<Table> tables = new ArrayList<>();

    private StoppedSyncTargets() {}

    private record Table(String node, TargetTable target, List<String> previous,
            ConnectionConfig connection, ConnectorRef connector, String hash,
            PdkValidationReads.Binding binding, StoppedKeyPairs pairs) {
        @Override public String toString() { return "StoppedSyncTarget[" + node + "]"; }

        void requireIndexes(Runnable guard, ValidationMemberResources.Member resources) {
            guard.run();
            var budget = new ValidationLocalBudget.Amount(NativeValidationPdkRows.rowReadBytes(connector), 0, 1, 1);
            try (var reservation = resources.reserve(budget, 0)) {
                var port = new PdkSinkPort(id -> connector);
                var config = new SinkConfig(connection.connectorId(), connection.settings(), WriteMode.UPSERT, DdlPolicy.FAIL);
                var facts = port.inspectTargetConstraints(config, Map.of(node, target)).get(node);
                new SinkTarget(target.name(), previous, true).requireSelectedKey(node, target.name(), facts);
                new SinkTarget(target.name(), target.writeKey(), true).requireSelectedKey(node, target.name(), facts);
            }
        }

        void verify(Runnable guard, ValidationMemberResources.Member resources) {
            guard.run();
            var probe = resources.admitRead(false, NativeValidationPdkRows.rowReadBytes(connector));
            try (probe) {
                var reader = PdkValidationReads.scan(connection, connector, hash, target.name(), binding, pairs.projection(),
                        false, guard, probe.queryExecutor(), probe.decodeExecutor(), 2, StoppedKeyPairs.LIMITS);
                try (reader) {
                    probe.retain(reader, reader.workersExited(), CompletableFuture.allOf(
                            reader.rowsReleased().toCompletableFuture(),
                            PdkValidationReads.cleanupCompleted(reader).toCompletableFuture()));
                    pairs.verify(reader);
                }
            }
            probe.released().toCompletableFuture().join();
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
            ConnectorProvisioner connectors, ValidationMemberResources.Member resources,
            StoreBackedDagSource.StoppedNestCandidate candidate, NativeStoppedTerminalRecheck.Scan scan, Runnable guard,
            java.util.function.BiConsumer<String, byte[]> staging) {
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
        if (!plan.inferredPaths().isEmpty()) {
            // Comparing an inferred image cannot reconstruct the original per-root emission tokens.
            if (staging != null) throw ThreeLayerStorePort.refused();
            return compare(pipeline, artifacts, connectors, resources, destinations, guard,
                    accept -> plan.compareInferred(scan, accept));
        }
        return compare(pipeline, artifacts, connectors, resources, destinations, guard, accept ->
                plan.inspect(scan, (key, stored) -> {
                    stored.replay().image().ifPresent(accept);
                    if (staging != null) staging.accept(key, stored.prepare(candidate.outputs()));
                }));
    }

    record Destination(StoppedKeyPairs.Identity previous, TargetTable target) {}

    static <T> T compare(PipelineResource pipeline, ArtifactStore artifacts, ConnectorProvisioner connectors,
            ValidationMemberResources.Member resources, List<Destination> destinations, Runnable guard,
            Function<Consumer<Map<String, Object>>, T> readRows) {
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
                var connector = connectors.resolve(resource.connector());
                var connection = NativeValidationPdkRows.rowConnection(resource, connector);
                var hash = CanonicalHash.of(resource);
                var target = destination.target();
                var proposed = target.writeKey();
                var fields = StoppedKeyPairs.historyColumns(output, proposed);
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
                var pairs = new StoppedKeyPairs(pipeline.id(), output, proposed, metadata.model(), guard,
                        ValidationSortedRows.CHUNK_BYTES / destinations.size());
                var table = new Table(output.node(), target, output.key(), connection, connector, hash, metadata.binding(), pairs);
                batch.tables.add(table);
                table.requireIndexes(guard, resources);
            }
            var result = readRows.apply(image -> {
                for (var table : batch.tables) table.pairs().accept(image);
            });
            for (var table : batch.tables) table.verify(guard, resources);
            for (var table : batch.tables) table.requireIndexes(guard, resources);
            return result;
        }
    }
}
