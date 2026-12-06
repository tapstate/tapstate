package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.PdkValidationReads;
import io.tapstate.core.model.PipelineConnectorNodes;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.ValidationFailureLatch;
import io.tapstate.runtime.engine.validation.ValidationLocalBudget;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.ConnectionConfig;
import io.tapstate.spi.store.OperatorPlacement;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/** One Nest stream has exactly one physical table per writer. Read each with its own model and codec. */
final class StoppedNestTargets implements AutoCloseable {
    private final List<Table> tables = new ArrayList<>();

    private StoppedNestTargets() {}

    private record Table(String name, ConnectionConfig connection, ConnectorRef connector, String hash,
            PdkValidationReads.Binding binding, StoppedKeyPairs pairs) {
        @Override public String toString() { return "StoppedNestTarget[" + name + "]"; }

        void verify(Runnable guard, ValidationMemberResources.Member resources) {
            guard.run();
            var probe = resources.admitRead(false, NativeValidationPdkRows.rowReadBytes(connector));
            try (probe) {
                var reader = PdkValidationReads.scan(connection, connector, hash, name, binding, pairs.projection(),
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
            Map<String, List<String>> candidates, NativeStoppedTerminalRecheck.Scan scan, Runnable guard) {
        var outputs = plan.compiled().outputs();
        if (outputs.isEmpty() || candidates.size() != outputs.size()
                || outputs.stream().anyMatch(output -> !candidates.containsKey(output.node()))) {
            throw ThreeLayerStorePort.refused();
        }
        // Expected pairs share a single root traversal. Only the current writer needs two additional sorts.
        var budget = new ValidationLocalBudget.Amount((outputs.size() + 2L) * ValidationSortedRows.WORK_BYTES, 1, 0, 0);
        var sync = ((ServeBlock.Inline) pipeline.serve()).sync();
        try (var reservation = resources.reserve(budget, 0); var batch = new StoppedNestTargets()) {
            for (var output : outputs) {
                guard.run();
                var writer = sync.stream().filter(s -> PipelineConnectorNodes.syncNodeId(s).equals(output.node()))
                        .findFirst().orElseThrow(ThreeLayerStorePort::refused);
                var resource = StoredArtifacts.requireSource(artifacts, writer.source());
                var connector = connectors.resolve(resource.connector());
                var connection = NativeValidationPdkRows.rowConnection(resource, connector);
                var hash = CanonicalHash.of(resource);
                var proposed = candidates.get(output.node());
                var fields = new LinkedHashSet<>(output.key());
                fields.addAll(proposed);
                PdkValidationReads.Metadata metadata;
                var probe = resources.admitRead(false, NativeValidationPdkRows.rowReadBytes(connector));
                try (probe; var read = PdkValidationReads.inspect(connection, connector, hash, output.table(),
                        List.copyOf(fields), PdkValidationReads.ModelScope.STRUCTURAL, guard,
                        probe.queryExecutor(), probe.decodeExecutor(), StoppedKeyPairs.LIMITS)) {
                    probe.retain(read, read.workersExited(), CompletableFuture.allOf(
                            read.rowsReleased().toCompletableFuture(), read.cleanupCompleted().toCompletableFuture()));
                    metadata = read.result();
                }
                probe.released().toCompletableFuture().join();
                var pairs = new StoppedKeyPairs(pipeline.id(), output, proposed, metadata.model(), guard,
                        ValidationSortedRows.CHUNK_BYTES / outputs.size());
                batch.tables.add(new Table(output.table(), connection, connector, hash, metadata.binding(), pairs));
            }
            var counts = plan.inspect(scan, (key, replay) -> replay.image().ifPresent(image -> {
                for (var table : batch.tables) table.pairs().accept(image);
            }));
            for (var table : batch.tables) table.verify(guard, resources);
            return counts;
        }
    }
}
