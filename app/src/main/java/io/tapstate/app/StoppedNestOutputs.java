package io.tapstate.app;

import io.tapstate.core.event.ChainPosition;
import io.tapstate.runtime.engine.OperatorMapCoordinates;
import io.tapstate.runtime.engine.nest.NestBinding;
import io.tapstate.runtime.engine.nest.NestOutputReplay;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineKeyMoveWindows;
import io.tapstate.spi.store.SinkPreparationStore;
import io.tapstate.spi.transform.TransformPort;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

/** Replay one root at a time with the same target identities and projection factories as the original DAG. */
record StoppedNestOutputs(PipelineIntentScope scope, OperatorCoordinatePlan coordinates, String step,
        NestBinding.CompiledStep compiled, Map<String, ChainPosition> confirmations,
        List<SinkPreparationStore.Input> preparations) {
    @Override public String toString() {
        return "StoppedNestOutputs[step=" + step + ", inputs=" + confirmations.size() + "]";
    }

    Map<OperatorPlacement, Long> inspect(NativeStoppedTerminalRecheck.Scan scan,
            BiConsumer<String, NestOutputReplay.Stored> visitor) {
        var root = OperatorMapCoordinates.nest(scope, coordinates.nestDatabases().get(step), step,
                List.of(), OperatorMapCoordinates.NestMap.STATE, null);
        var expected = Set.copyOf(compiled.outputs());
        var placements = Set.copyOf(coordinates.placements());
        var stages = new ArrayList<TransformPort>();
        try {
            for (var stage : compiled.stages()) stages.add(stage.factory().get());
            var counts = scan.read((placement, key, bytes, pending) -> {
                if (!placements.contains(placement) || placement.namespace().equals("parking")) {
                    throw PipelineKeyMoveWindows.unresolved(scope.pipelineId());
                }
                if (!root.equals(placement)) return;
                var stored = NestOutputReplay.readStored(key, bytes, compiled.topology(), step, stages);
                var replay = stored.replay();
                if (!expected.equals(replay.targets())) throw PipelineKeyMoveWindows.unresolved(scope.pipelineId());
                replay.positions().forEach((stream, point) ->
                        StoppedWriterCoverage.requireCovered(confirmations.get(stream), point));
                visitor.accept(key, stored);
            });
            if (!counts.containsKey(root) || !placements.containsAll(counts.keySet())) throw ThreeLayerStorePort.refused();
            return counts;
        } finally {
            stages.forEach(TransformPort::close);
        }
    }
}
