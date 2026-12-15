package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoTargetCatalogProbe;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.PdkSinkPort;
import io.tapstate.control.core.StartCheck;
import io.tapstate.control.core.StartCheckContext;
import io.tapstate.control.core.StartFinding;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PipelineConnectorNodes;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.WriteMode;

import java.util.List;

/** The interactive start and the recovery planner both check the prepared destination. */
record JoinTargetCheck(ThreeLayerStorePort port, ConnectorProvisioner connectors) implements StartCheck {
    @Override public String id() { return "join-target-identity"; }
    @Override public StartFinding.Behavior whenUnavailable() { return StartFinding.Behavior.BLOCK; }

    @Override public boolean mayApply(PipelineResource definition) {
        return definition.serve() != null && definition.transforms() != null && definition.transforms().size() == 1
                && (!(definition.transforms().getFirst() instanceof Step.Inline step)
                        || step.body() instanceof TransformBody.Join);
    }

    @Override public List<StartFinding> evaluate(StartCheckContext context) {
        var definition = context.definition();
        var scope = port.planningScope(definition.id());
        var inventory = port.startPlanningInventory(definition).orElseThrow(ThreeLayerStorePort::refused);
        var snapshot = new ReadOnlyArtifactSnapshot(inventory.resources(), inventory.managedDefaultSourceId());
        var pipeline = PipelineInlining.inline(definition, snapshot);
        if (!StoreBackedDagSource.signedJoin(pipeline)) return List.of();
        var serve = (ServeBlock.Inline) pipeline.serve();
        var dag = StoreBackedDagSource.joinApplicationModels(port, snapshot, pipeline);
        var configs = new java.util.LinkedHashMap<String, io.tapstate.spi.sink.SinkConfig>();
        var byConnection = new java.util.LinkedHashMap<String, java.util.Map<io.tapstate.spi.sink.TargetTable, Boolean>>();
        dag.replicaWriteTargets(pipeline, (coordinate, step, table) -> {
            var output = serve.sync().stream().filter(element ->
                    coordinate.element().equals(PipelineConnectorNodes.syncNodeId(element))).findFirst().orElseThrow();
            if (output.writeMode() == WriteMode.APPEND) return;
            var target = dag.joinTargetBinding(pipeline, output, table);
            boolean first = port.firstJoinAllocation(scope.scope(), step, target.contract());
            configs.putIfAbsent(output.source(), target.config());
            byConnection.computeIfAbsent(output.source(), ignored -> new java.util.LinkedHashMap<>()).put(table, first);
        });
        byConnection.forEach((source, tables) -> new PdkSinkPort(connectors)
                .withCatalogFallback(MongoTargetCatalogProbe::read).checkJoinTargets(configs.get(source), tables));
        scope.verify().run();
        return List.of();
    }
}
