package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.Step;
import io.tapstate.runtime.engine.validation.ValidationLocalBudget;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.transform.TransformPort;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/** One read of the current source image per stream. This does not establish a CDC boundary. */
record StoppedSyncRows(String stream, CaptureConfig config, List<Step> stages,
        List<StoppedSyncTargets.Destination> destinations) {
    @Override public String toString() { return "StoppedSyncRows[" + stream + "]"; }

    long read(ConnectorProvisioner connectors, ValidationMemberResources.Member resources,
            Runnable guard, Consumer<Map<String, Object>> accept) {
        guard.run();
        var connector = connectors.resolve(config.connectorId());
        var budget = new ValidationLocalBudget.Amount(NativeValidationPdkRows.rowReadBytes(connector), 0, 1, 1);
        var transforms = new ArrayList<TransformPort>();
        try (var reservation = resources.reserve(budget, 0); var port = new PdkCapturePort(id -> connector)) {
            for (var step : stages) transforms.add(StoreBackedDagSource.transformPort(step, List.of()).get());
            long visible = 0;
            try (var rows = port.snapshotOnly(config)) {
                outer: while (rows.hasNext()) {
                    guard.run();
                    var input = rows.next();
                    if (!config.streams().getFirst().equals(input.src()) || input.after() == null
                            || (input.op() != Op.READ && input.op() != Op.INSERT)) throw ThreeLayerStorePort.refused();
                    var row = Envelope.read(input.ts(), stream, input.after(), input.schema());
                    for (var transform : transforms) {
                        var output = transform.transform(row);
                        if (output.isEmpty()) continue outer;
                        if (output.size() != 1 || output.getFirst().after() == null) throw ThreeLayerStorePort.refused();
                        row = output.getFirst();
                    }
                    accept.accept(row.after());
                    visible++;
                }
            }
            guard.run();
            return visible;
        } finally {
            transforms.reversed().forEach(TransformPort::close);
        }
    }
}
