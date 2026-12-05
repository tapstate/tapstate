package io.tapstate.runtime.engine;

import com.hazelcast.jet.core.DAG;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceKeyMovePreflight;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Plans old-row evidence for filters on ordinary paths leading to an explicit match key. */
final class SelectedFilterSourceImages {

    private SelectedFilterSourceImages() {
    }

    static Map<String, SourceKeyMovePreflight.Check> plan(DAG dag, PipelineResource pipeline,
            Set<String> rawSources, Map<String, List<String>> sinkInputs, ExecutionShape shape) {
        if (pipeline.transforms() == null) return Map.of();
        Map<String, Map<Demand, Set<String>>> byNode = new LinkedHashMap<>();
        sinkInputs.forEach((sink, inputs) -> shape.sinkTargets().getOrDefault(sink, Map.of())
                .forEach((stream, target) -> {
                    if (!target.explicitMatchFields()) return;
                    for (String input : inputs) {
                        // An empty demand carries which streams opted in back to each filter.
                        merge(byNode, input, new Demand(stream, sink), Set.of());
                    }
                }));
        if (byNode.isEmpty()) return Map.of();

        for (Step step : pipeline.transforms().reversed()) {
            Map<Demand, Set<String>> demands = byNode.get(step.id());
            if (demands == null || !(step instanceof Step.Inline inline)) continue;
            Map<Demand, Set<String>> input = new LinkedHashMap<>();
            switch (inline.body()) {
                case TransformBody.Filter filter -> {
                    input.putAll(demands);
                    Set<String> columns = RowExpressions.rowColumns(filter.expr());
                    demands.keySet().forEach(demand -> input.put(new Demand(demand.stream(), step.id()), columns));
                }
                case TransformBody.MapProjection map -> {
                    Map<String, Set<String>> sourceColumns = new LinkedHashMap<>();
                    demands.forEach((demand, columns) -> {
                        Set<String> required = new LinkedHashSet<>();
                        for (String column : columns) {
                            required.addAll(sourceColumns.computeIfAbsent(column, name -> inputsOf(map, name)));
                        }
                        input.put(demand, required);
                    });
                }
                case TransformBody.Union ignored -> input.putAll(demands);
                // A stateful or opaque step needs its own old-image evidence.
                default -> { continue; }
            }
            for (var edge : dag.getInboundEdges(step.id())) {
                input.forEach((demand, columns) -> merge(byNode, edge.getSourceName(), demand, columns));
            }
        }

        Map<String, SourceKeyMovePreflight.Check> planned = new LinkedHashMap<>();
        for (String source : rawSources) {
            Map<String, List<RequiredFields>> streams = new LinkedHashMap<>();
            byNode.getOrDefault(source, Map.of()).forEach((demand, columns) -> {
                if (!columns.isEmpty()) {
                    streams.computeIfAbsent(demand.stream(), ignored -> new ArrayList<>())
                            .add(new RequiredFields(demand.node(), List.copyOf(columns)));
                }
            });
            if (!streams.isEmpty()) {
                streams.replaceAll((stream, checks) -> List.copyOf(checks));
                planned.put(source, new InputRows(Map.copyOf(streams)));
            }
        }
        return Map.copyOf(planned);
    }

    private static void merge(Map<String, Map<Demand, Set<String>>> byNode, String node, Demand demand,
            Set<String> columns) {
        byNode.computeIfAbsent(node, ignored -> new LinkedHashMap<>())
                .computeIfAbsent(demand, ignored -> new LinkedHashSet<>()).addAll(columns);
    }

    static Set<String> inputsOf(TransformBody.MapProjection map, String column) {
        if (column.equals(map.softDelete())) return Set.of();
        return switch (map.fields().get(column)) {
            case FieldRule.Rename rename -> Set.of(rename.sourceField());
            case FieldRule.Computed computed -> RowExpressions.rowColumns(computed.celExpr());
            case FieldRule.Drop ignored -> Set.of();
            case FieldRule.Literal ignored -> Set.of();
            case null -> map.fields().values().stream().anyMatch(rule ->
                    rule instanceof FieldRule.Rename rename && rename.sourceField().equals(column))
                    ? Set.of() : Set.of(column);
        };
    }

    static void requireBefore(Envelope row, String node, List<String> columns) {
        var before = row.before();
        if (columns.isEmpty() || before != null && before.keySet().containsAll(columns)) return;
        List<String> missing = columns.stream().filter(column -> before == null || !before.containsKey(column)).toList();
        throw missingEarlierImage(row, node, missing);
    }

    static TapstateException missingEarlierImage(Envelope row, String node, List<String> columns) {
        return new TapstateException(EngineError.ROUTING_KEY_MISSING,
                Map.of("node", node, "stream", row.src(), "columns", String.join(", ", columns)), null);
    }

    private record Demand(String stream, String node) {
    }

    private record RequiredFields(String node, List<String> columns) implements Serializable {
    }

    private record InputRows(Map<String, List<RequiredFields>> streams) implements SourceKeyMovePreflight.Check {

        @Override
        public void validate(Envelope row) {
            if (row.op() != Op.UPDATE && row.op() != Op.DELETE) return;
            for (RequiredFields fields : streams.getOrDefault(row.src(), List.of())) {
                requireBefore(row, fields.node(), fields.columns());
            }
        }
    }
}
