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

/** Plans old-row evidence for filters and selected match keys on ordinary paths. */
final class SelectedFilterSourceImages {

    private static final RowExpressions.RowInputs NO_ROW_INPUTS = namedInputs(Set.of());

    private SelectedFilterSourceImages() {
    }

    static Map<String, SourceKeyMovePreflight.Check> plan(DAG dag, PipelineResource pipeline,
            Set<String> rawSources, Map<String, List<String>> sinkInputs, Set<String> coveredSinks, ExecutionShape shape) {
        if (pipeline.transforms() == null) return Map.of();
        Map<String, Map<Demand, EarlierInputs>> byNode = new LinkedHashMap<>();
        sinkInputs.forEach((sink, inputs) -> shape.sinkTargets().getOrDefault(sink, Map.of())
                .forEach((stream, target) -> {
                    if (!target.explicitMatchFields()) return;
                    // A branch without replay still needs to prove the context of its computed old match fields.
                    var reads = coveredSinks.contains(sink) ? EarlierInputs.NONE
                            : new EarlierInputs(target.keyColumns(), List.of());
                    for (String input : inputs) merge(byNode, input, new Demand(stream, sink, Need.MATCH_FIELDS), reads);
                }));
        if (byNode.isEmpty()) return Map.of();

        for (Step step : pipeline.transforms().reversed()) {
            Map<Demand, EarlierInputs> demands = byNode.get(step.id());
            if (demands == null || !(step instanceof Step.Inline inline)) continue;
            Map<Demand, EarlierInputs> input = new LinkedHashMap<>();
            switch (inline.body()) {
                case TransformBody.Filter filter -> {
                    input.putAll(demands);
                    var predicate = RowExpressions.rowInputs(filter.expr());
                    var reads = new EarlierInputs(List.copyOf(predicate.columns()), List.of());
                    var need = predicate.supportsImageReplay() ? Need.FILTER_FIELDS : Need.PREVIOUS_FILTER_RESULT;
                    demands.keySet().forEach(demand -> input.put(new Demand(demand.stream(), step.id(), need), reads));
                }
                case TransformBody.MapProjection map -> {
                    Map<String, RowExpressions.RowInputs> sourceInputs = new LinkedHashMap<>();
                    demands.forEach((demand, required) -> {
                        Set<String> columns = new LinkedHashSet<>();
                        Set<String> contextFields = new LinkedHashSet<>(required.contextFields());
                        for (String column : required.columns()) {
                            var reads = sourceInputs.computeIfAbsent(column, name -> inputsOf(map, name));
                            columns.addAll(reads.columns());
                            if (reads.requiresOriginalContext()) contextFields.add(column);
                        }
                        input.put(demand, new EarlierInputs(List.copyOf(columns), List.copyOf(contextFields)));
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
            byNode.getOrDefault(source, Map.of()).forEach((demand, inputs) -> {
                // Match field checks at the projected sink still own validation of the actual old key.
                var columns = demand.need() == Need.MATCH_FIELDS ? List.<String>of() : inputs.columns();
                boolean needsResult = demand.need() == Need.PREVIOUS_FILTER_RESULT;
                if (needsResult || !columns.isEmpty() || !inputs.contextFields().isEmpty()) {
                    streams.computeIfAbsent(demand.stream(), ignored -> new ArrayList<>())
                            .add(new RequiredFields(demand.node(), new EarlierInputs(columns, inputs.contextFields()), needsResult));
                }
            });
            if (!streams.isEmpty()) {
                streams.replaceAll((stream, checks) -> List.copyOf(checks));
                planned.put(source, new InputRows(Map.copyOf(streams)));
            }
        }
        return Map.copyOf(planned);
    }

    private static void merge(Map<String, Map<Demand, EarlierInputs>> byNode, String node, Demand demand,
            EarlierInputs inputs) {
        byNode.computeIfAbsent(node, ignored -> new LinkedHashMap<>())
                .merge(demand, inputs, EarlierInputs::merge);
    }

    static RowExpressions.RowInputs inputsOf(TransformBody.MapProjection map, String column) {
        if (column.equals(map.softDelete())) return NO_ROW_INPUTS;
        return switch (map.fields().get(column)) {
            case FieldRule.Rename rename -> namedInputs(Set.of(rename.sourceField()));
            case FieldRule.Computed computed -> RowExpressions.rowInputs(computed.celExpr());
            case FieldRule.Drop ignored -> NO_ROW_INPUTS;
            case FieldRule.Literal ignored -> NO_ROW_INPUTS;
            case null -> map.fields().values().stream().anyMatch(rule ->
                    rule instanceof FieldRule.Rename rename && rename.sourceField().equals(column))
                    ? NO_ROW_INPUTS : namedInputs(Set.of(column));
        };
    }

    private static RowExpressions.RowInputs namedInputs(Set<String> columns) {
        return new RowExpressions.RowInputs(columns, false, true);
    }

    record EarlierInputs(List<String> columns, List<String> contextFields) implements Serializable {
        static final EarlierInputs NONE = new EarlierInputs(List.of(), List.of());

        private EarlierInputs merge(EarlierInputs other) {
            return new EarlierInputs(union(columns, other.columns), union(contextFields, other.contextFields));
        }

        private static List<String> union(List<String> left, List<String> right) {
            if (left.isEmpty()) return right;
            if (right.isEmpty()) return left;
            var union = new LinkedHashSet<>(left);
            union.addAll(right);
            return List.copyOf(union);
        }

        void requireBefore(Envelope row, String node) {
            if (!contextFields.isEmpty()) throw missingEarlierImage(row, node, contextFields);
            var before = row.before();
            if (columns.isEmpty() || before != null && before.keySet().containsAll(columns)) return;
            var missing = columns.stream().filter(column -> before == null || !before.containsKey(column)).toList();
            throw missingEarlierImage(row, node, missing);
        }
    }

    static TapstateException missingEarlierImage(Envelope row, String node, List<String> columns) {
        return new TapstateException(EngineError.ROUTING_KEY_MISSING,
                Map.of("node", node, "stream", row.src(), "columns", String.join(", ", columns)), null);
    }

    private enum Need { MATCH_FIELDS, FILTER_FIELDS, PREVIOUS_FILTER_RESULT }

    private record Demand(String stream, String node, Need need) {
    }

    private record RequiredFields(String node, EarlierInputs inputs, boolean needsPreviousResult) implements Serializable {
    }

    private record InputRows(Map<String, List<RequiredFields>> streams) implements SourceKeyMovePreflight.Check {

        @Override
        public void validate(Envelope row) {
            if (row.op() != Op.UPDATE && row.op() != Op.DELETE) return;
            for (RequiredFields fields : streams.getOrDefault(row.src(), List.of())) {
                if (fields.needsPreviousResult()) {
                    throw new TapstateException(EngineError.FILTER_VISIBILITY_UNPROVEN,
                            Map.of("node", fields.node(), "stream", row.src()), null);
                }
                fields.inputs().requireBefore(row, fields.node());
            }
        }
    }
}
