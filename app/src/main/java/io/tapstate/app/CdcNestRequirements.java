package io.tapstate.app;

import io.tapstate.control.core.CdcStartEvidence.PathEvidence;
import io.tapstate.control.core.CdcStartEvidence.Requirement;
import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.nest.NestTopology;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.BiPredicate;
import java.util.function.Function;

/** Derives previous-column requirements from the guards in an already compiled Nest topology. */
final class CdcNestRequirements {
    private CdcNestRequirements() {}

    enum Reason { TRACKED_KEYS, ROOT_OUTPUT_HISTORY, REFERENCE_REGISTRATION }

    record Required(CdcUnwindRequirements.Subject subject, String alias, List<String> columns, Reason reason) {
        Required { columns = List.copyOf(columns); }
    }

    /** Column proofs apply to the exact source stream and the complete requested set of columns. */
    static List<Required> compile(Step.Inline nestStep, NestTopology topology, Collection<? extends Step> graph,
            Function<FromRef, List<String>> upstreams, boolean rootOutputHistory,
            BiPredicate<String, List<String>> columnsProven) {
        if (!(nestStep.body() instanceof TransformBody.Nest) || !(nestStep.from() instanceof FromClause.Aliases aliases)) {
            throw new IllegalArgumentException("Nest requirements need the compiled Nest step and aliases");
        }
        if (topology.isPassthrough()) return List.of();
        var guards = new LinkedHashSet<Guard>();
        for (var vertex : topology.vertices()) {
            for (var edge : vertex.inbound()) {
                if (edge.isCascade() || edge.carriesTouches() || edge.carriesDepartures()) continue;
                if (edge.tracksKeyChanges()) {
                    var columns = new LinkedHashSet<>(vertex.trackedColumns(edge));
                    if (!edge.pathId().isEmpty()) {
                        var relation = topology.streamAt(edge.pathId()).relation();
                        columns.addAll(relation.rowKey());
                        columns.addAll(relation.on().keySet());
                    }
                    guards.add(new Guard(edge.alias(), List.copyOf(columns), Reason.TRACKED_KEYS));
                }
                if (rootOutputHistory && vertex.isAssembler() && edge.pathId().isEmpty() && !edge.tracksKeyChanges()) {
                    guards.add(new Guard(edge.alias(), vertex.partitionKey(), Reason.ROOT_OUTPUT_HISTORY));
                }
            }
        }
        for (var stream : topology.streams()) {
            if (stream.isRoot()) continue;
            var relation = stream.relation();
            if (relation.lookup() && relation.trackKeyChanges()) {
                var fields = new LinkedHashSet<>(relation.rowKey());
                fields.addAll(stream.arrayKey());
                fields.addAll(relation.on().keySet());
                guards.add(new Guard(stream.alias(), List.copyOf(fields), Reason.TRACKED_KEYS));
            }
            if (!relation.requiresMembership() && !relation.lookup()) continue;
            var path = stream.pathId();
            var parent = topology.vertexAt(path.subList(0, path.size() - 1));
            var columns = new LinkedHashSet<>(parent.partitionKey());
            columns.addAll(relation.on().values());
            guards.add(new Guard(relation.parentAlias(), List.copyOf(columns), Reason.REFERENCE_REGISTRATION));
        }
        var steps = new LinkedHashMap<String, Step>();
        for (var step : graph) {
            if (steps.putIfAbsent(step.id(), step) != null) throw new IllegalArgumentException("duplicate compiled step id");
        }
        var result = new ArrayList<Required>();
        for (var guard : guards) {
            if (guard.columns().isEmpty()) continue;
            var reference = aliases.aliases().get(guard.alias());
            if (reference == null) throw new IllegalStateException("compiled Nest alias has no input binding");
            demands(reference, guard.columns(), steps, upstreams).forEach((stream, demand) -> {
                PathEvidence path = demand.path() == PathEvidence.AVAILABLE && !columnsProven.test(stream, demand.columns())
                        ? PathEvidence.SPARSE_UNPROVEN : demand.path();
                var subject = new CdcUnwindRequirements.Subject(stream, nestStep.id(), Op.UPDATE,
                        String.join(", ", demand.columns()), Requirement.OLD_COLUMNS, path);
                result.add(new Required(subject, guard.alias(), demand.columns(), guard.reason()));
            });
        }
        return List.copyOf(result);
    }

    private record Guard(String alias, List<String> columns, Reason reason) {
        Guard { columns = List.copyOf(columns); }
    }

    private record Demand(List<String> columns, PathEvidence path) {
        Demand { columns = List.copyOf(columns); }

        static Demand merge(Demand first, Demand next) {
            var combined = new LinkedHashSet<>(first.columns());
            combined.addAll(next.columns());
            return new Demand(List.copyOf(combined),
                    first.path() == next.path() ? first.path() : PathEvidence.UNKNOWN);
        }
    }

    /** Follow the same renames for move protection as for the startup before-image proof. */
    static void sourceColumns(FromRef reference, Collection<String> columns, Map<String, Step.Inline> steps,
            Function<FromRef, List<String>> upstreams, BiConsumer<String, List<String>> add) {
        demands(reference, columns, steps, upstreams).forEach((stream, demand) -> {
            if (demand.path() == PathEvidence.AVAILABLE) add.accept(stream, demand.columns());
        });
    }

    private static Map<String, Demand> demands(FromRef reference, Collection<String> columns,
            Map<String, ? extends Step> steps, Function<FromRef, List<String>> upstreams) {
        var sources = new LinkedHashMap<String, Demand>();
        for (String producer : upstreams.apply(reference)) {
            collectSources(producer, new Demand(List.copyOf(columns), PathEvidence.AVAILABLE),
                    steps, upstreams, new LinkedHashSet<>(), sources);
        }
        return sources;
    }

    private static void collectSources(String producer, Demand required, Map<String, ? extends Step> steps,
            Function<FromRef, List<String>> upstreams, Set<String> visiting, Map<String, Demand> sources) {
        var step = steps.get(producer);
        if (step == null) {
            sources.merge(producer, required, Demand::merge);
            return;
        }
        if (!visiting.add(producer)) throw new IllegalStateException("compiled CDC producer graph contains a cycle");
        var earlier = step instanceof Step.Inline inline ? earlier(inline.body(), required)
                : new Demand(required.columns(), PathEvidence.UNKNOWN);
        Collection<FromRef> references = switch (step.from()) {
            case FromClause.Flow flow -> flow.refs();
            case FromClause.Aliases aliases -> aliases.aliases().values();
        };
        for (var reference : references) {
            for (String upstream : upstreams.apply(reference)) {
                collectSources(upstream, earlier, steps, upstreams, visiting, sources);
            }
        }
        visiting.remove(producer);
    }

    private static Demand earlier(TransformBody step, Demand demand) {
        if (step instanceof TransformBody.Union) return demand;
        if (!(step instanceof TransformBody.MapProjection projection) || projection.softDelete() != null) {
            return new Demand(demand.columns(), PathEvidence.UNKNOWN);
        }
        if (demand.path() != PathEvidence.AVAILABLE) return demand;
        var columns = new LinkedHashSet<String>();
        for (String field : demand.columns()) {
            switch (projection.fields().get(field)) {
                case FieldRule.Rename rename -> columns.add(rename.sourceField());
                case FieldRule.Computed computed -> {
                    String earlier = RowExpressions.movedAfterColumn(computed.celExpr());
                    if (earlier == null) return new Demand(demand.columns(), PathEvidence.UNKNOWN);
                    columns.add(earlier);
                }
                case FieldRule.Drop ignored -> { return new Demand(demand.columns(), PathEvidence.MISSING); }
                case FieldRule.Literal ignored -> { return new Demand(demand.columns(), PathEvidence.UNKNOWN); }
                case null -> {
                    if (projection.fields().values().stream().anyMatch(rule ->
                            rule instanceof FieldRule.Rename rename && rename.sourceField().equals(field))) {
                        return new Demand(demand.columns(), PathEvidence.MISSING);
                    }
                    columns.add(field);
                }
            }
        }
        return new Demand(List.copyOf(columns), PathEvidence.AVAILABLE);
    }
}
