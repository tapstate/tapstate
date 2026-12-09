package io.tapstate.app;

import io.tapstate.control.core.CdcStartEvidence.PathEvidence;
import io.tapstate.control.core.CdcStartEvidence.Requirement;
import io.tapstate.core.event.Op;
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
                    guards.add(new Guard(edge.alias(), vertex.trackedColumns(edge), Reason.TRACKED_KEYS));
                }
                if (rootOutputHistory && vertex.isAssembler() && edge.pathId().isEmpty() && !edge.tracksKeyChanges()) {
                    guards.add(new Guard(edge.alias(), vertex.partitionKey(), Reason.ROOT_OUTPUT_HISTORY));
                }
            }
        }
        for (var lookup : topology.lookups()) {
            var columns = new LinkedHashSet<>(lookup.referrerIdentity());
            columns.addAll(lookup.referenceFields());
            guards.add(new Guard(lookup.referrerAlias(), List.copyOf(columns), Reason.REFERENCE_REGISTRATION));
        }
        var steps = new LinkedHashMap<String, Step>();
        for (var step : graph) {
            if (steps.putIfAbsent(step.id(), step) != null) throw new IllegalArgumentException("duplicate compiled step id");
        }
        var sourcesByAlias = new LinkedHashMap<String, Map<String, Boolean>>();
        var result = new ArrayList<Required>();
        for (var guard : guards) {
            if (guard.columns().isEmpty()) continue;
            var sources = sourcesByAlias.computeIfAbsent(guard.alias(), alias -> {
                var reference = aliases.aliases().get(alias);
                if (reference == null) throw new IllegalStateException("compiled Nest alias has no input binding");
                var resolved = new LinkedHashMap<String, Boolean>();
                for (String producer : upstreams.apply(reference)) {
                    collectSources(producer, true, steps, upstreams, new LinkedHashSet<>(), resolved);
                }
                return resolved;
            });
            sources.forEach((stream, unchanged) -> {
                PathEvidence path = !unchanged ? PathEvidence.UNKNOWN : columnsProven.test(stream, guard.columns())
                        ? PathEvidence.AVAILABLE : PathEvidence.SPARSE_UNPROVEN;
                var subject = new CdcUnwindRequirements.Subject(stream, nestStep.id(), Op.UPDATE,
                        String.join(", ", guard.columns()), Requirement.OLD_COLUMNS, path);
                result.add(new Required(subject, guard.alias(), guard.columns(), guard.reason()));
            });
        }
        return List.copyOf(result);
    }

    private record Guard(String alias, List<String> columns, Reason reason) {
        Guard { columns = List.copyOf(columns); }
    }

    private static void collectSources(String producer, boolean unchanged, Map<String, Step> steps,
            Function<FromRef, List<String>> upstreams, Set<String> visiting, Map<String, Boolean> sources) {
        var step = steps.get(producer);
        if (step == null) {
            sources.merge(producer, unchanged, Boolean::logicalAnd);
            return;
        }
        if (!visiting.add(producer)) throw new IllegalStateException("compiled CDC producer graph contains a cycle");
        boolean preservesRows = step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Union;
        Collection<FromRef> references = switch (step.from()) {
            case FromClause.Flow flow -> flow.refs();
            case FromClause.Aliases aliases -> aliases.aliases().values();
        };
        for (var reference : references) {
            for (String upstream : upstreams.apply(reference)) {
                collectSources(upstream, unchanged && preservesRows, steps, upstreams, visiting, sources);
            }
        }
        visiting.remove(producer);
    }
}
