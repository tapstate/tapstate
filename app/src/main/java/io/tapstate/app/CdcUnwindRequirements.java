package io.tapstate.app;

import io.tapstate.control.core.CdcStartEvidence.PathEvidence;
import io.tapstate.control.core.CdcStartEvidence.Requirement;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Function;

/** Derives old-row requirements from the same resolved producer graph that supplies the sinks. */
final class CdcUnwindRequirements {
    private CdcUnwindRequirements() {}

    record Subject(String stream, String step, Op event, String path, Requirement requirement,
                   PathEvidence pathEvidence) {}

    /** Resolved producer keys are exact graph vertices, including the source stream identities. */
    static List<Subject> compile(Collection<? extends Step> steps, Set<String> reachableSinkRoots,
            Function<FromRef, List<String>> upstreams, BiPredicate<String, Step.Inline> fullShapeProven) {
        var byId = new LinkedHashMap<String, Step>();
        var inputs = new LinkedHashMap<String, List<String>>();
        for (var step : steps) {
            if (byId.putIfAbsent(step.id(), step) != null) {
                throw new IllegalArgumentException("duplicate compiled step id");
            }
        }
        var reachable = new LinkedHashSet<String>();
        var pending = new ArrayDeque<>(reachableSinkRoots);
        while (!pending.isEmpty()) {
            String producer = pending.removeFirst();
            var step = byId.get(producer);
            if (step == null || !reachable.add(producer)) continue;
            Collection<FromRef> references = switch (step.from()) {
                case FromClause.Flow flow -> flow.refs();
                case FromClause.Aliases aliases -> aliases.aliases().values();
            };
            var resolved = new LinkedHashSet<String>();
            for (var reference : references) resolved.addAll(upstreams.apply(reference));
            var selected = List.copyOf(resolved);
            inputs.put(producer, selected);
            pending.addAll(selected);
        }
        var result = new ArrayList<Subject>();
        for (var entry : byId.entrySet()) {
            if (!reachable.contains(entry.getKey()) || !(entry.getValue() instanceof Step.Inline inline)
                    || !(inline.body() instanceof TransformBody.Unwind unwind)) continue;
            var sources = new LinkedHashMap<String, Boolean>();
            for (String producer : inputs.get(inline.id())) {
                collectSources(producer, true, byId, inputs, new LinkedHashSet<>(), sources);
            }
            sources.forEach((stream, unchanged) -> {
                PathEvidence path = !unchanged ? PathEvidence.UNKNOWN : fullShapeProven.test(stream, inline)
                        ? PathEvidence.AVAILABLE : PathEvidence.SPARSE_UNPROVEN;
                for (Op event : List.of(Op.UPDATE, Op.DELETE)) {
                    result.add(new Subject(stream, inline.id(), event, unwind.path(), Requirement.FULL_OLD_ROW, path));
                }
            });
        }
        return List.copyOf(result);
    }

    private static void collectSources(String producer, boolean unchanged, Map<String, Step> steps,
            Map<String, List<String>> inputs, Set<String> visiting, Map<String, Boolean> sources) {
        Step step = steps.get(producer);
        if (step == null) {
            sources.merge(producer, unchanged, Boolean::logicalAnd);
            return;
        }
        if (!visiting.add(producer)) throw new IllegalStateException("compiled CDC producer graph contains a cycle");
        boolean preservesRows = step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Union;
        for (String upstream : inputs.get(producer)) {
            collectSources(upstream, unchanged && preservesRows, steps, inputs, visiting, sources);
        }
        visiting.remove(producer);
    }
}
