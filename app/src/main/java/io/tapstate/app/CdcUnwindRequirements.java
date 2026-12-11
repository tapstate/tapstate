package io.tapstate.app;

import dev.cel.common.navigation.CelNavigableAst;
import io.tapstate.adapters.transform.StatelessTransforms;
import io.tapstate.control.core.CdcStartEvidence.PathEvidence;
import io.tapstate.control.core.CdcStartEvidence.Requirement;
import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Function;

/** Derives old-row requirements from the same resolved producer graph that supplies the sinks. */
final class CdcUnwindRequirements {
    private static final List<Op> OLD_ROW_EVENTS = List.of(Op.UPDATE, Op.DELETE);
    private static final Set<String> OP_TESTS = Set.of("_==_", "_!=_", "_&&_", "_||_", "!_", "@in");

    private CdcUnwindRequirements() {}

    private record SourceEvent(String stream, Op event) {}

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
        var graph = new ProducerGraph(byId, inputs, new LinkedHashMap<>());
        var result = new ArrayList<Subject>();
        for (var entry : byId.entrySet()) {
            if (!reachable.contains(entry.getKey()) || !(entry.getValue() instanceof Step.Inline inline)
                    || !(inline.body() instanceof TransformBody.Unwind unwind)) continue;
            var sources = new LinkedHashMap<SourceEvent, Boolean>();
            for (String producer : inputs.get(inline.id())) {
                graph.collectSources(producer, EnumSet.copyOf(OLD_ROW_EVENTS), true, new LinkedHashSet<>(), sources);
            }
            sources.forEach((source, unchanged) -> {
                PathEvidence path = PathEvidence.UNKNOWN;
                if (unchanged) path = fullShapeProven.test(source.stream(), inline)
                        ? PathEvidence.AVAILABLE : PathEvidence.SPARSE_UNPROVEN;
                result.add(new Subject(source.stream(), inline.id(), source.event(), unwind.path(), Requirement.FULL_OLD_ROW, path));
            });
        }
        return List.copyOf(result);
    }

    /** Only operation comparisons and boolean combinations can be decided without a source row. */
    private static Optional<Set<Op>> operationSelection(String expr) {
        var root = CelNavigableAst.fromAst(RowExpressions.predicateAst(expr)).getRoot();
        boolean operationOnly = root.allNodes().allMatch(node -> switch (node.getKind()) {
            case IDENT -> "op".equals(node.expr().ident().name());
            case CONSTANT, LIST -> true;
            case CALL -> OP_TESTS.contains(node.expr().call().function());
            default -> false;
        });
        if (!operationOnly) return Optional.empty();
        var selected = EnumSet.noneOf(Op.class);
        try (var filter = StatelessTransforms.filter(expr)) {
            for (Op event : OLD_ROW_EVENTS) {
                var envelope = new Envelope(event, 0, "", null, null, null);
                if (!filter.transform(envelope).isEmpty()) selected.add(event);
            }
        }
        return Optional.of(selected);
    }

    private record ProducerGraph(Map<String, Step> steps, Map<String, List<String>> inputs,
                                 Map<String, Optional<Set<Op>>> filterEvents) {
        void collectSources(String producer, Set<Op> events, boolean unchanged, Set<String> visiting,
                Map<SourceEvent, Boolean> sources) {
            Step step = steps.get(producer);
            if (step == null) {
                for (Op event : events) sources.merge(new SourceEvent(producer, event), unchanged, Boolean::logicalAnd);
                return;
            }
            if (!visiting.add(producer)) throw new IllegalStateException("compiled CDC producer graph contains a cycle");
            Optional<Set<Op>> selection = step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Filter filter
                    ? filterEvents.computeIfAbsent(filter.expr(), CdcUnwindRequirements::operationSelection) : Optional.empty();
            boolean preservesRows = selection.isPresent() || step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Union;
            // An opaque transform can turn one operation into another, so both source events remain possible.
            var upstreamEvents = preservesRows ? EnumSet.copyOf(events) : EnumSet.copyOf(OLD_ROW_EVENTS);
            if (unchanged) selection.ifPresent(upstreamEvents::retainAll);
            if (!upstreamEvents.isEmpty()) {
                for (String upstream : inputs.get(producer)) {
                    collectSources(upstream, upstreamEvents, unchanged && preservesRows, visiting, sources);
                }
            }
            visiting.remove(producer);
        }
    }
}
