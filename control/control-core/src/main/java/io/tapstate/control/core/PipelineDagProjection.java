package io.tapstate.control.core;

import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PushElement;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRename;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.sql.SqlFrontEnd;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Projects normalized DSL wiring to a graph without assigning editor coordinates. */
final class PipelineDagProjection {

    PipelineDag project(PipelineResource pipeline, List<PipelineSourceSummary> sourceSummaries,
            Set<String> declared, Map<String, Set<String>> declarations) {
        return project(pipeline, sourceSummaries, declared, declarations, null);
    }

    PipelineDag project(PipelineResource pipeline, List<PipelineSourceSummary> sourceSummaries,
            Set<String> declared, Map<String, Set<String>> declarations, PipelineOutputNames.Result resolved) {
        Objects.requireNonNull(pipeline, "pipeline");
        Objects.requireNonNull(sourceSummaries, "sourceSummaries");
        List<Step> transforms = pipeline.transforms() == null ? List.of() : pipeline.transforms();
        Map<String, String> upstreamNodes = new LinkedHashMap<>();
        Map<String, Step> stepsById = new LinkedHashMap<>();
        for (Step transform : transforms) {
            upstreamNodes.put(transform.id(), transformNodeId(transform.id()));
            stepsById.put(transform.id(), transform);
        }
        if (pipeline.view() != null) {
            String viewId = viewId(pipeline.view());
            upstreamNodes.put(viewId, viewNodeId(viewId));
        }
        LinkedHashMap<String, PipelineDagNode> sourceNodes = new LinkedHashMap<>();
        LinkedHashMap<String, PipelineDagNode> targetNodes = new LinkedHashMap<>();
        List<PipelineDagEdge> edges = new ArrayList<>();
        Set<String> usedEdgeIds = new LinkedHashSet<>();
        Map<String, Integer> edgeCounts = new LinkedHashMap<>();

        for (Step transform : transforms) {
            addWiring(transform.from(), transformNodeId(transform.id()), upstreamNodes, sourceSummaries,
                    sourceNodes, edges, usedEdgeIds, edgeCounts);
        }
        if (pipeline.view() != null) {
            addWiring(viewFrom(pipeline.view()), viewNodeId(viewId(pipeline.view())), upstreamNodes, sourceSummaries,
                    sourceNodes, edges, usedEdgeIds, edgeCounts);
        }
        if (pipeline.serve() instanceof ServeBlock.Inline serve) {
            addServeTerminals(pipeline, serve, pipeline.view(), stepsById, upstreamNodes, sourceSummaries, declared, declarations, resolved, sourceNodes, targetNodes,
                    edges, usedEdgeIds, edgeCounts);
        }

        List<PipelineDagNode> nodes = new ArrayList<>(sourceNodes.values());
        for (Step transform : transforms) {
            nodes.add(new PipelineDagNode(
                    transformNodeId(transform.id()), "transform", transform.id(), transformType(transform)));
        }
        if (pipeline.view() != null) {
            String id = viewId(pipeline.view());
            nodes.add(new PipelineDagNode(viewNodeId(id), "view", id, null));
        }
        nodes.addAll(targetNodes.values());
        return new PipelineDag(nodes, edges);
    }

    private static void addWiring(
            FromClause from,
            String target,
            Map<String, String> upstreamNodes,
            List<PipelineSourceSummary> sourceSummaries,
            Map<String, PipelineDagNode> sourceNodes,
            List<PipelineDagEdge> edges,
            Set<String> usedEdgeIds,
            Map<String, Integer> edgeCounts) {
        if (from instanceof FromClause.Flow flow) {
            for (FromRef reference : flow.refs()) {
                addEdge(reference, null, target, upstreamNodes, sourceSummaries,
                        sourceNodes, edges, usedEdgeIds, edgeCounts);
            }
            return;
        }
        FromClause.Aliases aliases = (FromClause.Aliases) from;
        for (Map.Entry<String, FromRef> entry : aliases.aliases().entrySet()) {
            addEdge(entry.getValue(), entry.getKey(), target, upstreamNodes, sourceSummaries,
                    sourceNodes, edges, usedEdgeIds, edgeCounts);
        }
    }

    private static void addWiring(
            FromClause from,
            String target,
            Map<String, String> upstreamNodes,
            List<PipelineSourceSummary> sourceSummaries,
            Map<String, PipelineDagNode> sourceNodes,
            List<PipelineDagEdge> edges,
            Set<String> usedEdgeIds,
            Map<String, Integer> edgeCounts,
            String edgeLabel) {
        if (from instanceof FromClause.Flow flow) {
            for (FromRef reference : flow.refs()) {
                addEdge(reference, edgeLabel, target, upstreamNodes, sourceSummaries,
                        sourceNodes, edges, usedEdgeIds, edgeCounts);
            }
            return;
        }
        FromClause.Aliases aliases = (FromClause.Aliases) from;
        for (Map.Entry<String, FromRef> entry : aliases.aliases().entrySet()) {
            addEdge(entry.getValue(), edgeLabel == null ? entry.getKey() : edgeLabel,
                    target, upstreamNodes, sourceSummaries, sourceNodes, edges,
                    usedEdgeIds, edgeCounts);
        }
    }

    private static void addWiring(
            FromRef from,
            String target,
            Map<String, String> upstreamNodes,
            List<PipelineSourceSummary> sourceSummaries,
            Map<String, PipelineDagNode> sourceNodes,
            List<PipelineDagEdge> edges,
            Set<String> usedEdgeIds,
            Map<String, Integer> edgeCounts) {
        addEdge(from, null, target, upstreamNodes, sourceSummaries, sourceNodes, edges, usedEdgeIds, edgeCounts);
    }

    private static void addEdge(
            FromRef reference,
            String alias,
            String target,
            Map<String, String> upstreamNodes,
            List<PipelineSourceSummary> sourceSummaries,
            Map<String, PipelineDagNode> sourceNodes,
            List<PipelineDagEdge> edges,
            Set<String> usedEdgeIds,
            Map<String, Integer> edgeCounts) {
        String source = nodeFor(reference, upstreamNodes, sourceSummaries, sourceNodes);
        String base = source + "->" + target;
        int occurrence = edgeCounts.merge(base, 1, Integer::sum);
        String id = alias == null ? base : base + ":" + alias;
        while (!usedEdgeIds.add(id)) {
            id = base + ":" + occurrence++;
        }
        edges.add(new PipelineDagEdge(id, source, target, alias));
    }

    private static String nodeFor(
            FromRef reference,
            Map<String, String> upstreamNodes,
            List<PipelineSourceSummary> sourceSummaries,
            Map<String, PipelineDagNode> sourceNodes) {
        if (reference instanceof FromRef.Literal literal && upstreamNodes.containsKey(literal.ref())) {
            return upstreamNodes.get(literal.ref());
        }
        String label = referenceLabel(reference);
        SourceTable sourceTable = resolveSourceTable(reference, sourceSummaries);
        String id = sourceTable == null ? sourceNodeId(label) : sourceNodeId(sourceTable.source().binding(), sourceTable.table());
        sourceNodes.putIfAbsent(id, sourceTable == null
                ? new PipelineDagNode(id, "source", label, null)
                : new PipelineDagNode(id, "source", sourceTable.table(), sourceTable.source().id()));
        return id;
    }

    private static String transformType(Step step) {
        if (step instanceof Step.Inline inline) {
            TransformBody body = inline.body();
            return body.type();
        }
        return "use";
    }

    private static void addServeTerminals(
            PipelineResource pipeline,
            ServeBlock.Inline serve,
            ViewBlock view,
            Map<String, Step> stepsById,
            Map<String, String> upstreamNodes,
            List<PipelineSourceSummary> sourceSummaries,
            Set<String> declared,
            Map<String, Set<String>> declarations,
            PipelineOutputNames.Result resolved,
            Map<String, PipelineDagNode> sourceNodes,
            Map<String, PipelineDagNode> targetNodes,
            List<PipelineDagEdge> edges,
            Set<String> usedEdgeIds,
            Map<String, Integer> edgeCounts) {
        if (serve.sync() != null) {
            for (SyncElement sync : serve.sync()) {
                var sourceTables = new LinkedHashSet<PublishedTable>();
                collectTablesForClause(serve.from(), stepsById, new LinkedHashSet<>(), sourceTables, sourceSummaries, declarations,
                        TableRename.active(sync.rename()) ? view : null,
                        io.tapstate.core.dsl.PipelinePhysicalTables.selectedTables(pipeline, declarations));
                var physical = new LinkedHashSet<>(declared);
                io.tapstate.core.dsl.PipelinePhysicalTables.forEachExplicitTable(pipeline, physical::add);
                sourceTables.stream().filter(table -> table.kind() == NameKind.PHYSICAL)
                        .forEach(table -> physical.add(table.name()));
                List<String> targetTables = sourceTables.stream()
                        .map(table -> table.kind() == NameKind.SELECTOR ? table.name()
                                : TableRename.destination(table.name(), table.binding(), sync.rename(), physical,
                                        table.kind() == NameKind.QUALIFIED))
                        .distinct().toList();
                // Discovery can expand a binding beyond its literal declarations even without a rename.
                if (resolved != null) {
                    String element = io.tapstate.core.model.PipelineConnectorNodes.syncNodeId(sync);
                    var discovered = resolved.outputs().stream().filter(output -> output.element().equals(element)
                            && output.connection().equals(sync.source())).map(PipelineOutputNames.Output::table).distinct().toList();
                    if (!discovered.isEmpty()) {
                        var displayed = new LinkedHashSet<>(discovered);
                        if (!resolved.unresolved().isEmpty()) sourceTables.stream()
                                .filter(table -> unresolvedSelector(table, pipeline, resolved))
                                .map(PublishedTable::name).forEach(displayed::add);
                        targetTables = List.copyOf(displayed);
                    }
                    else if (TableRename.active(sync.rename()) && !resolved.unresolved().isEmpty()) {
                        targetTables = sourceTables.stream().filter(table -> unresolvedSelector(table, pipeline, resolved))
                                .map(PublishedTable::name).distinct().toList();
                        if (targetTables.isEmpty()) {
                            var references = serve.from() instanceof FromClause.Flow flow ? flow.refs()
                                    : ((FromClause.Aliases) serve.from()).aliases().values();
                            references.forEach(reference -> nodeFor(reference, upstreamNodes, sourceSummaries, sourceNodes));
                            continue;
                        }
                    }
                }
                String targetTable = targetTables.getFirst();
                String targetNodeId = targetNodeId(sync.source(), targetTable);
                targetNodes.putIfAbsent(targetNodeId,
                        new PipelineDagNode(targetNodeId, "target", targetTable, sync.source(),
                                targetTables.size() > 1 ? targetTables : List.of()));
                addWiring(serve.from(), targetNodeId, upstreamNodes, sourceSummaries,
                        sourceNodes, edges, usedEdgeIds, edgeCounts, sync.id());
            }
        }
        if (serve.push() != null) {
            for (int index = 0; index < serve.push().size(); index++) {
                PushElement push = serve.push().get(index);
                String id = push.id() == null ? "push_" + (index + 1) : push.id();
                String targetNodeId = "target:" + push.source() + ":push:" + id;
                String label = push.topic() == null ? id : push.topic();
                targetNodes.putIfAbsent(targetNodeId,
                        new PipelineDagNode(targetNodeId, "target", label, push.source()));
                addWiring(serve.from(), targetNodeId, upstreamNodes, sourceSummaries,
                        sourceNodes, edges, usedEdgeIds, edgeCounts, push.id());
            }
        }
    }

    private static void addWiring(
            FromRef from,
            String target,
            Map<String, String> upstreamNodes,
            List<PipelineSourceSummary> sourceSummaries,
            Map<String, PipelineDagNode> sourceNodes,
            List<PipelineDagEdge> edges,
            Set<String> usedEdgeIds,
            Map<String, Integer> edgeCounts,
            String edgeLabel) {
        addEdge(from, edgeLabel, target, upstreamNodes, sourceSummaries,
                sourceNodes, edges, usedEdgeIds, edgeCounts);
    }

    private static String viewId(ViewBlock view) {
        return switch (view) {
            case ViewBlock.Inline inline -> inline.id();
            case ViewBlock.Use use -> use.id();
        };
    }

    private static FromRef viewFrom(ViewBlock view) {
        return switch (view) {
            case ViewBlock.Inline inline -> inline.from();
            case ViewBlock.Use use -> use.from();
        };
    }

    private static String referenceLabel(FromRef reference) {
        return switch (reference) {
            case FromRef.Literal literal -> literal.ref();
            case FromRef.Regex regex -> "/" + regex.pattern() + "/";
        };
    }

    private static String sourceNodeId(String reference) {
        return "source:" + reference;
    }

    private static String sourceNodeId(String sourceId, String table) {
        return "source:" + sourceId + ":" + table;
    }

    private static String targetNodeId(String sourceId, String table) {
        return "target:" + sourceId + ":" + table;
    }

    private static String transformNodeId(String id) {
        return "transform:" + id;
    }

    private static String viewNodeId(String id) {
        return "view:" + id;
    }

    private enum NameKind { PHYSICAL, QUALIFIED, SELECTOR }

    private static boolean unresolvedSelector(PublishedTable table, PipelineResource pipeline,
            PipelineOutputNames.Result resolved) {
        if (table.kind() != NameKind.SELECTOR) return false;
        if (table.binding() == null) return true;
        String source = pipeline.sourceReference(table.binding()).id();
        return resolved.unresolved().stream().anyMatch(problem -> source.equals(problem.params().get("source"))
                || table.binding().equals(problem.params().get("source")));
    }

    private record PublishedTable(String binding, String name, NameKind kind) {
        PublishedTable(String binding, String name) {
            this(binding, name, NameKind.PHYSICAL);
        }
    }

    private static PublishedTable publishedTable(FromRef ref, List<PipelineSourceSummary> sources, Map<String, Set<String>> declarations) {
        var resolved = resolveSourceTable(ref, sources, declarations);
        return resolved == null ? new PublishedTable(null, referenceLabel(ref))
                : new PublishedTable(resolved.source().binding(), resolved.table());
    }

    private static void collectTablesForClause(FromClause from, Map<String, Step> stepsById,
            Set<String> visiting, Set<PublishedTable> tables, List<PipelineSourceSummary> sources, Map<String, Set<String>> declarations, ViewBlock view, Map<String, Set<String>> selectedTables) {
        List<FromRef> refs = switch (from) {
            case FromClause.Flow flow -> flow.refs();
            case FromClause.Aliases aliases -> List.copyOf(aliases.aliases().values());
        };
        for (FromRef reference : refs) {
            collectTablesForRef(reference, stepsById, visiting, tables, sources, declarations, view, selectedTables);
        }
    }

    private static void collectTablesForRef(FromRef reference, Map<String, Step> stepsById,
            Set<String> visiting, Set<PublishedTable> tables, List<PipelineSourceSummary> sources, Map<String, Set<String>> declarations, ViewBlock view, Map<String, Set<String>> selectedTables) {
        if (reference instanceof FromRef.Regex regex) {
            var selector = new PublishedTable(null, referenceLabel(reference), NameKind.SELECTOR);
            java.util.regex.Pattern pattern;
            try {
                pattern = java.util.regex.Pattern.compile(regex.pattern());
            } catch (java.util.regex.PatternSyntaxException invalid) {
                // Leave selector diagnostics to validation. A read-only projection still shows the reference.
                tables.add(selector);
                return;
            }
            boolean matched = false;
            for (var source : sources) {
                for (String table : declarations.getOrDefault(source.binding(), Set.of())) {
                    if (pattern.matcher(source.binding()).matches() || pattern.matcher(table).matches()
                            || pattern.matcher(source.binding() + "." + table).matches()) {
                        tables.add(new PublishedTable(source.binding(), table));
                        matched = true;
                    }
                }
            }
            for (String step : stepsById.keySet()) if (pattern.matcher(step).matches()) {
                matched = true;
                collectTablesForRef(FromRef.literal(step), stepsById, visiting, tables, sources, declarations, view, selectedTables);
            }
            if (!matched) tables.add(selector);
            return;
        }
        var literal = (FromRef.Literal) reference;
        String name = literal.ref();
        if (view != null && viewId(view).equals(name) && visiting.add(name)) {
            try {
                collectTablesForRef(viewFrom(view), stepsById, visiting, tables, sources, declarations, view, selectedTables);
            } finally {
                visiting.remove(name);
            }
            return;
        }
        Step step = stepsById.get(name);
        if (!(step instanceof Step.Inline inline) || !visiting.add(name)) {
            // A source binding addresses every selected table, including when a Filter
            // forwards it to the terminal. It is never itself a physical table name.
            var source = sources.stream().filter(candidate -> candidate.binding().equals(name)).findFirst();
            var declared = declarations.get(name);
            if (source.isEmpty()) tables.add(publishedTable(reference, sources, declarations));
            else if (declared == null || declared.isEmpty()) tables.add(new PublishedTable(name, name, NameKind.SELECTOR));
            else declared.forEach(table -> tables.add(new PublishedTable(name, table)));
            return;
        }
        try {
            switch (inline.body()) {
                case TransformBody.Aggregate ignored -> {
                    var upstream = new LinkedHashSet<PublishedTable>();
                    collectTablesForClause(inline.from(), stepsById, visiting, upstream, sources, declarations, view, selectedTables);
                    tables.add(new PublishedTable(upstream.size() == 1 ? upstream.getFirst().binding() : null, name));
                }
                case TransformBody.Nest nest -> {
                    FromRef root = aliasRef(inline.from(), nest.root().from());
                    tables.add(root == null ? new PublishedTable(null, name) : publishedTable(nestRootTable(root, stepsById), sources, declarations));
                }
                case TransformBody.Join join -> {
                    FromRef fact = joinFactRef(inline.from(), join.sql());
                    if (fact instanceof FromRef.Literal factName && TableRename.qualifiedFact(fact,
                            sources.stream().map(PipelineSourceSummary::binding).toList(), selectedTables)) {
                        tables.add(new PublishedTable(publishedTable(fact, sources, declarations).binding(), factName.ref(), NameKind.QUALIFIED));
                    } else {
                        tables.add(fact == null ? new PublishedTable(null, name) : publishedTable(fact, sources, declarations));
                    }
                }
                default -> collectTablesForClause(inline.from(), stepsById, visiting, tables, sources, declarations, view, selectedTables);
            }
        } finally {
            visiting.remove(name);
        }
    }

    private static FromRef nestRootTable(FromRef root, Map<String, Step> stepsById) {
        FromRef current = root;
        Set<String> seen = new LinkedHashSet<>();
        while (current instanceof FromRef.Literal literal) {
            Step step = stepsById.get(literal.ref());
            if (step == null) {
                return current;
            }
            if (!seen.add(literal.ref()) || !(step instanceof Step.Inline inline)
                    || !(inline.body() instanceof TransformBody.MapProjection
                            || inline.body() instanceof TransformBody.Filter)
                    || !(inline.from() instanceof FromClause.Flow flow) || flow.refs().size() != 1) {
                return root;
            }
            current = flow.refs().getFirst();
        }
        return root;
    }

    private static FromRef aliasRef(FromClause from, String alias) {
        return from instanceof FromClause.Aliases aliases && alias != null ? aliases.aliases().get(alias) : null;
    }

    private static FromRef joinFactRef(FromClause from, String sql) {
        try {
            return aliasRef(from, SqlFrontEnd.factSource(sql).name());
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private static SourceTable resolveSourceTable(FromRef reference, List<PipelineSourceSummary> sourceSummaries) {
        return resolveSourceTable(reference, sourceSummaries, Map.of());
    }

    private static SourceTable resolveSourceTable(FromRef reference, List<PipelineSourceSummary> sourceSummaries,
            Map<String, Set<String>> declarations) {
        if (reference instanceof FromRef.Literal literal) {
            String value = literal.ref();
            int separator = value.indexOf('.');
            if (separator >= 0) {
                String sourceId = value.substring(0, separator);
                return sourceSummaries.stream().filter(source -> source.binding().equals(sourceId)).findFirst()
                        .map(source -> new SourceTable(source, value.substring(separator + 1))).orElse(null);
            }
            if (sourceSummaries.size() == 1) {
                return new SourceTable(sourceSummaries.getFirst(), value);
            }
            var owners = sourceSummaries.stream().filter(source ->
                    declarations.getOrDefault(source.binding(), Set.of()).contains(value)).toList();
            return owners.size() == 1 ? new SourceTable(owners.getFirst(), value) : null;
        }
        var regex = (FromRef.Regex) reference;
        for (var source : sourceSummaries) {
            String prefix = java.util.regex.Pattern.quote(source.binding()) + "\\.";
            if (regex.pattern().startsWith(prefix)) {
                return new SourceTable(source, "/" + regex.pattern().substring(prefix.length()) + "/");
            }
        }
        if (sourceSummaries.size() == 1) {
            return new SourceTable(sourceSummaries.getFirst(), referenceLabel(reference));
        }
        return null;
    }

    private record SourceTable(PipelineSourceSummary source, String table) {
    }
}
