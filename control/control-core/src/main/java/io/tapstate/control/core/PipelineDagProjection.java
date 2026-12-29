package io.tapstate.control.core;

import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PushElement;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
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

    PipelineDag project(PipelineResource pipeline, List<PipelineSourceSummary> sourceSummaries) {
        return project(pipeline, sourceSummaries, null, null);
    }

    PipelineDag project(PipelineResource pipeline, List<PipelineSourceSummary> sourceSummaries,
            PipelineOutputNames.Result resolved, ServeResource shared) {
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
        // Reuse the resolved physical destinations. A selector is only a fallback before discovery.
        if (pipeline.serve() != null) {
            record Sink(String id, String connection) {}
            var destinations = new LinkedHashMap<Sink, Set<String>>();
            var from = pipeline.serve() instanceof ServeBlock.Inline inline ? inline.from()
                    : ((ServeBlock.Use) pipeline.serve()).from();
            if (resolved != null) for (var output : resolved.outputs()) {
                if (pipeline.view() != null && output.element().equals(viewId(pipeline.view()))) continue;
                destinations.computeIfAbsent(new Sink(output.element(), output.connection()), ignored -> new LinkedHashSet<>())
                        .add(output.table());
            }
            var syncs = pipeline.serve() instanceof ServeBlock.Inline inline ? inline.sync()
                    : shared == null ? null : shared.sync();
            if (syncs != null) {
                var declared = tablesForTerminal(from, stepsById);
                var missing = new LinkedHashSet<Object>();
                if (resolved != null) resolved.unresolved().forEach(issue -> missing.add(issue.params().getOrDefault("source", issue.params().get("id"))));
                var unavailable = new LinkedHashSet<String>();
                if (from instanceof FromClause.Flow flow && !missing.isEmpty()) {
                    for (var source : sourceSummaries) {
                        if (!missing.contains(source.id())) continue;
                        String binding = source.binding();
                        for (var ref : flow.refs()) if (ref instanceof FromRef.Literal literal
                                && (literal.ref().equals(binding) || literal.ref().startsWith(binding + ".")
                                || !literal.ref().contains(".") && !stepsById.containsKey(literal.ref())
                                && sourceSummaries.stream().noneMatch(other -> other.binding().equals(literal.ref()))))
                            unavailable.add(literal.ref());
                    }
                }
                for (SyncElement sync : syncs) {
                    String key = io.tapstate.core.model.PipelineConnectorNodes.syncNodeId(sync);
                    var names = destinations.computeIfAbsent(new Sink(key, sync.source()), ignored -> new LinkedHashSet<>());
                    if (names.isEmpty() && (resolved == null || resolved.unresolved().isEmpty()))
                        declared.forEach(table -> names.add(TableRename.apply(table, sync.rename())));
                    for (String ref : unavailable) {
                        String table = ref.substring(ref.indexOf('.') + 1);
                        boolean unique = !(from instanceof FromClause.Flow flow) || flow.refs().stream()
                                .filter(r -> tableForTerminal(r).equals(table)).limit(2).count() == 1;
                        if (resolved != null && resolved.outputs().stream().anyMatch(output -> {
                            if (!output.element().equals(key)) return false;
                            if (!ref.contains(".") && sourceSummaries.stream().anyMatch(source ->
                                    (key + ":" + source.binding() + "." + ref).equals(output.identity()))) return true;
                            String binding = ref.contains(".") ? ref.substring(0, ref.indexOf('.')) : null;
                            String mapped = TableRename.mappingKey(table, binding, sync.rename());
                            return output.table().equals(TableRename.apply(mapped, sync.rename()))
                                    && ((key + ":" + ref).equals(output.identity())
                                    || unique && (key + ":" + table).equals(output.identity()));
                        })) continue;
                        names.add(ref);
                    }
                    if (resolved != null && from instanceof FromClause.Flow flow) {
                        for (var ref : flow.refs()) if (ref instanceof FromRef.Regex regex
                                && (resolved.unresolved().stream().anyMatch(issue -> regex.pattern().equals(issue.params().get("regex")))
                                || !missing.isEmpty() && !matchesOutput(regex, key, resolved, sourceSummaries, missing)))
                            names.add(referenceLabel(ref));
                    }
                    if (names.isEmpty()) names.addAll(declared);
                }
            }
            destinations.forEach((sink, names) -> {
                if (names.isEmpty()) return;
                String label = names.iterator().next();
                String id = targetNodeId(sink.connection(), label);
                targetNodes.putIfAbsent(id, new PipelineDagNode(id, "target", label, sink.connection(),
                        names.size() > 1 ? List.copyOf(names) : List.of()));
                addWiring(from, id, upstreamNodes, sourceSummaries, sourceNodes, edges, usedEdgeIds, edgeCounts, sink.id());
            });
            if (pipeline.serve() instanceof ServeBlock.Inline serve) {
                addPushTerminals(serve, upstreamNodes, sourceSummaries, sourceNodes, targetNodes,
                        edges, usedEdgeIds, edgeCounts);
            }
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

    private static void addPushTerminals(
            ServeBlock.Inline serve,
            Map<String, String> upstreamNodes,
            List<PipelineSourceSummary> sourceSummaries,
            Map<String, PipelineDagNode> sourceNodes,
            Map<String, PipelineDagNode> targetNodes,
            List<PipelineDagEdge> edges,
            Set<String> usedEdgeIds,
            Map<String, Integer> edgeCounts) {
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

    private static List<String> tablesForTerminal(FromClause from, Map<String, Step> stepsById) {
        Set<String> tables = new LinkedHashSet<>();
        collectTablesForClause(from, stepsById, new LinkedHashSet<>(), tables);
        return List.copyOf(tables);
    }

    private static void collectTablesForClause(FromClause from, Map<String, Step> stepsById,
            Set<String> visiting, Set<String> tables) {
        List<FromRef> refs = switch (from) {
            case FromClause.Flow flow -> flow.refs();
            case FromClause.Aliases aliases -> List.copyOf(aliases.aliases().values());
        };
        for (FromRef reference : refs) {
            collectTablesForRef(reference, stepsById, visiting, tables);
        }
    }

    private static void collectTablesForRef(FromRef reference, Map<String, Step> stepsById,
            Set<String> visiting, Set<String> tables) {
        if (!(reference instanceof FromRef.Literal literal)) {
            tables.add(tableForTerminal(reference));
            return;
        }
        String name = literal.ref();
        Step step = stepsById.get(name);
        if (!(step instanceof Step.Inline inline) || !visiting.add(name)) {
            tables.add(tableForTerminal(reference));
            return;
        }
        try {
            switch (inline.body()) {
                case TransformBody.Aggregate ignored -> tables.add(name);
                case TransformBody.Nest nest -> {
                    FromRef root = aliasRef(inline.from(), nest.root().from());
                    tables.add(root == null ? name : nestRootTable(root, stepsById));
                }
                case TransformBody.Join join -> {
                    FromRef fact = joinFactRef(inline.from(), join.sql());
                    tables.add(fact == null ? name : tableForTerminal(fact));
                }
                default -> collectTablesForClause(inline.from(), stepsById, visiting, tables);
            }
        } finally {
            visiting.remove(name);
        }
    }

    private static String nestRootTable(FromRef root, Map<String, Step> stepsById) {
        FromRef current = root;
        Set<String> seen = new LinkedHashSet<>();
        while (current instanceof FromRef.Literal literal) {
            Step step = stepsById.get(literal.ref());
            if (step == null) {
                return tableForTerminal(current);
            }
            if (!seen.add(literal.ref()) || !(step instanceof Step.Inline inline)
                    || !(inline.body() instanceof TransformBody.MapProjection
                            || inline.body() instanceof TransformBody.Filter)
                    || !(inline.from() instanceof FromClause.Flow flow) || flow.refs().size() != 1) {
                return tableForTerminal(root);
            }
            current = flow.refs().getFirst();
        }
        return tableForTerminal(root);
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

    private static boolean matchesOutput(FromRef.Regex regex, String key, PipelineOutputNames.Result result,
            List<PipelineSourceSummary> sources, Set<Object> missing) {
        var pattern = java.util.regex.Pattern.compile(regex.pattern());
        for (var output : result.outputs()) {
            if (!key.equals(output.element()) || !output.identity().startsWith(key + ":")) continue;
            String name = output.identity().substring(key.length() + 1);
            if (pattern.matcher(name).matches()) return true;
            for (var source : sources) {
                String prefix = source.binding() + ".";
                if (name.startsWith(prefix) && pattern.matcher(name.substring(prefix.length())).matches()) return true;
                if (!missing.contains(source.id()) && pattern.matcher(prefix + name).matches()) return true;
            }
        }
        return false;
    }

    private static String tableForTerminal(FromRef reference) {
        if (reference instanceof FromRef.Literal literal) {
            String value = literal.ref();
            int separator = value.indexOf('.');
            return separator < 0 ? value : value.substring(separator + 1);
        }
        return referenceLabel(reference);
    }

    private static SourceTable resolveSourceTable(FromRef reference, List<PipelineSourceSummary> sourceSummaries) {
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
            return null;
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
