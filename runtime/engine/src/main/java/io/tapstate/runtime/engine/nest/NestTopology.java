package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.NestErrorDefinitions;
import io.tapstate.core.common.ProductErrorDefinition;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.NestJoinSplit;
import io.tapstate.core.dsl.NestTableMeta;
import io.tapstate.core.dsl.NestTopologyRules;
import io.tapstate.core.dsl.RollupCompiler;
import io.tapstate.core.dsl.aggregate.RollupError;
import io.tapstate.core.dsl.aggregate.RollupScope;
import io.tapstate.core.dsl.aggregate.RollupSpec;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.TransformBody;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/**
 * A nest tree compiled into the graph that runs it: one resolver vertex per embed that has children of
 * its own, one assembler, and the edges between them. Everything the running job needs to know about
 * shape - how many vertices, what each is keyed by, which edge carries which stream, how far a row
 * travels - is decided here and never re-decided while running.
 *
 * <p>A vertex per non-leaf embed rather than per level is what makes branching safe. Two embeds side by
 * side would otherwise share a map, and two tables with their own auto-increment keys do not merely
 * collide occasionally - their low id ranges overlap wholesale, so elements land in the wrong document
 * with nothing reported. Separate vertices make that unrepresentable rather than unlikely.
 *
 * <p>The tree is checked while it is compiled, and everything an author can get wrong is refused with a
 * code. A tree that compiles is one the runtime can assume is well formed.
 *
 * @param foldingAllowed whether this topology permits combining updates to a document
 */
public record NestTopology(List<NestVertex> vertices, List<NestStream> streams, List<EmbedSlot> slots,
        List<NestLookup> lookups, boolean foldingAllowed, Map<String, SourceIdentity> sources) implements Serializable {
    public record SourceIdentity(String table, List<String> fields) implements Serializable {}

    public NestTopology(List<NestVertex> vertices, List<NestStream> streams, List<EmbedSlot> slots,
            List<NestLookup> lookups, boolean foldingAllowed) {
        this(vertices, streams, slots, lookups, foldingAllowed, Map.of());
    }


    /**
     * How many resolver vertices one nest may compile to. Each takes a thread of its own rather than
     * sharing the cooperative pool, so the count is a real resource and not just a number. Provisional
     * until the thread budget is settled against the state layer's own accounting.
     */
    public static final int DEFAULT_RESOLVER_VERTEX_LIMIT = 32;

    /** The name the root's own namespace answers to, where an embed would put its path. */
    private static final String ROOT_NAMESPACE = "$root";

    /** The separator between path segments in a rendered path, and so in a vertex and map name. */
    private static final String PATH_SEPARATOR = ".";

    public NestTopology {
        vertices = List.copyOf(vertices);
        streams = List.copyOf(streams);
        sources = Map.copyOf(sources);
        slots = List.copyOf(slots);
        lookups = List.copyOf(lookups);
    }

    /** Compiles the tree against the default vertex limit. */
    public static NestTopology compile(String pipelineId, String nodeId, TransformBody.Nest nest,
            Function<String, NestTable> tables) {
        return compile(pipelineId, nodeId, nest, tables, DEFAULT_RESOLVER_VERTEX_LIMIT);
    }

    /**
     * Compiles the tree, refusing it with a code when it is not well formed. A root with no embeds at all
     * compiles to nothing: it would pay for a map, a vertex and a thread while assembling no document, so
     * it degenerates to a passthrough and the caller wires the root stream straight on.
     */
    public static NestTopology compile(String pipelineId, String nodeId, TransformBody.Nest nest,
            Function<String, NestTable> tables, int resolverVertexLimit) {
        Objects.requireNonNull(pipelineId, "pipelineId");
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(tables, "tables");
        NestTopologyRules.Analysis analysis = NestTopologyRules.analyze(
                nest, alias -> toTableMeta(tables.apply(alias)), true, NestTopology::errorCode);

        NestRoot root = nest.root();
        List<Embed> declared = childrenOf(root.embed());
        if (declared.isEmpty()) {
            // A passthrough assembles nothing and so sends nothing of its own: how a document would be
            // folded is not a question it has.
            return new NestTopology(List.of(), List.of(), List.of(), List.of(), true);
        }

        List<Node> top = new ArrayList<>();
        for (Embed embed : declared) {
            top.add(node(embed, List.of(), root.from(), analysis.nodes()));
        }
        List<Node> all = flatten(top);

        compileRollups(all, tables);
        checkVertexCount(all, resolverVertexLimit);

        return assemble(pipelineId, nodeId, root, analysis.rootIdentity(), top, all, tables);
    }

    private static NestTableMeta toTableMeta(NestTable table) {
        return table == null ? null
                : new NestTableMeta(table.name(), table.primaryKey(), table.uniqueIndexes(),
                        new LinkedHashSet<>(table.fields()));
    }

    private static TapstateErrorCode errorCode(ProductErrorDefinition definition) {
        if (definition == NestErrorDefinitions.ROLLUP_ON_REFERENCE_EMBED) {
            return RollupError.ON_REFERENCE_EMBED;
        }
        if (definition == NestErrorDefinitions.ROLLUP_FIELD_CONFLICT) {
            return RollupError.FIELD_CONFLICT;
        }
        for (NestError error : NestError.values()) {
            if (error.code().equals(definition.code())) {
                return error;
            }
        }
        throw new IllegalStateException("unmapped nest error definition: " + definition.code());
    }

    /**
     * Every path this tree addresses state by: one per embed, plus the root's own. It is the shape of the
     * tree as the state layer sees it - two trees with the same set reach each other's entries and two
     * with different sets reach none of them.
     *
     * <p>It is deliberately wider than the set of namespaces. A namespace exists only where an embed has
     * children of its own, but a leaf's elements are filed inside its parent's state under the leaf's own
     * path, so renaming a leaf abandons what was stored just as thoroughly while every map keeps its name.
     * Comparing namespaces would see nothing at all in that case, which is the case an author is most
     * likely to reach for.
     */
    public Set<String> statePaths() {
        Set<String> paths = new LinkedHashSet<>();
        for (NestStream stream : streams) {
            paths.add(render(stream.pathId()));
        }
        return paths;
    }

    /** The same complete shape addressed by structured paths in an explicitly typed storage layout. */
    public Set<String> stateIdentityPaths() {
        return streams.stream().map(stream -> io.tapstate.runtime.engine.OperatorMapCoordinates.path(stream.pathId()))
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    /**
     * Every namespace this tree keeps state in: one per vertex, named the same way the vertex asks for its
     * map. A tree being taken down lets go of its state by naming these, which is why they are taken from
     * the compiled vertices rather than from anything remembered - what a vertex wrote is by definition
     * under the name that vertex was compiled with.
     *
     * <p>Narrower than {@link #statePaths()}, and deliberately so: a leaf has no namespace of its own, its
     * elements being filed inside its parent's state. Dropping the parent's namespace takes them with it,
     * so a set that named leaves would name places nothing was ever stored.
     *
     * <p>Two per vertex rather than one: the state itself, and the area where subtrees sit while they move
     * between documents. The second is state as much as the first, and a set that named only the first
     * would leave a move that was in flight behind whenever a pipeline was taken down.
     */
    public Set<String> stateNamespaces() {
        Set<String> namespaces = new LinkedHashSet<>();
        // The rows a level points at are state exactly as much as the documents holding them, and are the
        // one namespace here nothing else would take down: no vertex is named for it, so a tree dropped
        // without naming it would leave every row it ever pointed at behind, under a name that is now
        // reachable from nothing.
        if (requiresMembership()) {
            namespaces.add(assembler().mapName() + ".members");
            namespaces.add(assembler().mapName() + ".links");
        }
        for (NestLookup lookup : lookups) {
            namespaces.add(lookup.mapName());
            // And which rows point at each of them, which grows with the fanout where the rows themselves
            // do not. It is the one namespace here on no functional path at all - nothing reads it to
            // render a document - so it is also the one a set built from what a run touches would miss.
            namespaces.add(lookup.referencesMapName());
        }
        for (NestVertex vertex : vertices) {
            namespaces.add(vertex.mapName());
            // Where a subtree sits while it moves between documents. Named here as well because it is state
            // like any other: left out, a tree taken down would leave the rows of a move that was in flight
            // behind it, under a name nothing would ever look at again.
            namespaces.add(vertex.parkingMapName());
        }
        return namespaces;
    }

    /** Whether the tree assembles nothing, so the node is wired as a passthrough with no state at all. */
    public boolean isPassthrough() {
        return vertices.isEmpty();
    }

    /** One lookup per compiled path, in parent-before-child order. An ordinal is local to the read plan. */
    public record Branch(int ordinal, NestInbound edge, List<String> parentFields, List<String> identity,
            NestLookup lookup, NestStream.Relation relation) implements Serializable {
        public boolean matches(List<Map<String, Object>> keys, Map<String, Object> row) {
            var values = NestKeys.valuesOf(row, edge.keyFields());
            return !values.contains(null)
                    && keys.stream().anyMatch(key -> values.equals(NestKeys.valuesOf(key, edge.keyFields())));
        }

        public List<String> parentPath() {
            return lookup == null ? List.copyOf(edge.pathId().subList(0, edge.pathId().size() - 1))
                    : lookup.referrerPathId();
        }
    }

    /** A membership owner can cover scans only when it can rediscover whole subtrees on later arrivals. */
    public boolean canDiscoverSubtrees() {
        return requiresMembership() && streams.stream().map(NestStream::alias).distinct().count() == streams.size();
    }

    /** A bounded snapshot or selected-row lookup alone cannot rediscover all members on CDC resume. */
    public boolean canReplaceChildScans() {
        return foldingAllowed && !isPassthrough() && !requiresMembership();
    }

    public boolean requiresMembership() {
        for (var stream : streams) {
            var source = sources.get(stream.alias());
            if (!stream.isRoot() && (stream.relation().requiresMembership()
                    || stream.relation().rowKey().isEmpty() && stream.arrayKey() != null
                    && (source == null || source.fields().isEmpty()))) return true;
            if (!stream.isRoot() && NestLocalKey.of(this, stream) != null) {
                var path = stream.pathId();
                var parent = vertexAt(path.subList(0, path.size() - 1));
                if (path.size() > 1 && stream.relation().trackKeyChanges()
                        || stream.relation().on().size() != parent.partitionKey().size()
                        || !NestJoinSplit.matchesParentKeyExactly(stream.relation().on(), parent.partitionKey())) return true;
            }
            var fields = stream.isRoot() ? assembler().partitionKey() : stream.relation().rowKey();
            // With no discovered primary key, only the bound replica can prove row ownership.
            if (!fields.isEmpty() && source != null
                    && (source.fields().isEmpty() || !fields.containsAll(source.fields()))) return true;
        }
        return false;
    }

    public List<Branch> snapshotBranches() {
        if (!foldingAllowed || isPassthrough()) return List.of();
        var branches = new ArrayList<Branch>();
        for (var stream : streams) {
            if (stream.isRoot()) continue;
            var path = stream.pathId();
            var reference = lookups.stream().filter(l -> l.pathId().equals(path)).findFirst().orElse(null);
            var parent = vertexAt(reference == null ? path.subList(0, path.size() - 1) : reference.referrerPathId());
            var resolver = resolvers().stream().filter(v -> v.pathId().equals(path)).findFirst().orElse(null);
            int ordinal = branches.size() + 1;
            var fields = reference != null ? reference.partitionKey()
                    : resolver != null ? resolver.parentKeyFields() : parent.inboundFor(path).keyFields();
            var relation = stream.relation();
            var edge = new NestInbound(ordinal, stream.alias(), path, fields, stream.arrayKey());
            branches.add(new Branch(ordinal, edge, relation.requiresMembership()
                    ? List.copyOf(relation.on().values())
                    : reference == null ? parent.partitionKey() : reference.referenceFields(),
                    resolver == null ? List.of() : resolver.partitionKey(), reference, relation));
        }
        branches.sort(java.util.Comparator.comparingInt(branch -> branch.parentPath().size()));
        return List.copyOf(branches);
    }

    /** The resolver vertices, ordered so every cascade's source comes before the vertex it feeds. */
    public List<NestVertex> resolvers() {
        return vertices.isEmpty() ? List.of() : vertices.subList(0, vertices.size() - 1);
    }

    /** The vertex that holds whole documents. Asking a passthrough for one is a wiring bug. */
    public NestVertex assembler() {
        if (vertices.isEmpty()) {
            throw new IllegalStateException("a passthrough nest has no assembler");
        }
        return vertices.get(vertices.size() - 1);
    }

    /** The vertex serving the embed at {@code pathId}, the assembler for the empty path. */
    public NestVertex vertexAt(List<String> pathId) {
        for (NestVertex vertex : vertices) {
            if (vertex.pathId().equals(pathId)) {
                return vertex;
            }
        }
        throw new IllegalArgumentException("no vertex serves " + pathId);
    }

    /** The stream feeding the embed at {@code pathId}, the root's own stream for the empty path. */
    public NestStream streamAt(List<String> pathId) {
        for (NestStream stream : streams) {
            if (stream.pathId().equals(pathId)) {
                return stream;
            }
        }
        throw new IllegalArgumentException("no stream feeds " + pathId);
    }

    private record AssemblyContext(
            String pipelineId,
            String nodeId,
            List<NestVertex> vertices,
            Map<List<String>, List<String>> identities,
            Function<String, NestTable> tables) {
    }

    private static NestTopology assemble(String pipelineId, String nodeId, NestRoot root,
            List<String> rootIdentity, List<Node> top, List<Node> all, Function<String, NestTable> tables) {
        Map<List<String>, List<String>> identities = new LinkedHashMap<>();
        identities.put(List.of(), rootIdentity);
        for (Node node : all) {
            identities.put(node.pathId(), node.partitionKey());
        }
        List<NestVertex> vertices = new ArrayList<>();
        for (Node node : all) {
            if (!node.children().isEmpty()) {
                vertices.add(vertexOf(pipelineId, nodeId, node, identities.get(node.parentPathId()), tables));
            }
        }
        String assemblerName = vertexName(nodeId, List.of());
        vertices.add(new NestVertex(List.of(), assemblerName,
                mapName(pipelineId, nodeId, List.of()), rootIdentity, List.of(),
                edgesOf(root.from(), List.of(), List.of(), rootIdentity, top,
                        Boolean.TRUE.equals(root.trackKeyChanges()), tables)));

        List<NestStream> streams = new ArrayList<>();
        streams.add(new NestStream(root.from(), List.of(), 0, assemblerName, null, null));
        List<NestLookup> lookups = new ArrayList<>();
        AssemblyContext context = new AssemblyContext(pipelineId, nodeId, vertices, identities, tables);
        for (Node node : all) {
            if (node.referenced()) {
                addReferencedLookups(node, context, lookups, streams);
            } else {
                streams.add(gatheredStreamOf(nodeId, node));
            }
        }
        var sources = new LinkedHashMap<String, SourceIdentity>();
        for (var stream : streams) {
            var table = tables.apply(stream.alias());
            if (table != null) sources.put(stream.alias(), new SourceIdentity(table.name(), table.primaryKey()));
        }
        return new NestTopology(vertices, streams, slotsOf(pipelineId, nodeId, top), lookups,
                true, sources);
    }

    private static void addReferencedLookups(
            Node node, AssemblyContext context, List<NestLookup> lookups, List<NestStream> streams) {
        // A row the level points at goes to a place of its own rather than into any document: it
        // is one row shared by however many documents name it, so it enters the tree once and is
        // read from there. It takes no hops - nothing cascades from it, and the read that finds it
        // happens where the document is rendered rather than on the way in.
        //
        // One place per way of matching it. Each alternative keys the same rows by different columns,
        // so each needs its own filing and its own record of who points where: a row edited under one
        // alternative has to wake exactly the documents naming it under that one, and a document
        // whose first choice turns up later has to be told even though it rendered its second.
        NestVertex pointing = vertexAt(context.vertices(), node.parentPathId());
        List<Map<String, String>> alternatives = node.embed().hasAlternatives()
                ? node.embed().alternatives() : List.of(node.split().keyPairs());
        List<String> rowIdentity = node.embed().hasAlternatives()
                ? rowIdentityOrNone(node, context.tables()) : List.of();
        for (int i = 0; i < alternatives.size(); i++) {
            List<String> pathId = alternativePathId(node.pathId(), i);
            NestLookup lookup = new NestLookup(pathId, node.embed().from(),
                    lookupName(context.nodeId(), pathId), mapName(context.pipelineId(), context.nodeId(), pathId),
                    referenceIdentity(alternatives.get(i)), node.parentAlias(),
                    referenceFields(alternatives.get(i)), context.identities().get(node.parentPathId()),
                    node.parentPathId(), touchOrdinal(pointing, pathId),
                    node.embed().hasAlternatives(), rowIdentity);
            lookups.add(lookup);
            streams.add(new NestStream(node.embed().from(), pathId, 0, lookup.name(), node.arrayKey(),
                    node.relation(node.embed().hasAlternatives() ? alternatives.get(i) : node.embed().on())));
        }
    }

    private static NestStream gatheredStreamOf(String nodeId, Node node) {
        boolean leaf = node.children().isEmpty();
        int depth = node.pathId().size();
        String entry = leaf
                ? vertexName(nodeId, node.parentPathId())
                : vertexName(nodeId, node.pathId());
        return new NestStream(node.embed().from(), node.pathId(), leaf ? depth - 1 : depth,
                entry, node.arrayKey(), node.relation(node.embed().on()));
    }

    /**
     * Which inbound ordinal of the level doing the pointing carries word that {@code referenced} has been
     * edited. Read back off the edge the compiler already built rather than counted again here: an ordinal
     * worked out twice is an ordinal that can disagree with itself, and the disagreement would land the
     * word on some other edge's handling with nothing to say so.
     */
    private static int touchOrdinal(NestVertex pointing, List<String> referenced) {
        for (NestInbound edge : pointing.inbound()) {
            if (edge.carriesTouches() && edge.pathId().equals(referenced)) {
                return edge.ordinal();
            }
        }
        throw new IllegalStateException("no edge into the level above " + referenced
                + " carries word that it was edited");
    }

    /**
     * Where the {@code index}th way of matching a referenced embed keeps its rows. The first is the embed's
     * own path, so an embed with no alternatives keeps exactly the state it always had; each further one
     * takes a sibling segment no declared path can spell, since a declared path never holds a dollar sign
     * followed by these letters and a flat embed's segment is bracketed.
     */
    static List<String> alternativePathId(List<String> pathId, int index) {
        if (index == 0) {
            return pathId;
        }
        List<String> alternative = new ArrayList<>(pathId);
        alternative.set(alternative.size() - 1, pathId.getLast() + "$or" + index);
        return List.copyOf(alternative);
    }

    /**
     * What identifies one row of a referenced embed with alternatives, or nothing where nothing does. Asked
     * only so an alternative key edited on that row can be taken out from under the value it left while the
     * entry there is still that same row - so where there is no answer, the entry is compared whole instead
     * of refusing a tree that never needed one.
     */
    private static List<String> rowIdentityOrNone(Node node, Function<String, NestTable> tables) {
        if (node.embed().key() != null && !node.embed().key().isEmpty()) {
            return node.embed().key();
        }
        NestTable table = tables.apply(node.embed().from());
        return table == null ? List.of() : table.primaryKey();
    }

    /** The compiled vertex serving {@code pathId}. Every level a reference hangs off has one. */
    private static NestVertex vertexAt(List<NestVertex> vertices, List<String> pathId) {
        for (NestVertex vertex : vertices) {
            if (vertex.pathId().equals(pathId)) {
                return vertex;
            }
        }
        throw new IllegalStateException("no vertex was built for " + pathId);
    }

    /**
     * The columns identifying the row an embed points at, in the order its lookup key pairs wrote them.
     * Both sides of the reference build their key by walking that same order - the row being pointed at off
     * these columns, the level pointing at it off the ones they are mapped to - so neither side has to know
     * anything about the other's table for the two keys to match.
     */
    private static List<String> referenceIdentity(Map<String, String> keyPairs) {
        return List.copyOf(keyPairs.keySet());
    }

    /** The columns on the pointing level that hold the reference, in that same order. */
    private static List<String> referenceFields(Map<String, String> keyPairs) {
        return List.copyOf(keyPairs.values());
    }

    private static NestVertex vertexOf(String pipelineId, String nodeId, Node node, List<String> parentIdentity,
            Function<String, NestTable> tables) {
        return new NestVertex(node.pathId(), vertexName(nodeId, node.pathId()),
                mapName(pipelineId, nodeId, node.pathId()), node.partitionKey(),
                joinFields(node, parentIdentity),
                edgesOf(node.embed().from(), node.pathId(), node.arrayKey(), node.partitionKey(), node.children(),
                        Boolean.TRUE.equals(node.embed().trackKeyChanges()), tables));
    }

    /**
     * The edges into one vertex: its own rows first, then one per child embed. A leaf child arrives
     * directly, keyed by the join field it carries; a child with children of its own arrives cascading
     * from its own vertex, already stamped. The count is one plus the number of children - two only when
     * there happens to be exactly one child.
     */
    private static List<NestInbound> edgesOf(String ownAlias, List<String> ownPathId, List<String> ownElementKey,
            List<String> identity, List<Node> children, boolean ownTracksKeyChanges,
            Function<String, NestTable> tables) {
        List<NestInbound> edges = new ArrayList<>();
        edges.add(new NestInbound(0, ownAlias, ownPathId, identity, ownElementKey, ownTracksKeyChanges,
                tableBehind(ownAlias, ownTracksKeyChanges, tables)));
        for (Node child : children) {
            if (child.referenced()) {
                // A child the level points at does not arrive here. Its rows are not grouped under this
                // level - one of them can sit under thousands of levels at once - so there is no field
                // pairing to key an edge by, and routing the document to it would be routing it to every
                // holder of the same reference. It is read by key where the document is rendered.
                continue;
            }
            boolean tracked = Boolean.TRUE.equals(child.embed().trackKeyChanges());
            edges.add(child.children().isEmpty()
                    ? new NestInbound(edges.size(), child.embed().from(), child.pathId(),
                            joinFields(child, identity), child.arrayKey(), tracked,
                            tableBehind(child.embed().from(), tracked, tables))
                    : new NestInbound(edges.size(), null, child.pathId(), List.of(), List.of()));
        }
        // Appended after every edge above, never interleaved: an ordinal is how a processor tells one kind
        // of arrival from another, so inserting one would renumber the rest and silently point every later
        // edge at the wrong handling.
        //
        // Only the ones that arrive as rows of a source get a twin. A cascading edge carries changes another
        // vertex already routed, so where they were is already settled and there is nothing to re-key.
        for (NestInbound edge : List.copyOf(edges)) {
            if (edge.tracksKeyChanges()) {
                edges.add(NestInbound.departuresOf(edges.size(), edge));
            }
        }
        // Last of all, one per level this one points at: the edge it is told on that such a row has been
        // edited. It is the pointed-at row's only way back to a document - the row belongs to no document,
        // so a change to it routes itself nowhere - and it arrives from the vertex filing those rows rather
        // than from a source, which is why it is drawn separately from every edge above.
        for (Node child : children) {
            if (child.referenced()) {
                for (int i = 0; i < child.embed().alternatives().size(); i++) {
                    edges.add(NestInbound.touchesOf(edges.size(), child.embed().from(),
                            alternativePathId(child.pathId(), i), identity));
                }
            }
        }
        return edges;
    }

    /**
     * The source table an edge's alias stands for, resolved only where key changes are tracked. Looked up
     * for those alone because it is needed for one thing - saying which table has to start sending before
     * images - and because an alias that resolves to no table is tolerated elsewhere whenever the tree
     * declares what would otherwise be read off it.
     */
    private static String tableBehind(String alias, boolean tracked, Function<String, NestTable> tables) {
        if (!tracked) {
            return null;
        }
        NestTable table = tables.apply(alias);
        if (table == null) {
            throw new IllegalStateException("nest alias '" + alias + "' resolves to no table");
        }
        return table.name();
    }

    /**
     * The child-side fields carrying this embed's routing join key, ordered to match the fields its
     * parent is partitioned by, so a composite key reads off positionally on every edge alike.
     */
    private static List<String> joinFields(Node node, List<String> identity) {
        if (node.requiresMembership()) return List.copyOf(NestJoinSplit.orderedPairs(node.embed().on()).keySet());
        Map<String, String> keyPairs = node.split().keyPairs();
        List<String> fields = new ArrayList<>(identity.size());
        for (String parentField : identity) {
            for (Map.Entry<String, String> pair : keyPairs.entrySet()) {
                if (pair.getValue().equals(parentField)) {
                    fields.add(pair.getKey());
                    break;
                }
            }
        }
        return fields;
    }

    // ---- rollup fields ----------------------------------------------------------------------------

    /**
     * Checks and types every rollup field of the tree, deepest first, so a level's scope already carries the
     * fields its own children's rollups write on its elements. A rollup can read those - a total over line
     * totals - but nothing shallower, since it is computed before anything above it is.
     */
    private static void compileRollups(List<Node> deepestFirst, Function<String, NestTable> tables) {
        for (Node node : deepestFirst) {
            Map<String, RollupField> fields = node.embed().rollupFields();
            if (fields.isEmpty()) {
                continue;
            }
            RollupScope scope = scopeOf(node, tables);
            List<RollupSpec> specs = new ArrayList<>();
            fields.forEach((name, field) -> specs.add(RollupCompiler.compile(name, field, scope)));
            node.rollups(specs);
        }
    }

    /** One element of {@code node} as its rollup fields read it: columns, merged flat fields, references. */
    private static RollupScope scopeOf(Node node, Function<String, NestTable> tables) {
        NestTable table = tables.apply(node.embed().from());
        var element = new RollupScope.Element(table == null ? Map.of() : table.types());
        for (Node child : node.children()) {
            if (child.embed().path() != null || child.embed().as() == EmbedAs.FLAT) {
                element.addChild(child.embed(), scopeOf(child, tables), child.split().isReference());
            }
            for (RollupSpec spec : child.rollups()) element.addResult(spec.field(), spec.resultType());
        }
        return element.build();
    }

    /** Whether two dotted field paths claim the same place or one lies beneath the other. */
    static boolean pathsOverlap(String left, String right) {
        return NestTopologyRules.pathsOverlap(left, right);
    }

    /**
     * How many vertices of its own this tree compiles to, against the limit. A level the document points at
     * is counted alongside the levels that resolve one: it takes a vertex, and that vertex is not
     * cooperative either, so it costs a thread by exactly the same measure. Counting only the resolvers
     * would leave a tree pointing at forty tables paying for forty threads the limit never saw.
     */
    private static void checkVertexCount(List<Node> all, int limit) {
        int vertices = 0;
        for (Node node : all) {
            if (node.referenced()) {
                vertices += node.embed().alternatives().size();
            } else if (!node.children().isEmpty()) {
                vertices++;
            }
        }
        if (vertices > limit) {
            throw new TapstateException(NestError.RESOLVER_VERTEX_LIMIT_EXCEEDED,
                    Map.of("vertices", vertices, "limit", limit), null);
        }
    }

    /**
     * The shape the assembler renders documents into: which field each embed occupies and whether an
     * absent one shows as an empty array or not at all. It is a property of the declared tree and not of
     * the data, which is why it is settled here rather than remembered per document.
     */
    private static List<EmbedSlot> slotsOf(String pipelineId, String nodeId, List<Node> nodes) {
        List<EmbedSlot> slots = new ArrayList<>();
        for (Node node : nodes) {
            Embed embed = node.embed();
            List<NestJoinSplit.MatchPredicate> predicates = node.split().extraPredicates();
            if (node.referenced()) {
                Map<String, String> primaryReference = embed.hasAlternatives()
                        ? embed.on() : node.split().keyPairs();
                slots.add(new EmbedSlot(embed.treeSegment(), embed.path(), render(node.pathId()), embed.as(),
                        referenceFields(primaryReference),
                        mapName(pipelineId, nodeId, node.pathId()),
                        slotsOf(pipelineId, nodeId, node.children()), node.rollups(),
                        alternativeReferences(pipelineId, nodeId, node), predicates));
            } else {
                slots.add(new EmbedSlot(embed.treeSegment(), embed.path(), render(node.pathId()), embed.as(),
                        null, null, slotsOf(pipelineId, nodeId, node.children()), node.rollups(),
                        List.of(), predicates, relationDescription(node),
                        node.split().isReference() ? referenceFields(node.split().keyPairs()) : List.of()));
            }
        }
        return slots;
    }

    // Keep the historical embedPath parameter. Include only configured names, never row values.
    private static String relationDescription(Node node) {
        var embed = node.embed();
        var comparisons = new java.util.StringJoiner(", ", render(node.pathId()) + " (on ", ")");
        NestJoinSplit.orderedPairs(embed.on()).forEach((child, parent) ->
                comparisons.add(embed.from() + "." + child + " = " + node.parentAlias() + "." + parent));
        return comparisons.toString();
    }

    /** Where a referenced slot's further alternatives are read from, after its own reference. */
    private static List<EmbedSlot.Reference> alternativeReferences(String pipelineId, String nodeId, Node node) {
        List<Map<String, String>> alternatives = node.embed().alternatives();
        List<EmbedSlot.Reference> references = new ArrayList<>();
        for (int i = 1; i < alternatives.size(); i++) {
            references.add(new EmbedSlot.Reference(referenceFields(alternatives.get(i)),
                    mapName(pipelineId, nodeId, alternativePathId(node.pathId(), i))));
        }
        return references;
    }

    private static String vertexName(String nodeId, List<String> pathId) {
        return pathId.isEmpty() ? "nest:" + nodeId : "nest:" + nodeId + ":" + render(pathId);
    }

    /**
     * The name of the vertex that files away the rows one level points at. Suffixed rather than sharing the
     * name a resolver at that path would take: the two are different jobs over the same path, and a graph
     * refusing a duplicate name is the only thing that would say so.
     */
    private static String lookupName(String nodeId, List<String> pathId) {
        return vertexName(nodeId, pathId) + ":lookup";
    }

    private static String mapName(String pipelineId, String nodeId, List<String> pathId) {
        return NestMaps.NAMESPACE_PREFIX + pipelineId + "." + nodeId + "."
                + (pathId.isEmpty() ? ROOT_NAMESPACE : render(pathId));
    }

    /**
     * How a path is written wherever one is shown or named. Shared rather than rewritten per caller: a
     * vertex named one way and reported another reads as two different levels to whoever is looking.
     */
    static String render(List<String> pathId) {
        return pathId.isEmpty() ? ROOT_NAMESPACE : String.join(PATH_SEPARATOR, pathId);
    }

    private static List<Embed> childrenOf(List<Embed> embeds) {
        return embeds == null ? List.of() : embeds;
    }

    private static Node node(Embed embed, List<String> parentPathId, String parentAlias,
            Map<List<String>, NestTopologyRules.AnalyzedNode> analyzed) {
        List<String> pathId = new ArrayList<>(parentPathId);
        pathId.add(embed.treeSegment());
        List<String> immutablePath = List.copyOf(pathId);
        List<Node> children = new ArrayList<>();
        for (Embed child : childrenOf(embed.embed())) {
            children.add(node(child, immutablePath, embed.from(), analyzed));
        }
        NestTopologyRules.AnalyzedNode settled = Objects.requireNonNull(
                analyzed.get(immutablePath), "missing analyzed nest node for " + immutablePath);
        return new Node(embed, immutablePath, parentPathId, parentAlias,
                List.copyOf(children), settled);
    }

    /** Every node of the tree, deepest first, so a vertex is built after everything that cascades into it. */
    private static List<Node> flatten(List<Node> nodes) {
        List<Node> flat = new ArrayList<>();
        for (Node node : nodes) {
            flat.addAll(flatten(node.children()));
            flat.add(node);
        }
        return flat;
    }

    /** One embed placed in the tree: where it sits, what hangs off it, and what compiling settled for it. */
    private static final class Node {

        private final Embed embed;
        private final List<String> pathId;
        private final List<String> parentPathId;
        private final String parentAlias;
        private final List<Node> children;
        private final List<String> identity;
        private final List<String> arrayKey;
        private final boolean referenced;
        private final NestJoinSplit.SplitResult split;
        private List<RollupSpec> rollups = List.of();

        private Node(Embed embed, List<String> pathId, List<String> parentPathId, String parentAlias,
                List<Node> children, NestTopologyRules.AnalyzedNode analyzed) {
            this.embed = embed;
            this.pathId = pathId;
            this.parentPathId = parentPathId;
            this.parentAlias = parentAlias;
            this.children = children;
            this.identity = analyzed.identity();
            this.arrayKey = analyzed.arrayKey();
            this.referenced = analyzed.referenced() && children.isEmpty();
            this.split = analyzed.split();
        }

        private String parentAlias() {
            return parentAlias;
        }

        /** The rollup fields this embed writes on its parent, checked and typed; empty until compiled. */
        private List<RollupSpec> rollups() {
            return rollups;
        }

        private void rollups(List<RollupSpec> compiled) {
            this.rollups = List.copyOf(compiled);
        }

        /** Whether the level above points at this embed's rows, rather than its rows naming that level. */
        private boolean referenced() {
            return referenced;
        }

        private NestJoinSplit.SplitResult split() {
            return split;
        }

        private Embed embed() {
            return embed;
        }

        private List<String> pathId() {
            return pathId;
        }

        private List<String> parentPathId() {
            return parentPathId;
        }

        private List<Node> children() {
            return children;
        }

        private boolean requiresMembership() {
            return split.direction() == NestJoinSplit.Direction.MATCHED || (split.isReference() && !referenced);
        }

        private NestStream.Relation relation(Map<String, String> on) {
            return new NestStream.Relation(parentAlias, embed.hasAlternatives() ? on : NestJoinSplit.orderedPairs(on),
                    embed.as(), identity, Boolean.TRUE.equals(embed.trackKeyChanges()),
                    Boolean.TRUE.equals(embed.ignoreUpdates()), referenced, requiresMembership());
        }

        private List<String> partitionKey() {
            if (!identity.isEmpty() || children.isEmpty()) return identity;
            // A legacy element key is scoped by its incoming relation, never a global row identity.
            var scoped = new LinkedHashSet<>(split.childKeyFields());
            scoped.addAll(arrayKey);
            return List.copyOf(scoped);
        }

        private List<String> arrayKey() {
            return arrayKey;
        }
    }
}
