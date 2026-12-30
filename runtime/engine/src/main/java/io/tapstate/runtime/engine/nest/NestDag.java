package io.tapstate.runtime.engine.nest;

import com.hazelcast.function.FunctionEx;
import com.hazelcast.jet.datamodel.Tuple2;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Edge;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import com.hazelcast.jet.core.Vertex;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.LevelBounds;
import io.tapstate.runtime.engine.NodeWidth;
import io.tapstate.runtime.engine.PassthroughProcessor;
import io.tapstate.runtime.engine.ReplayFloor;
import io.tapstate.runtime.engine.ReplayFloorFactory;
import io.tapstate.runtime.engine.SettledPositions;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.ToIntFunction;

/**
 * Draws the vertices and edges one nest node compiles to. The shape was settled while compiling; this
 * only realises it, which is why nothing here decides anything about the tree.
 *
 * <p>Every edge into a vertex is partitioned by the same key and distributed, so the two kinds of thing
 * that meet on one key - the row that declares a mapping and the rows that ask about it - land on the
 * same member and the same partition without any vertex ever reaching across for state. The key is read
 * differently per edge: off a named field for rows arriving from a source, and off the routing key for
 * changes an upstream vertex already resolved.
 *
 * <p>Inbound ordinals are the compiled ones rather than the next free one, because the ordinal is how a
 * processor tells its own embed's rows from a child's. Where one alias resolves to several producers the
 * edge would have to fan in and the ordinal would stop being unique, so those are merged first and the
 * nest vertex still sees exactly one edge per stream.
 */
public final class NestDag {

    private NestDag() {
    }

    /** As below, for a nest that cannot run as a passthrough wider than one processor. */
    public static Vertex attach(DAG dag, NestTopology topology, String nodeId, String rootAlias,
            String outputStream, Function<String, List<Vertex>> upstream, NestBinding binding,
            ToIntFunction<Vertex> nextOutbound, NestFrontier frontier, NodeWidth width) {
        return attach(dag, topology, nodeId, rootAlias, outputStream, upstream, binding, nextOutbound, frontier,
                width, null);
    }

    /**
     * Builds the node into {@code dag} and returns the vertex the rest of the pipeline reads from. A
     * passthrough nest builds one identity vertex fed by the root stream: it assembles nothing, so it
     * takes no state, no map and no thread of its own.
     *
     * <p>Every vertex that keeps state runs as {@code width} says - one processor for the cluster, or the same
     * number on every member - and so does every edge into one of them. The width is the node's, worked out for
     * the run like any other node's; nothing here takes the engine's own answer, which is the member's core
     * count, the budget for work that computes rather than for vertices that each hold a thread of their own
     * waiting on a state map.
     *
     * <p>A passthrough's one vertex runs as {@code width} says too, and takes its input in the node's batches:
     * where it runs on every member, each row goes by {@code passthroughKey}, the key the rows reaching it carry,
     * so one row's changes still meet on one processor in the order they were read.
     */
    public static Vertex attach(DAG dag, NestTopology topology, String nodeId, String rootAlias,
            String outputStream, Function<String, List<Vertex>> upstream, NestBinding binding,
            ToIntFunction<Vertex> nextOutbound, NestFrontier frontier, NodeWidth width,
            FunctionEx<Object, Object> passthroughKey) {
        if (topology.isPassthrough()) {
            if (width.isNative() && passthroughKey == null) {
                throw new IllegalStateException("passthrough nest '" + nodeId
                        + "' runs on every member but was given no key to route its rows by");
            }
            List<Vertex> sources = upstream.apply(rootAlias);
            ChainAxes axes = frontier == null ? null : frontier.axes();
            Map<Integer, List<String>> chains = frontier == null ? null
                    : chainsByProducer(frontier, rootAlias, sources.size());
            Vertex passthrough = width.sized(dag.newVertex(nodeId,
                    width.metaSupplier(nodeId, PassthroughProcessor.processors(axes, chains), axes, chains)));
            width.measured();
            int ordinal = 0;
            for (Vertex source : sources) {
                draw(dag, source, passthrough, ordinal++, passthroughKey, nextOutbound, width);
            }
            return passthrough;
        }

        // The single-parent processors cannot route an association tuple as a document identity.
        if (topology.requiresMembership()) {
            return attachMembership(dag, topology, nodeId, outputStream, upstream, binding, nextOutbound, frontier, width);
        }
        var replicas = replicaLookups(topology, binding);
        int lanes = replicas.snapshotWidth(topology.assembler().name());
        Vertex preparation = lanes == 0 ? null : snapshotStage(dag, topology, rootAlias, upstream,
                binding.settings(), replicas, lanes, nextOutbound, width);
        Function<String, List<Vertex>> assemblyInputs = alias -> preparation != null && rootAlias.equals(alias)
                ? List.of(preparation) : upstream.apply(alias);
        Map<List<String>, Vertex> built = new LinkedHashMap<>();
        Map<List<String>, List<String>> carried = new LinkedHashMap<>();
        Vertex assembler = null;
        for (NestVertex spec : topology.vertices()) {
            Map<Integer, List<String>> chains = chainsInto(spec, carried, frontier);
            Vertex vertex = width.sized(dag.newVertex(spec.name(), width.metaSupplier(spec.name(),
                    processorsFor(spec, topology, binding, nodeId, outputStream, frontier, chains),
                    frontier == null ? null : frontier.axes(), chains)));
            if (spec.isAssembler()) {
                width.measured();
                binding.compiledPlan().map(plan -> plan.steps().get(outputStream))
                        .ifPresent(plan -> plan.stages().forEach(stage -> width.measured(stage.node())));
            }
            width.buffer(vertex, stagingBound(spec, topology, binding.settings()));
            built.put(spec.pathId(), vertex);
            for (NestInbound edge : spec.inbound()) {
                if (spec.isAssembler() && edge.pathId().isEmpty() && edge.tracksKeyChanges()) {
                    if (!edge.carriesDepartures()) {
                        NestInbound departure = spec.inbound().stream()
                                .filter(other -> other.pathId().isEmpty() && other.carriesDepartures())
                                .findFirst().orElseThrow();
                        connectRoot(dag, vertex, edge, departure, assemblyInputs, nextOutbound, frontier, width,
                                spec, binding.settings(), binding.clock());
                    }
                } else {
                    connect(dag, vertex, edge, built, assemblyInputs, nextOutbound, frontier, width, spec.mapName());
                }
            }
            if (!spec.isAssembler() && binding.stores().hasReleaseRecovery()) {
                String name = spec.name() + ":recovery";
                Vertex recovery = dag.newVertex(name, ProcessorMetaSupplier.forceTotalParallelismOne(
                        new NestRecoverySupplier(spec, binding.stores()), name));
                var recoveryWidth = NodeWidth.totalOne(width.node(), null).drawingInto(width.drawn());
                recoveryWidth.sized(recovery);
                recoveryWidth.buffer(recovery, new io.tapstate.runtime.engine.VertexBufferBound(
                        3L * io.tapstate.spi.store.NestReleaseStore.MAX_PAGE_KEYS + 1, 0, true));
                // This source is independent and finite. Its completion precedes data and watermarks,
                // so a new frontier cannot claim coverage before cold handoffs have been offered.
                dag.edge(width.into(Edge.from(recovery).to(vertex, spec.inbound().size()).priority(-1),
                        vertex.getName(), (Object item) -> ((NestReleaseRecovery.Wake) item).key()));
            }
            assembler = vertex;
        }
        if (preparation != null) {
            for (var spec : topology.resolvers()) {
                int input = spec.inbound().size() + (binding.stores().hasReleaseRecovery() ? 1 : 0);
                register(dag, preparation, built.get(spec.pathId()), input, nextOutbound, width);
            }
        }
        // Drawn after the assembler and never mistaken for it: a lookup takes no part in assembly, and the
        // vertex the rest of the pipeline reads from is the one that renders documents.
        // Alternatives receive the same source event. Only its final declared path can settle it.
        var lastLookup = new LinkedHashMap<String, NestLookup>();
        for (var lookup : topology.lookups()) lastLookup.put(lookup.alias(), lookup);
        for (NestLookup lookup : topology.lookups()) {
            attachLookup(dag, lookup, built, upstream, binding, nextOutbound, frontier, width,
                    replicas, preparation, lastLookup.get(lookup.alias()) == lookup);
        }
        if (preparation != null) {
            // Prepared rows may contain an entire root. Bound transport separately from source rows.
            for (var edge : dag.getOutboundEdges(preparation.getName())) {
                edge.setConfig(new com.hazelcast.jet.config.EdgeConfig().setQueueSize(edge.getSourceOrdinal() == 0 ? 2 : 64));
            }
        }
        return assembler;
    }

    /** A single writer orders cross-key changes. Document delivery remains partitioned by the full root key. */
    private static Vertex attachMembership(DAG dag, NestTopology topology, String nodeId, String outputStream,
            Function<String, List<Vertex>> upstream, NestBinding binding, ToIntFunction<Vertex> nextOutbound,
            NestFrontier frontier, NodeWidth width) {
        var root = topology.assembler();
        var sources = new ArrayList<Vertex>();
        var inputs = new LinkedHashMap<Integer, String>();
        var chains = new LinkedHashMap<Integer, List<String>>();
        var carried = new LinkedHashSet<String>();
        for (var alias : topology.streams().stream().map(NestStream::alias).distinct().toList()) {
            var vertices = upstream.apply(alias);
            if (vertices.isEmpty()) throw new IllegalStateException("missing Nest input " + alias);
            var producers = frontier == null ? null : chainsByProducer(frontier, alias, vertices.size());
            for (int i = 0; i < vertices.size(); i++) {
                int ordinal = sources.size();
                if (producers != null) {
                    chains.put(ordinal, producers.get(i));
                    carried.addAll(producers.get(i));
                }
                inputs.put(ordinal, alias);
                sources.add(vertices.get(i));
            }
        }
        var axes = frontier == null ? null : frontier.axes();
        var settings = binding.settings();
        var stores = binding.stores();
        var replicas = binding.replicaLookups();
        var deleteFloor = binding.replayFloor();
        var deleteClock = binding.clock();
        String name = root.name() + ":membership";
        var single = NodeWidth.totalOne(width.node(), null).drawingInto(width.drawn());
        var owner = single.sized(dag.newVertex(name, single.metaSupplier(name, ProcessorSupplier.of(
                () -> new NestMembershipProcessor(topology, settings, stores, inputs, axes, chains).withReplicas(replicas)
                        .withDeleteRecovery(deleteFloor, deleteClock)), axes, chains)));
        single.buffer(owner, new io.tapstate.runtime.engine.VertexBufferBound(
                Math.addExact(settings.pendingAllowedIn(root.mapName()), settings.elementsAllowedIn(root.mapName()))
                        + (long) NestReferencePages.ROWS * (NestReferencePages.READ_WIDTH + topology.streams().size()), 1, true));
        for (int i = 0; i < sources.size(); i++) gather(dag, sources.get(i), owner, i, nextOutbound);
        var incoming = Map.of(0, List.copyOf(carried));
        var processor = new NestVertexSupplier(root, topology, stores, binding.deadLetter(), nodeId,
                outputStream, axes, incoming, binding.replayFloor(), settings, binding.clock(),
                sendPolicy(root, topology, settings), topology.lookups(), binding.settleMissingReferencesOnComplete(),
                lookupSnapshots(topology, binding, frontier), replicas,
                binding.compiledPlan().map(plan -> plan.steps().get(outputStream)).orElse(null));
        var assembler = width.sized(dag.newVertex(root.name(), width.metaSupplier(root.name(), processor, axes, incoming)));
        width.measured();
        binding.compiledPlan().map(plan -> plan.steps().get(outputStream))
                .ifPresent(plan -> plan.stages().forEach(stage -> width.measured(stage.node())));
        width.buffer(assembler, stagingBound(root, topology, settings));
        if (root.inbound().getFirst().tracksKeyChanges()) {
            var clock = binding.clock();
            String dispatcher = root.name() + ":root-owners";
            var moves = dag.newVertex(dispatcher, single.metaSupplier(dispatcher,
                    ProcessorSupplier.of(() -> new RootMoveDispatcher(root, settings, clock, axes, incoming)),
                    axes, incoming));
            dag.edge(Edge.from(owner).to(moves).distributed().allToOne(dispatcher)
                    .setConfig(new com.hazelcast.jet.config.EdgeConfig().setQueueSize(2)));
            owner = moves;
        }
        routeOwners(dag, owner, assembler, 0, item -> item instanceof Tuple2<?, ?> pair
                && pair.f1() instanceof NestMembership.Update update ? update.key() : SETTLED_POSITIONS_LANE, width);
        dag.getOutboundEdges(owner.getName()).getFirst().setConfig(new com.hazelcast.jet.config.EdgeConfig().setQueueSize(2));
        return assembler;
    }

    private static Vertex snapshotStage(DAG dag, NestTopology topology, String rootAlias,
            Function<String, List<Vertex>> upstream, NestSettings settings, NestBinding.ReplicaLookups replicas,
            int lanes, ToIntFunction<Vertex> nextOutbound, NodeWidth width) {
        var root = topology.assembler();
        var source = upstream.apply(rootAlias);
        if (source.size() != 1) throw new IllegalStateException("prepared Nest needs a single root input");
        String name = root.name() + ":snapshot-lookup";
        long timeout = settings.migrationProtectionIn(root.mapName());
        boolean singleOwner = !width.isNative() || width.local() == 1 && width.plannedMembers() == 1;
        boolean tracked = root.inbound().stream()
                .anyMatch(edge -> edge.pathId().isEmpty() && edge.tracksKeyChanges());
        boolean groupReads = width.batch() == null && !tracked;
        // A rename can cross partitions. The dispatcher can order it only after the earlier
        // insert has completed discovery, so keep one ordered input across the cluster.
        var independent = tracked ? NodeWidth.totalOne(width.node(), null).drawingInto(width.drawn())
                : new NodeWidth(width.node(), lanes, width.plannedMembers(), null, width.drawn());
        var stage = independent.sized(dag.newVertex(name, independent.metaSupplier(name,
                ProcessorSupplier.of(() -> new NestSnapshotProcessor(topology, replicas, timeout, groupReads, singleOwner)))));
        independent.buffer(stage, new io.tapstate.runtime.engine.VertexBufferBound(
                Math.multiplyExact(3L, settings.elementsAllowedIn(root.mapName())), 1, true));
        draw(dag, source.getFirst(), stage, 0, fieldKey(root.partitionKey(), root.mapName(), false),
                nextOutbound, independent);
        return stage;
    }

    private static void register(DAG dag, Vertex source, Vertex owner, int input, ToIntFunction<Vertex> nextOutbound,
            NodeWidth width) {
        draw(dag, source, owner, input, item -> ((NestSnapshotProcessor.Delivery) item).registration().key(),
                nextOutbound, width);
    }

    private static NestBinding.ReplicaLookups replicaLookups(NestTopology topology, NestBinding binding) {
        return topology.foldingAllowed() ? binding.replicaLookups() : NestBinding.ReplicaLookups.NONE;
    }

    private static io.tapstate.runtime.engine.VertexBufferBound stagingBound(NestVertex vertex,
            NestTopology topology, NestSettings settings) {
        String map = vertex.mapName();
        long parked = settings.parkingAllowedIn(map);
        if (!vertex.isAssembler()) {
            // Read, emitted and parking copies of pending rows; parked read, output, merge work and result.
            long fixed = Math.addExact(Math.multiplyExact(3, settings.pendingAllowedIn(map)), Math.multiplyExact(4, parked));
            return new io.tapstate.runtime.engine.VertexBufferBound(Math.addExact(fixed, DrainFolding.MAX_KEYS_HELD + 2L), 0, true);
        }
        long elements = settings.elementsAllowedIn(map);
        long references = Math.multiplyExact(DrainFolding.MAX_KEYS_HELD,
                Math.multiplyExact(Math.addExact(elements, 1), referenceSlots(topology.slots())));
        long migrationChunk = Math.min(settings.migrationBatchIn(map), parked);
        // The folded roots and output documents are bounded independently. Migration retains two
        // copies of each parked read and one bounded chunk in both working and published form.
        long fixed = Math.addExact(references, Math.addExact(Math.multiplyExact(2, parked), Math.multiplyExact(2, migrationChunk)));
        return new io.tapstate.runtime.engine.VertexBufferBound(Math.addExact(fixed, 2L * DrainFolding.MAX_KEYS_HELD + 2), 0, true);
    }

    private static long referenceSlots(List<EmbedSlot> slots) {
        long count = 0;
        for (var slot : slots) count = Math.addExact(count, slot.isReference() ? 1 : referenceSlots(slot.children()));
        return count;
    }

    /**
     * Draws the vertex that files away the rows one level points at, fed by that level's own stream and
     * partitioned by what identifies those rows. Partitioning by the same key the entries are filed under
     * is what makes one member the only writer of each of them, which is the premise the read from the
     * assembler rests on.
     *
     * <p>One outbound edge, back into the level doing the pointing. A row arriving here reaches no document
     * by arriving - which documents refer to it is not something the row says - so what leaves is worked out
     * from what was recorded about who points where, and is addressed by the pointing row's own identity so
     * it climbs to the document exactly as that row would. That is also the only edge over which the
     * pointed-at stream's chain reaches a document at all, which is what lets a bound on it ever be worked
     * out. It closes no cycle: everything that arrives here comes from a source, never from the assembler.
     *
     * <p>Two edges in, from two different streams. The rows themselves arrive on the first; the second
     * carries the rows of the level doing the pointing, delivered a second time and keyed by the row they
     * name rather than by their own identity, so that each of them is recorded here against what it points
     * at. <b>That second delivery leaves from the same source vertex the assembly one does.</b> Having the
     * vertex that assembles documents register them instead is the obvious reading and the one that cannot
     * be built: the changes to a pointed-at row have to reach that vertex, so an edge back into this one
     * closes a cycle, and Jet refuses the whole job at submission rather than the edge at drawing.
     */
    private static void attachLookup(DAG dag, NestLookup lookup, Map<List<String>, Vertex> built,
            Function<String, List<Vertex>> upstream, NestBinding binding,
            ToIntFunction<Vertex> nextOutbound, NestFrontier frontier, NodeWidth width,
            NestBinding.ReplicaLookups replicas, Vertex preparation, boolean finalPath) {
        List<Vertex> sources = upstream.apply(lookup.alias());
        if (sources == null || sources.isEmpty()) {
            throw new IllegalStateException("nest alias '" + lookup.alias() + "' resolved to no vertex");
        }
        Map<Integer, List<String>> chains = chainsIntoLookup(lookup, frontier);
        Vertex vertex = width.sized(dag.newVertex(lookup.name(), width.metaSupplier(lookup.name(),
                new NestLookupSupplier(lookup, binding.stores(),
                        binding.settings().referrersAllowedIn(lookup.mapName()),
                        frontier == null ? null : frontier.axes(), chains, replicas, finalPath,
                        preparation != null && lookup.referrerPathId().isEmpty()),
                frontier == null ? null : frontier.axes(), chains)));
        width.buffer(vertex, new io.tapstate.runtime.engine.VertexBufferBound(
                Math.max(DrainFolding.MAX_KEYS_HELD, (long) NestReferencePages.READ_WIDTH * NestReferencePages.ROWS)
                        + LookupProcessor.ROW_BATCH_LIMIT + 3L, 1, true));
        Vertex source = sources.size() == 1
                ? sources.get(0)
                : gatheredInto(dag, vertex, lookup.alias(), sources, nextOutbound, frontier);
        connectRowOwners(dag, vertex, source, lookup.partitionKey(), lookup.mapName(), LookupProcessor.ROWS,
                ":row-owners", lookup.alternative(), nextOutbound, width);

        List<Vertex> referrers = upstream.apply(lookup.referrerAlias());
        if (referrers == null || referrers.isEmpty()) {
            throw new IllegalStateException(
                    "nest alias '" + lookup.referrerAlias() + "' resolved to no vertex");
        }
        Vertex referrer = referrers.size() == 1
                ? referrers.get(0)
                : gatheredInto(dag, vertex, lookup.referrerAlias(), referrers, nextOutbound, frontier);
        draw(dag, referrer, vertex, LookupProcessor.REGISTRATIONS,
                fieldKey(lookup.referenceFields(), lookup.mapName(), lookup.alternative()), nextOutbound, width);
        // The same rows a second time, keyed by what they pointed at before, so a row that now names
        // something else lands where the entry recording the old one is held. Drawn for every referenced
        // embed rather than only where structural key changes are followed: that switch is about a
        // different key entirely - a tree that never re-parents anything still re-points - and hanging
        // this on it threw away an earlier row the source had already sent. A row carrying none is keyed
        // by what it carries, which lands it beside its twin, and is refused there rather than passed over.
        draw(dag, referrer, vertex, LookupProcessor.DEPARTED_REGISTRATIONS,
                leavingKey(lookup.referenceFields(), lookup.mapName(), lookup.alternative()), nextOutbound, width);
        if (preparation != null) register(dag, preparation, vertex, LookupProcessor.SNAPSHOT, nextOutbound, width);
        Vertex pointing = built.get(lookup.referrerPathId());
        if (pointing == null) {
            throw new IllegalStateException("nothing was built for the level pointing at "
                    + lookup.pathId() + ", so word of an edit has nowhere to go");
        }
        draw(dag, vertex, pointing, lookup.touchOrdinal(), routedKey(), nextOutbound, width);
    }

    /**
     * Which chains arrive on each edge into a lookup vertex. Only the rows' own edge is named: what it is
     * allowed to promise is about the stream it files, and the stream pointing at it is spoken for on the
     * path that stream takes to its own document. A vertex told to promise about both would be answering
     * twice for the second, into a level compiled to hear that answer once.
     */
    private static Map<Integer, List<String>> chainsIntoLookup(NestLookup lookup, NestFrontier frontier) {
        return frontier == null ? null
                : Map.of(LookupProcessor.ROWS, frontier.chainsOfAlias(lookup.alias()));
    }

    /** One passthrough gathering several producers of an alias, so the vertex below sees a single edge. */
    private static Vertex gatheredInto(DAG dag, Vertex destination, String alias, List<Vertex> sources,
            ToIntFunction<Vertex> nextOutbound, NestFrontier frontier) {
        String name = destination.getName() + ":" + alias;
        Vertex merge = dag.newVertex(name, gathering(name, frontier, alias, sources.size()));
        int ordinal = 0;
        for (Vertex source : sources) {
            gather(dag, source, merge, ordinal++, nextOutbound);
        }
        return merge;
    }

    /**
     * Which chains arrive on each of {@code spec}'s inbound ordinals, and - recorded into {@code carried} -
     * which reach the vertex at all. An edge from a source carries whatever its alias reads; a cascading
     * edge carries everything its whole subtree does, which is why a vertex can only be worked out after
     * the ones feeding it and why the compiled order matters here as much as it does for drawing edges.
     *
     * <p>This is what a level waits on before it promises anything about a chain. It is taken from the
     * compiled tree rather than from what arrives, because an edge that has not spoken yet and one that
     * never carries the chain are indistinguishable at runtime, and treating the first as the second
     * promises changes that are still in flight.
     */
    private static Map<Integer, List<String>> chainsInto(NestVertex spec,
            Map<List<String>, List<String>> carried, NestFrontier frontier) {
        if (frontier == null) {
            return null;
        }
        Map<Integer, List<String>> byOrdinal = new LinkedHashMap<>();
        Set<String> reaching = new LinkedHashSet<>();
        for (NestInbound edge : spec.inbound()) {
            List<String> chains = edge.isCascade()
                    ? carried.get(edge.pathId())
                    : frontier.chainsOfAlias(edge.alias());
            if (chains == null) {
                throw new IllegalStateException("cascade into " + spec.name() + " knows no chain for "
                        + edge.pathId() + "; it is being wired before the vertex that feeds it");
            }
            byOrdinal.put(edge.ordinal(), chains);
            reaching.addAll(chains);
        }
        carried.put(spec.pathId(), List.copyOf(reaching));
        return byOrdinal;
    }

    private static void connectRoot(DAG dag, Vertex destination, NestInbound rows, NestInbound departures,
            Function<String, List<Vertex>> upstream, ToIntFunction<Vertex> nextOutbound,
            NestFrontier frontier, NodeWidth width, NestVertex spec, NestSettings settings, NestClock clock) {
        List<Vertex> sources = upstream.apply(rows.alias());
        if (sources == null || sources.isEmpty()) {
            throw new IllegalStateException("nest alias '" + rows.alias() + "' resolved to no vertex");
        }
        Vertex source = sources.size() == 1 ? sources.get(0)
                : merged(dag, destination, rows, sources, nextOutbound, frontier);
        String ownerName = destination.getName() + ":root-owners";
        ChainAxes axes = frontier == null ? null : frontier.axes();
        Map<Integer, List<String>> chains = frontier == null ? null : Map.of(0, frontier.chainsOfAlias(rows.alias()));
        var single = NodeWidth.totalOne(ownerName, null);
        Vertex owners = dag.newVertex(ownerName, single.metaSupplier(ownerName,
                ProcessorSupplier.of(() -> new RootMoveDispatcher(spec, settings, clock, axes, chains)), axes, chains));
        dag.edge(Edge.from(source, nextOutbound.applyAsInt(source)).to(owners).distributed().allToOne(ownerName));
        routeOwners(dag, owners, destination, rows.ordinal(), fieldKey(rows.keyFields(), spec.mapName(), false), width);
        // Retain the logical control input and its frontier coverage. Data uses only output zero.
        dag.edge(width.into(Edge.from(owners, 1).to(destination, departures.ordinal()),
                destination.getName(), (Object item) -> SETTLED_POSITIONS_LANE));
    }

    private static Vertex connectRowOwners(DAG dag, Vertex destination, Vertex source, List<String> keyFields,
            String namespace, int ordinal, String suffix, boolean skipIncomplete,
            ToIntFunction<Vertex> nextOutbound, NodeWidth width) {
        Vertex owners = dag.newVertex(destination.getName() + suffix,
                ProcessorMetaSupplier.of(source.getMetaSupplier().preferredLocalParallelism(),
                        () -> new NestRowOwners(keyFields, namespace)))
                .localParallelism(source.getLocalParallelism());
        dag.edge(Edge.from(source, nextOutbound.applyAsInt(source)).to(owners).isolated());
        routeOwners(dag, owners, destination, ordinal, fieldKey(keyFields, namespace, skipIncomplete), width);
        return owners;
    }

    private static void routeOwners(DAG dag, Vertex owners, Vertex destination, int ordinal,
            FunctionEx<Object, Object> arrivalKey, NodeWidth width) {
        FunctionEx<Object, Object> key = wrapped -> {
            Object item = RootMoveAcks.payload(wrapped);
            if (item instanceof Tuple2<?, ?> departure && !(departure.f1() instanceof NestSnapshotProcessor.Tree)
                    && !(departure.f1() instanceof NestMembership.Update)) {
                return departure.f0();
            }
            return arrivalKey.apply(item);
        };
        dag.edge(width.into(Edge.from(owners, 0).to(destination, ordinal), destination.getName(), key));
    }

    private static void connect(DAG dag, Vertex destination, NestInbound edge, Map<List<String>, Vertex> built,
            Function<String, List<Vertex>> upstream, ToIntFunction<Vertex> nextOutbound,
            NestFrontier frontier, NodeWidth width, String namespace) {
        if (edge.carriesTouches()) {
            // Drawn with the vertex that sends it, which does not exist yet: lookups are built after every
            // assembly vertex, so that the vertex a word of an edit lands on is already there to draw to.
            return;
        }
        if (edge.isCascade()) {
            Vertex source = built.get(edge.pathId());
            if (source == null) {
                throw new IllegalStateException("cascade into " + destination.getName()
                        + " has no vertex for " + edge.pathId());
            }
            draw(dag, source, destination, edge.ordinal(), routedKey(), nextOutbound, width);
            return;
        }
        List<Vertex> sources = upstream.apply(edge.alias());
        if (sources == null || sources.isEmpty()) {
            throw new IllegalStateException("nest alias '" + edge.alias() + "' resolved to no vertex");
        }
        Vertex source = sources.size() == 1
                ? sources.get(0)
                : merged(dag, destination, edge, sources, nextOutbound, frontier);
        draw(dag, source, destination, edge.ordinal(),
                edge.carriesDepartures() ? leavingKey(edge.keyFields(), namespace, false)
                        : fieldKey(edge.keyFields(), namespace, false),
                nextOutbound, width);
    }

    /**
     * One passthrough that gathers several producers of one stream, so the nest vertex still sees a
     * single edge on the ordinal the compiler gave that stream.
     */
    private static Vertex merged(DAG dag, Vertex destination, NestInbound edge, List<Vertex> sources,
            ToIntFunction<Vertex> nextOutbound, NestFrontier frontier) {
        String name = destination.getName() + ":" + edge.alias();
        Vertex merge = dag.newVertex(name, gathering(name, frontier, edge.alias(), sources.size()));
        int ordinal = 0;
        for (Vertex source : sources) {
            gather(dag, source, merge, ordinal++, nextOutbound);
        }
        return merge;
    }

    /**
     * The vertex that gathers the {@code producers} of {@code alias} into one stream. It is where the
     * alias's several producers stop being several, and the only place that knows which chain arrives on
     * which of its edges - the level above it sees one edge and could never tell them apart.
     *
     * <p>A producer count that disagrees with the chains known for the alias means the graph is being
     * drawn from one reading and its frontier from another; the edges would then be told about chains
     * that arrive elsewhere, so it tears down rather than compiling a promise nobody can keep.
     */
    private static ProcessorMetaSupplier gathering(String vertexName, NestFrontier frontier, String alias,
            int producers) {
        if (frontier == null) {
            return PassthroughProcessor.metaSupplier(vertexName);
        }
        return PassthroughProcessor.metaSupplier(vertexName, frontier.axes(),
                chainsByProducer(frontier, alias, producers));
    }

    /** The chains each of {@code alias}'s producers carries, by the ordinal its edge arrives on. */
    private static Map<Integer, List<String>> chainsByProducer(NestFrontier frontier, String alias, int producers) {
        List<List<String>> chains = frontier.chainsOfAliasByProducer().apply(alias);
        if (chains.size() != producers) {
            throw new IllegalStateException("alias '" + alias + "' is wired from " + producers
                    + " producers but its chains are known for " + chains.size());
        }
        Map<Integer, List<String>> byOrdinal = new LinkedHashMap<>();
        for (int ordinal = 0; ordinal < chains.size(); ordinal++) {
            byOrdinal.put(ordinal, chains.get(ordinal));
        }
        return byOrdinal;
    }

    /**
     * Draws one edge into a gathering vertex, routed to the single processor that vertex runs.
     *
     * <p>A gathering is pinned to total parallelism one - it exists so the level below it sees one edge
     * per stream, and a second lane would put that stream back into several. The pin places the one
     * processor on the member owning the vertex's name and leaves every other member running a stand-in
     * that refuses input, so an edge handing items to whatever is local delivers everything produced
     * elsewhere to that stand-in and the job dies on the first such event. Unlike the edges into an
     * assembly vertex, which are partitioned by the key that decides where the state sits, there is no
     * key to spread by here: one processor is the point.
     */
    private static void gather(DAG dag, Vertex source, Vertex destination, int ordinal,
            ToIntFunction<Vertex> nextOutbound) {
        dag.edge(Edge.from(source, nextOutbound.applyAsInt(source)).to(destination, ordinal)
                .distributed().allToOne(destination.getName()));
    }

    /**
     * Draws one edge into a vertex that keeps state: routed by {@code key}, the key the state it is about to
     * change is filed under, where the node runs on every member; to its one processor where it runs one.
     */
    private static void draw(DAG dag, Vertex source, Vertex destination, int ordinal,
            FunctionEx<Object, Object> key, ToIntFunction<Vertex> nextOutbound, NodeWidth width) {
        dag.edge(width.into(Edge.from(source, nextOutbound.applyAsInt(source)).to(destination, ordinal),
                destination.getName(), key));
    }

    private static final class NestRecoverySupplier implements ProcessorSupplier {
        private static final long serialVersionUID = 1L;
        private final NestVertex vertex;
        private final NestBinding.NestStores stores;
        private transient NestBinding.NestStores bound;
        private NestRecoverySupplier(NestVertex vertex, NestBinding.NestStores stores) {
            this.vertex = vertex; this.stores = stores;
        }
        @Override public void init(Context context) { bound = stores.bind(context.hazelcastInstance()); }
        @Override public Collection<? extends Processor> get(int count) {
            if (count != 1) throw new IllegalStateException("a recovery input has one producer");
            return List.of(new NestReleaseRecovery(after -> bound.pendingReleaseKeys(vertex, after)));
        }
    }

    private static NestSendPolicy sendPolicy(NestVertex spec, NestTopology topology, NestSettings settings) {
        // The window is named per namespace in the settings, which is where everything a deployment sets
        // about a nest is named. A zero window must send every change, including
        // changes arriving in the same drain.
        long windowMillis = settings.sendWindowIn(spec.mapName());
        return topology.foldingAllowed() && windowMillis > 0
                ? NestSendPolicy.within(windowMillis)
                : NestSendPolicy.everyChange();
    }

    private static ProcessorSupplier processorsFor(NestVertex spec, NestTopology topology,
            NestBinding binding, String nodeId, String outputStream, NestFrontier frontier,
            Map<Integer, List<String>> chainsByOrdinal) {
        NestBinding.NestStores stores = binding.stores();
        NestDeadLetter deadLetter = binding.deadLetter();
        ChainAxes axes = frontier == null ? null : frontier.axes();
        return new NestVertexSupplier(spec, topology, stores, deadLetter, nodeId, outputStream,
                axes, chainsByOrdinal, binding.replayFloor(), binding.settings(), binding.clock(),
                sendPolicy(spec, topology, binding.settings()),
                topology.lookups(), binding.settleMissingReferencesOnComplete(),
                lookupSnapshots(topology, binding, frontier), replicaLookups(topology, binding),
                binding.compiledPlan().map(plan -> plan.steps().get(outputStream)).orElse(null));
    }

    private static Map<String, LookupSnapshot> lookupSnapshots(
            NestTopology topology, NestBinding binding, NestFrontier frontier) {
        Map<String, LookupSnapshot> snapshots = new LinkedHashMap<>();
        if (frontier == null || binding.snapshotEpochs().isEmpty()) {
            return snapshots;
        }
        for (NestLookup lookup : topology.lookups()) {
            List<String> chains = frontier.chainsOfAlias(lookup.alias());
            if (chains.isEmpty() || !binding.snapshotEpochs().keySet().containsAll(chains)) {
                continue;
            }
            Map<String, Long> epochs = new LinkedHashMap<>();
            chains.forEach(chain -> epochs.put(chain, binding.snapshotEpochs().get(chain)));
            int ordinal = topology.requiresMembership() ? 0 : lookup.referrerPathId().isEmpty() ? lookup.touchOrdinal()
                    : topology.assembler().inboundFor(List.of(lookup.referrerPathId().getFirst())).ordinal();
            snapshots.put(lookup.mapName(), new LookupSnapshot(ordinal, epochs));
        }
        return snapshots;
    }

    /**
     * Supplies the processors of one lookup vertex. Separate from the one that supplies assembly vertices
     * because it needs none of what that one binds: no replay floor, no dead letter, no parking, no clock -
     * a row is filed under its key and that is the whole of it.
     */
    private static final class NestLookupSupplier implements ProcessorSupplier {

        private static final long serialVersionUID = 1L;

        private final NestLookup lookup;
        private final boolean finalPath;
        private final NestBinding.NestStores stores;

        /**
         * How many rows may point at one of these. Carried as the one number rather than as the settings it
         * was read out of: what is decided where the job is assembled has to travel to the member that
         * enforces it, and this vertex wants nothing else from them.
         */
        private final long referrersAllowed;

        private final ChainAxes axes;
        private final Map<Integer, List<String>> chainsByOrdinal;
        private final NestBinding.ReplicaLookups replicas;
        private final boolean preparedRoot;
        private transient NestBinding.ReplicaLookup replica;
        private transient NestBinding.NestStores bound;

        private NestLookupSupplier(NestLookup lookup, NestBinding.NestStores stores, long referrersAllowed,
                ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal, NestBinding.ReplicaLookups replicas,
                boolean finalPath, boolean preparedRoot) {
            this.finalPath = finalPath;
            this.lookup = lookup;
            this.replicas = replicas;
            this.preparedRoot = preparedRoot;
            this.stores = stores;
            this.referrersAllowed = referrersAllowed;
            this.axes = axes;
            this.chainsByOrdinal = chainsByOrdinal;
        }

        @Override
        public void init(Context context) {
            bound = stores.bind(context.hazelcastInstance(), JetNestStateGauge::new);
            replica = replicas.bind(context.hazelcastInstance(), lookup);
        }

        @Override
        public Collection<? extends Processor> get(int count) {
            List<Processor> processors = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                // A level's bounds are worked out per instance, so each processor gets its own: sharing
                // one would combine what different partitions have seen into a single promise.
                processors.add(LookupProcessor.bound(lookup, bound.forLookup(lookup),
                        bound.forReferences(lookup), referrersAllowed, axes, chainsByOrdinal, replica, preparedRoot)
                        .finalPath(finalPath));
            }
            return processors;
        }
    }

    /** Reads a row's key, or routes a settlement with no row to the shared settlement lane. */
    private static FunctionEx<Object, Object> fieldKey(List<String> fields, String namespace, boolean skipIncomplete) {
        return item -> {
            if (item instanceof SettledPositions) return SETTLED_POSITIONS_LANE;
            if (item instanceof NestSnapshotBatch batch) item = batch.first();
            Envelope event = item instanceof Tuple2<?, ?> pair && pair.f1() instanceof NestSnapshotProcessor.Tree
                    ? (Envelope) pair.f0() : (Envelope) item;
            return NestKeys.stateKeyOf(NestKeys.rowOf(event), fields, namespace,
                    event.src(), "partition routing", skipIncomplete);
        };
    }

    /**
     * The key a row is leaving, so it arrives where the state it is leaving is held rather than where the
     * state it is joining is. A row carrying no earlier image is not leaving anywhere and takes the key it
     * already has, which lands it on the same partition as its twin - where the two keys being equal is
     * exactly what says there is no departure to make.
     */
    private static FunctionEx<Object, Object> leavingKey(List<String> fields, String namespace, boolean skipIncomplete) {
        return item -> {
            if (item instanceof SettledPositions) {
                return SETTLED_POSITIONS_LANE;
            }
            Envelope event = (Envelope) item;
            Map<String, Object> was = event.before();
            return NestKeys.stateKeyOf(was == null ? NestKeys.rowOf(event) : was, fields, namespace,
                    event.src(), "departure routing", skipIncomplete);
        };
    }

    /**
     * Reads the key an upstream vertex already resolved and routed by. Two things travel keyed that way and
     * both answer to this: a change climbing towards the document it belongs in, and word that a row one
     * level points at was edited, climbing the very same way. The second is why this asks what it is holding
     * rather than casting - a cascade carries whatever its level sends up, and one level's own rows are no
     * longer all of that.
     */
    private static FunctionEx<Object, Object> routedKey() {
        return item -> {
            if (item instanceof NestTouch word) {
                return word.key();
            }
            // Word that a chain got past some rows with nothing to deliver for them belongs to no document,
            // so there is no key it could be routed on and any one instance will do. A constant sends every
            // one of them to the same instance, which is what makes it a hand-off rather than a broadcast:
            // it is passed straight up to the sink, and a copy per instance would be a copy per instance of
            // the same claim. It is one word per drain of a lookup, so the instance it lands on is not
            // carrying a share of the stream's volume.
            if (item instanceof SettledPositions) {
                return SETTLED_POSITIONS_LANE;
            }
            return ((KeyedElement) item).key();
        };
    }

    /** The one key every {@link SettledPositions} is routed on; see {@link #routedKey()}. */
    private static final String SETTLED_POSITIONS_LANE = "settled-positions";

    /**
     * Supplies one nest vertex's processors on one member. It exists rather than a plain supplier because
     * the seam that reads back where a restart would resume is bound to a store that lives on the member
     * and cannot be serialized onto the graph: only the coordinates travel, and they are turned into the
     * real thing here, once, for every processor this member runs.
     *
     * <p>Both kinds go through it. Both keep something a deletion leaves behind - a root's record of being
     * deleted, a key's tombstoned mapping - and both drop it on the same terms, so neither is the one that
     * quietly did without.
     */
    private static final class NestVertexSupplier implements ProcessorSupplier {

        private static final long serialVersionUID = 1L;

        private final NestVertex spec;
        private transient com.hazelcast.core.HazelcastInstance member;
        private final List<EmbedSlot> slots;
        private final Map<List<String>, NestLocalKey> localKeys = new LinkedHashMap<>();
        private final NestBinding.NestStores stores;
        private final NestDeadLetter deadLetter;
        private final String nodeId;
        private final String outputStream;
        private final ChainAxes axes;
        private final Map<Integer, List<String>> chainsByOrdinal;
        private final ReplayFloorFactory replayFloor;
        private final NestSettings settings;
        private final NestClock clock;
        private final NestSendPolicy sending;
        private final List<NestLookup> lookups;
        private final NestBinding.ReplicaLookups replicas;
        private transient Map<String, NestBinding.ReplicaLookup> readers;
        private transient NestBinding.ReplicaSnapshotRows snapshotRows;
        private final NestTopology topology;
        private transient NestRelations relations;
        private final boolean settleMissingReferencesOnComplete;
        private final Map<String, LookupSnapshot> lookupSnapshots;
        private final List<NestBinding.OutputTarget> outputs;
        private final List<NestBinding.OutputStage> stages;
        private transient ReplayFloor floor;
        private transient NestBinding.NestStores bound;
        private transient NestDeadLetter boundDeadLetter;

        private NestVertexSupplier(NestVertex spec, NestTopology topology, NestBinding.NestStores stores,
                NestDeadLetter deadLetter, String nodeId, String outputStream, ChainAxes axes,
                Map<Integer, List<String>> chainsByOrdinal, ReplayFloorFactory replayFloor,
                NestSettings settings, NestClock clock, NestSendPolicy sending, List<NestLookup> lookups,
                boolean settleMissingReferencesOnComplete, Map<String, LookupSnapshot> lookupSnapshots,
                NestBinding.ReplicaLookups replicas, NestBinding.CompiledStep plan) {
            this.topology = topology;
            this.outputs = plan == null ? List.of() : plan.outputs();
            this.stages = plan == null ? List.of() : plan.stages();
            this.lookups = lookups;
            this.replicas = replicas;
            this.clock = clock;
            this.sending = sending;
            this.settleMissingReferencesOnComplete = settleMissingReferencesOnComplete;
            this.lookupSnapshots = Map.copyOf(lookupSnapshots);
            this.spec = spec;
            this.slots = topology.slots();
            if (spec.isAssembler() && !topology.requiresMembership()) {
                for (var stream : topology.streams()) {
                    var guard = NestLocalKey.of(topology, stream);
                    if (guard != null) localKeys.put(stream.pathId(), guard);
                }
            }
            this.stores = stores;
            this.deadLetter = deadLetter;
            this.nodeId = nodeId;
            this.outputStream = outputStream;
            this.axes = axes;
            this.chainsByOrdinal = chainsByOrdinal;
            this.replayFloor = replayFloor;
            this.settings = settings;
        }

        @Override
        public void init(Context context) {
            member = context.hazelcastInstance();
            floor = replayFloor.resolve(member);
            // Metered from here and nowhere else: this is the one place a job is what the stores are
            // being bound for, and a reading can only be left from a thread running its processors.
            bound = stores.bind(context.hazelcastInstance(), JetNestStateGauge::new);
            // Bound for the same reason and at the same moment: somewhere to keep what cannot be assembled
            // is reached through a handle that does not travel with the graph.
            boundDeadLetter = deadLetter.bind(context.hazelcastInstance());
            var rows = replicas.bindRows(member, topology.assembler());
            if (!rows.isEmpty()) relations = new NestRelations(topology, rows);
            readers = new LinkedHashMap<>();
            if (spec.isAssembler()) {
                // Eligibility follows the compiled root mode. A zero send window only disables folding.
                if (!topology.requiresMembership()) snapshotRows = replicas.bindSnapshot(member, spec);
                for (NestLookup lookup : lookups) {
                    var reader = replicas.bind(member, lookup);
                    if (reader != null) readers.put(lookup.mapName(), reader);
                }
            }
        }

        @Override
        public Collection<? extends Processor> get(int count) {
            List<Processor> processors = new ArrayList<>(count);
            String receipts = spec.isAssembler() && !outputs.isEmpty() ? bound.rootDeleteNamespace(spec) : null;
            var receiptStore = receipts == null ? null
                    : io.tapstate.runtime.engine.OperatorMapBindings.resolve(member, true).nest(receipts, null);
            for (int i = 0; i < count; i++) {
                processors.add(spec.isAssembler()
                        ? new AssemblerProcessor(spec, slots, bound.forAssembler(spec), outputStream,
                                axes, chainsByOrdinal, floor, settings, clock, sending,
                                bound.forParking(spec), boundDeadLetter, referenced(),
                                settleMissingReferencesOnComplete, lookupSnapshots).withOutputTargets(outputs)
                                .withOutputStages(stages).withReplicaLookups(readers, replicas).withRelations(relations)
                                .withLocalKeys(localKeys).withReplicaSnapshotRows(snapshotRows).withRootHandoverTransport(member).withLogicalNode(nodeId)
                                .withRootDeleteReceipts(receipts, receiptStore)
                        : new ResolverProcessor(spec, bound.forResolver(spec), boundDeadLetter, axes,
                                chainsByOrdinal, floor, clock, settings, bound.forParking(spec)).withRelations(relations).withSnapshotTransport(member));
            }
            return processors;
        }

        /**
         * The stores holding the rows this tree's levels point at, by the namespace a slot names. Bound
         * here rather than reached for while rendering: what a distributed store is reached through does
         * not travel with the graph, and a render that looked one up per document would pay for it there.
         */
        private Map<String, NestStore<Map<String, Object>>> referenced() {
            Map<String, NestStore<Map<String, Object>>> byNamespace = new LinkedHashMap<>();
            for (NestLookup lookup : lookups) {
                byNamespace.put(lookup.mapName(), bound.forLookup(lookup));
            }
            return byNamespace;
        }
    }
}
