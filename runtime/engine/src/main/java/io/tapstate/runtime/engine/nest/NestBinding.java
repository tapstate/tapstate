package io.tapstate.runtime.engine.nest;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.map.IMap;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.runtime.engine.OperatorStepMaps;
import io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap;
import io.tapstate.runtime.engine.ReplayFloorFactory;
import io.tapstate.spi.transform.TransformPort;
import java.io.Serializable;
import java.util.List;
import io.tapstate.core.event.Envelope;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.Optional;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.common.TapstateException;
import io.tapstate.runtime.engine.EngineError;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * What the assembly root supplies for a nest node: where each embedded stream's table key comes from,
 * where each vertex keeps its state, where changes that can never reach a document go, and how to read
 * back where a restart would resume.
 *
 * <p>These are things the engine deliberately does not decide. Resolving an alias to a table would
 * mean knowing the table universe; choosing a store would mean choosing between a heap and a disk;
 * choosing what happens to an unassemblable change is a product question, not a graph one; and the durable
 * position a restart resumes from lives in a store the engine ring is not allowed to reach for itself.
 *
 * <p>{@code tables} and {@code ledger} are asked while the graph is built and stay behind; the other three
 * are carried to the member that runs each vertex, which is why they are serializable.
 */
public record NestBinding(
        Function<String, NestTable> tables,
        NestStores stores,
        NestDeadLetter deadLetter,
        ReplayFloorFactory replayFloor,
        NestStateLedger ledger,
        NestSettings settings,
        NestClock clock,
        boolean settleMissingReferencesOnComplete,
        Optional<CompiledPlan> compiledPlan,
        Map<String, Long> snapshotEpochs,
        ReplicaLookups replicaLookups) implements Serializable {

    @FunctionalInterface
    public interface ReplicaLookups extends Serializable {
        ReplicaLookups NONE = (member, lookup) -> null;
        ReplicaLookup bind(HazelcastInstance member, NestLookup lookup);

        /** Finish validation of synchronous assembly reads before publishing or saving any result. */
        default <T> T readBatch(HazelcastInstance member, Supplier<T> reads) { return reads.get(); }

        default Map<String, RowSource> bindRows(HazelcastInstance member, NestVertex root) { return Map.of(); }

        default ReplicaSnapshotRows bindSnapshot(HazelcastInstance member, NestVertex root) {
            return null;
        }

        default Set<String> coveredSnapshotStreams() { return Set.of(); }

        default int snapshotWidth(String owner) { return 0; }
    }

    /** Returns child READs in replica cursor order after proving every requested relation available. */
    @FunctionalInterface
    public interface ReplicaSnapshotRows {
        /** Empty asks the assembler to retry with fewer roots, before it writes any state. */
        Optional<List<SnapshotChild>> read(List<Envelope> roots);

        default Set<Integer> coveredOrdinals() { return Set.of(); }

        default List<SnapshotChild> descendants(List<String> path, Envelope parent) {
            if (!path.isEmpty()) throw new IllegalStateException("missing subtree reader");
            return read(List.of(parent)).orElseThrow();
        }

        default List<NestTopology.Branch> branches() { return List.of(); }

        default List<String> rowKey(int ordinal) { return List.of(); }

        default Map<Object, Map<String, Object>> selected(int ordinal, Map<Object, Map<String, Object>> keys) {
            throw new IllegalStateException("missing child replica reader");
        }

        default void await(int ordinal, Envelope event) {}

        default void awaitCascade(int ordinal, Map<String, io.tapstate.core.event.ChainPosition> positions) {}

        default SnapshotWrites writes() { return null; }
    }

    /** One physical table as seen through a Nest input alias. */
    public interface RowSource {
        List<String> key();
        Object scope();
        default boolean advancedBeyond(io.tapstate.core.event.SourceOrder order) { return false; }
        default void check() {}
        void await(Envelope event);
        Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> keys);
        /** Empty requests the standard small pages. A successful read must check replica health and generation. */
        default Optional<Map<Object, Map<String, Object>>> tryReadGroup(Map<Object, Map<String, Object>> keys) {
            return Optional.empty();
        }
        default Map<String, Object> physical(Map<String, Object> selection) { return selection; }
        default Map<String, Object> project(Map<String, Object> row) { return row; }
    }

    public interface SnapshotWrites {
        /** Only documents the bound writer can confirm may leave before state persistence. */
        default boolean covers(Envelope document) { return true; }

        /** Register all effects durably before returning the state receipt callback. */
        Runnable protect(List<Envelope> documents);
    }

    public record SnapshotChild(int inboundOrdinal, Envelope row) {
        public SnapshotChild {
            Objects.requireNonNull(row, "row");
            if (row.op() != io.tapstate.core.event.Op.READ) throw new IllegalArgumentException("expected snapshot row");
        }
    }

    /** NEST supplies its selected rows and retains ownership of selection and tombstones. */
    public interface ReplicaLookup {
        void await(Envelope event);
        default Map<String, Object> selection(Map<String, Object> row) { return row; }
        default Map<Object, Map<String, Object>> discover(Set<List<Object>> keys) { return Map.of(); }
        Map<Object, Map<String, Object>> read(Map<Object, Map<String, Object>> selected);
    }

    /** Coalesce selections only for readers pinned to the same execution and replica. */
    public interface SharedLookup extends ReplicaLookup {
        Object readScope();
        Object identity(Map<String, Object> selected);
        boolean matches(Object key, Map<String, Object> row);
        Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> selected);
    }

    public record OutputStage(String node, SupplierEx<? extends TransformPort> factory) implements Serializable {}

    public record CompiledStep(NestTopology topology, NestSettings settings, List<OutputTarget> outputs,
            List<OutputStage> stages)
            implements Serializable {
        public CompiledStep {
            Objects.requireNonNull(topology, "topology");
            Objects.requireNonNull(settings, "settings");
            outputs = List.copyOf(outputs);
            stages = List.copyOf(stages);
        }

        public CompiledStep(NestTopology topology, NestSettings settings) {
            this(topology, settings, List.of(), List.of());
        }
    }

    /** Keys of the final physical targets bound to this assembly at startup. */
    public record OutputTarget(String node, String table, String origin, List<String> key, List<String> conflicts)
            implements Serializable {
        public OutputTarget {
            Objects.requireNonNull(node);
            Objects.requireNonNull(table);
            Objects.requireNonNull(origin);
            key = List.copyOf(key);
            conflicts = List.copyOf(conflicts);
            if (key.isEmpty()) throw new IllegalArgumentException("empty Nest target key");
        }
    }
    public record CompiledPlan(String pipelineId, Map<String, CompiledStep> steps) implements Serializable {
        public CompiledPlan { Objects.requireNonNull(pipelineId, "pipelineId"); steps = Map.copyOf(steps); }
        private CompiledStep require(String pipeline, String step) {
            if (!pipelineId.equals(pipeline) || !steps.containsKey(step))
                throw new TapstateException(EngineError.EXECUTION_NOT_AUTHORIZED, Map.of("pipeline", pipelineId), null);
            return steps.get(step);
        }
    }
    public NestBinding {
        Objects.requireNonNull(compiledPlan, "compiledPlan");
        snapshotEpochs = Map.copyOf(snapshotEpochs);
        Objects.requireNonNull(replicaLookups, "replicaLookups");
    }

    public NestBinding(Function<String, NestTable> tables, NestStores stores, NestDeadLetter deadLetter,
            ReplayFloorFactory replayFloor, NestStateLedger ledger, NestSettings settings, NestClock clock,
            boolean settleMissingReferencesOnComplete, Optional<CompiledPlan> compiledPlan,
            Map<String, Long> snapshotEpochs) {
        this(tables, stores, deadLetter, replayFloor, ledger, settings, clock,
                settleMissingReferencesOnComplete, compiledPlan, snapshotEpochs, ReplicaLookups.NONE);
    }

    public NestBinding withReplicaLookups(ReplicaLookups lookups) {
        return new NestBinding(tables, stores, deadLetter, replayFloor, ledger, settings, clock,
                settleMissingReferencesOnComplete, compiledPlan, snapshotEpochs, lookups);
    }
    public NestBinding(Function<String, NestTable> tables, NestStores stores, NestDeadLetter deadLetter,
            ReplayFloorFactory replayFloor, NestStateLedger ledger, NestSettings settings, NestClock clock,
            boolean settleMissingReferencesOnComplete) {
        this(tables, stores, deadLetter, replayFloor, ledger, settings, clock,
                settleMissingReferencesOnComplete, Optional.empty(), Map.of());
    }
    public NestBinding(Function<String, NestTable> tables, NestStores stores, NestDeadLetter deadLetter,
            ReplayFloorFactory replayFloor, NestStateLedger ledger, NestSettings settings, NestClock clock,
            boolean settleMissingReferencesOnComplete, Optional<CompiledPlan> compiledPlan) {
        this(tables, stores, deadLetter, replayFloor, ledger, settings, clock,
                settleMissingReferencesOnComplete, compiledPlan, Map.of());
    }
    public NestBinding(Function<String, NestTable> tables, NestStores stores, NestDeadLetter deadLetter,
            ReplayFloorFactory replayFloor, NestStateLedger ledger, NestSettings settings, NestClock clock,
            boolean settleMissingReferencesOnComplete, Map<String, Long> snapshotEpochs) {
        this(tables, stores, deadLetter, replayFloor, ledger, settings, clock,
                settleMissingReferencesOnComplete, Optional.empty(), snapshotEpochs);
    }
    /** Uses only the candidate's original topology and per-step settings during deferred drawing. */
    public NestBinding withCompiledSteps(String pipelineId, Map<String, CompiledStep> steps) {
        return new NestBinding(tables, stores, deadLetter, replayFloor, ledger, settings, clock,
                settleMissingReferencesOnComplete, Optional.of(new CompiledPlan(pipelineId, steps)), snapshotEpochs, replicaLookups);
    }
    /** Expected generations come from the same prepared capture as the source suppliers. */
    public NestBinding withSnapshotEpochs(Map<String, Long> epochs) {
        return new NestBinding(tables, stores, deadLetter, replayFloor, ledger, settings, clock,
                settleMissingReferencesOnComplete, compiledPlan, epochs, replicaLookups);
    }
    public NestTopology topology(String pipelineId, String stepId, TransformBody.Nest body) {
        return compiledPlan.map(plan -> plan.require(pipelineId, stepId).topology())
                .orElseGet(() -> NestTopology.compile(pipelineId, stepId, body, tables));
    }

    /** Keeps bounded preview runs from omitting every root when a referenced row is absent in the sample. */
    public NestBinding(Function<String, NestTable> tables, NestStores stores, NestDeadLetter deadLetter,
            NestSettings settings, boolean settleMissingReferencesOnComplete) {
        this(tables, stores, deadLetter, ReplayFloorFactory.NONE, NestStateLedger.NONE,
                settings, NestClock.SYSTEM, settleMissingReferencesOnComplete);
    }

    /** Ordinary bindings wait for unknown references while their inputs are still live. */
    public NestBinding(Function<String, NestTable> tables, NestStores stores, NestDeadLetter deadLetter,
            ReplayFloorFactory replayFloor, NestStateLedger ledger, NestSettings settings, NestClock clock) {
        this(tables, stores, deadLetter, replayFloor, ledger, settings, clock, false);
    }

    /** A binding on the system clock, which is what everything but a test runs on. */
    public NestBinding(Function<String, NestTable> tables, NestStores stores, NestDeadLetter deadLetter,
            ReplayFloorFactory replayFloor, NestStateLedger ledger, NestSettings settings) {
        this(tables, stores, deadLetter, replayFloor, ledger, settings, NestClock.SYSTEM, false);
    }

    /**
     * A binding with nothing to read a durable resume position through, for a job assembled without one.
     * Deleted roots then keep their record for as long as the job runs, which costs memory and never
     * correctness - forgetting one is an optimisation, and not taking it is always allowed.
     */
    public NestBinding(Function<String, NestTable> tables, NestStores stores, NestDeadLetter deadLetter) {
        this(tables, stores, deadLetter, ReplayFloorFactory.NONE);
    }

    /**
     * A binding that remembers nothing about where this nest last kept its state, and so compares nothing
     * on the way up. It is the right default only where the state does not outlive the job: a heap-held
     * nest starts empty every time, and there is nothing a renamed path could abandon.
     */
    public NestBinding(Function<String, NestTable> tables, NestStores stores, NestDeadLetter deadLetter,
            ReplayFloorFactory replayFloor) {
        this(tables, stores, deadLetter, replayFloor, NestStateLedger.NONE);
    }

    /** A binding whose levels are held to {@code settings} and which reads back no resume position. */
    public NestBinding(Function<String, NestTable> tables, NestStores stores, NestDeadLetter deadLetter,
            NestSettings settings) {
        this(tables, stores, deadLetter, ReplayFloorFactory.NONE, NestStateLedger.NONE, settings);
    }

    /**
     * A binding on the default limits, which is every level held to the same number. Right where the
     * capacity of one level against another has not been thought about yet, and wrong as soon as it has:
     * levels of one tree differ in what they hold by orders of magnitude.
     */
    public NestBinding(Function<String, NestTable> tables, NestStores stores, NestDeadLetter deadLetter,
            ReplayFloorFactory replayFloor, NestStateLedger ledger) {
        this(tables, stores, deadLetter, replayFloor, ledger, NestSettings.defaults());
    }

    /** Selects an explicit step before any of its stores travels to a processor. */
    public NestBinding forStep(String pipelineId,String stepId) {
        NestSettings selected = compiledPlan.map(plan -> plan.require(pipelineId,stepId).settings()).orElse(settings);
        return new NestBinding(tables,stores.forStep(pipelineId,stepId),deadLetter,replayFloor,ledger,selected,clock,settleMissingReferencesOnComplete,compiledPlan,snapshotEpochs,replicaLookups);
    }

    /** Where each kind of nest vertex keeps its state. */
    public interface NestStores extends Serializable {
        default NestStores forStep(String pipelineId,String stepId) { return this; }
        default boolean hasTypedPlacements() { return false; }
        default boolean hasReleaseRecovery() { return false; }

        default String rootDeleteNamespace(NestVertex vertex) { return null; }

        /** Only explicitly marked unfinished handoffs are discoverable; ordinary state remains lazy. */
        default java.util.List<io.tapstate.spi.store.NestReleaseStore.PendingKey> pendingReleaseKeys(
                NestVertex vertex, String afterKey) {
            throw new IllegalStateException("no pending-release recovery is bound");
        }



        /**
         * Binds this factory to the member whose vertices it is about to serve, returning what to ask from
         * there on. It exists because the factory is serialized when the job is submitted while the thing a
         * distributed store is reached through is not: only coordinates travel, and the live handle is
         * picked up once the vertex is where it will run. A factory that needs nothing from the member
         * answers itself, which is why the default is to do so.
         */
        default NestStores bind(HazelcastInstance member) {
            return this;
        }

        default NestStore<NestMember> forMembers(NestVertex root) {
            throw new IllegalStateException("missing Nest row store");
        }

        default NestStore<Set<Object>> forLinks(NestVertex root) {
            throw new IllegalStateException("missing Nest membership store");
        }

        /** The store for one resolver's mappings and the children waiting in it. */
        NestStore<ResolverState> forResolver(NestVertex vertex);

        /** The store for the assembler's documents. */
        NestStore<RootAssembly> forAssembler(NestVertex vertex);

        /**
         * The store for the rows a level points at, one entry per row and keyed by what identifies it.
         * Written by the vertex carrying that stream and read by the assembler rendering the documents
         * that refer to it, which is the one place a nest reaches outside its own partition - so it is a
         * store like the others rather than anything the reading side keeps for itself.
         *
         * <p>Defaulted to a refusal rather than to an empty store. A binding with nowhere to keep these
         * cannot serve a tree that points at anything, and a store that quietly kept nothing would render
         * every such document with the field missing - which is precisely the failure this whole shape
         * exists to end, and it would look like ordinary absent data.
         */
        default NestStore<Map<String, Object>> forLookup(NestLookup lookup) {
            throw new IllegalStateException(
                    "these nest stores have nowhere to keep the rows " + lookup.name() + " points at");
        }

        /**
         * The store for which identities point at each of the rows a level points at, spread over a fixed
         * number of buckets per row so that no one entry grows with the fanout. Written by the same vertex
         * that files the rows themselves, and by nothing else: both are partitioned by the identity of the
         * row being pointed at, so one member owns everything ever said about that row.
         *
         * <p>Defaulted to a refusal for the same reason the one above is. A binding with nowhere to keep
         * this cannot serve a tree that points at anything, and a store quietly keeping nothing would
         * leave a row that nothing appeared to point at - so a change to it would reach no document, and
         * every document would still look right until one of them was changed.
         */
        default NestStore<Set<Object>> forReferences(NestLookup lookup) {
            throw new IllegalStateException("these nest stores have nowhere to keep what points at the rows "
                    + lookup.name() + " holds");
        }

        /**
         * The store for subtrees between documents. Separate from the documents themselves because what is
         * kept there is not one: it belongs to no key of this vertex until the document gaining it takes it,
         * and mixing the two would put entries under keys the sweeps here walk.
         */
        NestStore<ParkedSubtree> forParking(NestVertex vertex);

        /**
         * Binds as above, with somewhere for the stores to leave their namespaces' readings. Only the
         * supplier building a vertex's processors calls this, because only there is it known that a job is
         * what these are for; every other caller gets stores that report nothing, which is the honest
         * answer where there is no run for a reading to belong to.
         *
         * <p>A new gauge per store, never one shared between them. A vertex runs as several processors on
         * one member and each is a thread of its own, so a gauge holding the handles it has already looked
         * up would be a plain map written from all of them at once - measured, that takes the whole job
         * down mid-run rather than merely losing a reading.
         */
        default NestStores bind(HazelcastInstance member, Supplier<NestStateGauge> gauges) {
            return bind(member);
        }
    }

    /**
     * Stores backed by one distributed map per vertex, the map named by whatever name the topology computed
     * for that vertex. That name has until now been derived and never consulted; here is where it starts to
     * decide which entries a vertex addresses, and so where two vertices stop being able to answer each
     * other's keys.
     *
     * <p>The returned factory carries no member and must be {@link NestStores#bind bound} to one before it
     * is asked for a store. Asking too early is a wiring mistake rather than anything a user did, so it
     * fails on the spot rather than degrading to a store that quietly keeps nothing.
     */
    public static NestStores onMap() { return new MapNestStores(null); }

    /** Physical map names come only from this original run's complete typed manifest. */
    public static NestStores onMap(OperatorRunManifest original) {
        return new MapNestStores(null,() -> NestStateGauge.NONE,Objects.requireNonNull(original,"original"),null);
    }

    static NestStore<RootAssembly> assemblerStore(HazelcastInstance member, String namespace, NestStateGauge gauge) {
        if (member == null) throw new IllegalStateException("assembler store is not bound to a member");
        var map = member.<Object, RootAssembly>getMap(namespace);
        var config = member.getConfig().findMapConfig(namespace).getMapStoreConfig();
        var writer = config != null && NestStateMapStoreFactory.batchesRoots(config.getProperties())
                ? NestStateMapStore.rootWriter(member, namespace, config.getProperties()) : null;
        return new MapNestStore<>(map, gauge == NestStateGauge.NONE ? null : NestStateStats.of(member), gauge, writer);
    }

    /** The factory behind {@link #onMap()}: coordinates while it travels, a live handle once it lands. */
    private static final class MapNestStores implements NestStores {

        private static final long serialVersionUID = 1L;

        private final transient HazelcastInstance member;
        private final transient Supplier<NestStateGauge> gauges;
        private final OperatorRunManifest original;
        private final String stepId;
        private final OperatorStepMaps names;

        private MapNestStores(HazelcastInstance member) {
            this(member, () -> NestStateGauge.NONE);
        }

        private MapNestStores(HazelcastInstance member, Supplier<NestStateGauge> gauges) { this(member,gauges,null,null); }
        private MapNestStores(HazelcastInstance member,Supplier<NestStateGauge> gauges,OperatorRunManifest original,String stepId) {
            this.member = member; this.gauges = gauges; this.original = original; this.stepId = stepId;
            this.names = original == null || stepId == null ? null : original.forStep(original.pipelineId(),stepId);
        }
        @Override public boolean hasTypedPlacements() { return original != null; }
        @Override public boolean hasReleaseRecovery() { return original != null; }

        @Override public String rootDeleteNamespace(NestVertex vertex) {
            return original == null ? null : name(vertex.pathId(), NestMap.STATE, null, vertex.mapName());
        }
        @Override public java.util.List<io.tapstate.spi.store.NestReleaseStore.PendingKey> pendingReleaseKeys(
                NestVertex vertex, String afterKey) {
            if (member == null || original == null) throw new IllegalStateException("recovery store is not bound");
            String namespace = name(vertex.pathId(), NestMap.STATE, null, vertex.mapName());
            var store = io.tapstate.runtime.engine.OperatorMapBindings.resolve(member, true).nest(namespace, null);
            if (!(store instanceof io.tapstate.spi.store.NestReleaseStore releases))
                throw new TapstateException(EngineError.EXECUTION_NOT_AUTHORIZED, Map.of("pipeline",original.pipelineId()),null);
            return releases.pendingReleases(namespace, afterKey);
        }

        @Override public NestStores forStep(String pipelineId,String stepId) {
            if (original == null) return this;
            original.requirePipeline(pipelineId); return new MapNestStores(member,gauges,original,Objects.requireNonNull(stepId,"stepId"));
        }

        @Override
        public NestStores bind(HazelcastInstance member) {
            return new MapNestStores(Objects.requireNonNull(member, "member"),() -> NestStateGauge.NONE,original,stepId);
        }

        @Override
        public NestStores bind(HazelcastInstance member, Supplier<NestStateGauge> gauges) {
            return new MapNestStores(Objects.requireNonNull(member, "member"),
                    Objects.requireNonNull(gauges, "gauges"),original,stepId);
        }

        @Override public NestStore<NestMember> forMembers(NestVertex root) {
            return metered(mapNamed(root.name(), name(List.of(), NestMap.MEMBERS, null, root.mapName() + ".members")));
        }

        @Override public NestStore<Set<Object>> forLinks(NestVertex root) {
            return metered(mapNamed(root.name(), name(List.of(), NestMap.LINKS, null, root.mapName() + ".links")));
        }

        @Override
        public NestStore<ResolverState> forResolver(NestVertex vertex) {
            var map = this.<ResolverState>mapOf(vertex);
            var config = member.getConfig().findMapConfig(map.getName()).getMapStoreConfig();
            var writer = original != null && config != null && config.isEnabled()
                    ? NestStateMapStore.resolverWriter(member, map.getName(), config.getProperties()) : null;
            var gauge = gauges.get();
            return new MapNestStore<>(map, gauge == NestStateGauge.NONE ? null : NestStateStats.of(member),
                    gauge, null, writer);
        }

        @Override
        public NestStore<RootAssembly> forAssembler(NestVertex vertex) {
            String namespace = name(vertex.pathId(), NestMap.STATE, null, vertex.mapName());
            return assemblerStore(member, namespace, gauges.get());
        }

        /**
         * A store that leaves its namespace's readings where the run's own statistics are collected. The
         * gauge is chosen here rather than inside the store because here is where it is known that a job is
         * what this is being built for: a store built anywhere else has no job statistics to leave any in,
         * and asking for them there fails rather than quietly recording nothing.
         */
        private <S> NestStore<S> metered(IMap<Object, S> map) {
            NestStateGauge gauge = gauges.get();
            return gauge == NestStateGauge.NONE
                    ? new MapNestStore<>(map)
                    : new MapNestStore<>(map, NestStateStats.of(member), gauge);
        }

        @Override
        public NestStore<ParkedSubtree> forParking(NestVertex vertex) {
            return metered(mapNamed(vertex.name(), name(vertex.pathId(),NestMap.PARKING,null,vertex.parkingMapName())));
        }

        @Override
        public NestStore<Map<String, Object>> forLookup(NestLookup lookup) {
            return metered(mapNamed(lookup.name(), name(lookup.pathId(),NestMap.LOOKUP,lookup.alias(),lookup.mapName())));
        }

        @Override
        public NestStore<Set<Object>> forReferences(NestLookup lookup) {
            return metered(mapNamed(lookup.name(), name(lookup.pathId(),NestMap.REFERENCES,lookup.alias(),lookup.referencesMapName())));
        }

        private <S> IMap<Object, S> mapOf(NestVertex vertex) {
            return mapNamed(vertex.name(), name(vertex.pathId(),NestMap.STATE,null,vertex.mapName()));
        }

        private String name(java.util.List<String> path,NestMap kind,String alias,String legacy) {
            if (original == null) return legacy;
            if (names == null) throw new io.tapstate.core.common.TapstateException(io.tapstate.runtime.engine.EngineError.EXECUTION_NOT_AUTHORIZED,
                    Map.of("pipeline",original.pipelineId()),null);
            return names.nest(path,kind,alias).mapName();
        }

        private <S> IMap<Object, S> mapNamed(String askedFor, String name) {
            if (member == null) {
                throw new IllegalStateException(
                        "nest stores were asked for " + askedFor + " before being bound to a member");
            }
            return member.getMap(name);
        }
    }
}
