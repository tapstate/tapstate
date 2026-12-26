package io.tapstate.app;

import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.function.SupplierEx;
import io.tapstate.adapters.mongostore.MongoTargetCatalogProbe;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.PdkSinkPort;
import io.tapstate.adapters.pdk.SharedSinkConnectors;
import io.tapstate.adapters.pdk.TargetIdentityPlan;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.runtime.engine.PreparesTargets;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.OnFullLoad;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.TargetKeyConstraints;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.store.KeyedStateStore;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A serializable sink-writer factory carried onto the DAG: it holds only the resolved connector coordinates
 * of one serve.sync target and opens the connector on the member that runs the sink vertex. It exists
 * because the DAG builder wraps a bare {@link SupplierEx}, invoked member-side with no Jet context, yet the
 * connector provisioner it needs is not serializable and lives on the member - so this carries the
 * serializable coordinates and resolves the provisioner from the local member's user context, mirroring how
 * the SRS source resolves its coordination store member-side.
 *
 * <p>The pipeline node it writes for travels with those coordinates, so the connector opened member-side
 * files what it keeps for itself under the node that asked for the write rather than under nothing. It is
 * one of the serializable coordinates for that reason: it is resolved where the topology is built and there
 * is nothing member-side to re-derive it from.
 *
 * <p>The provisioner is expected under {@link #CONNECTOR_PROVISIONER_USER_CONTEXT_KEY}; a member with none
 * bound is not sink-capable and the open fails rather than silently dropping writes. Binding the provisioner
 * into the member user context is the assembly root's job when it makes the member sink-capable.
 *
 * <p>The tables its writers write are prepared once for each execution, by {@link #prepareTargets} on the member
 * coordinating it, before any writer opens; each writer then only checks they were. A sink running several
 * writers would otherwise prepare each table once per writer, and a table cleared for a full load by one writer
 * after another had started writing into it would lose the other's rows.
 */
final class PdkSinkWriterFactory implements io.tapstate.runtime.engine.IndexedSinkWriterFactory, PreparesTargets {

    private static final long serialVersionUID = 1L;

    /**
     * The member user-context key under which the connector provisioner is bound, so a sink factory shipped
     * onto the DAG can resolve it member-side. The assembly layer binds the provisioner under this key when
     * it makes the member sink-capable.
     */
    static final String CONNECTOR_PROVISIONER_USER_CONTEXT_KEY = "tapstate.pdk.connector-provisioner";

    /**
     * The member user-context key under which the layer a connector's own notes are kept in is bound. It is
     * reached the same way and for the same reason as the provisioner: the factory crosses to another member
     * and a live store does not survive the crossing, so what travels is the node it writes for and the store
     * is picked up where the connector is actually opened. A member with none bound keeps a connector's notes
     * only for the life of the open, which is what every sink got before there was anywhere to file them.
     */
    static final String CONNECTOR_STATE_STORE_USER_CONTEXT_KEY = "tapstate.pdk.connector-state-store";

    /**
     * The member user-context key under which the member's table of shared sink connectors is bound: where an
     * artifact is certified for it, the writers of one sink on the member share one connector through it. A
     * member with none bound opens one connector per writer, whatever the artifact.
     */
    static final String SHARED_SINK_CONNECTORS_USER_CONTEXT_KEY = "tapstate.pdk.shared-sink-connectors";

    private final String connectorId;
    private final Map<String, Object> settings;
    private final WriteMode writeMode;
    private final DdlPolicy ddl;
    private final OnFullLoad onFullLoad;
    private final boolean fullLoad;
    private final Map<String, TargetTable> targets;
    private final PipelineNode node;
    private final PipelineNode.Purpose purpose;
    private final ConfiguredSinkRun configured;
    private final Set<String> unionAppendTables;
    private final Map<String,TargetIdentityPlan> identities;
    private final String copyDeltaKey;

    PdkSinkWriterFactory(
            String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl, TargetTable target,
            PipelineNode node) {
        this(connectorId, settings, writeMode, ddl,
                target == null ? Map.<String, TargetTable>of() : Map.of(target.name(), target), node);
    }

    PdkSinkWriterFactory(
            String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
            Map<String, TargetTable> targets, PipelineNode node) {
        this(connectorId, settings, writeMode, ddl, targets, node, OnFullLoad.APPEND, true);
    }

    PdkSinkWriterFactory(
            String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
            Map<String, TargetTable> targets, PipelineNode node, OnFullLoad onFullLoad, boolean fullLoad) {
        this(connectorId, settings, writeMode, ddl, targets, node, onFullLoad, fullLoad, PipelineNode.Purpose.SYNC);
    }

    PdkSinkWriterFactory(
            String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
            Map<String, TargetTable> targets, PipelineNode node, OnFullLoad onFullLoad, boolean fullLoad,
            PipelineNode.Purpose purpose) {
        this(connectorId,settings,writeMode,ddl,targets,node,onFullLoad,fullLoad,purpose,null,null,null,Set.of());
    }

    private PdkSinkWriterFactory(String connectorId,Map<String,Object> settings,WriteMode writeMode,DdlPolicy ddl,
            Map<String,TargetTable> targets,PipelineNode node,OnFullLoad onFullLoad,boolean fullLoad,
            PipelineNode.Purpose purpose, ConfiguredSinkRun configured, Map<String,TargetIdentityPlan> identities,
            String copyDeltaKey, Set<String> unionAppendTables) {
        this.copyDeltaKey = copyDeltaKey;
        this.unionAppendTables = Set.copyOf(unionAppendTables);
        this.configured=configured;

        if (purpose != PipelineNode.Purpose.VIEW && purpose != PipelineNode.Purpose.SYNC) {
            throw new IllegalArgumentException("sink purpose must be view or sync");
        }
        this.purpose = purpose;
        this.onFullLoad = onFullLoad;
        this.fullLoad = fullLoad;
        this.connectorId = connectorId;
        this.settings = settings;
        this.writeMode = writeMode;
        this.ddl = ddl;
        if (configured != null && purpose == PipelineNode.Purpose.SYNC) {
            var frozen = io.tapstate.adapters.pdk.PdkSinkPreparations.FrozenTargets.of(targets, identities);
            this.targets = frozen.logical();
            this.identities = frozen.physical();
        } else {
            this.targets = targets == null ? Map.of() : Map.copyOf(targets);
            this.identities = identities == null ? null : Map.copyOf(identities);
        }
        this.node = node;
    }

    @java.io.Serial
    private Object readResolve() {
        if (configured == null || purpose != PipelineNode.Purpose.SYNC) return this;
        return new PdkSinkWriterFactory(connectorId, settings, writeMode, ddl, targets, node,
                onFullLoad, fullLoad, purpose, configured, identities, copyDeltaKey, unionAppendTables);
    }

    PdkSinkWriterFactory forUnionAppend() {
        var seen = new java.util.HashSet<String>();
        var shared = new java.util.HashSet<String>();
        for (var target : targets.values()) if (!seen.add(target.name())) shared.add(target.name());
        return shared.isEmpty() ? this : new PdkSinkWriterFactory(connectorId, settings, writeMode, ddl, targets,
                node, onFullLoad, fullLoad, purpose, configured, identities, copyDeltaKey, shared);
    }

    PdkSinkWriterFactory forRun(ConfiguredSinkRun run) {
        if(targets.values().stream().anyMatch(target -> target.unwindIdentity()!=null))
            throw new IllegalStateException("configured unwind targets require a frozen identity assessment");
        var unchanged=new io.tapstate.adapters.pdk.PdkTargetIdentityPlanner(id -> {
            throw new IllegalStateException("ordinary targets require no identity connector");
        }).assess(config(),targets);
        return forRun(run,unchanged);
    }
    boolean guardsWritesFor(ExecutionFence fence) {
        return configured != null && configured.original().equals(fence);
    }

    PdkSinkWriterFactory withTargets(Map<String,TargetTable> restored) {
        return new PdkSinkWriterFactory(connectorId,settings,writeMode,ddl,restored,node,onFullLoad,fullLoad,purpose,null,null,copyDeltaKey,unionAppendTables);
    }
    PdkSinkWriterFactory forRun(ConfiguredSinkRun run,Map<String,TargetIdentityPlan> identities) {
        if(!node.equals(run.node()) || purpose!=run.purpose())throw new IllegalArgumentException("configured sink run belongs to another node");
        if(!targets.keySet().equals(identities.keySet()))throw new IllegalArgumentException("frozen identities must cover every input stream");
        return new PdkSinkWriterFactory(connectorId,settings,writeMode,ddl,targets,node,onFullLoad,fullLoad,purpose,run,identities,copyDeltaKey,unionAppendTables);
    }
    java.util.List<io.tapstate.spi.store.SinkPreparationStore.Input> preparationInputs(io.tapstate.spi.store.PipelineIntentScope scope) {
        var physical=identities==null?targets.values():identities.values().stream().map(TargetIdentityPlan::target).toList();
        return physical.stream().map(target -> io.tapstate.adapters.pdk.PdkSinkPreparations.input(scope,node,purpose,onFullLoad,fullLoad,target)).distinct().toList();
    }

    /** The write-side models this factory will hand the sink, keyed by the stream each answers for. */
    Map<String, TargetTable> targets() {
        return targets;
    }

    /** The pipeline node this factory writes for, which scopes what the opened connector keeps for itself. */
    PipelineNode node() {
        return node;
    }

    PipelineNode.Purpose purpose() { return purpose; }

    OnFullLoad onFullLoad() { return onFullLoad; }

    boolean fullLoad() { return fullLoad; }

    @Override
    public SinkWriter getEx() {return forWriter(0,0);}
    @Override public SinkWriter forWriter(int memberIndex,int localIndex) {
        return forWriter(memberIndex, localIndex, new ScopedSinkStateProvider.WriterStartup());
    }
    @Override public Opening opening() {
        var startup = new ScopedSinkStateProvider.WriterStartup();
        return new Opening() {
            public SinkWriter open(int member, int local) { return forWriter(member, local, startup); }
            public int maximumConcurrentRemainingOpens() {
                return configured != null && startup.independentArtifact() ? 2 : 1;
            }
        };
    }
    private SinkWriter forWriter(int memberIndex,int localIndex,ScopedSinkStateProvider.WriterStartup startup) {
        if(memberIndex<0 || localIndex<0)throw new IllegalArgumentException("invalid writer coordinates");
        HazelcastInstance member = localMember();
        if(configured!=null)return ScopedSinkStateProvider.of(member).open(member,configured,config(),provisioner(member),sharing(member),"writer:"+memberIndex+":"+localIndex,startup)
                .withTargetIdentities(identities).withCatalogFallback(MongoTargetCatalogProbe::read).openPrepared(config(),targets);
        return new PdkSinkPort(provisioner(member), stateStore(member), sharing(member), purpose)
                .withCatalogFallback(MongoTargetCatalogProbe::read).openPrepared(config(), targets);
    }

    /** The member's table of shared sink connectors, or null where none is bound. */
    private static SharedSinkConnectors sharing(HazelcastInstance member) {
        Object bound = member.getUserContext().get(SHARED_SINK_CONNECTORS_USER_CONTEXT_KEY);
        return bound instanceof SharedSinkConnectors sharing ? sharing : null;
    }

    @Override
    public void prepareTargets(HazelcastInstance coordinator) {
        var port = preparationPort(coordinator, "preparation");
        if (unionAppendTables != null && !unionAppendTables.isEmpty()) port.withUnionAppendTables(unionAppendTables);
        port.prepare(config(), targets);
    }

    @Override
    public boolean mayClearTargets() {
        return fullLoad && onFullLoad == OnFullLoad.CLEAR;
    }

    @Override
    public VerifiedPreparation verifyBeforePeerClear(
            HazelcastInstance coordinator, Map<String, java.util.function.Consumer<TargetKeyConstraints>> checks) {
        if (!supportsSelectedKeyVerification()) return PreparesTargets.super.verifyBeforePeerClear(coordinator, checks);
        var created = preparationPort(coordinator, "preparation").verifySelectedTables(config(), targets, checks);
        return () -> {
            preparationPort(coordinator, "preparation").finishVerifiedPreparation(config(), targets, checks, created);
            return preparationPort(coordinator, "key-constraints")
                    .inspectTargetConstraints(config(), targets, copyDeltaKey);
        };
    }

    PdkSinkWriterFactory proveCopyRouting(String key) {
        return new PdkSinkWriterFactory(connectorId, settings, writeMode, ddl, targets, node, onFullLoad,
                fullLoad, purpose, configured, identities, key, unionAppendTables);
    }

    String verifiedCopyDeltaKey() {
        if (configured == null || identities == null || identities.isEmpty()
                || purpose != PipelineNode.Purpose.SYNC || writeMode != WriteMode.UPSERT || ddl == DdlPolicy.APPLY) {
            return null;
        }
        String key = PdkSinkPort.verifiedFieldRemovalKey(connectorId, configured.artifactHash());
        if (key == null) return null;
        var columns = List.of(key);
        boolean rawTargets = identities.values().stream().allMatch(identity ->
                TargetIdentityPlan.NOT_REQUIRED.equals(identity.status()) && identity.writeKey().equals(columns)
                        && identity.target().unwindIdentity() == null
                        && identity.target().indexes().stream().noneMatch(index ->
                                index.unique() && !index.fields().equals(columns)));
        boolean separateTargets = identities.values().stream().map(value -> value.target().name())
                .distinct().count() == identities.size();
        return rawTargets && separateTargets ? key : null;
    }

    @Override
    public boolean supportsParallelKeyMoves() {
        return Set.of("mongodb", "mongodb-atlas", "aliyun-db-mongodb", "tencent-db-mongodb").contains(connectorId)
                && purpose == PipelineNode.Purpose.SYNC && writeMode == WriteMode.UPSERT && ddl != DdlPolicy.APPLY
                && !targets.isEmpty() && targets.values().stream().allMatch(target -> target.unwindIdentity() == null
                        && (target.matchFields() != null || target.fields().stream().anyMatch(io.tapstate.spi.sink.TargetField::primaryKey)));
    }

    @Override
    public boolean supportsSelectedKeyVerification() {
        return supportsParallelKeyMoves()
                || (PdkSinkPort.supportsSelectedKeyVerification(connectorId)
                        && purpose == PipelineNode.Purpose.SYNC && writeMode == WriteMode.UPSERT && ddl != DdlPolicy.APPLY
                        && !targets.isEmpty()
                        && targets.values().stream().filter(target -> target.matchFields() != null && target.uniqueMatchKey())
                                .allMatch(target -> target.unwindIdentity() == null));
    }

    @Override
    public boolean defersCreation(String stream) {
        TargetTable target = targets.get(stream);
        return target != null && target.hasDeferredDecimal();
    }

    @Override
    public Map<String, TargetKeyConstraints> prepareTargetConstraints(HazelcastInstance coordinator) {
        return prepareTargetConstraints(coordinator, Map.of());
    }

    @Override
    public Map<String, TargetKeyConstraints> prepareTargetConstraints(HazelcastInstance coordinator,
            Map<String, java.util.function.Consumer<TargetKeyConstraints>> selectedKeys) {
        if (!supportsSelectedKeyVerification()) {
            throw new IllegalStateException("target equality inspection requires a verifiable upsert sink");
        }
        preparationPort(coordinator, "preparation").prepare(config(), targets, selectedKeys);
        return preparationPort(coordinator, "key-constraints")
                .inspectTargetConstraints(config(), targets, copyDeltaKey);
    }

    private PdkSinkPort preparationPort(HazelcastInstance coordinator, String operation) {
        return (configured == null
                ? new PdkSinkPort(provisioner(coordinator), stateStore(coordinator), null, purpose)
                : ScopedSinkStateProvider.of(coordinator)
                        .open(coordinator, configured, config(), provisioner(coordinator), null, operation)
                        .withTargetIdentities(identities))
                .withCatalogFallback(MongoTargetCatalogProbe::read);
    }

    SinkConfig config() {
        return new SinkConfig(connectorId, settings, writeMode, ddl, null, node, onFullLoad, fullLoad);
    }

    /**
     * The layer this member keeps connector notes in, or null when none is bound. Null is a real answer and
     * not a failure: it is a run with no store behind it, and the connector then keeps its notes for the life
     * of the open. Unlike the provisioner, whose absence means the member cannot write at all, a missing store
     * costs only durability - so this does not refuse.
     */
    private static KeyedStateStore stateStore(HazelcastInstance member) {
        Object bound = member.getUserContext().get(CONNECTOR_STATE_STORE_USER_CONTEXT_KEY);
        return bound instanceof KeyedStateStore store ? store : null;
    }

    /** The connector provisioner bound onto the local member, or a bare failure when the member has none. */
    private static ConnectorProvisioner provisioner(HazelcastInstance member) {
        Object bound = member.getUserContext().get(CONNECTOR_PROVISIONER_USER_CONTEXT_KEY);
        if (!(bound instanceof ConnectorProvisioner provisioner)) {
            throw new IllegalStateException(
                    "no connector provisioner is bound in the member user context; the member is not sink-capable");
        }
        return provisioner;
    }

    /** The single embedded member in this process; more than one breaks the single-member run invariant. */
    PdkSinkPort joinPort(HazelcastInstance member) {
        if (configured == null || identities == null || targets.size() != 1)
            throw ThreeLayerStorePort.refused();
        return ScopedSinkStateProvider.of(member).open(member, configured, config(), provisioner(member), null, "writer:0:0");
    }

    static HazelcastInstance localMember() {
        Set<HazelcastInstance> instances = Hazelcast.getAllHazelcastInstances();
        if (instances.size() != 1) {
            throw new IllegalStateException(
                    "expected exactly one local Hazelcast member on the sink member, found " + instances.size());
        }
        return instances.iterator().next();
    }
}
