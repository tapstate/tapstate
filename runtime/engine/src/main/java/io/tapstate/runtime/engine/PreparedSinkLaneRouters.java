package io.tapstate.runtime.engine;

import com.hazelcast.cluster.Address;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import io.tapstate.spi.sink.TargetKeyConstraints;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/** Prepares once, then distributes the same target equality evidence to every router in the execution. */
final class PreparedSinkLaneRouters implements ProcessorMetaSupplier {
    private static final long serialVersionUID = 1L;

    private final String node;
    private final Map<String, SinkTarget> targets;
    private final PreparesTargets preparation;
    private final TargetPreparationGroup group;
    private final ChainAxes axes;
    private final Map<Integer, List<String>> chains;
    private final Set<String> assembledStreams;
    private transient ProcessorMetaSupplier delegate;
    private transient Context context;

    private PreparedSinkLaneRouters(String node, Map<String, SinkTarget> targets, PreparesTargets preparation, TargetPreparationGroup group,
            ChainAxes axes, Map<Integer, List<String>> chains, Set<String> assembledStreams) {
        this.node = Objects.requireNonNull(node, "node");
        this.targets = Map.copyOf(targets);
        this.preparation = Objects.requireNonNull(preparation, "preparation");
        this.group = group;
        this.axes = axes;
        this.chains = chains == null ? Map.of() : chains.entrySet().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                Map.Entry::getKey, entry -> List.copyOf(entry.getValue())));
        this.assembledStreams = assembledStreams == null ? Set.of() : Set.copyOf(assembledStreams);
    }

    static ProcessorMetaSupplier of(String node, Map<String, SinkTarget> targets, PreparesTargets preparation, TargetPreparationGroup group,
            ChainAxes axes, Map<Integer, List<String>> chains, int plannedMembers) {
        return of(node, targets, preparation, group, axes, chains, plannedMembers, Set.of());
    }

    static ProcessorMetaSupplier of(String node, Map<String, SinkTarget> targets, PreparesTargets preparation, TargetPreparationGroup group,
            ChainAxes axes, Map<Integer, List<String>> chains, int plannedMembers, Set<String> assembledStreams) {
        if (!preparation.supportsParallelKeyMoves()) {
            throw new IllegalArgumentException("sink does not support inspected parallel key moves");
        }
        return PlannedMembersGuard.of(new PreparedSinkLaneRouters(node, targets, preparation, group, axes, chains, assembledStreams),
                plannedMembers);
    }

    @Override
    public void init(Context context) throws Exception {
        this.context = context;
        var evidence = evidence(context, node, preparation, targets, group);
        String name = node;
        var targetTables = targets;
        var chainAxes = axes;
        var inputChains = chains;
        var assembled = assembledStreams;
        SupplierEx<Processor> processors = () -> new SinkLaneRouter(name, targetTables, evidence, chainAxes, inputChains, assembled);
        delegate = ProcessorMetaSupplier.of(ProcessorSupplier.of(processors));
        delegate.init(context);
    }

    @Override
    public boolean initIsCooperative() {
        return false;
    }

    @Override
    public Function<? super Address, ? extends ProcessorSupplier> get(List<Address> addresses) {
        return Objects.requireNonNull(delegate, "router preparation has not completed").get(addresses);
    }

    @Override
    public void close(Throwable failure) throws Exception {
        try {
            if (delegate != null) delegate.close(failure);
        } finally {
            if (context != null) {
                forget(context, node);
                if (group != null) group.forget(context);
            }
        }
    }
    @SuppressWarnings("unchecked")
    static Map<String, TargetKeyConstraints> evidence(Context context, String node, PreparesTargets preparation,
            Map<String, SinkTarget> streams, TargetPreparationGroup group) {
        var finish = group == null ? null : group.verify(context).get(node);
        return (Map<String, TargetKeyConstraints>) context.hazelcastInstance().getUserContext()
                .computeIfAbsent(cacheKey(context, node), ignored -> Map.copyOf(
                        finish != null ? finish.finish() : TargetPreparationStart.prepareConstraints(context, node, preparation, streams)));
    }

    static void forget(Context context, String node) {
        context.hazelcastInstance().getUserContext().remove(cacheKey(context, node));
    }

    private static String cacheKey(Context context, String node) {
        return PreparedSinkLaneRouters.class.getName() + "." + context.jobId() + "." + context.executionId() + "." + node;
    }

}
