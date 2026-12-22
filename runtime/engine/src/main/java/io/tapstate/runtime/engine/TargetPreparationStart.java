package io.tapstate.runtime.engine;

import com.hazelcast.cluster.Address;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import io.tapstate.spi.sink.TargetKeyConstraints;
import java.security.Permission;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Prepares a sink's target tables as each execution starts, before any writer of that execution exists, and
 * is otherwise the wrapped supplier.
 *
 * <p>The engine initialises the supplier of every vertex on the member coordinating an execution, and only once
 * every one of them has succeeded does it create a single processor anywhere; one that fails fails the
 * execution with no processor created. So a table prepared here is prepared before its first row can be
 * written, once for each execution - including one the engine starts again from the same graph - whichever way
 * the graph came to be submitted.
 */
final class TargetPreparationStart implements ProcessorMetaSupplier {

    private static final long serialVersionUID = 1L;

    private final ProcessorMetaSupplier delegate;
    private final String node;
    private final PreparesTargets targets;
    private final Map<String, SinkTarget> selected;
    private final TargetPreparationGroup group;
    private transient Context context;

    private TargetPreparationStart(ProcessorMetaSupplier delegate, String node, PreparesTargets targets,
            Map<String, SinkTarget> selected, TargetPreparationGroup group) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.node = node;
        this.targets = targets;
        this.selected = selected;
        this.group = group;
    }

    /** Prepare the tables and verify any selected match keys as each execution starts. */
    static ProcessorMetaSupplier of(ProcessorMetaSupplier delegate, String node, PreparesTargets targets,
            Map<String, SinkTarget> byStream, TargetPreparationGroup group) {
        var selected = byStream.entrySet().stream()
                .filter(entry -> entry.getValue().uniqueMatchFields())
                .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));
        return targets == null && selected.isEmpty()
                ? delegate
                : new TargetPreparationStart(delegate, node, targets, selected, group);
    }

    /** What this vertex prepares as each execution starts. */
    PreparesTargets targets() {
        return targets;
    }

    @Override
    public void init(Context context) throws Exception {
        this.context = context;
        var finish = group == null ? null : group.verify(context).get(node);
        // Graphs serialized before match fields were carried here have no selected map.
        if (selected == null || selected.isEmpty()) {
            try {
                targets.prepareTargets(context.hazelcastInstance());
            } catch (io.tapstate.core.common.TapstateException failure) {
                recordUnionRefusal(context.hazelcastInstance(), context, failure);
                throw failure;
            }
        } else {
            Map<String, TargetKeyConstraints> evidence = Map.of();
            if (finish != null) evidence = finish.finish();
            else if (targets != null && targets.supportsSelectedKeyVerification()) {
                evidence = prepareConstraints(context, node, targets, selected);
            }
            for (var entry : selected.entrySet()) {
                if (!entry.getValue().explicitMatchFields() && defersVerifiedCreation(targets, entry.getKey())) {
                    // Existing deferred targets were verified in checkExisting; missing ones verify on first write.
                    continue;
                }
                SinkLaneClaims.requireSelectedKey(node, entry.getKey(), entry.getValue(),
                        evidence.getOrDefault(entry.getKey(), TargetKeyConstraints.unknown()));
            }
        }
        delegate.init(context);
    }

    /** A directly driven supplier may have no member. Keep the original exception in either case. */
    private static void recordUnionRefusal(com.hazelcast.core.HazelcastInstance member, Context context,
                                           io.tapstate.core.common.TapstateException failure) {
        var conflict = io.tapstate.core.common.ConnectorErrorDefinitions.UNION_APPEND_CONFLICT;
        if (member == null || !conflict.code().equals(failure.code().code())) return;
        var safe = new io.tapstate.core.common.FailureFact.PublicFailure(conflict.code(),
                Map.of("table", String.valueOf(failure.args().get("table")),
                        "fields", String.valueOf(failure.args().get("fields"))));
        JobFailureRegistry.of(member).forPlanning(context)
                .record(new io.tapstate.core.common.FailureFact(failure, Map.of(), safe));
    }

    private static boolean defersVerifiedCreation(PreparesTargets targets, String stream) {
        return targets != null && targets.supportsSelectedKeyVerification() && targets.defersCreation(stream);
    }

    static Map<String, TargetKeyConstraints> prepareConstraints(Context context, String node,
            PreparesTargets preparation, Map<String, SinkTarget> streams) {
        var checks = checks(node, streams);
        return checks.isEmpty() ? preparation.prepareTargetConstraints(context.hazelcastInstance())
                : preparation.prepareTargetConstraints(context.hazelcastInstance(), checks);
    }

    static Map<String, java.util.function.Consumer<TargetKeyConstraints>> checks(String node, Map<String, SinkTarget> streams) {
        var checks = new java.util.LinkedHashMap<String, java.util.function.Consumer<TargetKeyConstraints>>();
        streams.forEach((stream, target) -> {
            if (target.uniqueMatchFields()) {
                checks.put(stream, constraints -> SinkLaneClaims.requireSelectedKey(node, stream, target, constraints));
            }
        });
        return Map.copyOf(checks);
    }

    /** Never cooperative: preparing a table is a round trip to the target. */
    @Override
    public boolean initIsCooperative() {
        return false;
    }

    @Override
    public Function<? super Address, ? extends ProcessorSupplier> get(List<Address> addresses) {
        return delegate.get(addresses);
    }

    @Override
    public int preferredLocalParallelism() {
        return delegate.preferredLocalParallelism();
    }

    @Override
    public Permission getRequiredPermission() {
        return delegate.getRequiredPermission();
    }

    @Override
    public Map<String, String> getTags() {
        return delegate.getTags();
    }

    @Override
    public boolean closeIsCooperative() {
        return delegate.closeIsCooperative();
    }

    @Override
    public void close(Throwable error) throws Exception {
        try {
            delegate.close(error);
        } finally {
            if (group != null && context != null) group.forget(context);
        }
    }

    @Override
    public boolean isReusable() {
        return delegate.isReusable();
    }
}
