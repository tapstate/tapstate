package io.tapstate.runtime.engine;

import com.hazelcast.cluster.Address;
import com.hazelcast.function.FunctionEx;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceKeyMovePreflight;
import io.tapstate.spi.transform.TransformPort;
import java.io.Serializable;
import java.security.Permission;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/** Binds downstream routing checks and prepared target evidence to this execution's source. */
final class SourcePreflightStart implements ProcessorMetaSupplier {
    private static final long serialVersionUID = 1L;
    private final ProcessorMetaSupplier delegate;
    private final List<FunctionEx<Object, Object>> routes;
    private final List<Target> targets;
    private final List<Selected> selected;
    private final Prefix prefix;
    private final SourceKeyMovePreflight.Check sourceImages;
    private final List<SelectedFilterBranches.SourceTarget> filterBranches;
    private transient Prepared prepared;
    private transient List<SelectedFilterBranches.PreparedTarget> preparedBranches;
    private transient Context context;

    record Target(String node, Map<String, SinkTarget> streams, PreparesTargets preparation, TargetPreparationGroup group) implements Serializable {}

    record Selected(String node, Map<String, SinkTarget> streams) implements Serializable {}

    record SerialPort(String node, SupplierEx<? extends TransformPort> factory, boolean canExpand, boolean map)
            implements Serializable {}

    record Prefix(String terminal, List<SerialPort> ports) implements Serializable {
        Prefix {
            ports = List.copyOf(ports);
        }
    }

    private SourcePreflightStart(ProcessorMetaSupplier delegate, List<FunctionEx<Object, Object>> routes,
            List<Target> targets, List<Selected> selected, Prefix prefix, SourceKeyMovePreflight.Check sourceImages,
            List<SelectedFilterBranches.SourceTarget> filterBranches) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.routes = List.copyOf(routes);
        this.targets = List.copyOf(targets);
        this.selected = List.copyOf(selected);
        this.prefix = prefix;
        this.sourceImages = sourceImages;
        this.filterBranches = List.copyOf(filterBranches);
    }

    static ProcessorMetaSupplier of(ProcessorMetaSupplier delegate, List<FunctionEx<Object, Object>> routes,
            List<Target> targets, List<Selected> selected, Prefix prefix, SourceKeyMovePreflight.Check sourceImages,
            List<SelectedFilterBranches.SourceTarget> filterBranches) {
        return new SourcePreflightStart(delegate, routes, targets, selected, prefix, sourceImages, filterBranches);
    }

    @Override public void init(Context context) throws Exception {
        this.context = context;
        var claims = new ArrayList<Map<String, SinkLaneClaims>>();
        var explicitStreams = new LinkedHashSet<String>();
        for (var sink : selected) {
            sink.streams().forEach((stream, target) -> {
                if (target.explicitMatchFields()) explicitStreams.add(stream);
            });
        }
        for (var target : targets) {
            var byStream = prepareClaims(context, target);
            claims.add(byStream);
            byStream.forEach((stream, claim) -> {
                if (claim.explicitMatchFields()) explicitStreams.add(stream);
            });
        }
        prepared = new Prepared(routes, List.copyOf(claims), selected, sourceImages, Set.copyOf(explicitStreams));
        var projected = new ArrayList<SelectedFilterBranches.PreparedTarget>();
        for (var branch : filterBranches) {
            var coordination = branch.coordination();
            projected.add(new SelectedFilterBranches.PreparedTarget(branch,
                    coordination == null ? Map.of() : prepareClaims(context, coordination)));
        }
        preparedBranches = List.copyOf(projected);
        delegate.init(context);
    }

    private static Map<String, SinkLaneClaims> prepareClaims(Context context, Target target) {
        var evidence = PreparedSinkLaneRouters.evidence(context, target.node(), target.preparation(), target.streams(), target.group());
        return SinkLaneClaims.prepare(target.node(), target.streams(), evidence);
    }

    @Override public boolean initIsCooperative() {
        return targets.isEmpty() && filterBranches.stream().noneMatch(branch -> branch.coordination() != null)
                && delegate.initIsCooperative();
    }

    @Override public Function<? super Address, ? extends ProcessorSupplier> get(List<Address> addresses) {
        var suppliers = delegate.get(addresses);
        var check = Objects.requireNonNull(prepared, "source preflight is unprepared");
        var serial = prefix;
        var branches = Objects.requireNonNull(preparedBranches, "filter branch preflight is unprepared");
        return address -> new Checked(suppliers.apply(address), check, serial, branches);
    }

    @Override public int preferredLocalParallelism() { return delegate.preferredLocalParallelism(); }
    @Override public Permission getRequiredPermission() { return delegate.getRequiredPermission(); }
    @Override public Map<String, String> getTags() { return delegate.getTags(); }
    @Override public boolean closeIsCooperative() { return delegate.closeIsCooperative(); }
    @Override public boolean isReusable() { return delegate.isReusable(); }

    @Override public void close(Throwable failure) throws Exception {
        try {
            delegate.close(failure);
        } finally {
            if (context != null) {
                targets.forEach(target -> PreparedSinkLaneRouters.forget(context, target.node()));
                filterBranches.forEach(branch -> {
                    if (branch.coordination() != null) PreparedSinkLaneRouters.forget(context, branch.sink());
                });
            }
        }
    }

    record Prepared(List<FunctionEx<Object, Object>> routes,
            List<Map<String, SinkLaneClaims>> targets,
            List<Selected> selected,
            SourceKeyMovePreflight.Check sourceImages,
            Set<String> explicitStreams) implements SourceKeyMovePreflight.Check {
        @Override public void validate(Envelope row) {
            inspect(row);
        }

        @Override public boolean prepare(Envelope row, boolean sourceCandidate) {
            // Validate selected keys before the first network edge can encode their values.
            if (!sourceCandidate && (row.op() == Op.DDL || !explicitStreams.contains(row.src()))) return false;
            return inspect(row) || sourceCandidate;
        }

        boolean hasSelectedKey(String stream) {
            return explicitStreams.contains(stream);
        }

        boolean inspect(Envelope row) {
            routes.forEach(route -> route.apply(row));
            boolean moves = false;
            for (var target : selected) {
                moves |= RoutingKeys.selectedKeyChanges(target.node(), target.streams().get(row.src()), row);
            }
            for (var target : targets) {
                var claims = target.get(row.src());
                if (claims != null) {
                    boolean reservedUpdate = claims.validateAdmission(row);
                    moves |= reservedUpdate && claims.explicitMatchFields();
                }
            }
            return moves;
        }

        @Override public boolean permitsKeyOnlyUpdate(String stream, String key) {
            return targets.stream().map(target -> target.get(stream)).filter(Objects::nonNull)
                    .allMatch(claims -> claims.routesByKeyOnly(key));
        }
    }

    private static final class Checked implements ProcessorSupplier {
        private static final long serialVersionUID = 1L;
        private final ProcessorSupplier delegate;
        private final Prepared check;
        private final Prefix prefix;
        private final List<SelectedFilterBranches.PreparedTarget> filterBranches;

        private Checked(ProcessorSupplier delegate, Prepared check, Prefix prefix,
                List<SelectedFilterBranches.PreparedTarget> filterBranches) {
            this.delegate = delegate;
            this.check = check;
            this.prefix = prefix;
            this.filterBranches = filterBranches;
        }

        @Override public void init(Context context) throws Exception { delegate.init(context); }
        @Override public boolean initIsCooperative() { return delegate.initIsCooperative(); }
        @Override public Collection<? extends Processor> get(int count) {
            var processors = delegate.get(count);
            for (var processor : processors) {
                if (processor instanceof SourceKeyMovePreflight source) {
                    SourceKeyMovePreflight.Check prepared = prefix == null ? check
                            : new SerialTransformPreflight(prefix.ports(), check);
                    source.withKeyMovePreflight(filterBranches.isEmpty() ? prepared
                            : new SelectedFilterBranches.Preflight(prepared, filterBranches));
                }
            }
            return processors;
        }
        @Override public boolean closeIsCooperative() { return delegate.closeIsCooperative(); }
        @Override public void close(Throwable failure) throws Exception { delegate.close(failure); }
        @Override public List<Permission> permissions() { return delegate.permissions(); }
    }
}
