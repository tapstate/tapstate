package io.tapstate.runtime.engine;

import com.hazelcast.function.FunctionEx;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.internal.metrics.DynamicMetricsProvider;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.jet.core.Processor;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceKeyMovePreflight;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.SelectedFilterSourceImages.EarlierInputs;
import io.tapstate.spi.transform.RowFilter;
import io.tapstate.spi.transform.TransformPort;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/** Replays an ordinary path for a selected sink, choosing CDC operations from both visibility states. */
final class SelectedFilterBranches {

    private SelectedFilterBranches() {}

    record Path(String source, List<String> nodes, List<Step.Inline> steps, SelectedMapAdmission admission) {
        boolean filtersRows() {
            return steps.stream().anyMatch(step -> step.body() instanceof TransformBody.Filter);
        }

        SupplierEx<TransformPort> factory(String sink, Function<Step, SupplierEx<? extends TransformPort>> bind,
                Map<String, SinkTarget> targets) {
            return factory(sink, bind, targets, steps, nodes, Set.copyOf(nodes));
        }

        SupplierEx<TransformPort> measuredFactory(String sink, Function<Step, SupplierEx<? extends TransformPort>> bind,
                Map<String, SinkTarget> targets, Set<String> measuredNodes) {
            return factory(sink, bind, targets, steps, nodes, measuredNodes);
        }

        private SupplierEx<TransformPort> factory(String sink, Function<Step, SupplierEx<? extends TransformPort>> bind,
                Map<String, SinkTarget> targets, List<Step.Inline> program, List<String> orderedNodes,
                Set<String> measuredNodes) {
            Map<String, Step.Inline> byNode = new LinkedHashMap<>();
            program.forEach(step -> byNode.put(step.id(), step));
            var factories = orderedNodes.stream().map(node -> {
                var step = byNode.get(node);
                return step == null
                        ? new Stage(node, () -> List::of, false, false, true, measuredNodes.contains(node))
                        : new Stage(node, bind.apply(step), step.body() instanceof TransformBody.Filter,
                                step.body() instanceof TransformBody.MapProjection map && map.softDelete() != null,
                                false, measuredNodes.contains(node));
            }).toList();
            return () -> new Projection(sink, factories, targets);
        }

        SupplierEx<TransformPort> admissionFactory(String sink, Function<Step, SupplierEx<? extends TransformPort>> bind,
                Map<String, SinkTarget> targets, SupplierEx<TransformPort> full) {
            // A mixed sink may also use a legacy stream's physical claims. Preserve its authored input.
            return admission == null || targets.values().stream().anyMatch(target -> !target.explicitMatchFields())
                    ? full : factory(sink, bind, targets, admission.steps(),
                            admission.steps().stream().map(Step::id).toList(), Set.of());
        }

        SourceTarget preflight(String sink, Map<String, SinkTarget> targets, SupplierEx<TransformPort> port,
                boolean rowPartitioned, SourcePreflightStart.Target coordination) {
            var keyInputs = new LinkedHashMap<String, EarlierInputs>();
            targets.forEach((stream, target) -> {
                if (target.explicitMatchFields()) keyInputs.put(stream, earlierInputs(target.keyColumns(), false));
            });
            var partitionCheck = rowPartitioned && coordination == null ? RoutingKeys.forSink(sink, targets, false) : null;
            var computedInputs = coordination == null ? Map.<String, EarlierInputs>of() : earlierComputedInputs();
            return new SourceTarget(sink, targets, port, partitionCheck, coordination, filtersRows(),
                    Map.copyOf(keyInputs), computedInputs, admission == null ? Set.of() : admission.omitted());
        }

        private EarlierInputs earlierInputs(List<String> targetColumns, boolean computedOnly) {
            List<String> columns = targetColumns;
            boolean computed = false;
            Set<String> contextFields = new LinkedHashSet<>();
            for (Step.Inline step : steps.reversed()) {
                if (step.body() instanceof TransformBody.MapProjection map) {
                    Set<String> inputs = new LinkedHashSet<>();
                    for (String column : columns) {
                        computed |= map.fields().get(column) instanceof FieldRule.Computed;
                        var reads = SelectedFilterSourceImages.inputsOf(map, column);
                        if (reads.requiresOriginalContext()) contextFields.add(column);
                        inputs.addAll(reads.columns());
                    }
                    columns = List.copyOf(inputs);
                }
            }
            if (computedOnly && !computed) return EarlierInputs.NONE;
            return new EarlierInputs(columns, List.copyOf(contextFields));
        }

        private Map<String, EarlierInputs> earlierComputedInputs() {
            Set<String> mappedColumns = new LinkedHashSet<>();
            for (var step : steps) {
                if (step.body() instanceof TransformBody.MapProjection map) mappedColumns.addAll(map.fields().keySet());
            }
            Map<String, EarlierInputs> inputs = new LinkedHashMap<>();
            for (String column : mappedColumns) {
                var earlier = earlierInputs(List.of(column), true);
                if (!earlier.columns().isEmpty() || !earlier.contextFields().isEmpty()) {
                    inputs.put(column, earlier);
                }
            }
            return Map.copyOf(inputs);
        }
    }

    static List<Path> plan(Map<String, List<String>> inputs, List<String> upstream, Set<String> rawSources,
            Map<String, Step.Inline> steps, ExecutionShape shape) {
        var paths = new ArrayList<Path>();
        var sources = new LinkedHashSet<String>();
        var expressions = new java.util.HashMap<String, RowExpressions.RowInputs>();
        Function<String, RowExpressions.RowInputs> analyze = expr -> expressions.computeIfAbsent(expr, RowExpressions::rowInputs);
        for (String input : upstream) {
            if (!collect(inputs, input, rawSources, steps, List.of(), sources, paths, analyze)) return List.of();
        }
        // Filter branches replay directly from the source, independently of a shared parallel
        // vertex. A plain Map branch uses the original edges and needs their serial ordering.
        if (paths.stream().noneMatch(Path::filtersRows)
                && paths.stream().flatMap(path -> path.nodes().stream()).anyMatch(shape::isNative)) return List.of();
        return paths.stream().anyMatch(path -> !path.steps().isEmpty()) ? List.copyOf(paths) : List.of();
    }

    private static boolean collect(Map<String, List<String>> inputs, String vertex, Set<String> rawSources, Map<String, Step.Inline> steps,
            List<Step.Inline> downstream, Set<String> sources, List<Path> paths,
            Function<String, RowExpressions.RowInputs> analyze) {
        if (rawSources.contains(vertex)) {
            if (!sources.add(vertex)) return false;
            var program = downstream.stream().filter(step -> !(step.body() instanceof TransformBody.Union)).toList();
            SelectedMapAdmission admission = null;
            if (program.stream().anyMatch(step -> !replayable(step.body(), analyze))) {
                if (program.stream().noneMatch(step -> step.body() instanceof TransformBody.Filter)) return false;
                admission = SelectedMapAdmission.forFilteredPath(program, analyze);
                if (admission == null) return false;
            }
            paths.add(new Path(vertex, downstream.stream().map(Step::id).toList(), program, admission));
            return true;
        }
        var step = steps.get(vertex);
        if (step == null) return false;
        if (!(step.body() instanceof TransformBody.Union || step.body() instanceof TransformBody.MapProjection
                || step.body() instanceof TransformBody.Filter)) return false;
        var path = new ArrayList<>(downstream);
        path.addFirst(step);
        for (String input : inputs.get(vertex)) {
            if (!collect(inputs, input, rawSources, steps, path, sources, paths, analyze)) return false;
        }
        return true;
    }

    private static boolean replayable(TransformBody body, Function<String, RowExpressions.RowInputs> analyze) {
        return switch (body) {
            case TransformBody.Filter filter -> analyze.apply(filter.expr()).supportsFilterReplay();
            case TransformBody.MapProjection map -> map.fields().values().stream().noneMatch(rule ->
                    rule instanceof FieldRule.Computed computed
                            && !analyze.apply(computed.celExpr()).supportsImageReplay());
            default -> false;
        };
    }

    static void initializeMetrics(TransformPort port, Processor.Context context) {
        if (port instanceof Projection projection) projection.initializeMetrics(context);
    }

    static void collectMetrics(TransformPort port, MetricDescriptor descriptor, MetricsCollectionContext context) {
        if (port instanceof Projection projection) projection.provideDynamicMetrics(descriptor, context);
    }

    private record Stage(String node, SupplierEx<? extends TransformPort> factory, boolean filter, boolean softDelete,
            boolean merge, boolean measured) implements Serializable {}

    private static final class Projection implements TransformPort, DynamicMetricsProvider {
        private final String sink;
        private final Map<String, SinkTarget> targets;
        private final List<Stage> stages;
        private final List<TransformPort> ports = new ArrayList<>();
        private final java.util.concurrent.atomic.AtomicReference<NodeFlowObservation[]> observations =
                new java.util.concurrent.atomic.AtomicReference<>();

        private void initializeMetrics(Processor.Context context) {
            var measured = new NodeFlowObservation[stages.size()];
            for (int index = 0; index < stages.size(); index++) {
                var stage = stages.get(index);
                if (stage.measured()) {
                    measured[index] = stage.merge()
                            ? NodeFlowObservation.forMerge(context, stage.node())
                            : NodeFlowObservation.forTransform(context, stage.node());
                }
            }
            observations.set(measured);
        }

        Projection(String sink, List<Stage> stages, Map<String, SinkTarget> targets) {
            this.sink = sink;
            this.targets = targets;
            this.stages = stages;
            try {
                for (var stage : stages) {
                    TransformPort port = stage.factory().get();
                    ports.add(port);
                    if (stage.filter() && !(port instanceof RowFilter)) {
                        throw new IllegalStateException("a selected filter must expose row-image visibility");
                    }
                }
            } catch (RuntimeException | Error failure) {
                closePorts(ports, failure);
                throw failure;
            }
        }

        @Override public List<Envelope> transform(Envelope row) {
            if (row.op() == Op.DDL) return List.of(row);
            var selected = targets.get(row.src());
            if (selected == null || !selected.explicitMatchFields()) return legacy(row);
            boolean earlier = row.before() != null;
            boolean later = row.after() != null;
            if ((row.op() == Op.UPDATE && (!earlier || !later)) || (row.op() == Op.DELETE && !earlier)) {
                throw new TapstateException(EngineError.ROUTING_KEY_MISSING, Map.of("node", sink, "stream", row.src(),
                        "columns", String.join(", ", selected.keyColumns())), null);
            }
            for (int i = 0; i < ports.size(); i++) {
                var port = ports.get(i);
                var observation = observation(i);
                if (stages.get(i).merge()) {
                    if (observation != null) observation.offered(row, true);
                    continue;
                }
                long started = observation == null ? 0 : System.nanoTime();
                boolean succeeded = false;
                int outputs = 0;
                try {
                    if (port instanceof RowFilter filter) {
                        earlier = earlier && filter.visible(row, true);
                        later = later && filter.visible(row, false);
                        outputs = earlier || later ? 1 : 0;
                    } else {
                        if (earlier && !later && row.op() == Op.UPDATE && stages.get(i).softDelete()) {
                            row = retraction(row);
                        }
                        Op inputOp = row.op();
                        row = port.transform(row).getFirst();
                        if (inputOp == Op.DELETE && row.op() == Op.UPDATE) later = earlier;
                        outputs = 1;
                    }
                    succeeded = true;
                } finally {
                    if (observation != null) {
                        observation.recordTransform(started, System.nanoTime(), succeeded, outputs);
                    }
                }
                if (port instanceof RowFilter && !earlier && !later) return List.of();
            }
            if (earlier && !later && row.op() != Op.DELETE) {
                return List.of(retraction(row));
            }
            if (later && !earlier && row.op() == Op.UPDATE) {
                return List.of(new Envelope(Op.INSERT, row.ts(), row.src(), null, row.after(),
                        row.schema(), row.positions(), row.removed()));
            }
            return List.of(row);
        }

        private static Envelope retraction(Envelope row) {
            return new Envelope(Op.DELETE, row.ts(), row.src(), row.before(), null,
                    row.schema(), row.positions(), row.removed());
        }

        private NodeFlowObservation observation(int index) {
            var measured = observations.get();
            return measured == null ? null : measured[index];
        }

        private List<Envelope> legacy(Envelope row) {
            for (int index = 0; index < ports.size(); index++) {
                var observation = observation(index);
                if (stages.get(index).merge()) {
                    if (observation != null) observation.offered(row, true);
                    continue;
                }
                long started = observation == null ? 0 : System.nanoTime();
                List<Envelope> output = null;
                try {
                    output = Objects.requireNonNull(ports.get(index).transform(row), "transform output");
                } finally {
                    if (observation != null) {
                        observation.recordTransform(started, System.nanoTime(), output != null,
                                output == null ? 0 : output.size());
                    }
                }
                if (output.isEmpty()) return output;
                row = output.getFirst();
            }
            return List.of(row);
        }

        @Override
        public void provideDynamicMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
            var measured = observations.get();
            if (measured == null) return;
            for (int index = 0; index < measured.length; index++) {
                var observation = measured[index];
                if (observation != null) observation.collect(descriptor, context);
            }
        }

        @Override public void close() {
            var measured = observations.get();
            if (measured != null) {
                for (int index = 0; index < measured.length; index++) {
                    var observation = measured[index];
                    if (observation != null) observation.stop();
                }
            }
            closePorts(ports, null);
        }
    }

    record SourceTarget(String sink, Map<String, SinkTarget> targets, SupplierEx<TransformPort> factory,
            FunctionEx<Object, Object> partitionCheck, SourcePreflightStart.Target coordination,
            boolean filtersRows, Map<String, EarlierInputs> earlierKeyInputs, Map<String, EarlierInputs> earlierComputedInputs, Set<String> omitted)
            implements Serializable {}

    record PreparedTarget(SourceTarget target, Map<String, SinkLaneClaims> claims,
            Map<String, EarlierInputs> earlierKeyInputs, Map<String, List<String>> unavailableKeys) implements Serializable {
        PreparedTarget(SourceTarget target, Map<String, SinkLaneClaims> claims) {
            this(target, claims, requiredEarlierInputs(target, claims), unavailableKeys(target, claims));
        }

        private static Map<String, List<String>> unavailableKeys(SourceTarget target, Map<String, SinkLaneClaims> claims) {
            if (target.omitted().isEmpty()) return Map.of();
            var result = new LinkedHashMap<String, List<String>>();
            target.targets().forEach((stream, sink) -> {
                if (!sink.explicitMatchFields()) return;
                var keys = new LinkedHashSet<>(sink.keyColumns());
                var claim = claims.get(stream);
                if (claim != null) claim.secondaryKeys().forEach(keys::addAll);
                keys.retainAll(target.omitted());
                if (!keys.isEmpty()) result.put(stream, List.copyOf(keys));
            });
            return Map.copyOf(result);
        }

        private static Map<String, EarlierInputs> requiredEarlierInputs(SourceTarget target, Map<String, SinkLaneClaims> claims) {
            if (target.earlierComputedInputs().isEmpty()) return target.earlierKeyInputs();
            Map<String, EarlierInputs> required = new LinkedHashMap<>(target.earlierKeyInputs());
            claims.forEach((stream, claim) -> {
                if (!claim.explicitMatchFields()) return;
                var match = required.getOrDefault(stream, EarlierInputs.NONE);
                Set<String> columns = new LinkedHashSet<>(match.columns());
                Set<String> contextFields = new LinkedHashSet<>(match.contextFields());
                // A computed value can hide missing evidence for an old secondary key from the prepared router.
                claim.secondaryKeys().stream().flatMap(List::stream).forEach(column -> {
                    var dependency = target.earlierComputedInputs().getOrDefault(column, EarlierInputs.NONE);
                    columns.addAll(dependency.columns());
                    contextFields.addAll(dependency.contextFields());
                });
                required.put(stream, new EarlierInputs(List.copyOf(columns), List.copyOf(contextFields)));
            });
            return Map.copyOf(required);
        }

        EarlierInputs inputsOf(Envelope row) {
            return earlierKeyInputs.getOrDefault(row.src(), EarlierInputs.NONE);
        }
    }

    /** Checks a covered branch while the whole source batch is still in admission. */
    static final class Preflight implements SourceKeyMovePreflight.PreparedRows, DynamicMetricsProvider {
        private final SourceKeyMovePreflight.Check base;
        private final List<PreparedTarget> targets;
        private transient List<TransformPort> ports;

        Preflight(SourceKeyMovePreflight.Check base, List<PreparedTarget> targets) {
            this.base = base;
            this.targets = targets;
        }

        @Override public void validate(Envelope row) { prepare(row, true); }

        @Override public boolean prepare(Envelope row, boolean sourceCandidate) {
            if (row.op() != Op.UPDATE && row.op() != Op.DELETE) return base.prepare(row, sourceCandidate);
            for (var branch : targets) {
                var target = branch.target();
                if (!target.filtersRows()) branch.inputsOf(row).requireBefore(row, target.sink());
            }
            boolean moves = base.prepare(row, sourceCandidate);
            for (int i = 0; i < targets.size(); i++) {
                var branch = targets.get(i);
                var target = branch.target();
                if (target.factory() == null) continue;
                var selected = target.targets().get(row.src());
                var claims = branch.claims().get(row.src());
                if (selected == null || (!selected.explicitMatchFields() && claims == null)) continue;
                if (ports == null) ports = new ArrayList<>(java.util.Collections.nCopies(targets.size(), null));
                var port = ports.get(i);
                if (port == null) {
                    port = target.factory().get();
                    ports.set(i, port);
                }
                for (var output : port.transform(row)) {
                    var unavailable = branch.unavailableKeys().get(row.src());
                    if (unavailable != null) {
                        branch.inputsOf(row).requireBefore(row, target.sink());
                        throw SelectedFilterSourceImages.missingEarlierImage(row, target.sink(), unavailable);
                    }
                    if (target.filtersRows() && output.before() != null) {
                        branch.inputsOf(row).requireBefore(row, target.sink());
                    }
                    if (target.partitionCheck() != null) target.partitionCheck().apply(output);
                    moves |= RoutingKeys.selectedKeyChanges(target.sink(), selected, output);
                    if (claims != null) moves |= claims.validateAdmission(output);
                }
            }
            return moves;
        }

        @Override
        public void provideDynamicMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
            if (base instanceof DynamicMetricsProvider provider) provider.provideDynamicMetrics(descriptor, context);
        }

        @Override public SourceKeyMovePreflight.Check sourceImages() { return base.sourceImages(); }

        @Override public Object emission(Envelope row) {
            return base instanceof SourceKeyMovePreflight.PreparedRows prepared ? prepared.emission(row) : row;
        }

        @Override public void close() {
            try {
                if (ports != null) closePorts(ports, null);
            } finally {
                if (base instanceof SourceKeyMovePreflight.PreparedRows prepared) prepared.close();
            }
        }
    }

    private static void closePorts(List<TransformPort> ports, Throwable previous) {
        Throwable failure = previous;
        for (var port : ports) {
            if (port == null) continue;
            try {
                port.close();
            } catch (RuntimeException | Error closing) {
                if (failure == null) failure = closing;
                else if (failure != closing) failure.addSuppressed(closing);
            }
        }
        if (failure == previous) return;
        if (failure instanceof RuntimeException runtime) throw runtime;
        if (failure instanceof Error error) throw error;
    }
}
