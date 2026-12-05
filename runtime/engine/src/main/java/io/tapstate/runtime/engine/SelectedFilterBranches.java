package io.tapstate.runtime.engine;

import com.hazelcast.function.FunctionEx;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.jet.core.DAG;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceKeyMovePreflight;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.spi.transform.RowFilter;
import io.tapstate.spi.transform.TransformPort;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/** Replays an ordinary path for a selected sink, choosing CDC operations from both visibility states. */
final class SelectedFilterBranches {

    private SelectedFilterBranches() {}

    record Path(String source, List<Step.Inline> steps) {
        boolean filtersRows() {
            return steps.stream().anyMatch(step -> step.body() instanceof TransformBody.Filter);
        }

        SupplierEx<TransformPort> factory(String sink, Function<Step, SupplierEx<? extends TransformPort>> bind,
                Map<String, SinkTarget> targets) {
            var factories = steps.stream().map(step -> new Stage(bind.apply(step),
                    step.body() instanceof TransformBody.Filter,
                    step.body() instanceof TransformBody.MapProjection map && map.softDelete() != null)).toList();
            return () -> new Projection(sink, factories, targets);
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
                    Map.copyOf(keyInputs), computedInputs);
        }

        private EarlierInputs earlierInputs(List<String> targetColumns, boolean computedOnly) {
            List<String> columns = targetColumns;
            boolean computed = false;
            Set<String> eventFields = new LinkedHashSet<>();
            for (Step.Inline step : steps.reversed()) {
                if (step.body() instanceof TransformBody.MapProjection map) {
                    Set<String> inputs = new LinkedHashSet<>();
                    for (String column : columns) {
                        if (map.fields().get(column) instanceof FieldRule.Computed rule) {
                            computed = true;
                            var reads = RowExpressions.rowInputs(rule.celExpr());
                            if (reads.requiresOriginalEvent()) eventFields.add(column);
                            inputs.addAll(reads.columns());
                        } else {
                            inputs.addAll(SelectedFilterSourceImages.inputsOf(map, column));
                        }
                    }
                    columns = List.copyOf(inputs);
                }
            }
            if (computedOnly && !computed) return EarlierInputs.NONE;
            return new EarlierInputs(columns, List.copyOf(eventFields));
        }

        private Map<String, EarlierInputs> earlierComputedInputs() {
            Set<String> mappedColumns = new LinkedHashSet<>();
            for (var step : steps) {
                if (step.body() instanceof TransformBody.MapProjection map) mappedColumns.addAll(map.fields().keySet());
            }
            Map<String, EarlierInputs> inputs = new LinkedHashMap<>();
            for (String column : mappedColumns) {
                var earlier = earlierInputs(List.of(column), true);
                if (!earlier.columns().isEmpty() || !earlier.eventFields().isEmpty()) {
                    inputs.put(column, earlier);
                }
            }
            return Map.copyOf(inputs);
        }
    }

    private record EarlierInputs(List<String> columns, List<String> eventFields) implements Serializable {
        private static final EarlierInputs NONE = new EarlierInputs(List.of(), List.of());

        void requireBefore(Envelope row, String sink) {
            if (!eventFields.isEmpty()) throw SelectedFilterSourceImages.missingEarlierImage(row, sink, eventFields);
            SelectedFilterSourceImages.requireBefore(row, sink, columns);
        }
    }

    static List<Path> plan(DAG dag, List<String> upstream, Set<String> rawSources,
            Map<String, Step.Inline> steps, ExecutionShape shape) {
        var paths = new ArrayList<Path>();
        var sources = new LinkedHashSet<String>();
        for (String input : upstream) {
            if (!collect(dag, input, rawSources, steps, shape, List.of(), sources, paths)) return List.of();
        }
        return paths.stream().anyMatch(path -> !path.steps().isEmpty()) ? List.copyOf(paths) : List.of();
    }

    private static boolean collect(DAG dag, String vertex, Set<String> rawSources, Map<String, Step.Inline> steps,
            ExecutionShape shape, List<Step.Inline> downstream, Set<String> sources, List<Path> paths) {
        if (rawSources.contains(vertex)) {
            if (!sources.add(vertex)) return false;
            paths.add(new Path(vertex, List.copyOf(downstream)));
            return true;
        }
        var step = steps.get(vertex);
        if (step == null || shape.isNative(vertex)) return false;
        List<Step.Inline> path = downstream;
        if (!(step.body() instanceof TransformBody.Union)) {
            if (!replayable(step.body())) return false;
            path = new ArrayList<>(downstream);
            path.addFirst(step);
        }
        for (var edge : dag.getInboundEdges(vertex)) {
            if (!collect(dag, edge.getSourceName(), rawSources, steps, shape, path, sources, paths)) return false;
        }
        return true;
    }

    private static boolean replayable(TransformBody body) {
        return switch (body) {
            case TransformBody.Filter filter -> RowExpressions.supportsImageReplay(filter.expr());
            case TransformBody.MapProjection map -> map.fields().values().stream().noneMatch(rule ->
                    rule instanceof FieldRule.Computed computed
                            && !RowExpressions.supportsImageReplay(computed.celExpr()));
            default -> false;
        };
    }

    private record Stage(SupplierEx<? extends TransformPort> factory, boolean filter, boolean softDelete)
            implements Serializable {}

    private static final class Projection implements TransformPort {
        private final String sink;
        private final Map<String, SinkTarget> targets;
        private final List<Stage> stages;
        private final List<TransformPort> ports = new ArrayList<>();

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
                if (port instanceof RowFilter filter) {
                    earlier = earlier && filter.visible(row, true);
                    later = later && filter.visible(row, false);
                    if (!earlier && !later) return List.of();
                } else {
                    if (earlier && !later && row.op() == Op.UPDATE && stages.get(i).softDelete()) {
                        row = retraction(row);
                    }
                    Op inputOp = row.op();
                    row = port.transform(row).getFirst();
                    if (inputOp == Op.DELETE && row.op() == Op.UPDATE) later = earlier;
                }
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

        private List<Envelope> legacy(Envelope row) {
            for (var port : ports) {
                var output = port.transform(row);
                if (output.isEmpty()) return output;
                row = output.getFirst();
            }
            return List.of(row);
        }

        @Override public void close() { closePorts(ports, null); }
    }

    record SourceTarget(String sink, Map<String, SinkTarget> targets, SupplierEx<TransformPort> factory,
            FunctionEx<Object, Object> partitionCheck, SourcePreflightStart.Target coordination,
            boolean filtersRows, Map<String, EarlierInputs> earlierKeyInputs, Map<String, EarlierInputs> earlierComputedInputs)
            implements Serializable {}

    record PreparedTarget(SourceTarget target, Map<String, SinkLaneClaims> claims,
            Map<String, EarlierInputs> earlierKeyInputs) implements Serializable {
        PreparedTarget(SourceTarget target, Map<String, SinkLaneClaims> claims) {
            this(target, claims, requiredEarlierInputs(target, claims));
        }

        private static Map<String, EarlierInputs> requiredEarlierInputs(SourceTarget target, Map<String, SinkLaneClaims> claims) {
            if (target.earlierComputedInputs().isEmpty()) return target.earlierKeyInputs();
            Map<String, EarlierInputs> required = new LinkedHashMap<>(target.earlierKeyInputs());
            claims.forEach((stream, claim) -> {
                if (!claim.explicitMatchFields()) return;
                var match = required.getOrDefault(stream, EarlierInputs.NONE);
                Set<String> columns = new LinkedHashSet<>(match.columns());
                Set<String> eventFields = new LinkedHashSet<>(match.eventFields());
                // A computed value can hide missing evidence for an old secondary key from the prepared router.
                claim.secondaryKeys().stream().flatMap(List::stream).forEach(column -> {
                    var dependency = target.earlierComputedInputs().getOrDefault(column, EarlierInputs.NONE);
                    columns.addAll(dependency.columns());
                    eventFields.addAll(dependency.eventFields());
                });
                required.put(stream, new EarlierInputs(List.copyOf(columns), List.copyOf(eventFields)));
            });
            return Map.copyOf(required);
        }

        EarlierInputs inputsOf(Envelope row) {
            return earlierKeyInputs.getOrDefault(row.src(), EarlierInputs.NONE);
        }
    }

    /** Checks a covered branch while the whole source batch is still in admission. */
    static final class Preflight implements SourceKeyMovePreflight.PreparedRows {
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
