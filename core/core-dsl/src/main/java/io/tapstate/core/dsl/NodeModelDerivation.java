package io.tapstate.core.dsl;

import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.sql.JoinPlan;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/** Derives static node models from a captured logical graph and caller-supplied source models. */
public final class NodeModelDerivation {
    private NodeModelDerivation() { }

    /** A resolved source-table vertex. A null model means that vertex has no captured model. */
    public record SourceNode(String key, String binding, String sourceId, String table, String stream, NodeColumns model) {
        public SourceNode {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(binding, "binding");
            Objects.requireNonNull(sourceId, "sourceId");
            Objects.requireNonNull(table, "table");
            Objects.requireNonNull(stream, "stream");
        }
    }

    public enum DiagnosticKind {
        MISSING_SOURCE_MODEL,
        UNRESOLVED_PRODUCER,
        INCOMPLETE_REGEX,
        UNKNOWN_OUTPUT
    }

    /** A diagnostic stays attached to the graph branch that encountered it. */
    public record Diagnostic(String nodeId, String reference, DiagnosticKind kind,
            String detail, String originNode, String predecessorNode) { }

    public enum ResolutionFailureKind {
        SOURCE_TABLE_NOT_DISCOVERED,
        SOURCE_TABLE_AMBIGUOUS,
        FROM_REGEX_INVALID,
        FROM_REGEX_EMPTY
    }

    /** A structural reference error for the app boundary to translate to its coded error contract. */
    public record ResolutionFailure(ResolutionFailureKind kind, String reference,
            String sourceId, String table, List<String> sources, String detail) {
        public ResolutionFailure {
            sources = List.copyOf(sources);
        }
    }

    /** Both the node's own answer and the model carried forward for existing runtime behavior. */
    public record NodeDerivation(NodeColumns output, NodeColumns authoredOutput,
            Map<String, NodeColumns> inputs, Object authored, boolean inherited,
            List<Diagnostic> diagnostics) {
        public NodeDerivation {
            inputs = immutableMap(inputs);
            diagnostics = boundedDiagnostics(diagnostics);
        }
    }

    public record Result(Map<String, NodeDerivation> nodes,
            Map<String, Map<String, NodeColumns>> resolvedInputs,
            Map<String, List<Diagnostic>> unresolvedBranches,
            List<ResolutionFailure> resolutionFailures) {
        public Result {
            nodes = immutableMap(nodes);
            Map<String, Map<String, NodeColumns>> copiedInputs = new LinkedHashMap<>();
            resolvedInputs.forEach((node, inputs) -> copiedInputs.put(node, immutableMap(inputs)));
            resolvedInputs = Collections.unmodifiableMap(copiedInputs);
            Map<String, List<Diagnostic>> copied = new LinkedHashMap<>();
            unresolvedBranches.forEach((node, diagnostics) -> copied.put(node, boundedDiagnostics(diagnostics)));
            unresolvedBranches = Collections.unmodifiableMap(copied);
            resolutionFailures = List.copyOf(resolutionFailures);
        }

        /** Compatibility view of every resolved node's carried/runtime model. */
        public Map<String, NodeColumns> models() {
            Map<String, NodeColumns> result = new LinkedHashMap<>();
            nodes.forEach((id, node) -> result.put(id, node.output()));
            return Collections.unmodifiableMap(result);
        }
    }

    /**
     * Derives transform and inline-view models. Source models are snapshots: absent models leave only
     * their dependent branches unresolved. This method has no store, connector, or runtime dependency.
     */
    public static Result derive(PipelineResource pipeline, List<SourceNode> sourceNodes,
            Set<String> sourceIds, Map<String, JoinPlan> compiledJoins, boolean incompleteSources) {
        return derive(pipeline, references(pipeline, sourceNodes, sourceIds), compiledJoins, incompleteSources, null, Map.of(), null);
    }

    public record EvidenceResult(Result derivation, Map<String, NodeModelEvidence> outputs) {
        public EvidenceResult { outputs = immutableMap(outputs); }
    }

    /** Captured constraints use the resolved source vertex key. Evidence follows the same graph walk as the shapes. */
    public static EvidenceResult deriveWithEvidence(PipelineResource pipeline, List<SourceNode> sources,
            Set<String> sourceIds, Map<String, JoinPlan> joins, boolean incompleteSources,
            Map<String, List<NodeModelEvidence.SourceIdentity>> constraints) {
        return deriveWithEvidence(pipeline, sources, sourceIds, joins, incompleteSources, constraints, null);
    }

    public static EvidenceResult deriveWithEvidence(PipelineResource pipeline, List<SourceNode> sources,
            Set<String> sourceIds, Map<String, JoinPlan> joins, boolean incompleteSources,
            Map<String, List<NodeModelEvidence.SourceIdentity>> constraints, JsNodeModel.Analyzer scripts) {
        var evidence = sourceEvidence(sources, constraints, scripts);
        return deriveWithEvidence(pipeline, sources, sourceIds, joins, incompleteSources, evidence);
    }

    /** Assemble current input branches from verified row models, retaining their output identity proofs. */
    public static EvidenceResult deriveAssemblyWithEvidence(PipelineResource pipeline, List<SourceNode> sources,
            Map<String, JoinPlan> joins, Map<String, List<NodeModelEvidence.SourceIdentity>> constraints, JsNodeModel.Analyzer scripts,
            Set<String> selected, Map<String, StreamOutput> boundaries) {
        var evidence = sourceEvidence(sources, constraints, scripts);
        var supplied = new LinkedHashMap<String, NodeDerivation>();
        boundaries.forEach((id, model) -> {
            var columns = model.columns();
            supplied.put(id, new NodeDerivation(columns, columns, Map.of(), null, false, List.of()));
            evidence.outputs.put(id, model.evidence());
        });
        var graph = references(pipeline, sources, Set.copyOf(pipeline.sourceBindings()));
        return new EvidenceResult(derive(pipeline, graph, joins, false, selected, supplied, evidence), evidence.outputs);
    }

    private static EvidenceWalk sourceEvidence(List<SourceNode> sources,
            Map<String, List<NodeModelEvidence.SourceIdentity>> constraints, JsNodeModel.Analyzer scripts) {
        var evidence = new EvidenceWalk(scripts, false);
        for (var source : sources) {
            evidence.outputs.put(source.key(), NodeModelEvidence.source(source, constraints.getOrDefault(source.key(), List.of())));
        }
        return evidence;
    }

    /**
     * Publication and startup analyze current physical source evidence, while formal history continues
     * to record a script's incoming columns. Both projections resolve each edge in the same graph walk.
     * The returned derivation is suitable for recording and pinning; outputs report node-level proof.
     * A target with multiple physical streams uses the per-stream model before choosing a key.
     */
    public static EvidenceResult deriveForRecording(PipelineResource pipeline, List<SourceNode> sources,
            Set<String> sourceIds, Map<String, JoinPlan> joins, boolean incompleteSources,
            Map<String, NodeModelEvidence> sourceEvidence, JsNodeModel.Analyzer scripts) {
        var evidence = new EvidenceWalk(Objects.requireNonNull(scripts), true);
        for (var source : sources) {
            var captured = sourceEvidence.get(source.key());
            evidence.outputs.put(source.key(), captured == null ? NodeModelEvidence.unknown() : captured);
        }
        return deriveWithEvidence(pipeline, sources, sourceIds, joins, incompleteSources, evidence);
    }

    private static EvidenceResult deriveWithEvidence(PipelineResource pipeline, List<SourceNode> sources,
            Set<String> sourceIds, Map<String, JoinPlan> joins, boolean incompleteSources, EvidenceWalk evidence) {
        var result = derive(pipeline, references(pipeline, sources, sourceIds), joins, incompleteSources, null, Map.of(), evidence);
        return new EvidenceResult(result, evidence.outputs);
    }

    private static final class EvidenceWalk {
        private final JsNodeModel.Analyzer scripts;
        private final boolean keepRecordedShapes;
        private final Map<String, NodeModelEvidence> outputs = new LinkedHashMap<>();
        /** Only nodes whose current proof and recorded output diverge need a second input shape. */
        private final Map<String, NodeColumns> differences = new HashMap<>();

        EvidenceWalk(JsNodeModel.Analyzer scripts, boolean keepRecordedShapes) {
            this.scripts = scripts;
            this.keepRecordedShapes = keepRecordedShapes;
        }

        NodeColumns step(Step.Inline step, InputResolution resolved, JoinPlan join) {
            var inputs = resolved.provenInputs();
            var script = scripts != null && step.body() instanceof TransformBody.Js js
                    ? JsStreamModel.derive(step.id(), js.script(), inputs, resolved.evidence(), scripts) : null;
            NodeColumns inferred;
            NodeModelEvidence model;
            if (script != null) {
                inferred = script.columns();
                model = script.evidence();
            } else if (keepRecordedShapes && !resolved.sharedInputs()) {
                try {
                    inferred = NodeColumns.of(step.id(), step.body(), inputs, join);
                    model = NodeModelEvidence.transform(step.id(), step.body(), inferred, resolved.evidence(), join);
                } catch (io.tapstate.core.common.TapstateException refused) {
                    // Preserve unchanged publish/start recording when unproven JS outputs collide with downstream rules.
                    inferred = NodeColumns.unknown(step.id() + ": " + refused.code().code());
                    model = NodeModelEvidence.withScriptHistory(NodeModelEvidence.unknown(), resolved.evidence());
                }
            } else {
                inferred = NodeColumns.of(step.id(), step.body(), inputs, join);
                model = NodeModelEvidence.transform(step.id(), step.body(), inferred, resolved.evidence(), join);
            }
            outputs.put(step.id(), model);
            if (!keepRecordedShapes) {
                if (!inferred.known()) differences.put(step.id(), inferred);
                return inferred;
            }
            if (script == null && resolved.sharedInputs()) return inferred;

            var recorded = NodeColumns.of(step.id(), step.body(), resolved.inputs(), join);
            if (!inferred.equals(carried(recorded, resolved.inputs()))) differences.put(step.id(), inferred);
            return recorded;
        }

        void view(ViewBlock.Inline view, InputResolution resolved, NodeColumns recorded) {
            var inferred = resolved.sharedInputs() ? recorded
                    : NodeColumns.of(view, NodeColumns.merged(resolved.provenInputs().values()));
            outputs.put(view.id(), NodeModelEvidence.transform(view.id(), view, inferred, resolved.evidence(), null));
        }
    }

    private static NodeColumns carried(NodeColumns authored, Map<String, NodeColumns> inputs) {
        return authored.known() ? authored : NodeColumns.merged(inputs.values());
    }

    /** The input snapshot and producer references for one edit revision. */
    public static final class EditGraph {
        private final PipelineResource pipeline;
        private final ReferenceGraph graph;
        private final Map<String, Set<String>> consumers = new LinkedHashMap<>();
        private final Map<String, Set<String>> parents = new LinkedHashMap<>();
        private final Map<String, String> sourceByStream = new LinkedHashMap<>();
        private final Set<String> assemblies = new LinkedHashSet<>();
        private final Map<FromRef, List<String>> resolvedReferences = new java.util.concurrent.ConcurrentHashMap<>();

        private EditGraph(PipelineResource pipeline, ReferenceGraph graph) {
            this.pipeline = pipeline;
            this.graph = graph;
            graph.vertices().forEach((key, source) -> sourceByStream.put(source.stream(), key));
            if (pipeline.transforms() != null) {
                for (Step step : pipeline.transforms()) {
                    if (step instanceof Step.Inline inline) {
                        index(inline.id(), inputsOf(inline.from()));
                        if (inline.body() instanceof TransformBody.Nest || inline.body() instanceof TransformBody.Join
                                || inline.body() instanceof TransformBody.Aggregate) assemblies.add(inline.id());
                    }
                }
            }
            if (pipeline.view() instanceof ViewBlock.Inline view) index(view.id(), List.of(flowInput(view.from())));
        }

        private boolean unresolved;

        private List<String> producers(FromRef ref) {
            return resolvedReferences.computeIfAbsent(ref, key -> {
                var failures = new ArrayList<ResolutionFailure>();
                var result = graph.upstreams(key, failures);
                if (!failures.isEmpty() || result.isEmpty()) unresolved = true;
                return result;
            });
        }

        /** Stop each incoming path at its nearest retained row model. Never hide a resolution diagnostic. */
        public boolean visitUpstreamStages(List<FromRef> outputs, StreamPath path, java.util.function.Predicate<String> restored) {
            if (unresolved) return false;
            // A target also needs the assembly's original table descriptors, even when a later row stage is available.
            boolean assemblyRestored = path.assembly() != null && restored.test(path.assembly());
            var pending = new ArrayDeque<String>();
            outputs.forEach(ref -> pending.addAll(producers(ref)));
            var seen = new HashSet<String>();
            while (!pending.isEmpty()) {
                String id = pending.removeFirst();
                if (!seen.add(id) || !path.carriers().contains(id) || assemblies.contains(id)) continue;
                if (parents.containsKey(id) && !restored.test(id)) pending.addAll(parents.get(id));
            }
            return assemblyRestored;
        }

        /** A row-wise prefix with one physical input has the same complete model in both graph walks. */
        public Map<String, String> assemblyRowInputs(String assembly) {
            if (unresolved) return Map.of();
            var found = new LinkedHashMap<String, String>();
            var pending = new ArrayDeque<>(parents.getOrDefault(assembly, Set.of()));
            var seen = new HashSet<String>();
            while (!pending.isEmpty()) {
                String id = pending.removeFirst();
                if (!seen.add(id) || graph.vertices().containsKey(id)) continue;
                String origin = linearSource(id);
                if (origin != null) found.put(id, origin);
                else pending.addAll(parents.getOrDefault(id, Set.of()));
            }
            return found;
        }

        private Map<String, String> linearParents;
        private final Map<String, String> linearOrigins = new HashMap<>();

        private String linearSource(String id) {
            if (linearParents == null) {
                linearParents = new HashMap<>();
                for (var step : pipeline.transforms()) {
                    if (!(step instanceof Step.Inline row) || !(row.body() instanceof TransformBody.MapProjection
                            || row.body() instanceof TransformBody.Filter || row.body() instanceof TransformBody.Unwind
                            || row.body() instanceof TransformBody.Union || row.body() instanceof TransformBody.Js)) continue;
                    var inputs = parents.getOrDefault(row.id(), Set.of());
                    if (inputs.size() == 1 && inputsOf(row.from()).size() == 1) linearParents.put(row.id(), inputs.iterator().next());
                }
            }

            var seen = new HashSet<String>();
            while (id != null && !graph.vertices().containsKey(id)) {
                if (linearOrigins.containsKey(id)) {
                    id = linearOrigins.get(id);
                    break;
                }
                id = seen.add(id) ? linearParents.get(id) : null;
            }
            for (String row : seen) linearOrigins.put(row, id);
            return id;
        }

        /** Select every input needed for this assembly, stopping at verified complete row models. */
        public Set<String> neededFor(String assembly, Set<String> supplied) {
            var selected = new LinkedHashSet<String>();
            var pending = new ArrayDeque<>(List.of(assembly));
            while (!pending.isEmpty()) {
                String id = pending.removeFirst();
                if (supplied.contains(id) || !selected.add(id)) continue;
                pending.addAll(parents.getOrDefault(id, Set.of()));
            }
            return selected;
        }

        private void index(String node, List<InputRef> inputs) {
            for (InputRef input : inputs) {
                // Resolution diagnostics are returned by derive for the selected branch.
                for (String key : producers(input.reference())) {
                    consumers.computeIfAbsent(key, ignored -> new LinkedHashSet<>()).add(node);
                    parents.computeIfAbsent(node, ignored -> new LinkedHashSet<>()).add(key);
                }
            }
        }

        public record StreamPath(Set<String> dependencies, Set<String> carriers, String assembly) {
            /** Assembly inputs build the stream; downstream row operators see only nodes carrying it. */
            public Set<String> inputsTo(String node) {
                return carriers.contains(node) && !node.equals(assembly) ? carriers : dependencies;
            }
        }

        /**
         * Prepare the dependencies of each arriving stream without deriving columns. A stream created by
         * Nest, Join or Aggregate depends on every input to that assembly. Row-wise operators after it
         * depend on the branch carrying that stream. Resolve regex terminals once for the whole selection.
         */
        public java.util.function.Function<String, StreamPath> streamPaths(List<FromRef> terminals) {
            var roots = new LinkedHashSet<String>();
            for (var ref : terminals) roots.addAll(producers(ref));
            var upstream = ancestors(roots);
            return stream -> {
                String origin = assemblies.contains(stream) ? stream : sourceByStream.get(stream);
                if (origin == null || !upstream.contains(origin)) return new StreamPath(Set.of(), Set.of(), null);
                var carriers = new LinkedHashSet<>(Set.of(origin));
                var walk = new ArrayDeque<String>();
                walk.add(origin);
                while (!walk.isEmpty()) {
                    for (String next : consumers.getOrDefault(walk.removeFirst(), Set.of())) {
                        if (upstream.contains(next) && !assemblies.contains(next) && carriers.add(next)) walk.addLast(next);
                    }
                }
                var path = Collections.unmodifiableSet(carriers);
                if (!assemblies.contains(origin)) return new StreamPath(path, path, null);
                var dependencies = ancestors(Set.of(origin));
                dependencies.addAll(carriers);
                return new StreamPath(Collections.unmodifiableSet(dependencies), path, origin);
            };
        }

        public java.util.function.Function<String, Set<String>> streamDependencies(List<FromRef> terminals) {
            var paths = streamPaths(terminals);
            return stream -> paths.apply(stream).dependencies();
        }

        /** Source vertex keys whose discovered primary keys supply the write key of {@code nodeId}. */
        public Set<String> writeKeySources(String nodeId) {
            var found = new LinkedHashSet<String>();
            var pending = new ArrayDeque<String>();
            pending.add(nodeId);
            var seen = new HashSet<String>();
            while (!pending.isEmpty()) {
                String id = pending.removeFirst();
                if (!seen.add(id)) continue;
                if (graph.vertices().containsKey(id)) {
                    found.add(id);
                    continue;
                }
                Step step = stepOf(pipeline, id);
                if (step instanceof Step.Inline inline) {
                    for (FromRef input : Wiring.writeKeyInputs(inline.from(), inline.body())) {
                        pending.addAll(producers(input));
                    }
                    continue;
                }
                if (pipeline.view() instanceof ViewBlock.Inline view && view.id().equals(id)) {
                    pending.addAll(producers(view.from()));
                }
            }
            return Collections.unmodifiableSet(found);
        }

        /**
         * Index a flow's resolved producers once. A stream fingerprint needs their order and grouping
         * (one regex may merge several producers), but only for producers on that stream's dependency path.
         */
        public List<FromRef> activeReferences(List<FromRef> references, Set<String> active) {
            List<FromRef> matched = references.stream()
                    .filter(ref -> producers(ref).stream().anyMatch(active::contains))
                    .toList();
            return matched.isEmpty() ? List.copyOf(references) : matched;
        }

        public java.util.function.Function<Set<String>, List<List<String>>> projectedInputs(List<FromRef> references) {
            return projectedInputs(references, java.util.function.Function.identity());
        }

        public java.util.function.Function<Set<String>, List<List<String>>> projectedInputs(List<FromRef> references,
                java.util.function.Function<String, String> producerName) {
            record Input(int group, int order, String producer) {}
            var byProducer = new HashMap<String, List<Input>>();
            int order = 0;
            for (int group = 0; group < references.size(); group++) {
                for (String key : producers(references.get(group))) {
                    byProducer.computeIfAbsent(key, ignored -> new ArrayList<>()).add(new Input(group, order++, producerName.apply(key)));
                }
            }
            return dependencies -> {
                var active = new ArrayList<Input>();
                if (dependencies.size() < byProducer.size()) {
                    for (String key : dependencies) active.addAll(byProducer.getOrDefault(key, List.of()));
                } else {
                    byProducer.forEach((key, positions) -> { if (dependencies.contains(key)) active.addAll(positions); });
                }
                active.sort(java.util.Comparator.comparingInt(Input::order));
                var result = new ArrayList<List<String>>();
                int previous = -1;
                for (var input : active) {
                    if (input.group() != previous) result.add(new ArrayList<>());
                    result.getLast().add(input.producer());
                    previous = input.group();
                }
                return result;
            };
        }

        private LinkedHashSet<String> ancestors(Set<String> roots) {
            var found = new LinkedHashSet<>(roots);
            var walk = new ArrayDeque<>(roots);
            while (!walk.isEmpty()) {
                for (String parent : parents.getOrDefault(walk.removeFirst(), Set.of())) {
                    if (found.add(parent)) walk.addLast(parent);
                }
            }
            return found;
        }

        public Set<String> assemblyInputs(String assembly) {
            if (!assemblies.contains(assembly)) throw new IllegalArgumentException("unknown assembly: " + assembly);
            return Collections.unmodifiableSet(ancestors(Set.of(assembly)));
        }

        public StreamEvidenceModels evidenceStreams() {
            return evidenceStreams(null);
        }

        public StreamEvidenceModels evidenceStreams(JsNodeModel.Analyzer scripts) {
            return evidenceStreamsFor(pipeline, graph, scripts);
        }

        public StreamEvidenceModels evidenceStreams(JsNodeModel.Analyzer scripts, EditStreamCache<StreamOutput> cache,
                String originFingerprint, Map<String, String> statements, Map<String, StreamOutput> restored) {
            var rules = new EvidenceRules(scripts);
            return (stream, origin, terminal) -> {
                var walk = new StreamDerivation<>(pipeline, graph, stream, cache.origin(stream, originFingerprint, origin),
                        rules, cache, statements);
                walk.completed.putAll(restored);
                return new StreamEvidenceResult(walk.inputs(terminal), distinctFailures(walk.failures));
            };
        }

        public StreamModels streamModels(EditStreamCache<NodeColumns> cache, String originFingerprint,
                Map<String, String> statements, Map<String, NodeColumns> restored) {
            return (stream, origin, terminal) -> {
                var walk = new StreamDerivation<>(pipeline, graph, stream, cache.origin(stream, originFingerprint, origin),
                        COLUMNS, cache, statements);
                walk.completed.putAll(restored);
                return new StreamResult(walk.inputs(terminal), distinctFailures(walk.failures));
            };
        }

        public StreamModels streamModels() {
            return streams(pipeline, graph);
        }

        /** Includes the changed source/step itself. Use both revisions when an edge or producer disappears. */
        public Set<String> affectedBy(Set<String> changed) {
            var affected = new LinkedHashSet<>(changed);
            var pending = new ArrayDeque<>(changed);
            while (!pending.isEmpty()) {
                for (String next : consumers.getOrDefault(pending.removeFirst(), Set.of())) {
                    if (affected.add(next)) pending.addLast(next);
                }
            }
            return Collections.unmodifiableSet(affected);
        }

        /**
         * Derives only selected nodes, using verified models at unchanged incoming edges.
         * Missing boundary inputs stay unresolved. Results contain only newly evaluated nodes.
         */
        public Result derive(Set<String> selected, Map<String, NodeDerivation> unchangedInputs,
                Map<String, JoinPlan> compiledJoins, boolean incompleteSources) {
            Objects.requireNonNull(selected, "selected");
            if (!Collections.disjoint(selected, unchangedInputs.keySet())) {
                throw new IllegalArgumentException("a selected node cannot supply its previous output as input");
            }
            return NodeModelDerivation.derive(pipeline, graph, compiledJoins, incompleteSources, selected, unchangedInputs, null);
        }
    }

    public static EditGraph prepareEdit(PipelineResource pipeline, List<SourceNode> sources, Set<String> sourceIds) {
        return new EditGraph(pipeline, references(pipeline, sources, sourceIds));
    }

    private static Result derive(PipelineResource pipeline, ReferenceGraph graph, Map<String, JoinPlan> compiledJoins,
            boolean incompleteSources, Set<String> selectedNodes, Map<String, NodeDerivation> unchangedInputs,
            EvidenceWalk evidence) {
        Objects.requireNonNull(compiledJoins, "compiledJoins");
        Map<String, NodeDerivation> derived = new LinkedHashMap<>(unchangedInputs);
        Map<String, Map<String, NodeColumns>> resolvedInputs = new LinkedHashMap<>();
        Map<String, List<Diagnostic>> unresolved = new LinkedHashMap<>();
        List<ResolutionFailure> failures = new ArrayList<>();

        List<Step.Inline> steps = new ArrayList<>();
        if (pipeline.transforms() != null) {
            for (Step step : pipeline.transforms()) {
                if (step instanceof Step.Inline inline && (selectedNodes == null || selectedNodes.contains(inline.id()))) {
                    steps.add(inline);
                }
            }
        }
        boolean progressed;
        do {
            progressed = false;
            for (Step.Inline step : steps) {
                if (derived.containsKey(step.id())) continue;
                InputResolution resolved = inputs(step.id(), inputsOf(step.from()), graph, derived, incompleteSources, failures, evidence);
                if (!resolved.complete()) {
                    if (!resolved.diagnostics().isEmpty()) unresolved.put(step.id(), resolved.diagnostics());
                    continue;
                }
                if (step.body() instanceof TransformBody.Nest nest
                        && !resolved.inputs().containsKey(nest.root().from())) {
                    unresolved.put(step.id(), List.of(diagnostic(step.id(), nest.root().from(),
                            DiagnosticKind.UNRESOLVED_PRODUCER, "nest root is not among the resolved inputs", step.id(), null)));
                    continue;
                }
                unresolved.remove(step.id());
                resolvedInputs.put(step.id(), evidence != null && !evidence.keepRecordedShapes
                        ? resolved.provenInputs() : resolved.inputs());
                JoinPlan join = compiledJoins.get(step.id());
                // The publication pass also asks for join inputs before it has compiled plans.
                if (step.body() instanceof TransformBody.Join && join == null) continue;
                NodeColumns authored = evidence == null ? NodeColumns.of(step.id(), step.body(), resolved.inputs(), join)
                        : evidence.step(step, resolved, join);
                boolean inherited = !authored.known();
                NodeColumns output = carried(authored, resolved.inputs());
                List<Diagnostic> diagnostics = new ArrayList<>(resolved.diagnostics());
                boolean inheritedUncertainty = resolved.diagnostics().stream()
                        .anyMatch(diagnostic -> diagnostic.kind() == DiagnosticKind.UNKNOWN_OUTPUT);
                if (inherited && (step.body() instanceof TransformBody.Js || !inheritedUncertainty)) {
                    diagnostics.add(diagnostic(step.id(), null, DiagnosticKind.UNKNOWN_OUTPUT,
                            authored.unknownBecause(), step.id(), null));
                }
                derived.put(step.id(), new NodeDerivation(output, authored, resolved.inputs(), step.body(), inherited, diagnostics));
                progressed = true;
            }
        } while (progressed);

        if (pipeline.view() instanceof ViewBlock.Inline view && (selectedNodes == null || selectedNodes.contains(view.id()))) {
            InputResolution resolved = inputs(view.id(), List.of(flowInput(view.from())), graph, derived,
                    incompleteSources, failures, evidence);
            if (resolved.complete()) {
                NodeColumns output = NodeColumns.of(view, NodeColumns.merged(resolved.inputs().values()));
                if (evidence != null) evidence.view(view, resolved, output);
                derived.put(view.id(), new NodeDerivation(output, output, resolved.inputs(), view, false, resolved.diagnostics()));
                resolvedInputs.put(view.id(), resolved.inputs());
            } else if (!resolved.diagnostics().isEmpty()) {
                unresolved.put(view.id(), resolved.diagnostics());
            }
        }
        unchangedInputs.keySet().forEach(derived::remove);
        return new Result(derived, resolvedInputs, unresolved, distinctFailures(failures));
    }

    /** Models reaching a terminal, restricted to one physical row stream. */
    public record StreamResult(Map<String, NodeColumns> inputs, List<ResolutionFailure> resolutionFailures) {
        public StreamResult {
            inputs = immutableMap(inputs);
            resolutionFailures = List.copyOf(resolutionFailures);
        }
    }

    /**
     * Preserves each table's own shape through streaming fan-in. An assembly starts its own stream,
     * so its supplied output model replaces the consumed source streams at that boundary.
     */
    public static StreamResult streamInputs(PipelineResource pipeline, List<SourceNode> sourceNodes,
            Set<String> sourceIds, String stream, NodeColumns origin, FromClause terminal) {
        return prepareStreams(pipeline, sourceNodes, sourceIds).inputs(stream, origin, terminal);
    }

    /** One source index for all terminal streams of a captured graph. Each stream gets its own walk. */
    @FunctionalInterface
    public interface StreamModels {
        StreamResult inputs(String stream, NodeColumns origin, FromClause terminal);
    }

    public static StreamModels prepareStreams(PipelineResource pipeline, List<SourceNode> sources,
            Set<String> sourceIds) {
        return streams(pipeline, references(pipeline, sources, sourceIds));
    }

    private static StreamModels streams(PipelineResource pipeline, ReferenceGraph graph) {
        return (stream, origin, terminal) -> {
            var walk = new StreamDerivation<>(pipeline, graph, stream, origin, COLUMNS, null, Map.of());
            return new StreamResult(walk.inputs(terminal), distinctFailures(walk.failures));
        };
    }

    public record StreamOutput(NodeColumns columns, NodeModelEvidence evidence) {
        public StreamOutput {
            Objects.requireNonNull(columns);
            Objects.requireNonNull(evidence);
        }
    }

    public record StreamEvidenceResult(Map<String, StreamOutput> inputs, List<ResolutionFailure> resolutionFailures) {
        public StreamEvidenceResult {
            inputs = immutableMap(inputs);
            resolutionFailures = List.copyOf(resolutionFailures);
        }

        /** The selected terminal may converge on the same stream through two independently executable paths. */
        public StreamOutput merged() {
            return inputs.isEmpty() ? null : EVIDENCE.merge(List.copyOf(inputs.values()));
        }
    }

    @FunctionalInterface
    public interface StreamEvidenceModels {
        StreamEvidenceResult inputs(String stream, StreamOutput origin, FromClause terminal);
    }

    /** Reuse the captured reference index across stream selections. Shape and evidence advance in the same visit. */
    public static StreamEvidenceModels prepareEvidenceStreams(PipelineResource pipeline, List<SourceNode> sources, Set<String> sourceIds) {
        return evidenceStreamsFor(pipeline, references(pipeline, sources, sourceIds), null);
    }

    private static StreamEvidenceModels evidenceStreamsFor(PipelineResource pipeline, ReferenceGraph graph, JsNodeModel.Analyzer scripts) {
        var rules = scripts == null ? EVIDENCE : new EvidenceRules(scripts);
        return (stream, origin, terminal) -> {
            var walk = new StreamDerivation<>(pipeline, graph, stream, origin, rules, null, Map.of());
            return new StreamEvidenceResult(walk.inputs(terminal), distinctFailures(walk.failures));
        };
    }

    private static ReferenceGraph references(PipelineResource pipeline, List<SourceNode> sources, Set<String> sourceIds) {
        Map<String, SourceNode> vertices = new LinkedHashMap<>();
        Map<String, List<String>> keysBySource = new LinkedHashMap<>();
        Map<String, List<String>> keysByTable = new LinkedHashMap<>();
        Map<String, List<String>> keysByBinding = new LinkedHashMap<>();
        for (SourceNode source : sources) {
            if (vertices.putIfAbsent(source.key(), source) != null) {
                throw new IllegalArgumentException("duplicate captured source vertex: " + source.key());
            }
            keysBySource.computeIfAbsent(source.sourceId(), ignored -> new ArrayList<>()).add(source.key());
            keysByBinding.computeIfAbsent(source.binding(), ignored -> new ArrayList<>()).add(source.key());
            keysByTable.computeIfAbsent(source.table(), ignored -> new ArrayList<>()).add(source.key());
        }
        Set<String> declared = new LinkedHashSet<>(sourceIds);
        pipeline.sources().forEach(source -> {
            declared.add(source.id());
            declared.add(source.binding());
        });
        return new ReferenceGraph(vertices, keysBySource, keysByTable, keysByBinding, declared, stepIds(pipeline));
    }

    private record ReferenceGraph(Map<String, SourceNode> vertices, Map<String, List<String>> keysBySource,
            Map<String, List<String>> keysByTable, Map<String, List<String>> keysByBinding,
            Set<String> sourceIds, Set<String> stepIds) {
        List<String> upstreams(FromRef reference, List<ResolutionFailure> failures) {
            return NodeModelDerivation.upstreams(reference, vertices, keysBySource, keysByTable,
                    keysByBinding, sourceIds, stepIds, failures);
        }

        String uncapturedQualifier(FromRef reference) {
            if (!(reference instanceof FromRef.Literal literal)) return null;
            int dot = literal.ref().indexOf('.');
            if (dot <= 0) return null;
            String qualifier = literal.ref().substring(0, dot);
            return sourceIds.contains(qualifier) && !keysByBinding.containsKey(qualifier)
                    && !keysBySource.containsKey(qualifier) ? qualifier : null;
        }
    }

    private interface StreamRules<T> {
        T merge(List<T> inputs);
        T view(ViewBlock.Inline view, T upstream);
        T step(Step.Inline step, Map<String, T> upstream);
    }

    private static final StreamRules<NodeColumns> COLUMNS = new StreamRules<>() {
        @Override public NodeColumns merge(List<NodeColumns> inputs) { return NodeColumns.merged(inputs); }
        @Override public NodeColumns view(ViewBlock.Inline view, NodeColumns upstream) { return NodeColumns.of(view, upstream); }
        @Override public NodeColumns step(Step.Inline step, Map<String, NodeColumns> upstream) {
            return NodeColumns.of(step.id(), step.body(), upstream, null);
        }
    };

    private static final EvidenceRules EVIDENCE = new EvidenceRules(null);

    private record EvidenceRules(JsNodeModel.Analyzer scripts) implements StreamRules<StreamOutput> {
        @Override public StreamOutput merge(List<StreamOutput> inputs) {
            if (inputs.size() == 1) return inputs.getFirst();
            var columns = NodeColumns.merged(inputs.stream().map(StreamOutput::columns).toList());
            var models = inputs.stream().map(input -> new NodeModelEvidence.Input("", input.evidence())).toList();
            return new StreamOutput(columns, NodeModelEvidence.transform("", new TransformBody.Union(), columns, models, null));
        }

        @Override public StreamOutput view(ViewBlock.Inline view, StreamOutput upstream) {
            var columns = NodeColumns.of(view, upstream.columns());
            return new StreamOutput(columns, NodeModelEvidence.transform(view.id(), view, columns,
                    List.of(new NodeModelEvidence.Input("", upstream.evidence())), null));
        }

        @Override public StreamOutput step(Step.Inline step, Map<String, StreamOutput> upstream) {
            var inputs = new LinkedHashMap<String, NodeColumns>();
            var evidence = new ArrayList<NodeModelEvidence.Input>();
            upstream.forEach((name, input) -> {
                inputs.put(name, input.columns());
                evidence.add(new NodeModelEvidence.Input(name, input.evidence()));
            });
            if (scripts != null && step.body() instanceof TransformBody.Js js) {
                return JsStreamModel.derive(step.id(), js.script(), inputs, evidence, scripts);
            }
            var output = NodeColumns.of(step.id(), step.body(), inputs, null);
            return new StreamOutput(output, NodeModelEvidence.transform(step.id(), step.body(), output, evidence, null));
        }
    }

    private static final class StreamDerivation<T> {
        private final PipelineResource pipeline;
        private final ReferenceGraph graph;
        private final String stream;
        private final T origin;
        private final StreamRules<T> rules;
        private final EditStreamCache<T> cache;
        private final Map<String, String> statements;
        private final Set<String> visiting = new HashSet<>();
        private final Map<String, T> completed = new HashMap<>();
        private final List<ResolutionFailure> failures = new ArrayList<>();

        private StreamDerivation(PipelineResource pipeline, ReferenceGraph graph, String stream, T origin, StreamRules<T> rules,
                EditStreamCache<T> cache, Map<String, String> statements) {
            this.cache = cache;
            this.statements = statements;
            this.pipeline = pipeline;
            this.graph = graph;
            this.stream = stream;
            this.origin = origin;
            this.rules = rules;
        }

        private T at(FromRef from) {
            if (from instanceof FromRef.Literal literal && pipeline.view() instanceof ViewBlock.Inline view
                    && view.id().equals(literal.ref())) {
                T upstream = at(view.from());
                return upstream == null ? null : rules.view(view, upstream);
            }
            List<T> reached = new ArrayList<>();
            for (String key : graph.upstreams(from, failures)) {
                T columns = atKey(key);
                if (columns != null) reached.add(columns);
            }
            if (reached.isEmpty()) return null;
            if (cache == null || reached.size() == 1) return rules.merge(reached);
            return cache.apply("merge", reached, () -> rules.merge(reached));
        }

        private T atKey(String key) {
            if (completed.containsKey(key)) return completed.get(key);
            if (!visiting.add(key)) return null;
            try {
                T columns = resolve(key);
                completed.put(key, columns);
                return columns;
            } finally {
                visiting.remove(key);
            }
        }

        private T resolve(String key) {
            SourceNode source = graph.vertices().get(key);
            if (source != null) return source.stream().equals(stream) ? origin : null;
            if (!(stepOf(pipeline, key) instanceof Step.Inline inline)) return null;
            if (inline.body() instanceof TransformBody.Nest || inline.body() instanceof TransformBody.Join
                    || inline.body() instanceof TransformBody.Aggregate) {
                return inline.id().equals(stream) ? origin : null;
            }
            Map<String, T> upstream = inputs(inline.from());
            if (upstream.isEmpty()) return null;
            if (cache == null) return rules.step(inline, upstream);
            return cache.apply(Objects.requireNonNull(statements.get(key)), upstream.values(), () -> rules.step(inline, upstream));
        }

        private Map<String, T> inputs(FromClause from) {
            Map<String, T> inputs = new LinkedHashMap<>();
            for (InputRef input : inputsOf(from)) {
                T columns = at(input.reference());
                if (columns != null) inputs.put(Integer.toString(inputs.size()), columns);
            }
            return inputs;
        }
    }

    private static InputResolution inputs(String nodeId, List<InputRef> refs,
            ReferenceGraph graph, Map<String, NodeDerivation> derived,
            boolean incompleteSources, List<ResolutionFailure> failures, EvidenceWalk evidence) {
        List<NodeModelEvidence.Input> inputEvidence = evidence == null ? List.of() : new ArrayList<>();
        Map<String, NodeColumns> inputs = new LinkedHashMap<>();
        Map<String, NodeColumns> overrides = null;
        List<Diagnostic> diagnostics = new ArrayList<>();
        boolean complete = true;
        for (InputRef input : refs) {
            FromRef ref = input.reference();
            if (incompleteSources && ref instanceof FromRef.Regex regex) {
                diagnostics.add(diagnostic(nodeId, regex.pattern(), DiagnosticKind.INCOMPLETE_REGEX,
                        "the source universe is incomplete", nodeId, null));
                complete = false;
                continue;
            }
            List<String> upstreams = graph.upstreams(ref, failures);
            if (upstreams.isEmpty()) {
                String missing = graph.uncapturedQualifier(ref);
                if (missing != null) {
                    diagnostics.add(diagnostic(nodeId, referenceOf(ref), DiagnosticKind.MISSING_SOURCE_MODEL,
                            "source " + missing + " has no resolved table model", missing, missing));
                } else {
                    diagnostics.add(diagnostic(nodeId, referenceOf(ref), DiagnosticKind.UNRESOLVED_PRODUCER,
                            "reference resolved to no upstream model", referenceOf(ref), null));
                }
                complete = false;
                continue;
            }
            List<NodeColumns> reached = new ArrayList<>();
            for (String key : upstreams) {
                SourceNode source = graph.vertices().get(key);
                if (source != null) {
                    if (source.model() == null) {
                        diagnostics.add(diagnostic(nodeId, referenceOf(ref), DiagnosticKind.MISSING_SOURCE_MODEL,
                                "source " + source.sourceId() + " table " + source.table() + " has no captured model",
                                source.key(), source.key()));
                        complete = false;
                    } else {
                        reached.add(source.model());
                        if (evidence != null) inputEvidence.add(new NodeModelEvidence.Input(input.key(), evidence.outputs.get(key)));
                        if (!source.model().known()) {
                            diagnostics.add(diagnostic(nodeId, referenceOf(ref), DiagnosticKind.UNKNOWN_OUTPUT,
                                    source.model().unknownBecause(), source.key(), source.key()));
                        }
                    }
                    continue;
                }
                NodeDerivation upstream = derived.get(key);
                if (upstream == null) {
                    diagnostics.add(diagnostic(nodeId, referenceOf(ref), DiagnosticKind.UNRESOLVED_PRODUCER,
                            "upstream " + key + " has no derived model", key,
                            graph.stepIds().contains(key) ? key : null));
                    String sourceId = key.contains(".") ? key.substring(0, key.indexOf('.')) : key;
                    if (graph.sourceIds().contains(sourceId)) {
                        diagnostics.add(diagnostic(nodeId, referenceOf(ref), DiagnosticKind.MISSING_SOURCE_MODEL,
                                "source " + sourceId + " has no resolved table model", sourceId, sourceId));
                    }
                    complete = false;
                    continue;
                }
                reached.add(upstream.output());
                if (evidence != null) inputEvidence.add(new NodeModelEvidence.Input(input.key(), evidence.outputs.get(key)));
                for (Diagnostic prior : upstream.diagnostics()) {
                    diagnostics.add(diagnostic(nodeId, prior.reference(), prior.kind(), prior.detail(),
                            prior.originNode(), key));
                }
            }
            if (reached.isEmpty()) {
                complete = false;
                continue;
            }
            inputs.put(input.key(), NodeColumns.merged(reached));
            if (complete && evidence != null && !evidence.differences.isEmpty()
                    && !Collections.disjoint(upstreams, evidence.differences.keySet())) {
                // Every upstream in this resolved reference contributed one shape, in the same order.
                var proven = new ArrayList<>(reached);
                for (int i = 0; i < upstreams.size(); i++) {
                    var replacement = evidence.differences.get(upstreams.get(i));
                    if (replacement != null) proven.set(i, replacement);
                }
                if (overrides == null) overrides = new LinkedHashMap<>();
                overrides.put(input.key(), NodeColumns.merged(proven));
            }
        }
        var provenInputs = inputs;
        if (overrides != null) {
            provenInputs = new LinkedHashMap<>(inputs);
            provenInputs.putAll(overrides);
        }
        return new InputResolution(complete && !inputs.isEmpty(), inputs, provenInputs, diagnostics, inputEvidence);
    }

    private static List<String> upstreams(FromRef ref, Map<String, SourceNode> vertices,
            Map<String, List<String>> keysBySource, Map<String, List<String>> keysByTable,
            Map<String, List<String>> keysByBinding, Set<String> sourceIds, Set<String> stepIds,
            List<ResolutionFailure> failures) {
        if (ref instanceof FromRef.Literal literal) {
            String name = literal.ref();
            List<String> sourceKeys = keysByBinding.get(name);
            if (sourceKeys == null) sourceKeys = keysBySource.get(name);
            if (sourceKeys != null) return List.copyOf(sourceKeys);
            int dot = name.indexOf('.');
            if (dot > 0) {
                String sourceId = name.substring(0, dot);
                String table = name.substring(dot + 1);
                if (keysByBinding.containsKey(sourceId) || keysBySource.containsKey(sourceId)) {
                    boolean binding = keysByBinding.containsKey(sourceId);
                    var scope = binding ? keysByBinding.get(sourceId) : keysBySource.get(sourceId);
                    var sameTable = keysByTable.getOrDefault(table, List.of());
                    List<String> matches;
                    if (scope.size() <= sameTable.size()) {
                        matches = scope.stream().filter(key -> table.equals(vertices.get(key).table())).toList();
                    } else {
                        matches = sameTable.stream().filter(key -> {
                            var vertex = vertices.get(key);
                            return sourceId.equals(binding ? vertex.binding() : vertex.sourceId());
                        }).toList();
                    }
                    if (matches.isEmpty()) {
                        failures.add(new ResolutionFailure(ResolutionFailureKind.SOURCE_TABLE_NOT_DISCOVERED,
                                name, sourceId, table, List.of(), null));
                    }
                    return matches;
                }
                // An uncaptured binding still owns its qualified references.
                if (sourceIds.contains(sourceId)) return List.of();
            }
            if (vertices.containsKey(name)) return List.of(name);
            List<String> tableKeys = keysByTable.get(name);
            if (tableKeys != null) {
                List<String> owners = tableKeys.stream().map(key -> vertices.get(key).binding()).distinct().toList();
                if (owners.size() > 1) {
                    failures.add(new ResolutionFailure(ResolutionFailureKind.SOURCE_TABLE_AMBIGUOUS,
                            name, null, name, owners, null));
                    return List.of();
                }
                return List.of(tableKeys.getFirst());
            }
            return List.of(name);
        }
        FromRef.Regex regex = (FromRef.Regex) ref;
        final Pattern pattern;
        try {
            pattern = Pattern.compile(regex.pattern());
        } catch (PatternSyntaxException exception) {
            failures.add(new ResolutionFailure(ResolutionFailureKind.FROM_REGEX_INVALID,
                    regex.pattern(), null, null, List.of(), exception.getDescription()));
            return List.of();
        }
        LinkedHashSet<String> matches = new LinkedHashSet<>();
        for (SourceNode vertex : vertices.values()) {
            if (pattern.matcher(vertex.table()).matches()
                    || pattern.matcher(vertex.key()).matches()
                    || pattern.matcher(vertex.binding()).matches()
                    || pattern.matcher(vertex.binding() + "." + vertex.table()).matches()
                    || pattern.matcher(vertex.sourceId()).matches()
                    || pattern.matcher(vertex.sourceId() + "." + vertex.table()).matches()) {
                matches.add(vertex.key());
            }
        }
        for (String stepId : stepIds) if (pattern.matcher(stepId).matches()) matches.add(stepId);
        if (matches.isEmpty()) {
            failures.add(new ResolutionFailure(ResolutionFailureKind.FROM_REGEX_EMPTY,
                    regex.pattern(), null, null, List.of(), null));
        }
        return List.copyOf(matches);
    }

    private record InputRef(String key, FromRef reference) { }

    private static List<InputRef> inputsOf(FromClause from) {
        return switch (from) {
            case FromClause.Flow flow -> flow.refs().stream().map(NodeModelDerivation::flowInput).toList();
            case FromClause.Aliases aliases -> aliases.aliases().entrySet().stream()
                    .map(entry -> new InputRef(entry.getKey(), entry.getValue())).toList();
        };
    }

    private static InputRef flowInput(FromRef ref) {
        String key = ref instanceof FromRef.Regex regex ? "/" + regex.pattern() + "/" : referenceOf(ref);
        return new InputRef(key, ref);
    }

    private static String referenceOf(FromRef ref) {
        return switch (ref) {
            case FromRef.Literal literal -> literal.ref();
            case FromRef.Regex regex -> regex.pattern();
        };
    }

    private static Set<String> stepIds(PipelineResource pipeline) {
        if (pipeline.transforms() == null) return Set.of();
        return pipeline.transforms().stream().map(Step::id)
                .collect(java.util.stream.Collectors.toCollection(LinkedHashSet::new));
    }

    private static Step stepOf(PipelineResource pipeline, String id) {
        if (pipeline.transforms() == null) return null;
        return pipeline.transforms().stream().filter(step -> step.id().equals(id)).findFirst().orElse(null);
    }

    private static Diagnostic diagnostic(String node, String reference, DiagnosticKind kind,
            String detail, String originNode, String predecessorNode) {
        return new Diagnostic(node, reference, kind, detail, originNode, predecessorNode);
    }

    private static List<Diagnostic> boundedDiagnostics(List<Diagnostic> diagnostics) {
        Map<DiagnosticOrigin, Diagnostic> bounded = new LinkedHashMap<>();
        for (Diagnostic diagnostic : diagnostics) {
            DiagnosticOrigin origin = new DiagnosticOrigin(diagnostic.reference(), diagnostic.kind(),
                    diagnostic.detail(), diagnostic.originNode());
            bounded.putIfAbsent(origin, diagnostic);
        }
        return List.copyOf(bounded.values());
    }

    private static List<ResolutionFailure> distinctFailures(List<ResolutionFailure> failures) {
        return List.copyOf(new LinkedHashSet<>(failures));
    }

    private static <T> Map<String, T> immutableMap(Map<String, T> source) {
        return Collections.unmodifiableMap(new LinkedHashMap<>(source));
    }

    private record InputResolution(boolean complete, Map<String, NodeColumns> inputs, Map<String, NodeColumns> provenInputs,
            List<Diagnostic> diagnostics, List<NodeModelEvidence.Input> evidence) {
        boolean sharedInputs() { return inputs == provenInputs; }
    }

    private record DiagnosticOrigin(String reference, DiagnosticKind kind, String detail, String originNode) { }
}
