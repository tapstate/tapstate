package io.tapstate.control.core;

import io.tapstate.core.common.JsonReader;
import io.tapstate.spi.store.DraftModelStore;
import io.tapstate.spi.store.DraftModelStore.Output;
import io.tapstate.spi.store.DraftModelStore.Phase;
import io.tapstate.spi.store.DraftModelStore.Snapshot;
import io.tapstate.spi.store.PipelineDraft;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

/** Saved reads only observe the worker. Unsaved proposals reuse or materialize the same immutable output models. */
public final class DraftNodeModels {
    private final Supplier<DraftModelStore> stores;
    @FunctionalInterface
    public interface Planner {
        List<DraftModelRefresh.PlannedOutput> plan(PipelineDraft draft, Set<String> nodes, String table);
    }

    private final Planner planner;

    public DraftNodeModels(Supplier<DraftModelStore> stores,
            Planner planner) {
        this.stores = stores;
        this.planner = planner;
    }

    public record Item(String nodeId, String table, String stream, Phase phase, String inputFingerprint,
            String modelId, String diagnostic, Object model) {}
    public record Answer(long revision, String candidateFingerprint, UUID generation, List<Item> outputs) {
        public Answer { outputs = List.copyOf(outputs); }
    }

    public Answer saved(PipelineDraft draft, Set<String> nodes, String fingerprint, String table) {
        var store = stores.get();
        var view = store.readNodes(draft.pipelineId(), draft.revision(), nodes, table);
        var results = new ArrayList<Item>();
        var missing = new java.util.LinkedHashSet<>(nodes);
        boolean sealed = view.map(DraftModelStore.ReadView::manifestComplete).orElse(false);
        if (sealed) {
            var captured = view.orElseThrow();
            for (var row : captured.progress()) {
                var snapshot = row.modelId() == null ? null : captured.models().get(row.modelId());
                results.add(item(row.output(), row.phase(), row.inputFingerprint(), snapshot, row.diagnostic()));
                missing.remove(row.output().node());
            }
        }
        var known = PipelineDraftCompiler.modelNodeIds(draft);
        String limit = PipelineDraftCompiler.graphModelDiagnostic(draft);
        for (String id : missing) {
            String diagnostic = known.contains(id) ? limit : "unknown-draft-node";
            if (table != null && diagnostic == null && sealed) continue;
            results.add(item(new Output(id, table, null), diagnostic == null ? Phase.QUEUED : Phase.BLOCKED,
                    null, null, diagnostic));
        }
        return new Answer(draft.revision(), fingerprint, view.map(result -> result.refresh().generation()).orElse(null), results);
    }

    public Answer candidate(PipelineDraft draft, Set<String> nodes, String fingerprint, String table) {
        var outputs = materialize(stores.get(), draft.pipelineId(), draft.revision(), planner.plan(draft, nodes, table));
        return new Answer(draft.revision(), fingerprint, null, outputs);
    }

    /** Materialize the selected output models once, shared by an unsaved candidate query and a bounded data preview. */
    public static List<Item> materialize(DraftModelStore store, String pipeline, long revision, List<DraftModelRefresh.PlannedOutput> selected) {
        var plans = new LinkedHashMap<String, DraftModelRefresh.PlannedOutput>();
        for (var plan : selected) plans.put(plan.modelId(), plan);
        var found = new LinkedHashMap<>(store.get(pipeline, plans.keySet()));
        var results = new ArrayList<Item>();
        var inProgress = new java.util.HashSet<String>();
        for (var entry : plans.entrySet()) {
            var plan = entry.getValue();
            if (plan.diagnostic() != null) {
                results.add(item(plan.output(), Phase.BLOCKED, plan.inputFingerprint(), null, plan.diagnostic()));
            } else {
                var snapshot = found.get(entry.getKey());
                if (snapshot == null) {
                    if (!found.keySet().containsAll(plan.members())) {
                        boolean waiting = plan.members().stream().anyMatch(inProgress::contains);
                        results.add(item(plan.output(), waiting ? Phase.DERIVING : Phase.BLOCKED, plan.inputFingerprint(),
                                null, waiting ? null : "member-model-unavailable"));
                        continue;
                    }
                    var result = DraftModelComputation.run(store, pipeline, revision, plan, () -> found);
                    if (result.phase() != Phase.READY) {
                        if (result.phase() == Phase.DERIVING) inProgress.add(entry.getKey());
                        results.add(item(plan.output(), result.phase(), plan.inputFingerprint(), null, result.diagnostic()));
                        continue;
                    }
                    snapshot = result.snapshot();
                    found.put(entry.getKey(), snapshot);
                }
                results.add(item(plan.output(), Phase.READY, plan.inputFingerprint(), snapshot, null));
            }
        }
        return List.copyOf(results);
    }

    private static Item item(Output output, Phase phase, String input, Snapshot model, String diagnostic) {
        return new Item(output.node(), output.table(), output.stream(), phase, input, model == null ? null : model.modelId(),
                diagnostic, model == null ? null : JsonReader.parse(model.modelJson()));
    }
}
