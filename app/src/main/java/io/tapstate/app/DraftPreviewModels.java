package io.tapstate.app;

import io.tapstate.control.core.DraftNodeModels;
import io.tapstate.control.core.PipelineDraftCompiler;
import io.tapstate.control.core.PipelineDraftCompiler.ModelBranch;
import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.MatchFieldsRules;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineConnectorNodes;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.runtime.probe.PipelinePreviewRequest.DraftModelSelection;
import io.tapstate.spi.store.DraftModelStore.Phase;
import io.tapstate.spi.store.StorePort;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/** The immutable per-stream models selected before sampling, bound to the exact candidate used by Jet. */
record DraftPreviewModels(List<DraftNodeModels.Item> outputs, Map<String, List<String>> keys) {
    DraftPreviewModels {
        outputs = List.copyOf(outputs);
        keys = Map.copyOf(keys);
    }

    static DraftPreviewModels capture(StorePort store, StoreBackedDagSource source, DraftModelInputs inputs,
            PipelineResource selected, String outputId, DraftModelSelection selection, Runnable checkActive) throws InterruptedException {
        return capture(store, source, inputs, selected, outputId, selection, checkActive, selected);
    }

    static DraftPreviewModels capture(StorePort store, StoreBackedDagSource source, DraftModelInputs inputs,
            PipelineResource selected, String outputId, DraftModelSelection selection, Runnable checkActive,
            PipelineResource original) throws InterruptedException {
        String id = selected.id();
        var draft = store.drafts().get(id).orElseThrow(() -> new TapstateException(PipelineDraftError.NOT_FOUND, Map.of("id", id), null));
        if (draft.revision() != selection.revision()) throw new TapstateException(PipelineDraftError.REVISION_CONFLICT, Map.of("id", id), null);
        List<FromRef> refs;
        RenameSpec rename = null;
        List<String> viewKey = null;
        SyncElement sync = null;
        if (selected.serve() instanceof ServeBlock.Inline serve && serve.from() instanceof FromClause.Flow flow) {
            // Both Wizard and DAG compile the authored sync identity into the chosen sync element.
            if (selection.candidateViewId() != null || !outputId.equals(selection.nodeId())) {
                throw refused("draft node and preview target differ");
            }
            refs = flow.refs();
            sync = serve.sync().getFirst();
            rename = sync.rename();
        } else if (selected.view() instanceof ViewBlock.Inline view) {
            boolean matches = selection.candidateViewId() == null
                    ? PipelineDraftCompiler.matchesViewNode(draft, selection.nodeId(), outputId)
                    : selection.candidateViewId().equals(outputId);
            if (!matches || !outputId.equals(view.id())) {
                throw refused("draft node and preview view differ");
            }
            refs = List.of(view.from());
            viewKey = List.of(view.primaryKey());
        } else {
            throw refused("no materialized output for the requested draft node");
        }
        var upstream = new PipelineResource(id, null, selected.sources(), selected.transforms() == null ? List.of() : selected.transforms(),
                null, null, null, null);
        boolean direct = sync != null && original.view() == null
                && (original.transforms() == null || original.transforms().isEmpty());
        var plans = source.draftModelOutputs(selection.nodeId(), new ModelBranch(upstream, refs, rename), inputs,
                null, direct);
        var models = store.draftModels();
        var rows = DraftNodeModels.materialize(models, id, selection.revision(), plans);
        long delayMillis = 100;
        while (rows.stream().anyMatch(row -> row.phase() == Phase.DERIVING)) {
            checkActive.run();
            Thread.sleep(delayMillis);
            checkActive.run();
            delayMillis = Math.min(1000, delayMillis * 2);
            rows = DraftNodeModels.materialize(models, id, selection.revision(), plans);
        }
        return bindKeys(rows, sync, viewKey);
    }

    private static DraftPreviewModels bindKeys(List<DraftNodeModels.Item> rows, SyncElement sync, List<String> viewKey) {
        var unmatched = new LinkedHashSet<String>();
        if (sync != null && sync.matchFieldsByTable() != null) unmatched.addAll(sync.matchFieldsByTable().keySet());
        var keys = new LinkedHashMap<String, List<String>>();
        for (var row : rows) {
            if (row.phase() != Phase.READY) throw refused("draft output model unavailable: " + row.diagnostic());
            if (!(row.model() instanceof Map<?, ?> model) || !(model.get("fields") instanceof List<?> fields)) {
                throw refused("draft output model has no fields");
            }
            unmatched.remove(row.table());
            var selected = sync == null ? null : sync.matchFieldsForTable(row.table()).orElse(null);
            var missing = selected == null ? null : new LinkedHashSet<>(selected);
            var primary = new ArrayList<String>();
            for (var entry : fields) {
                if (!(entry instanceof Map<?, ?> field) || !(field.get("name") instanceof String name)) {
                    throw refused("unreadable draft output field");
                }
                if (missing != null) missing.remove(name);
                else if (Boolean.TRUE.equals(field.get("primaryKey"))) primary.add(name);
            }
            if (selected != null) {
                TargetModelResolver.requireMatchedFields(row.nodeId(), row.table(), missing);
                MatchFieldsRules.validateOutput(row.nodeId(), row.table(), selected, DraftStreamState.matchEvidence(model, selected));
                keys.put(row.stream(), selected);
            } else {
                keys.put(row.stream(), viewKey == null ? List.copyOf(primary) : viewKey);
            }
        }
        if (sync != null) TargetModelResolver.requireMatchedTables(PipelineConnectorNodes.syncNodeId(sync), unmatched);
        if (keys.isEmpty()) throw refused("no streams with a draft output model");
        return new DraftPreviewModels(rows, keys);
    }

    List<Map<String, String>> identities() {
        return outputs.stream().map(row -> Map.of("nodeId", row.nodeId(), "stream", row.stream(),
                "table", row.table(), "modelId", row.modelId())).toList();
    }

    private static TapstateException refused(String reason) {
        return new TapstateException(ActuationError.PREVIEW_REFUSED, Map.of("reason", reason), null);
    }
}
