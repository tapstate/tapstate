package io.tapstate.app;

import io.tapstate.control.core.DraftModelRefresh.PlannedOutput;
import io.tapstate.control.core.PipelineDraftCompiler;
import io.tapstate.control.core.PipelineDraftCompiler.ModelBranch;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.srs.SourcePlacement;
import io.tapstate.spi.store.DraftModelStore.Output;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.StorePort;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

/** Saved refreshes and candidate queries plan from the same captured sources and compiler mappings. */
final class DraftModelPlanner {
    private final StorePort store;
    private final StoreBackedDagSource dag;
    private final PipelineDraftCompiler compiler = new PipelineDraftCompiler();

    DraftModelPlanner(StorePort store) {
        this.store = store;
        this.dag = new StoreBackedDagSource(store, NestSettings.defaults(), StoreReachability.assumingReachable(),
                SourcePlacement.anyMember(), false);
    }

    List<PlannedOutput> plan(PipelineDraft draft, Set<String> requested) {
        var ids = new LinkedHashSet<String>();
        Function<String, ModelBranch> compile;
        if (draft.mode() == PipelineDraft.Mode.DAG) {
            draft.graph().nodes().forEach(node -> ids.add(node.id()));
            compile = compiler.prepareGraphModelBranches(draft);
        } else {
            var wizard = draft.wizard();
            if (wizard.root() != null) ids.add(wizard.root().id());
            wizard.related().forEach(child -> ids.add(child.id()));
            String target = wizard.output() == null ? null : PipelineDraftCompiler.wizardSyncId(wizard.output().config());
            if (target != null && !ids.add(target)) throw new IllegalArgumentException("duplicate wizard output identity");
            compile = id -> id.equals(target) ? compiler.compileWizardTargetModel(draft) : compiler.compileWizardRelationModel(draft, id);
        }

        var result = new ArrayList<PlannedOutput>();
        var inputs = new DraftModelInputs(store.artifacts(), store.schemas());
        var captured = dag.forDraftModels(inputs);
        for (String id : requested == null ? ids : requested) {
            if (!ids.contains(id)) {
                result.add(unresolved(id, "unknown-draft-node"));
                continue;
            }
            try {
                result.addAll(captured.draftModelOutputs(id, compile.apply(id), inputs));
            } catch (IllegalArgumentException incomplete) {
                result.add(unresolved(id, "incomplete-draft-node"));
            }
        }
        return List.copyOf(result);
    }

    private static PlannedOutput unresolved(String id, String code) {
        return new PlannedOutput(new Output(id, null, null), CanonicalHash.ofText(code), code, null);
    }
}
