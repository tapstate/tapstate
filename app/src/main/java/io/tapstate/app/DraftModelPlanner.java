package io.tapstate.app;

import io.tapstate.control.core.DraftModelRefresh.PlannedOutput;
import io.tapstate.control.core.DraftTableModels;
import io.tapstate.control.core.PipelineDraftCompiler;
import io.tapstate.control.core.PipelineDraftCompiler.ModelBranch;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.srs.SourcePlacement;
import io.tapstate.spi.store.DraftModelStore.Output;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.StorePort;

import java.util.ArrayList;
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
        return plan(draft, requested, null);
    }

    List<PlannedOutput> plan(PipelineDraft draft, Set<String> requested, String table) {
        // Seal an empty generation for an oversized save. The query can diagnose its
        // requested nodes from the revision without one progress write per excess node.
        var limit = PipelineDraftCompiler.graphModelDiagnostic(draft);
        if (limit != null && requested == null) return List.of();
        var ids = PipelineDraftCompiler.modelNodeIds(draft);
        if (limit != null) return blocked(requested, ids, limit);
        PipelineResource existing = existingPipeline(draft);
        Function<String, ModelBranch> compile;
        String duplicateOutput = null;
        if (draft.mode() == PipelineDraft.Mode.DAG) {
            try {
                compile = compiler.prepareGraphModelBranches(draft, existing);
            } catch (IllegalArgumentException invalidGraph) {
                return blocked(requested == null ? ids : requested, ids, "invalid-draft-graph");
            }
        } else {
            var wizard = draft.wizard();
            String target = PipelineDraftCompiler.wizardModelTarget(wizard);
            if (target != null && (wizard.root() != null && target.equals(wizard.root().id())
                    || wizard.related().stream().anyMatch(child -> target.equals(child.id())))) {
                duplicateOutput = target;
            }
            compile = id -> id.equals(target) ? compiler.compileWizardTargetModel(draft, existing)
                    : compiler.compileWizardRelationModel(draft, id, existing);
        }

        var result = new ArrayList<PlannedOutput>();
        var inputs = new DraftModelInputs(store.artifacts(), store.schemas());
        var branches = new java.util.LinkedHashMap<String, ModelBranch>();
        var sourceIds = new java.util.LinkedHashSet<String>();
        for (String id : requested == null ? ids : requested) {
            if (id.equals(duplicateOutput)) {
                result.add(unresolved(id, "duplicate-wizard-output-identity"));
                continue;
            }
            if (!ids.contains(id)) {
                result.add(unresolved(id, "unknown-draft-node"));
                continue;
            }
            try {
                var branch = compile.apply(id);
                branches.put(id, branch);
                sourceIds.addAll(branch.pipeline().sourceIds());
            } catch (IllegalArgumentException incomplete) {
                result.add(unresolved(id, "incomplete-draft-node"));
            } catch (TapstateException failure) {
                if (isTransientStoreFailure(failure)) throw failure;
                result.add(unresolved(id, failure.code().code()));
            }
        }
        inputs.captureDefinitions(sourceIds);
        var captured = dag.forDraftModels(inputs);
        branches.forEach((id, branch) -> {
            try {
                result.addAll(captured.draftModelOutputs(id, branch, inputs, table));
            } catch (IllegalArgumentException incomplete) {
                result.add(unresolved(id, "incomplete-draft-node"));
            } catch (StoreBackedDagSource.NestAliasConflictException conflict) {
                result.add(unresolved(id, "conflicting-nest-alias"));
            } catch (TapstateException failure) {
                if (isTransientStoreFailure(failure)) throw failure;
                result.add(unresolved(id, failure.code().code()));
            }
        });
        return DraftTableModels.withSummaries(result);
    }

    private PipelineResource existingPipeline(PipelineDraft draft) {
        if (draft.baseArtifactHash() == null) {
            return null;
        }
        try {
            return store.artifacts().get(draft.pipelineId())
                    .filter(PipelineResource.class::isInstance)
                    .map(PipelineResource.class::cast)
                    .orElse(null);
        } catch (TapstateException failure) {
            if (isTransientStoreFailure(failure)) {
                throw failure;
            }
            return null;
        }
    }

    static boolean isTransientStoreFailure(TapstateException failure) {
        var code = failure.code();
        return code == IoError.STORE_UNAVAILABLE
                || code == IoError.STORE_UNAUTHORIZED
                || code == IoError.STORE_QUOTA_EXCEEDED
                || code == IoError.SCHEMA_READ_CONTENTION
                || code == IoError.CACHE_AUTH_FENCED
                || code == IoError.CACHE_BUSINESS_FENCED;
    }

    private static List<PlannedOutput> blocked(Set<String> selected, Set<String> known, String diagnostic) {
        return selected.stream().map(id -> unresolved(id, known.contains(id) ? diagnostic : "unknown-draft-node")).toList();
    }

    private static PlannedOutput unresolved(String id, String code) {
        return new PlannedOutput(new Output(id, null, null), CanonicalHash.ofText(code), code, null);
    }
}
