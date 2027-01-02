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
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/** Saved refreshes and candidate queries plan from the same captured sources and compiler mappings. */
final class DraftModelPlanner {
    private static final String UNKNOWN_DRAFT_NODE = "unknown-draft-node";
    private static final String INCOMPLETE_DRAFT_NODE = "incomplete-draft-node";
    private static final String INVALID_DRAFT_GRAPH = "invalid-draft-graph";
    private static final String ARTIFACT_DRIFT = "artifact-drift";

    private record BranchCompiler(Function<String, ModelBranch> compile, String duplicateOutput) {}
    private record ExistingPipeline(PipelineResource resource, boolean drifted) {
        private static final ExistingPipeline NONE = new ExistingPipeline(null, false);
        private static final ExistingPipeline STALE = new ExistingPipeline(null, true);
    }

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
        var selected = requested == null ? ids : requested;
        ExistingPipeline existing = existingPipeline(draft);
        if (existing.drifted()) {
            return blocked(selected, ids, ARTIFACT_DRIFT);
        }
        BranchCompiler branchCompiler = branchCompiler(draft, existing.resource());
        if (branchCompiler == null) {
            return blocked(selected, ids, INVALID_DRAFT_GRAPH);
        }

        var result = new ArrayList<PlannedOutput>();
        var inputs = new DraftModelInputs(store.artifacts(), store.schemas());
        var branches = new java.util.LinkedHashMap<String, ModelBranch>();
        var sourceIds = new java.util.LinkedHashSet<String>();
        for (String id : selected) {
            compileRequestedBranch(id, ids, branchCompiler, branches, sourceIds, result);
        }
        inputs.captureDefinitions(sourceIds);
        var captured = dag.forDraftModels(inputs);
        // Branch compilation omits parallel steps and views. Check eligibility on the complete draft.
        boolean direct = draft.mode() != PipelineDraft.Mode.DAG || draft.graph().nodes().stream()
                .allMatch(node -> "source".equals(node.type()) || "target".equals(node.type()));
        branches.forEach((id, branch) -> collectBranchOutputs(captured, inputs, table, id, branch, direct, result));
        return DraftTableModels.withSummaries(result);
    }

    private BranchCompiler branchCompiler(PipelineDraft draft, PipelineResource existing) {
        if (draft.mode() == PipelineDraft.Mode.DAG) {
            try {
                return new BranchCompiler(compiler.prepareGraphModelBranches(draft, existing), null);
            } catch (IllegalArgumentException invalidGraph) {
                return null;
            }
        }
        var wizard = draft.wizard();
        String target = PipelineDraftCompiler.wizardModelTarget(wizard);
        String duplicateOutput = wizardDuplicateOutput(wizard, target);
        return new BranchCompiler(
                id -> id.equals(target) ? compiler.compileWizardTargetModel(draft, existing)
                        : compiler.compileWizardRelationModel(draft, id, existing),
                duplicateOutput);
    }

    private static String wizardDuplicateOutput(PipelineDraft.Wizard wizard, String target) {
        if (target == null) {
            return null;
        }
        boolean collidesWithRoot = wizard.root() != null && target.equals(wizard.root().id());
        boolean collidesWithRelated = wizard.related().stream().anyMatch(child -> target.equals(child.id()));
        return collidesWithRoot || collidesWithRelated ? target : null;
    }

    private static void compileRequestedBranch(String id, Set<String> knownIds, BranchCompiler branchCompiler,
            Map<String, ModelBranch> branches, Set<String> sourceIds, List<PlannedOutput> result) {
        if (id.equals(branchCompiler.duplicateOutput())) {
            result.add(unresolved(id, "duplicate-wizard-output-identity"));
            return;
        }
        if (!knownIds.contains(id)) {
            result.add(unresolved(id, UNKNOWN_DRAFT_NODE));
            return;
        }
        try {
            var branch = branchCompiler.compile().apply(id);
            branches.put(id, branch);
            sourceIds.addAll(branch.pipeline().sourceIds());
        } catch (PipelineDraftCompiler.StoredBindingConflictException conflict) {
            result.add(unresolved(id, INVALID_DRAFT_GRAPH));
        } catch (IllegalArgumentException incomplete) {
            result.add(unresolved(id, INCOMPLETE_DRAFT_NODE));
        } catch (TapstateException failure) {
            if (isTransientStoreFailure(failure)) throw failure;
            result.add(unresolved(id, failure.code().code()));
        }
    }

    private static void collectBranchOutputs(StoreBackedDagSource captured, DraftModelInputs inputs,
            String table, String id, ModelBranch branch, boolean direct, List<PlannedOutput> result) {
        try {
            result.addAll(captured.draftModelOutputs(id, branch, inputs, table, direct));
        } catch (IllegalArgumentException incomplete) {
            result.add(unresolved(id, INCOMPLETE_DRAFT_NODE));
        } catch (StoreBackedDagSource.NestAliasConflictException conflict) {
            result.add(unresolved(id, "conflicting-nest-alias"));
        } catch (TapstateException failure) {
            if (isTransientStoreFailure(failure)) throw failure;
            result.add(unresolved(id, failure.code().code()));
        }
    }

    private ExistingPipeline existingPipeline(PipelineDraft draft) {
        if (draft.baseArtifactHash() == null) {
            return ExistingPipeline.NONE;
        }
        try {
            var stored = store.artifacts().get(draft.pipelineId()).orElse(null);
            if (!(stored instanceof PipelineResource pipeline)
                    || !draft.baseArtifactHash().equals(CanonicalHash.of(pipeline))) {
                return ExistingPipeline.STALE;
            }
            return new ExistingPipeline(pipeline, false);
        } catch (TapstateException failure) {
            if (isTransientStoreFailure(failure)) {
                throw failure;
            }
            return ExistingPipeline.NONE;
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
        return selected.stream().map(id -> unresolved(id, known.contains(id) ? diagnostic : UNKNOWN_DRAFT_NODE)).toList();
    }

    private static PlannedOutput unresolved(String id, String code) {
        return new PlannedOutput(new Output(id, null, null), CanonicalHash.ofText(code), code, null);
    }
}
