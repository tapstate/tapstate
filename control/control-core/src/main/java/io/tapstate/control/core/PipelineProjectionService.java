package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.ArtifactBatchWrite;
import io.tapstate.spi.store.ArtifactMutation;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Typed Pipeline projection over the generic conditional artifact write path. */
public final class PipelineProjectionService {

    private final ApplyService apply;
    private final ArtifactQueryService artifacts;
    private final PipelineRepresentation representation;
    private final PipelineViewService views;
    private final StartDefinitionWriter definitionWriter;

    public PipelineProjectionService(
            ApplyService apply,
            ArtifactQueryService artifacts,
            PipelineRepresentation representation,
            PipelineViewService views) {
        this(apply, artifacts, representation, views, null);
    }

    public PipelineProjectionService(
            ApplyService apply, ArtifactQueryService artifacts, PipelineRepresentation representation,
            PipelineViewService views, StartDefinitionWriter definitionWriter) {
        this.apply = Objects.requireNonNull(apply, "apply");
        this.artifacts = Objects.requireNonNull(artifacts, "artifacts");
        this.representation = Objects.requireNonNull(representation, "representation");
        this.views = Objects.requireNonNull(views, "views");
        this.definitionWriter = definitionWriter;
    }

    /** Maps structured input, validates the complete workspace, then creates the Pipeline conditionally. */
    public PipelineView create(String principal, PipelineInput input) {
        return create(principal, input, (AnalyticsContext) null);
    }

    public PipelineView create(String principal, PipelineInput input, AnalyticsRetry retry) {
        return create(principal, input, AnalyticsContext.of(retry, null));
    }

    public PipelineView create(String principal, PipelineInput input, AnalyticsContext context) {
        Objects.requireNonNull(input, "input");
        PipelineResource pipeline = representation.toModel(input, null);
        ArtifactWriteResult result = apply.create(principal, pipeline, ControlOperations.PIPELINE_CREATE, context);
        throwForWriteRefusal(pipeline.id(), result.write());
        return views.get(pipeline.id());
    }

    /** Replaces one Pipeline while its ETag still names the version the caller read. */
    public PipelineView replace(String principal, String id, String expectedContentHash, PipelineInput input) {
        Objects.requireNonNull(principal, "principal");
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(input, "input");
        requireMatchingId(id, input.id());
        requirePrecondition(id, expectedContentHash);
        StoredResource stored = artifacts.getResource(id)
                .filter(candidate -> candidate.resource() instanceof PipelineResource)
                .orElseThrow(() -> error(PipelineError.NOT_FOUND, Map.of("id", id)));
        PipelineResource before = pipeline(stored.resource());
        PipelineResource replacement = representation.toModel(input, before);
        if (definitionWriter != null) {
            var modeChanges = sourceReadModeChanges(before, replacement);
            if (!modeChanges.isEmpty()) {
                definitionWriter.write(principal, replacement, expectedContentHash, modeChanges);
                return views.get(id);
            }
        }
        ArtifactWriteResult result = apply.replace(
                principal, replacement, expectedContentHash, ControlOperations.PIPELINE_UPDATE);
        throwForWriteRefusal(id, result.write());
        return views.get(id);
    }

    private static List<StartAction.Change> sourceReadModeChanges(PipelineResource before, PipelineResource after) {
        if (before.sources().size() != after.sources().size()) return List.of();
        var withoutChanges = new PipelineResource(after.id(), after.metadata(), before.sources(), after.transforms(),
                after.view(), after.serve(), after.settings(), after.experimental());
        if (!CanonicalHash.of(before).equals(CanonicalHash.of(withoutChanges))) return List.of();
        var changes = new ArrayList<StartAction.Change>();
        for (int index = 0; index < before.sources().size(); index++) {
            SourceRef prior = before.sources().get(index);
            SourceRef next = after.sources().get(index);
            if (!prior.id().equals(next.id()) || !Objects.equals(prior.alias(), next.alias())
                    || !prior.nodeConfig().equals(next.nodeConfig())
                    || !Objects.equals(prior.startFrom(), next.startFrom())) return List.of();
            Boolean previous = prior instanceof SourceRef.Spec spec ? spec.srs() : null;
            Boolean requested = next instanceof SourceRef.Spec spec ? spec.srs() : null;
            if (!Objects.equals(previous, requested)) {
                if (requested == null) return List.of();
                changes.add(new StartAction.Change(next.binding(), "srs",
                        previous == null ? null : previous.toString(), requested.toString()));
            }
        }
        return List.copyOf(changes);
    }

    private static PipelineResource pipeline(Resource resource) {
        if (resource instanceof PipelineResource pipeline) {
            return pipeline;
        }
        throw new IllegalStateException("Pipeline projection received a non-Pipeline resource");
    }

    static void throwForWriteRefusal(String targetId, ArtifactBatchWrite outcome) {
        if (outcome.appliedSuccessfully()) {
            return;
        }
        if (outcome.refusal() == ArtifactMutation.VERSION_CONFLICT && !targetId.equals(outcome.refusedId())) {
            throw new TapstateException(
                    ArtifactError.VERSION_CONFLICT, Map.of("id", outcome.refusedId()), null);
        }
        PipelineError code = switch (outcome.refusal()) {
            case ALREADY_EXISTS -> PipelineError.ALREADY_EXISTS;
            case NOT_FOUND -> PipelineError.NOT_FOUND;
            case VERSION_CONFLICT -> PipelineError.VERSION_CONFLICT;
            default -> throw new IllegalStateException("unexpected Pipeline write outcome: " + outcome.refusal());
        };
        throw error(code, Map.of("id", targetId));
    }

    private static void requireMatchingId(String pathId, String bodyId) {
        if (bodyId == null || !pathId.equals(bodyId)) {
            throw error(PipelineError.ID_MISMATCH, Map.of("pathId", pathId, "bodyId", String.valueOf(bodyId)));
        }
    }

    private static void requirePrecondition(String id, String expectedContentHash) {
        if (expectedContentHash == null) {
            throw error(PipelineError.PRECONDITION_REQUIRED, Map.of("id", id));
        }
    }

    private static TapstateException error(PipelineError code, Map<String, Object> args) {
        return new TapstateException(code, args, null);
    }
}
