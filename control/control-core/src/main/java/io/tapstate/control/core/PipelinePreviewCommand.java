package io.tapstate.control.core;

import io.tapstate.runtime.probe.PipelinePreviewRequest.DraftModelSelection;

import java.util.List;

/** A preview request over the same untrusted DSL drafts accepted by artifact validation. */
public record PipelinePreviewCommand(
        String pipelineId,
        String outputId,
        Integer rootLimit,
        String sampleId,
        List<ArtifactDraft> drafts,
        DraftModelSelection draftModel) {
    public PipelinePreviewCommand(String pipelineId, String outputId, Integer rootLimit, String sampleId, List<ArtifactDraft> drafts) {
        this(pipelineId, outputId, rootLimit, sampleId, drafts, null);
    }

    public PipelinePreviewCommand(String pipelineId, String outputId, Integer rootLimit, String sampleId,
            List<ArtifactDraft> drafts, String nodeId, long revision) {
        this(pipelineId, outputId, rootLimit, sampleId, drafts, nodeId, revision, null);
    }

    public PipelinePreviewCommand(String pipelineId, String outputId, Integer rootLimit, String sampleId,
            List<ArtifactDraft> drafts, String nodeId, long revision, String candidateViewId) {
        this(pipelineId, outputId, rootLimit, sampleId, drafts, new DraftModelSelection(nodeId, revision, candidateViewId));
    }
}
