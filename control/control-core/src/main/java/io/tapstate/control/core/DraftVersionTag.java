package io.tapstate.control.core;

import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftSummary;

/** A draft and its in-place publication markers form one optimistic concurrency token. */
public final class DraftVersionTag {
    private DraftVersionTag() {}

    public static String format(PipelineDraft draft) {
        return format(draft.revision(), draft.publishedDraftRevision(), draft.publishedArtifactHash());
    }

    public static String format(PipelineDraftSummary summary) {
        return format(summary.revision(), summary.publishedDraftRevision(), summary.publishedArtifactHash());
    }

    public static String format(long revision, Long publishedDraftRevision, String publishedArtifactHash) {
        if (publishedDraftRevision == null && publishedArtifactHash == null) {
            return "\"" + revision + "\"";
        }
        return "\"" + revision + ":"
                + (publishedDraftRevision == null ? "" : publishedDraftRevision) + ":"
                + (publishedArtifactHash == null ? "" : publishedArtifactHash) + "\"";
    }
}
