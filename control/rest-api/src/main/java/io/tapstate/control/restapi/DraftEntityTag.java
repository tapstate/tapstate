package io.tapstate.control.restapi;

import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftSummary;

import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Strong entity-tag representation for {@link PipelineDraft} HTTP responses and preconditions.
 *
 * <p>Unpublished drafts serialize as {@code "<revision>"}. Once publication markers exist,
 * {@code publishedDraftRevision} and {@code publishedArtifactHash} are folded into the tag so
 * in-place publication (which preserves {@code revision}) invalidates pre-publish {@code If-None-Match}
 * validators.
 */
final class DraftEntityTag {

    private static final Pattern TAG_PATTERN = Pattern.compile(
            "^\"([1-9]\\d*)(?::([1-9]\\d*)?:([0-9A-Za-z._-]+)?)?\"$");

    private DraftEntityTag() {
    }

    record Parsed(long revision, boolean composite) {
    }

    static String format(PipelineDraft draft) {
        return format(draft.revision(), draft.publishedDraftRevision(), draft.publishedArtifactHash());
    }

    static String format(PipelineDraftSummary summary) {
        return format(summary.revision(), summary.publishedDraftRevision(), summary.publishedArtifactHash());
    }

    static String format(long revision, Long publishedDraftRevision, String publishedArtifactHash) {
        if (publishedDraftRevision == null && publishedArtifactHash == null) {
            return "\"" + revision + "\"";
        }
        return "\"" + revision + ":"
                + (publishedDraftRevision == null ? "" : publishedDraftRevision) + ":"
                + (publishedArtifactHash == null ? "" : publishedArtifactHash) + "\"";
    }

    static Parsed parsePrecondition(String id, String header) {
        if (header == null) {
            throw preconditionRequired(id, null);
        }
        Matcher matcher = TAG_PATTERN.matcher(header);
        if (!matcher.matches()) {
            throw preconditionRequired(id, null);
        }
        String pubRevision = matcher.group(2);
        String pubHash = matcher.group(3);
        boolean hasMarkerSeparator = header.indexOf(':') >= 0;
        if (hasMarkerSeparator && pubRevision == null && pubHash == null) {
            throw preconditionRequired(id, null);
        }
        try {
            long revision = Long.parseLong(matcher.group(1));
            return new Parsed(revision, hasMarkerSeparator);
        } catch (NumberFormatException error) {
            throw preconditionRequired(id, error);
        }
    }

    private static TapstateException preconditionRequired(String id, Throwable cause) {
        return new TapstateException(PipelineDraftError.PRECONDITION_REQUIRED, Map.of("id", id), cause);
    }
}
