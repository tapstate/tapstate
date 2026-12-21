package io.tapstate.adapters.pdk;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.RowDelta;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

/** Validates per-event assignments and explicit removals separately from full-document lookup. */
final class MongoUpdateEvidence {
    // Only direct positioned resume and a rejected replica write require the original binary.
    private static final String ARTIFACT = "7fbdbf1ef2965053c9c5e6d28c0c21c3aa2818938ab758b965cc278d61e0c7b4";
    private static final String DOCUMENT_KEY = "_id";

    private MongoUpdateEvidence() { }

    static boolean usesMongoEvents(String connector, ConnectorRef ref) {
        return "mongodb".equals(connector) && PdkBsonDecimal.MONGODB.equals(ref.className());
    }

    static boolean isVerifiedArtifact(String connector, ConnectorRef ref) {
        return usesMongoEvents(connector, ref) && ARTIFACT.equals(ref.contentHash());
    }

    static String removalWriteKey(String connector) {
        return "mongodb".equals(connector) ? DOCUMENT_KEY : null;
    }

    static boolean originalArtifact(String connector, String artifactHash) {
        return "mongodb".equals(connector) && ARTIFACT.equals(artifactHash);
    }

    static Envelope attach(TapEvent raw, Envelope decoded) {
        if (!(raw instanceof TapUpdateRecordEvent update) || !Boolean.FALSE.equals(update.getIsReplaceEvent())
                || decoded.after() == null || !decoded.after().containsKey(DOCUMENT_KEY)
                || update.getInfo() == null || !(update.getInfo().get("updatedFields") instanceof Collection<?> fields))
            return decoded;
        if (decoded.before() != null && decoded.before().containsKey(DOCUMENT_KEY)
                && !Objects.deepEquals(decoded.before().get(DOCUMENT_KEY), decoded.after().get(DOCUMENT_KEY)))
            return decoded;
        var assignments = new ArrayList<String>();
        for (Object field : fields) {
            if (!(field instanceof String path) || !decoded.after().containsKey(path)) return decoded;
            assignments.add(path);
        }
        List<String> removed = update.getRemovedFields() == null ? List.of() : update.getRemovedFields();
        if (assignments.isEmpty() && removed.isEmpty()) return decoded;
        try {
            return decoded.withRowDelta(new RowDelta(DOCUMENT_KEY, assignments, removed));
        } catch (IllegalArgumentException invalid) {
            return decoded;
        }
    }
}
