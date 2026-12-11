package io.tapstate.adapters.pdk;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.RowDelta;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

/** The original MongoDB reader reports exact assignment names and explicit removals separately
 * from its optional full-document lookup. Only that verified artifact attests to this contract. */
final class MongoUpdateEvidence {
    private static final String ARTIFACT = "7fbdbf1ef2965053c9c5e6d28c0c21c3aa2818938ab758b965cc278d61e0c7b4";
    private static final String DOCUMENT_KEY = "_id";

    private MongoUpdateEvidence() { }

    static boolean isVerifiedArtifact(String connector, ConnectorRef ref) {
        return PdkBsonDecimal.MONGODB.equals(ref.className()) && originalArtifact(connector, ref.contentHash());
    }

    static String removalWriteKey(String connector, String artifactHash) {
        return originalArtifact(connector, artifactHash) ? DOCUMENT_KEY : null;
    }

    static boolean originalArtifact(String connector, String artifactHash) {
        return "mongodb".equals(connector) && ARTIFACT.equals(artifactHash);
    }

    static Envelope attach(TapEvent raw, Envelope decoded) {
        if (!(raw instanceof TapUpdateRecordEvent update) || !Boolean.FALSE.equals(update.getIsReplaceEvent())
                || decoded.after() == null || decoded.after().get(DOCUMENT_KEY) == null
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
