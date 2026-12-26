package io.tapstate.adapters.pdk;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.RowDelta;
import java.util.List;
import java.util.Objects;

/** This exact reader obtains both images from the same log record, without a later source lookup.
 * A matching schema alone cannot establish that property for any other artifact. */
final class SharedUpdateEvidence {
    private static final String LOG_IMAGES = "34def7fca33fdf80f9d7e5561b2a2d9b7a2733fd06da9974359bbb77066ca0e2";

    private SharedUpdateEvidence() {}

    static Envelope attach(String artifact, TapEvent raw, Envelope decoded, PdkRowSchema schema) {
        if (!LOG_IMAGES.equals(artifact) || !(raw instanceof TapUpdateRecordEvent update)
                || decoded.before() == null || decoded.after() == null
                || update.getRemovedFields() != null && !update.getRemovedFields().isEmpty()
                || update.getBeforeIllegalDateFieldName() != null && !update.getBeforeIllegalDateFieldName().isEmpty()
                || update.getAfterIllegalDateFieldName() != null && !update.getAfterIllegalDateFieldName().isEmpty())
            return decoded;
        var fields = schema.fields();
        if (fields.size() < 2 || !fields.keySet().equals(decoded.before().keySet())
                || !fields.keySet().equals(decoded.after().keySet())) return decoded;
        String stable = null;
        for (var column : fields.entrySet()) {
            String name = column.getKey();
            if (name.isBlank() || name.contains(".") || name.contains("$") || name.indexOf(0) >= 0
                    || column.getValue() == null) return decoded;
            if (Boolean.TRUE.equals(column.getValue().getPrimaryKey())) {
                if (ConvertedValue.unwrap(decoded.before().get(name)) == null
                        || !Objects.deepEquals(decoded.before().get(name), decoded.after().get(name))) return decoded;
                // A complete-image delta names one unchanged field. Replica identity still
                // comes from the full configured key, including every component checked here.
                if (stable == null) stable = name;
            }
        }
        if (stable == null) return decoded;
        var assignments = new java.util.ArrayList<>(fields.keySet());
        assignments.remove(stable);
        return decoded.withRowDelta(new RowDelta(stable, assignments, List.of(), true));
    }
}
