package io.tapstate.adapters.mongostore;

import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.spi.store.StartAdmission;
import java.util.LinkedHashMap;
import java.util.Set;
import org.bson.Document;

/** Serializes the admission phase without treating a refusal as a runtime checkpoint failure. */
final class MongoStartAdmission {
    static final String FIELD = "startAdmission";
    private static final String FORMAT = "formatVersion";
    private static final String PHASE = "phase";
    private static final String REFUSAL = "refusal";
    private static final int MAX_BYTES = 4096;

    private MongoStartAdmission() {}

    static Document encode(StartAdmission value) {
        var result = new Document(FORMAT, 1).append(PHASE, value.phase().name());
        if (value.refusal() != null) {
            var failure = value.refusal();
            result.append(REFUSAL, new Document("code", failure.code()).append("params", new Document(new LinkedHashMap<>(failure.params()))));
        }
        if (MongoConnectionDiagnostic.bsonSize(result) > MAX_BYTES) {
            throw new IllegalArgumentException("start admission is too large");
        }
        return result;
    }

    static StartAdmission read(Document row) {
        if (!row.containsKey(FIELD)) return null;
        if (!(row.get(FIELD) instanceof Document value) || !Integer.valueOf(1).equals(value.get(FORMAT))
                || MongoConnectionDiagnostic.bsonSize(value) > MAX_BYTES) throw MongoPipelineIntentStore.unreadable();
        var fields = Set.of(FORMAT, PHASE);
        if (fields.equals(value.keySet())) {
            return switch (value.getString(PHASE)) {
                case "WAITING" -> StartAdmission.WAITING;
                case "EFFECTS_POSSIBLE" -> StartAdmission.EFFECTS_POSSIBLE;
                case null, default -> throw MongoPipelineIntentStore.unreadable();
            };
        }
        if (!Set.of(FORMAT, PHASE, REFUSAL).equals(value.keySet())
                || !StartAdmission.Phase.REFUSED.name().equals(value.get(PHASE))
                || !(value.get(REFUSAL) instanceof Document failure)
                || !Set.of("code", "params").equals(failure.keySet())
                || !(failure.get("code") instanceof String code) || code.isBlank()
                || !(failure.get("params") instanceof Document params)) throw MongoPipelineIntentStore.unreadable();
        var arguments = new LinkedHashMap<String, String>();
        for (var entry : params.entrySet()) {
            if (!(entry.getValue() instanceof String text)) throw MongoPipelineIntentStore.unreadable();
            arguments.put(entry.getKey(), text);
        }
        return new StartAdmission(StartAdmission.Phase.REFUSED, new ObservationFailure(code, arguments));
    }
}
