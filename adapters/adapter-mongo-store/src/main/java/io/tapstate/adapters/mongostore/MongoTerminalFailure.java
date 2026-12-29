package io.tapstate.adapters.mongostore;

import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.WorkloadClaimFence;
import org.bson.Document;

import java.util.LinkedHashMap;
import java.util.Map;

/** The bounded cause of one scoped FAILED checkpoint, with the identity that committed it. */
final class MongoTerminalFailure {
    static final String FIELD = "terminalFailure";
    private static final String CLAIM_GENERATION = "claimGeneration";
    private static final String EXECUTION_GENERATION = "executionGeneration";
    private static final String PARAMS = "params";
    private static final String DIAGNOSTIC = "diagnostic";
    private static final int MAX_SUMMARY_BYTES = 8 * 1024;
    private static final int FIRST_CLIP_LENGTH = 256;
    private static final int MAX_RECORD_BYTES = 256 * 1024;

    private MongoTerminalFailure() { }

    static Document encode(long epoch, WorkloadClaimFence claim, ObservationFailure failure) {
        var value = new Document("formatVersion", 1).append("epoch", epoch)
                .append(CLAIM_GENERATION, claim.claimGeneration()).append(EXECUTION_GENERATION, claim.executionGeneration())
                .append("code", failure.code()).append(PARAMS, new Document(new LinkedHashMap<>(failure.params())));
        if (size(value) > MAX_SUMMARY_BYTES) {
            for (int characters = FIRST_CLIP_LENGTH; characters > 0 && size(value) > MAX_SUMMARY_BYTES; characters /= 2) {
                var params = new Document();
                for (var entry : failure.params().entrySet()) params.put(entry.getKey(), clip(entry.getValue(), characters));
                value.put(PARAMS, params);
            }
            if (size(value) > MAX_SUMMARY_BYTES) value.put(PARAMS, new Document());
        }
        if (!failure.diagnostic().isEmpty()) {
            value.put(DIAGNOSTIC, MongoRuntimeDiagnostic.document(failure.diagnostic()));
            if (size(value) > MAX_RECORD_BYTES) value.remove(DIAGNOSTIC);
        }
        return value;
    }

    static boolean replicaLoss(Document state) {
        return state.get(FIELD) instanceof Document value
                && IoError.JOIN_REPLICA_REBUILD_REQUIRED.code().equals(value.get("code"));
    }

    static Document stoppedSummary(Document state, long epoch) {
        var value = state.get(FIELD, Document.class);
        if (!Long.valueOf(epoch).equals(value.get("epoch")) || !(value.get(PARAMS) instanceof Document params)
                || !params.keySet().equals(java.util.Set.of("source", "table"))) return null;
        var summary = new Document(value);
        summary.remove(DIAGNOSTIC);
        return summary.append("epoch", epoch + 1);
    }

    static ObservationFailure read(Document state, Document claim, long epoch) {
        // The enclosing checkpoint and claim have already proved the same physical scope. A new
        // owner can report the old terminal epoch, but a newly allocated execution cannot inherit it.
        if (!(state.get(FIELD) instanceof Document value) || !Integer.valueOf(1).equals(value.get("formatVersion"))
                || !Long.valueOf(epoch).equals(value.get("epoch"))
                || !claim.getLong(EXECUTION_GENERATION).equals(value.get(EXECUTION_GENERATION))
                || !(value.get(CLAIM_GENERATION) instanceof Long generation)
                || generation < 1 || generation > claim.getLong(CLAIM_GENERATION)
                || !(value.get("code") instanceof String code) || code.isBlank()
                || !(value.get(PARAMS) instanceof Document params)) return null;
        var summary = new Document(value);
        Object detail = summary.remove(DIAGNOSTIC);
        if (size(summary) > MAX_SUMMARY_BYTES) return null;
        var safe = new LinkedHashMap<String, String>();
        for (var entry : params.entrySet()) {
            if (!(entry.getValue() instanceof String text)) return null;
            safe.put(entry.getKey(), text);
        }
        Map<String, Object> diagnostic = Map.of();
        if (detail != null && size(value) <= MAX_RECORD_BYTES) {
            try {
                diagnostic = MongoRuntimeDiagnostic.read(detail);
            } catch (IllegalArgumentException malformed) {
                // An unreadable optional attachment does not hide the primary code.
            }
        }
        return new ObservationFailure(code, safe, diagnostic);
    }

    private static int size(Document value) {
        return MongoConnectionDiagnostic.bsonSize(new Document(FIELD, value));
    }

    // With just source and table the first clipping pass always fits the summary.
    static boolean possiblyClippedReplicaName(String text) {
        return text.endsWith("...") && text.codePointCount(0, text.length()) == FIRST_CLIP_LENGTH + 3;
    }

    private static String clip(String text, int characters) {
        return text.codePointCount(0, text.length()) <= characters
                ? text : text.substring(0, text.offsetByCodePoints(0, characters)) + "...";
    }
}
