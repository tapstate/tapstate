package io.tapstate.app;

import io.tapstate.adapters.pdk.PdkValidationCounts;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.runtime.probe.ValidationEvaluation;

/** Physical read candidates, before proof of semantic equivalence, key order or a codec binding. */
final class ValidationInputPlan {
    private ValidationInputPlan() {}

    static String candidate(ValidationMethod method, String role, Boolean present, PdkValidationCounts.Inputs facts) {
        if (!Boolean.TRUE.equals(present)) return null;
        if (method == ValidationMethod.COUNT) {
            if (role.equals("TARGET") && (facts.partitionCount() || facts.batchCount())) return "NATIVE_COUNT";
            if (role.equals("DEPENDENCY")) return facts.advancedQuery() ? "LOOKUP" : null;
            if (facts.batchRead()) return "BATCH_SCAN";
        }
        if (!facts.advancedQuery()) return null;
        return role.equals("DEPENDENCY") ? "LOOKUP" : "ORDERED_SCAN";
    }

    static ValidationError refusal(ValidationMethod method, ValidationEvaluation.Input input) {
        if (Boolean.FALSE.equals(input.present())) return ValidationError.FULL_TABLE_MISSING;
        if (method == ValidationMethod.COUNT) {
            if (input.role().equals("DEPENDENCY")) return null;
            if (!input.partitionCount() && !input.batchCount() && !input.batchRead() && !input.advancedQuery())
                return ValidationError.FULL_EXACT_COUNT_UNAVAILABLE;
            return null;
        }
        if (input.advancedQuery()) return null;
        if (!input.role().equals("DEPENDENCY"))
            return input.batchRead() ? ValidationError.FULL_KEY_STREAM_UNAVAILABLE : ValidationError.FULL_SCOPE_READ_UNAVAILABLE;
        return input.batchRead() ? null : ValidationError.FULL_RELATION_READ_INCOMPLETE;
    }

    static long bytes(ValidationEvaluation.Input input) {
        long bytes = 1024L + 2L * (input.sourceId().length() + input.table().length());
        if (input.database() != null) bytes += 2L * input.database().length();
        if (input.schema() != null) bytes += 2L * input.schema().length();
        for (var index : input.declaredKeys()) {
            bytes += 128;
            for (var field : index.fields()) bytes += 128L + 2L * field.length();
        }
        return bytes;
    }
}
