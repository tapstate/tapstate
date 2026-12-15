package io.tapstate.app;

import io.tapstate.adapters.pdk.PdkValidationCounts;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.runtime.probe.ValidationEvaluation;
import java.util.Map;
import java.util.Objects;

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

    /** Only a verified inner join makes a dimension row necessary to count surviving roots. */
    static ValidationEvaluation.Finding missingInnerRead(ValidationEvaluation.Input input, ValidationRelationEvidence evidence) {
        if (!input.role().equals("DEPENDENCY") || !Boolean.TRUE.equals(input.present())
                || input.advancedQuery() || input.batchRead() || !evidence.findings().isEmpty()) return null;
        for (var relation : evidence.relations()) {
            var source = relation.source();
            if ("JOIN".equals(relation.shape()) && "INNER".equals(relation.direction())
                    && input.sourceId().equals(source.sourceId()) && input.table().equals(source.table())
                    && Objects.equals(input.database(), source.database()) && Objects.equals(input.schema(), source.schema())
                    && input.artifactHash().equals(source.artifactHash())) {
                return new ValidationEvaluation.Finding(ValidationError.FULL_RELATION_READ_INCOMPLETE.code(),
                        Map.of("node", relation.node(), "table", input.table()));
            }
        }
        return null;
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
