package io.tapstate.app;

import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.runtime.probe.ValidationEvaluation;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class ValidationInputPlanTest {
    @Test void legacyBatchCountDoesNotProvideAnExecutableCount() {
        org.assertj.core.api.SoftAssertions.assertSoftly(softly -> {
            for (boolean batchRead : List.of(false, true)) {
                var facts = new io.tapstate.adapters.pdk.PdkValidationCounts.Inputs(
                        false, true, batchRead, false, false, java.util.Map.of());
                var candidate = ValidationInputPlan.candidate(ValidationMethod.COUNT, "TARGET", true, facts);
                var target = new ValidationEvaluation.Input("TARGET", "target", "db", null, "orders", "a".repeat(64),
                        true, false, true, batchRead, false, false, List.of(), candidate);
                softly.assertThat(candidate).isEqualTo(batchRead ? "BATCH_SCAN" : null);
                softly.assertThat(ValidationInputPlan.refusal(ValidationMethod.COUNT, target))
                        .isEqualTo(batchRead ? null : ValidationError.FULL_EXACT_COUNT_UNAVAILABLE);
            }
        });
    }

    @Test void registeredNativeCountDoesNotSupplyTheOrderedStreamOrRelationshipReader() {
        var target = input("TARGET",true,true,false,false);
        assertThat(ValidationInputPlan.refusal(ValidationMethod.COUNT,target)).isNull();
        for (var method : List.of(ValidationMethod.UNIQUE_KEY,ValidationMethod.FULL_COLUMN)) {
            assertThat(ValidationInputPlan.refusal(method,target)).isEqualTo(ValidationError.FULL_SCOPE_READ_UNAVAILABLE);
            assertThat(ValidationInputPlan.refusal(method,input("TARGET",true,true,true,false)))
                    .isEqualTo(ValidationError.FULL_KEY_STREAM_UNAVAILABLE);
            assertThat(ValidationInputPlan.refusal(method,input("DEPENDENCY",true,true,false,false)))
                    .isEqualTo(ValidationError.FULL_RELATION_READ_INCOMPLETE);
            assertThat(ValidationInputPlan.refusal(method,input("DEPENDENCY",true,true,false,true))).isNull();
        }
    }

    @Test void removingTheLastCompleteReadDistinguishesTheCountAndKeyObligations() {
        var target = input("TARGET", true, false, false, false);
        assertThat(ValidationInputPlan.refusal(ValidationMethod.COUNT, target)).isEqualTo(ValidationError.FULL_EXACT_COUNT_UNAVAILABLE);
        for (var method : List.of(ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
            assertThat(ValidationInputPlan.refusal(method, target)).isEqualTo(ValidationError.FULL_SCOPE_READ_UNAVAILABLE);
            assertThat(ValidationInputPlan.refusal(method, input("TARGET", true, false, true, false)))
                    .isEqualTo(ValidationError.FULL_KEY_STREAM_UNAVAILABLE);
            assertThat(ValidationInputPlan.refusal(method, input("TARGET", true, false, false, true))).isNull();
        }
    }

    @Test void missingNamespaceAndUnverifiedEnumerationAreDifferent() {
        for (var method : List.of(ValidationMethod.COUNT,ValidationMethod.UNIQUE_KEY,ValidationMethod.FULL_COLUMN)) {
            assertThat(ValidationInputPlan.refusal(method,input("SOURCE",false,true,true,true))).isEqualTo(ValidationError.FULL_TABLE_MISSING);
            assertThat(ValidationInputPlan.refusal(method,input("SOURCE",null,true,true,true))).isNull();
        }
        assertThat(ValidationInputPlan.refusal(ValidationMethod.COUNT,input("SOURCE",true,false,false,false)))
                .isEqualTo(ValidationError.FULL_EXACT_COUNT_UNAVAILABLE);
    }

    private static ValidationEvaluation.Input input(String role, Boolean present, boolean count, boolean batch, boolean query) {
        return new ValidationEvaluation.Input(role,"input","db",null,"orders","a".repeat(64),present,count,false,
                batch,query,false,List.of(),null);
    }
}
