package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MongoValidationSuccessHandoffPreparationTest {
    private static final String OPERATION = "c03b9834-3127-47ea-90c6-0eb31d7f57f9";

    @ParameterizedTest
    @ValueSource(strings = {"PREPARING", "READY"})
    void onlyKnownPhasesPreserveTheOriginalPreparationIdentity(String phase) {
        var validation = validation(phase);
        assertThatCode(() -> MongoValidationSuccessHandoffPreparation.validateMarker(validation)).doesNotThrowAnyException();
        assertThat(MongoValidationSuccessHandoffPreparation.ready(validation)).isEqualTo(phase.equals("READY"));
        assertThat(validation.get("successHandoff", Document.class).getString("operationId")).isEqualTo(OPERATION);
    }

    @Test
    void absenceRemainsAnOptionalCapabilityAndAnIncompleteUpgradeBlocksNewUse() {
        var absent = new Document();
        assertThat(MongoValidationSuccessHandoffPreparation.ready(absent)).isFalse();
        assertThatCode(() -> MongoValidationSuccessHandoffPreparation.requireAvailable(absent)).doesNotThrowAnyException();
        assertThatCode(() -> MongoValidationSuccessHandoffPreparation.requireAvailable(validation("READY"))).doesNotThrowAnyException();
        var preparing = validation("PREPARING");
        assertThatThrownBy(() -> MongoValidationSuccessHandoffPreparation.requireAvailable(preparing))
                .isInstanceOf(TapstateException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"absent", "wrong-container", "extra-field", "missing-version", "wrong-version-type",
            "unknown-version", "missing-operation", "wrong-operation-type", "empty-operation", "uppercase-operation",
            "short-operation", "invalid-operation", "missing-phase", "wrong-phase-type", "unknown-phase"})
    void unknownOrNoncanonicalMarkersDoNotCertifyPreparedStorage(String damage) {
        var validation = validation("READY");
        var marker = validation.get("successHandoff", Document.class);
        switch (damage) {
            case "absent" -> validation.remove("successHandoff");
            case "wrong-container" -> validation.put("successHandoff", "READY");
            case "extra-field" -> marker.put("repair", true);
            case "missing-version" -> marker.remove("formatVersion");
            case "wrong-version-type" -> marker.put("formatVersion", 1L);
            case "unknown-version" -> marker.put("formatVersion", 2);
            case "missing-operation" -> marker.remove("operationId");
            case "wrong-operation-type" -> marker.put("operationId", UUID.fromString(OPERATION));
            case "empty-operation" -> marker.put("operationId", "");
            case "uppercase-operation" -> marker.put("operationId", OPERATION.toUpperCase(java.util.Locale.ROOT));
            case "short-operation" -> marker.put("operationId", "1-1-1-1-1");
            case "invalid-operation" -> marker.put("operationId", "not-a-uuid");
            case "missing-phase" -> marker.remove("phase");
            case "wrong-phase-type" -> marker.put("phase", true);
            case "unknown-phase" -> marker.put("phase", "COMPLETE");
            default -> throw new AssertionError(damage);
        }
        assertThatThrownBy(() -> MongoValidationSuccessHandoffPreparation.validateMarker(validation))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("field", "successHandoff");
                });
    }

    private static Document validation(String phase) {
        return new Document("successHandoff", new Document("formatVersion", 1)
                .append("operationId", OPERATION).append("phase", phase));
    }
}
