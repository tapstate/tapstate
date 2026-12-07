package io.tapstate.app;

import io.tapstate.core.common.Severity;
import io.tapstate.spi.store.IoError;
import io.tapstate.messages.MessageCatalog;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.assertj.core.api.Assertions.*;

class IoDiagnosticContractTest {
    @Test void definitionsKeepParametersSeverityAndHistoricalRecovery() {
        var commitOutcomeUnknown = IoError.PIPELINE_COMMIT_OUTCOME_UNKNOWN;
        assertThat(commitOutcomeUnknown.code()).isEqualTo("TS0480042");
        assertThat(commitOutcomeUnknown.placeholders()).containsExactly("pipeline");
        var keyMoveUncertain = IoError.KEY_MOVE_RECOVERY_UNCERTAIN;
        assertThat(keyMoveUncertain.code()).isEqualTo("TS0480043");
        assertThat(keyMoveUncertain.placeholders()).containsExactly("pipeline");
        var clearUnproven = IoError.PIPELINE_CLEAR_UNPROVEN;
        assertThat(clearUnproven.code()).isEqualTo("TS0480045");
        assertThat(clearUnproven.placeholders()).containsExactly("pipeline");
        var captureConflict = IoError.SHARED_CAPTURE_SETTINGS_CONFLICT;
        assertThat(captureConflict.code()).isEqualTo("TS0480046");
        assertThat(captureConflict.placeholders()).containsExactlyInAnyOrder("source", "capture", "pipelines");
        var clearedStartVersionConflict = IoError.CLEARED_PIPELINE_START_VERSION_CONFLICT;
        assertThat(clearedStartVersionConflict.code()).isEqualTo("TS0480047");
        assertThat(clearedStartVersionConflict.placeholders()).containsExactlyInAnyOrder("pipeline", "requested", "latest");
        var clearingInputConflict = IoError.CLEARING_PIPELINE_INPUT_CONFLICT;
        assertThat(clearingInputConflict.code()).isEqualTo("TS0480048");
        assertThat(clearingInputConflict.placeholders()).containsExactlyInAnyOrder("pipeline", "id");
        var sharedCdcStartCheckpointUnproven = IoError.SHARED_CDC_START_CHECKPOINT_UNPROVEN;
        assertThat(sharedCdcStartCheckpointUnproven.code()).isEqualTo("TS0480049");
        assertThat(sharedCdcStartCheckpointUnproven.placeholders()).containsExactly("chain");
        var codesWithoutHistoricalAliases = Set.of(commitOutcomeUnknown, keyMoveUncertain,
                IoError.KEY_MOVE_NOT_INSTALLED, clearUnproven, captureConflict, clearedStartVersionConflict,
                clearingInputConflict, sharedCdcStartCheckpointUnproven);
        var srsCodesWithoutHistoricalAliases = Set.of(
                srsDiagnostic(IoError.DIRECT_TO_SRS_UNPROVEN, "TS0480067", "pipeline", "source", "reason"),
                srsDiagnostic(IoError.SRS_TO_DIRECT_UNPROVEN, "TS0480050", "pipeline", "source", "reason"),
                srsDiagnostic(IoError.DIRECT_TO_SRS_WINDOW_EXPIRED, "TS0480051",
                        "pipeline", "source", "table", "sequence", "firstRetained"),
                srsDiagnostic(IoError.SRS_REPLICA_IN_USE, "TS0480052", "source", "table", "pipelines"),
                srsDiagnostic(IoError.SRS_LOG_HAS_RUNNING_CONSUMERS, "TS0480053", "source", "pipelines"),
                srsDiagnostic(IoError.SRS_REPLICA_IMAGE_UNPROVEN, "TS0480054", "source", "table"),
                srsDiagnostic(IoError.SRS_REPLICA_KEY_REQUIRED, "TS0480055", "source", "table"),
                srsDiagnostic(IoError.SRS_SOURCE_LOG_DISABLED, "TS0480056", "pipeline", "source"),
                srsDiagnostic(IoError.SRS_REPLICA_EVENT_UNPROVEN, "TS0480057", "source", "table", "sequence", "reason"),
                srsDiagnostic(IoError.SRS_TO_DIRECT_SOURCE_WINDOW_EXPIRED, "TS0480058", "pipeline", "source", "node"),
                srsDiagnostic(IoError.DIRECT_SOURCE_WINDOW_EXPIRED, "TS0480059", "pipeline", "source", "node"),
                srsDiagnostic(IoError.SRS_REPLICA_UPDATE_KEY_UNPROVEN, "TS0480060",
                        "source", "table", "sequence", "fields"),
                srsDiagnostic(IoError.SRS_REPLICA_UPDATE_OLD_KEY_MISSING, "TS0480061",
                        "source", "table", "sequence", "fields"),
                srsDiagnostic(IoError.SRS_REPLICA_DELETE_KEY_MISSING, "TS0480062",
                        "source", "table", "sequence", "fields"),
                srsDiagnostic(IoError.SRS_REPLICA_INSERT_AFTER_INCOMPLETE, "TS0480063",
                        "source", "table", "sequence", "fields"),
                srsDiagnostic(IoError.SRS_REPLICA_UPDATE_AFTER_INCOMPLETE, "TS0480064",
                        "source", "table", "sequence", "fields"),
                srsDiagnostic(IoError.SRS_REPLICA_DELTA_SEMANTICS_UNPROVEN, "TS0480065",
                        "source", "table", "sequence", "fields"),
                srsDiagnostic(IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE, "TS0480066",
                        "source", "table", "sequence", "fields"));
        var codes = List.of(IoError.values());
        assertThat(codes).hasSize(67).extracting(IoError::code).doesNotHaveDuplicates();
        var catalog = MessageCatalog.bundled();
        String legacySharedCdcStart = "io.shared-cdc-start-checkpoint-unproven";
        assertThat(catalog.render(legacySharedCdcStart, Map.of("chain", "value-chain")))
                .isEqualTo(new MessageCatalog.Rendered(legacySharedCdcStart, null));
        for (var code : codes) {
            var params = new HashMap<String, Object>();
            code.placeholders().forEach(name -> params.put(name, "value-" + name));
            assertThat(code.severity()).isEqualTo(Severity.ERROR);
            assertThat(code.code()).matches("TS048(?!0000)[0-9]{4}");
            if (!codesWithoutHistoricalAliases.contains(code) && !srsCodesWithoutHistoricalAliases.contains(code)) {
                String legacy = "io." + code.name().toLowerCase(Locale.ROOT).replace('_', '-');
                assertThat(catalog.render(code.code(), params)).isEqualTo(catalog.render(legacy, params));
            }
            var messages = new HashSet<String>();
            for (var locale : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
                var text = catalog.render(code.code(), params, locale);
                assertThat(text.message()).isNotBlank().doesNotContain(code.code());
                assertThat(text.solution()).isNotBlank();
                messages.add(text.message());
                code.placeholders().forEach(name -> assertThat(text.message() + text.solution()).contains("value-" + name));
            }
            assertThat(messages).hasSize(3);
        }
    }

    private static IoError srsDiagnostic(IoError diagnostic, String code, String... parameters) {
        assertThat(diagnostic.code()).isEqualTo(code);
        assertThat(diagnostic.placeholders()).containsExactlyInAnyOrder(parameters);
        return diagnostic;
    }
}
