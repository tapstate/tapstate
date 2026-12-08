package io.tapstate.app;

import io.tapstate.core.common.Severity;
import io.tapstate.spi.store.IoError;
import io.tapstate.messages.MessageCatalog;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.assertj.core.api.Assertions.*;

class IoDiagnosticContractTest {
    @Test void keyMoveRecoveryRefusalExplainsMissingOldKeysAndHowToPreserveProgress() {
        var text = MessageCatalog.bundled().render(IoError.KEY_MOVE_RECOVERY_UNCERTAIN.code(),
                Map.of("pipeline", "orders"), Locale.ENGLISH);
        assertThat(text.message()).contains("orders", "original key", "may already");
        assertThat(text.solution()).contains("keep its saved progress", "Do not reset", "independent target");
    }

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
        var matchChange = IoError.SYNC_MATCH_CHANGE_UNVERIFIED;
        assertThat(matchChange.code()).isEqualTo("TS0480050");
        assertThat(matchChange.placeholders()).containsExactlyInAnyOrder("pipeline", "node", "table");
        var nestReplacementCapacity = IoError.NEST_REPLACEMENT_CAPACITY;
        assertThat(nestReplacementCapacity.code()).isEqualTo("TS0480051");
        assertThat(nestReplacementCapacity.placeholders())
                .containsExactlyInAnyOrder("pipeline", "target", "roots", "maxRoots", "bytes", "maxBytes");
        var codesWithoutHistoricalAliases = Set.of(commitOutcomeUnknown, keyMoveUncertain,
                IoError.KEY_MOVE_NOT_INSTALLED, clearUnproven, captureConflict, clearedStartVersionConflict,
                clearingInputConflict, sharedCdcStartCheckpointUnproven, matchChange, nestReplacementCapacity);
        var codes = List.of(IoError.values());
        assertThat(codes).hasSize(51);
        var catalog = MessageCatalog.bundled();
        var rootLimitRendered = catalog.render(nestReplacementCapacity.code(), Map.of(
                "pipeline", "flow", "target", "ns_root",
                "roots", 50001L, "maxRoots", 50000L,
                "bytes", 1024L, "maxBytes", 134217728L), Locale.ENGLISH);
        assertThat(rootLimitRendered.message())
                .contains("50001 roots (limit 50000)")
                .contains("1024 bytes (limit 134217728)");
        String legacySharedCdcStart = "io.shared-cdc-start-checkpoint-unproven";
        assertThat(catalog.render(legacySharedCdcStart, Map.of("chain", "value-chain")))
                .isEqualTo(new MessageCatalog.Rendered(legacySharedCdcStart, null));
        for (var code : codes) {
            var params = new HashMap<String, Object>();
            code.placeholders().forEach(name -> params.put(name, "value-" + name));
            assertThat(code.severity()).isEqualTo(Severity.ERROR);
            assertThat(code.code()).matches("TS048(?!0000)[0-9]{4}");
            if (!codesWithoutHistoricalAliases.contains(code)) {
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
}
