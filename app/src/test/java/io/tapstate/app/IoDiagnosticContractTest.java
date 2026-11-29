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
        var codes = List.of(IoError.values());
        assertThat(codes).hasSize(46);
        var catalog = MessageCatalog.bundled();
        for (var code : codes) {
            var params = new HashMap<String, Object>();
            code.placeholders().forEach(name -> params.put(name, "value-" + name));
            assertThat(code.severity()).isEqualTo(Severity.ERROR);
            assertThat(code.code()).matches("TS048(?!0000)[0-9]{4}");
            if (code != commitOutcomeUnknown && code != keyMoveUncertain && code != IoError.KEY_MOVE_NOT_INSTALLED
                    && code != clearUnproven && code != captureConflict) {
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
