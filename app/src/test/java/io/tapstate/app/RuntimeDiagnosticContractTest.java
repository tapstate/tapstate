package io.tapstate.app;

import io.tapstate.core.common.Severity;
import io.tapstate.core.alerting.AlertError;
import io.tapstate.runtime.srs.CaptureError;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.messages.MessageCatalog;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.assertj.core.api.Assertions.*;

class RuntimeDiagnosticContractTest {
    @Test void runtimeDefinitionsKeepParametersSeverityAndHistoricalRecovery() {
        var codes = new ArrayList<TapstateErrorCode>();
        codes.addAll(List.of(AlertError.values()));
        codes.addAll(List.of(CaptureError.values()));
        var srsCodesWithoutHistoricalAliases = Set.of(
                srsDiagnostic(CaptureError.SRS_EVENT_TIME_UNAVAILABLE, "TS0350020", "chain", "table"),
                srsDiagnostic(CaptureError.SRS_TIME_START_UNPROVEN, "TS0350015", "ring", "requested"),
                srsDiagnostic(CaptureError.SRS_TIME_START_TRIMMED, "TS0350016", "ring", "requested", "retiredTime"),
                srsDiagnostic(CaptureError.SRS_RESUME_WINDOW_EXPIRED, "TS0350017", "ring", "sequence", "trimmedThrough"),
                srsDiagnostic(CaptureError.SRS_RING_READ_TIMEOUT, "TS0350021", "ring", "seconds"));
        assertThat(codes).hasSize(27).extracting(TapstateErrorCode::code).doesNotHaveDuplicates();
        assertThat(CaptureError.RETAINED_READER_TIMEOUT.code()).isEqualTo("TS0350014");
        var catalog = MessageCatalog.bundled();
        for (var code : codes) {
            var params = new HashMap<String, Object>();
            code.placeholders().forEach(name -> params.put(name, "value-" + name));
            assertThat(code.severity()).isEqualTo(code == CaptureError.OBSERVER_FAILED ? Severity.WARNING : Severity.ERROR);
            assertThat(code.code()).matches("TS03[45](?!0000)[0-9]{4}");
            String legacy = (code instanceof AlertError ? "alert." : "capture.")
                    + ((Enum<?>) code).name().toLowerCase(Locale.ROOT).replace('_', '-');
            if (code == CaptureError.RETAINED_READER_TIMEOUT) {
                assertThat(catalog.render(legacy, params)).isEqualTo(new MessageCatalog.Rendered(legacy, null));
            } else if (!srsCodesWithoutHistoricalAliases.contains(code)) {
                assertThat(catalog.render(code.code(), params)).isEqualTo(catalog.render(legacy, params));
            }
            var messages = new HashSet<String>();
            for (var locale : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
                var text = catalog.render(code.code(), params, locale);
                assertThat(text.message()).isNotBlank().doesNotContain(code.code());
                assertThat(text.solution()).isNotBlank();
                messages.add(text.message());
                code.placeholders().forEach(name -> assertThat(text.message()).contains("value-" + name));
            }
            assertThat(messages).hasSize(3);
        }
    }

    private static CaptureError srsDiagnostic(CaptureError diagnostic, String code, String... parameters) {
        assertThat(diagnostic.code()).isEqualTo(code);
        assertThat(diagnostic.placeholders()).containsExactlyInAnyOrder(parameters);
        return diagnostic;
    }
}
