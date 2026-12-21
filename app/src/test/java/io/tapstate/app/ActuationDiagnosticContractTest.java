package io.tapstate.app;

import io.tapstate.core.common.Severity;
import io.tapstate.messages.MessageCatalog;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.assertj.core.api.Assertions.*;

class ActuationDiagnosticContractTest {
    @Test void actuationDefinitionsKeepParametersSeverityAndHistoricalRecovery() {
        var codes = ActuationError.values();
        assertThat(codes).hasSize(40);
        assertThat(ActuationError.JOIN_APPEND_UNSUPPORTED.code()).isEqualTo("TS0360040");
        assertThat(ActuationError.SYNC_MATCH_PLAN_UNVERIFIED.code()).isEqualTo("TS0360037");
        assertThat(ActuationError.SYNC_MATCH_TABLE_UNKNOWN.code()).isEqualTo("TS0360038");
        assertThat(ActuationError.SYNC_MATCH_FIELD_UNKNOWN.code()).isEqualTo("TS0360039");
        var codesWithoutHistoricalAliases = Set.of(ActuationError.PREVIEW_ASSOCIATION_KEY_DROPPED,
                ActuationError.SYNC_MATCH_PLAN_UNVERIFIED, ActuationError.SYNC_MATCH_TABLE_UNKNOWN,
                ActuationError.SYNC_MATCH_FIELD_UNKNOWN, ActuationError.JOIN_APPEND_UNSUPPORTED);
        var catalog = MessageCatalog.bundled();
        for (var code : codes) {
            String legacy = "actuation."
                    + code.name().toLowerCase(Locale.ROOT).replace('_', '-');
            var params = new HashMap<String, Object>();
            code.placeholders().forEach(name -> params.put(name, "value-" + name));
            assertThat(code.severity()).isEqualTo(Severity.ERROR);
            assertThat(code.code()).matches("TS036(?!0000)[0-9]{4}");
            if (codesWithoutHistoricalAliases.contains(code)) {
                assertThat(catalog.render(legacy, params).message()).isEqualTo(legacy);
            } else {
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
