package io.tapstate.app;

import io.tapstate.core.common.Severity;
import io.tapstate.runtime.engine.nest.NestError;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.messages.MessageCatalog;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.assertj.core.api.Assertions.*;

class NestDiagnosticContractTest {
    @Test void conflictRemediesIdentifyTheOffendingIdentitySetting() {
        var catalog = MessageCatalog.bundled();
        var params = Map.<String, Object>of("alias", "cards", "table", "bank_cards", "path", "accounts.cards",
                "fields", "number");
        for (var locale : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
            var global = catalog.render(NestError.ROW_KEY_COLLISION.code(), params, locale);
            var local = catalog.render(NestError.ELEMENT_KEY_COLLISION.code(), params, locale);
            assertThat(global.message()).contains("bank_cards", "accounts.cards", "number");
            assertThat(local.message()).contains("bank_cards", "accounts.cards", "number").isNotEqualTo(global.message());
            assertThat(global.solution()).contains("key").doesNotContain("arrayKey");
            assertThat(local.solution()).contains("arrayKey");
        }
    }

    @Test void remainingDefinitionsKeepParametersSeverityAndHistoricalRecovery() {
        var codes = new ArrayList<TapstateErrorCode>();
        codes.addAll(List.of(NestError.values()));
        assertThat(codes).hasSize(35);
        var canonicalOnly = Set.of(NestError.ROOT_HANDOVER_UNCONFIRMED,
                NestError.UNSUPPORTED_KEY_TYPE, NestError.STATE_VALUE_NOT_SERIALIZABLE,
                NestError.LEAF_DEPARTURE_LIMIT_EXCEEDED, NestError.ROOT_DELETE_UNPROVEN,
                NestError.ROW_KEY_COLLISION, NestError.ELEMENT_KEY_COLLISION);
        var catalog = MessageCatalog.bundled();
        for (var code : codes) {
            String legacy = "nest." + ((Enum<?>) code).name().toLowerCase(Locale.ROOT).replace('_', '-');
            var params = new HashMap<String, Object>();
            code.placeholders().forEach(name -> params.put(name, "value-" + name));
            assertThat(code.severity()).isEqualTo(Set.of("PARENT_ABSENT", "STATE_SERVED_FROM_COLD_LAYER").contains(((Enum<?>) code).name()) ? Severity.WARNING : Severity.ERROR);
            assertThat(code.code()).matches("TS049(?!0000)[0-9]{4}");
            if (!canonicalOnly.contains(code)) {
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
