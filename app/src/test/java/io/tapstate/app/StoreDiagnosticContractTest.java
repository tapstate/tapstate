package io.tapstate.app;

import io.tapstate.core.common.Severity;
import io.tapstate.adapters.mongostore.StoreError;
import io.tapstate.core.common.SourceErrorDefinitions;
import io.tapstate.messages.MessageCatalog;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.assertj.core.api.Assertions.*;

class StoreDiagnosticContractTest {
    @Test void remainingDefinitionsKeepParametersSeverityAndHistoricalRecovery() {
        var sourceGuard = StoreError.SRS_HAS_ENABLED_REPLICAS;
        var sourceDefinition = SourceErrorDefinitions.SRS_HAS_ENABLED_REPLICAS;
        assertThat(sourceGuard.code()).isEqualTo("TS0220008").isEqualTo(sourceDefinition.code());
        assertThat(sourceGuard.severity()).isEqualTo(sourceDefinition.severity());
        assertThat(sourceGuard.placeholders()).containsExactlyInAnyOrder("id", "tables")
                .isEqualTo(sourceDefinition.parameters());
        var codes = List.of(StoreError.values());
        assertThat(codes).hasSize(21).extracting(StoreError::code).doesNotHaveDuplicates();
        var catalog = MessageCatalog.bundled();
        for (var code : codes) {
            var params = new HashMap<String, Object>();
            code.placeholders().forEach(name -> params.put(name, "value-" + name));
            assertThat(code.severity()).isEqualTo(Severity.ERROR);
            if (code != sourceGuard) {
                assertThat(code.code()).matches("TS047(?!0000)[0-9]{4}");
                String legacy = "store." + code.name().toLowerCase(Locale.ROOT).replace('_', '-');
                if (code == StoreError.AI_PROVIDER_SCHEMA_UNSUPPORTED) {
                    assertThat(catalog.render(legacy, params).message())
                            .isEqualTo("AI provider settings require configuration schema value-required.");
                    assertThat(catalog.render(code.code(), params).message())
                            .isEqualTo("AI provider settings require configuration schema version value-required.");
                } else {
                    assertThat(catalog.render(code.code(), params)).isEqualTo(catalog.render(legacy, params));
                }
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
