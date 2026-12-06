package io.tapstate.messages;

import io.tapstate.core.common.ConnectorCatalogErrorDefinitions;
import io.tapstate.core.common.Severity;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslError;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The error-code message catalog: the presentation-layer renderer that turns a coded exception into
 * a user-facing diagnostic via the bundled {@code messages/en.yml} catalog, substituting named
 * placeholders from the exception's arguments and falling back to the bare canonical code.
 */
class MessageCatalogTest {
    @Test
    void firstClearRefusalHasItsOwnDiagnosticAndPreservesTheRebuildMessage() {
        var catalog = MessageCatalog.bundled();
        var params = Map.<String, Object>of("pipeline", "flow");
        var rebuild = catalog.render(io.tapstate.core.common.IoErrorDefinitions.PIPELINE_STATE_REBUILD_REQUIRED.code(), params);
        assertThat(rebuild.message()).isEqualTo("Pipeline flow cannot prove its original checkpoint preparation and claim history.");
        assertThat(rebuild.solution()).isEqualTo("Inspect the original operation or explicitly confirm a full rebuild. Do not recreate missing claims, epochs or preparation authority.");
        var clearing = catalog.render(io.tapstate.core.common.IoErrorDefinitions.PIPELINE_CLEAR_UNPROVEN.code(), params);
        assertThat(clearing.message()).isEqualTo("The clearing Stop for pipeline 'flow' could not be confirmed.");
        assertThat(clearing.solution()).contains("deployment administrator").doesNotContain("rebuild");
    }

    private static final MessageCatalog EN = MessageCatalog.bundled();

    @Test
    void requestDefinitionIsReadableByIndependentClientsAndHistoricalTextStaysReadable() {
        String code = io.tapstate.core.common.RequestErrorDefinitions.MALFORMED_REQUEST.code();
        var params = Map.<String, Object>of("reason", "missing id");
        var english = EN.render(code, params);
        assertThat(code).isEqualTo("TS0210001");
        assertThat(english.message()).isEqualTo("The request is malformed: missing id.");
        assertThat(english.solution()).isEqualTo("Correct the request body, then send it again.");
        assertThat(EN.render("control.malformed-request", params)).isEqualTo(english);
        assertThat(EN.render(code, params, Locale.SIMPLIFIED_CHINESE).message())
                .contains("missing id").isNotEqualTo(english.message())
                .isNotEqualTo(EN.render(code, params, Locale.TRADITIONAL_CHINESE).message());
        assertThat(EN.render(code, Map.of()).message()).isEqualTo(code);
        assertThat(EN.render("TS0219999", params).message()).isEqualTo("TS0219999");
    }

    @Test
    void emptyHistoricalCorruptDocumentFactsHaveLocalizedTextWithoutInventingParameters() {
        var messages = new java.util.HashSet<String>();
        var params = Map.<String, Object>of();
        for (var locale : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
            var rendered = EN.render("TS0480004", params, locale);
            assertThat(rendered.message()).isNotEqualTo("TS0480004").doesNotContain("{id}", "{field}");
            assertThat(rendered.solution()).isNotBlank();
            messages.add(rendered.message());
            var complete = EN.render("TS0480004", Map.of("id", "original-id", "field", "original-field"), locale);
            assertThat(complete.message()).contains("original-id", "original-field");
        }
        assertThat(messages).hasSize(3);
        assertThat(params).isEmpty();
        assertThat(EN.renderComplete("TS0480004", params)).isEmpty();
        assertThat(EN.render("TS0480004", Map.of("id", "only-id")).message()).isEqualTo("TS0480004");
        assertThat(EN.render("TS0060027", Map.of()).message()).isEqualTo("TS0060027");
    }

    @Test
    void currentConnectionIdentityRetainsTheSourceBoundProjection() {
        var definition = io.tapstate.core.common.ConnectorErrorDefinitions.TEST_FAILED;
        var current = new TapstateErrorCode() {
            @Override public String code() { return definition.code(); }
            @Override public Severity severity() { return definition.severity(); }
            @Override public Set<String> placeholders() { return definition.parameters(); }
        };
        var params = Map.<String, Object>of("connector", "fixture", "detail", "driver detail");
        for (var locale : java.util.List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
            assertThat(ConnectionDiagnosticCatalog.bundled().snapshot(new TapstateException(current, params, null), locale))
                    .containsEntry("code", definition.code()).containsEntry("codeSource", "tapstate-standard")
                    .containsEntry("params", params).containsKeys("message", "solution");
        }
    }

    @Test
    void connectionDefinitionsRenderThreeLanguagesWithTheSameStableIdentity() {
        var testFailed = new TapstateErrorCode() {
            @Override public String code() { return io.tapstate.core.common.ConnectorErrorDefinitions.TEST_FAILED.code(); }
            @Override public Severity severity() { return Severity.ERROR; }
            @Override public Set<String> placeholders() { return Set.of("connector", "detail"); }
        };
        var catalog = ConnectionDiagnosticCatalog.bundled();
        var params = Map.<String, Object>of("connector", "fixture", "detail", "driver detail");
        var error = new TapstateException(testFailed, params, null);
        assertThat(catalog.resolve("connector.test-failed", params, List.of(), Locale.ENGLISH)).isEmpty();
        var english = catalog.snapshot(error, Locale.ENGLISH);
        var simplified = catalog.snapshot(error, Locale.SIMPLIFIED_CHINESE);
        var traditional = catalog.snapshot(error, Locale.TRADITIONAL_CHINESE);
        for (var report : java.util.List.of(english, simplified, traditional)) {
            assertThat(report).containsEntry("code", "TS0060001")
                    .containsEntry("codeSource", "tapstate-standard").containsEntry("params", params);
            assertThat((String) report.get("message")).contains("fixture", "driver detail").doesNotContain("{detail}");
        }
        assertThat(simplified.get("message")).isNotEqualTo(english.get("message")).isNotEqualTo(traditional.get("message"));
        assertThat(catalog.snapshot(new TapstateException(testFailed, Map.of("connector", "fixture"), null), Locale.ENGLISH))
                .isEqualTo(Map.of("code", testFailed.code(), "codeSource", "tapstate-standard"));
        assertThat(catalog.snapshot(new TapstateException(DslError.UNKNOWN_FIELD, params, null), Locale.ENGLISH))
                .isEqualTo(Map.of("code", DslError.UNKNOWN_FIELD.code(), "codeSource", "tapstate-standard"));
    }

    @Test
    void connectionCatalogRejectsIncompleteEntriesAndMismatchedPlaceholders() {
        assertThatThrownBy(() -> ConnectionDiagnosticCatalog.load(path -> "{}"))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("incomplete");
        assertThatThrownBy(() -> ConnectionDiagnosticCatalog.load(path ->
                MessageCatalog.read(path).replaceFirst("\"message\": \"[^\"]*\"", "\"message\": \" \"")))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("invalid language entry");
        assertThatThrownBy(() -> ConnectionDiagnosticCatalog.load(path ->
                MessageCatalog.read(path).replaceFirst("\\{detail\\}", "{extra}")))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("incorrect diagnostic parameters");
    }

    @Test
    void connectionCatalogPreservesExplicitLocaleAndParameterContracts() {
        String code = io.tapstate.core.common.ConnectorErrorDefinitions.TEST_FAILED.code();
        var catalog = ConnectionDiagnosticCatalog.bundled();
        var arguments = Map.<String, Object>of("connector", "orders", "detail", "Refused");
        var traditional = catalog.resolve(code, arguments, List.of(), Locale.TRADITIONAL_CHINESE).orElseThrow();
        assertThat(catalog.resolve(code, arguments, List.of(), Locale.forLanguageTag("zh-Hant")).orElseThrow())
                .isEqualTo(traditional);
        assertThat(catalog.resolve(code, arguments, List.of(), Locale.forLanguageTag("zh-HK")).orElseThrow())
                .isEqualTo(traditional);
        assertThat(catalog.resolve(code, arguments, List.of("position"), Locale.ENGLISH)).isEmpty();
        assertThat(EN.renderConnectorTestText(null, Locale.SIMPLIFIED_CHINESE)).isNull();
    }

    @Test
    void connectionKeysUseExactMembershipAndOneReportLanguage() {
        String key = "pdk.connection.fail";
        String english = EN.renderConnectorTestText(key, Locale.ENGLISH);
        String simplified = EN.renderConnectorTestText(key, Locale.SIMPLIFIED_CHINESE);
        String traditional = EN.renderConnectorTestText(key, Locale.TRADITIONAL_CHINESE);
        assertThat(english).isEqualTo("The connection could not be established.");
        assertThat(simplified).isNotEqualTo(key).isNotEqualTo(english).isNotEqualTo(traditional);
        assertThat(EN.renderConnectorTestText("10.10.0.5", Locale.TRADITIONAL_CHINESE)).isEqualTo("10.10.0.5");
    }

    @Test
    void rendersNamedPlaceholdersFromTheArgs() {
        MessageCatalog.Rendered r = EN.render(DslError.UNKNOWN_FIELD,
                Map.of("field", "srcc", "path", "source"));
        assertThat(r.message()).contains("srcc").contains("source").doesNotContain("{");
    }

    @Test
    void carriesASolutionHint() {
        MessageCatalog.Rendered r = EN.render(DslError.UNKNOWN_FIELD,
                Map.of("field", "srcc", "path", "source"));
        assertThat(r.solution()).isNotNull().isNotEmpty();
    }

    @Test
    void unknownConnectorGuidanceUsesThePublicCommandInEachLocale() {
        var code = ConnectorCatalogErrorDefinitions.NOT_FOUND.code();
        var args = Map.<String, Object>of("connector", "example-missing-connector");

        assertThat(List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE))
                .extracting(locale -> EN.render(code, args, locale).solution())
                .allSatisfy(solution -> assertThat(solution).contains("`tapstate connectors`")
                        .doesNotContain("connector.list"))
                .doesNotHaveDuplicates();
    }

    @Test
    void theRefusalAboutADottedNameCarriesTheSpellingThatAddressesIt() {
        // The one refusal that names a field the reader cannot address the obvious way, and so the one
        // whose hint has to do more than point elsewhere: saying it "can still be filtered on" and
        // stopping is a dead end, because the spelling that does it appears nowhere a reader would look.
        // Both forms, because which one they need depends on whether they are typing it or sending it.
        // Named by its literal code: this module cannot see the enum that declares it, and the golden
        // in arch-tests pins the string, so it cannot drift here unnoticed.
        MessageCatalog.Rendered r = EN.render("TS0390003",
                Map.of("field", "price\\.usd"));

        assertThat(r.solution())
                .as("the spelling as it is typed into the shell")
                .contains("price\\.usd");
        assertThat(r.solution())
                .as("and as it survives JSON, where a lone backslash is not an escape the format allows")
                .contains("\"price\\\\.usd\"");
    }

    @Test
    void theRefusalAboutADottedNameAlsoSaysWhatReadingItCostsInstead() {
        // The refusal stops an order, and then offers a filter as the way to reach the field. That offer
        // is the whole reason this hint has to name a cost: ordering is refused, so its cost is obvious,
        // while filtering succeeds and charges quietly. An index is written the same way a path is, so a
        // field whose name holds a dot cannot be indexed at all, and every read that matches on it walks
        // the collection. A hint that sends a reader down that path as though it were the free one is
        // wrong in the direction that never gets reported - the answers are right, only slow.
        MessageCatalog.Rendered r = EN.render("TS0390003",
                Map.of("field", "price\\.usd"));

        assertThat(r.solution())
                .as("that a filter on this field reads the whole collection")
                .contains("every row");
        assertThat(r.solution())
                .as("and why - so the cost reads as a property of the name, not as this read being unlucky")
                .contains("index");
    }

    @Test
    void schemaReadContentionNamesTheConnectionAndExplainsWhenToRetry() {
        MessageCatalog.Rendered rendered = EN.render("TS0480007",
                Map.of("connectionId", "orders-db"));

        assertThat(rendered.message()).contains("orders-db", "changed", "read attempt")
                .doesNotContain("{");
        assertThat(rendered.solution()).contains("re-discovery", "finish", "retry");
    }

    @Test
    void typedErrorsUseOnlyRegisteredDefinitionsWhileHistoricalTextRemainsReadable() {
        TapstateErrorCode absent = new TapstateErrorCode() {
            @Override
            public String code() {
                return "control.malformed-request";
            }

            @Override
            public Severity severity() {
                return Severity.ERROR;
            }

            @Override
            public Set<String> placeholders() {
                return Set.of();
            }
        };
        var args = Map.<String, Object>of("reason", "missing id");
        MessageCatalog.Rendered r = EN.render(absent, args);
        assertThat(r.message()).isEqualTo("control.malformed-request");
        assertThat(r.solution()).isNull();
        assertThat(EN.render(absent.code(), args).message()).contains("missing id");
    }

    @Test
    void localizedTypedDslErrorsCarryTheirRegisteredMessageAndSolution() {
        var args = Map.<String, Object>of("path", "transforms[0].from", "ref", "missing-table");
        var english = EN.render(DslError.MISSING_REFERENCE, args, Locale.ENGLISH);
        var simplified = EN.render(DslError.MISSING_REFERENCE, args, Locale.SIMPLIFIED_CHINESE);
        var traditional = EN.render(DslError.MISSING_REFERENCE, args, Locale.TRADITIONAL_CHINESE);

        assertThat(english.message()).contains("missing-table", "transforms[0].from");
        assertThat(english.solution()).contains("Define the referenced resource", "missing-table");
        assertThat(simplified.message()).contains("missing-table", "transforms[0].from");
        assertThat(simplified.solution()).contains("missing-table");
        assertThat(traditional.message()).contains("missing-table", "transforms[0].from");
        assertThat(traditional.solution()).contains("missing-table");
        assertThat(simplified.message()).isNotEqualTo(english.message()).isNotEqualTo(traditional.message());
        assertThat(simplified.solution()).isNotEqualTo(english.solution()).isNotEqualTo(traditional.solution());
    }

    @Test
    void validationOutputUsesAReadableLabelWithoutChangingTheDiagnosticPath() {
        var args = new HashMap<String, Object>(Map.of("path", "validation.output", "ref", "orders_view"));
        for (var language : Map.of(Locale.ENGLISH, "data validation output resource",
                Locale.SIMPLIFIED_CHINESE, "\u6570\u636e\u6821\u9a8c\u7684\u8f93\u51fa\u8d44\u6e90",
                Locale.TRADITIONAL_CHINESE, "\u8cc7\u6599\u6821\u9a57\u7684\u8f38\u51fa\u8cc7\u6e90").entrySet()) {
            var rendered = EN.render(DslError.MISSING_REFERENCE, args, language.getKey());
            assertThat(rendered.message()).contains(language.getValue(), "orders_view").doesNotContain("validation.output");
            assertThat(rendered.solution()).contains(language.getValue(), "orders_view");
            assertThat(args).containsEntry("path", "validation.output");
        }
        var other = EN.render(DslError.MISSING_REFERENCE,
                Map.of("path", "transforms[0].from", "ref", "validation.output"));
        assertThat(other.message()).contains("transforms[0].from", "validation.output");
    }

    @Test
    void discoverySummariesKeepNativeDetailsInParametersAndDescribeAnAuthenticationRefusal() {
        var original = Map.<String, Object>of("connector", "postgres", "detail", "raw-driver-error-marker");
        for (var locale : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
            var generic = EN.render("TS0060026", original, locale);
            assertThat(generic.message()).contains("postgres").doesNotContain("raw-driver-error-marker");
            assertThat(generic.solution()).doesNotContain("raw-driver-error-marker");
            var authentication = EN.render("TS0060042", Map.of("connector", "postgres"), locale);
            assertThat(authentication.message()).contains("postgres").doesNotContain("TS0060042");
            assertThat(authentication.solution()).isNotBlank();
        }
        assertThat(original).containsEntry("detail", "raw-driver-error-marker");
    }

    @Test
    void writeFailureSummariesKeepRawDriverTextOnlyInTheStableTechnicalArgument() {
        var definition = io.tapstate.core.common.ConnectorErrorDefinitions.WRITE_FAILED;
        var params = Map.<String, Object>of("connector", "fixture", "detail", "fail_writes raw-driver-marker");
        assertThat(definition.parameters()).containsExactlyInAnyOrder("connector", "detail");
        var messages = new java.util.HashSet<String>();
        for (var language : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
            var rendered = EN.render(definition.code(), params, language);
            assertThat(rendered.message()).contains("fixture").doesNotContain("fail_writes", "raw-driver-marker");
            assertThat(rendered.solution()).isNotBlank().doesNotContain("fail_writes", "raw-driver-marker");
            messages.add(rendered.message());
        }
        assertThat(messages).hasSize(3);
        assertThat(params).containsEntry("detail", "fail_writes raw-driver-marker");
        assertThat(EN.render("connector.write-failed", params).message()).contains("fail_writes raw-driver-marker");
    }

    @Test
    void everyDslCodeRendersFullyWithNoLeftoverPlaceholders() {
        for (DslError code : DslError.values()) {
            Map<String, Object> args = new HashMap<>();
            for (String placeholder : code.placeholders()) {
                args.put(placeholder, "X");
            }
            MessageCatalog.Rendered r = EN.render(code, args);
            assertThat(r.message())
                    .as("message for %s must be present in the catalog and fully substituted", code.code())
                    .isNotEqualTo(code.code())
                    .doesNotContain("{")
                    .doesNotContain("}");
        }
    }

    @Test
    void readerKeepsColonsInsideQuotedValues() {
        Map<String, MessageCatalog.Entry> parsed = MessageCatalog.parse("x.y:\n  message: \"a: b {z}\"\n");
        assertThat(parsed.get("x.y").message()).isEqualTo("a: b {z}");
        assertThat(parsed.get("x.y").solution()).isNull();
    }
}
