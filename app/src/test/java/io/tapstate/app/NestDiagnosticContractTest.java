package io.tapstate.app;

import io.tapstate.core.common.Severity;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.nest.ElementRef;
import io.tapstate.runtime.engine.nest.NestError;
import io.tapstate.runtime.engine.nest.NestTable;
import io.tapstate.runtime.engine.nest.NestTopology;
import io.tapstate.runtime.engine.nest.RootAssembly;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.messages.MessageCatalog;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.assertj.core.api.Assertions.*;

class NestDiagnosticContractTest {
    @Test void aCopiedReplicaKeyCanBeDroppedWhenTheOriginalSurvives() {
        var from = io.tapstate.core.model.FromClause.list(io.tapstate.core.model.FromRef.literal("items"));
        var copy = new Step.Inline("copy", from, new TransformBody.MapProjection(
                Map.of("copy_id", new FieldRule.Computed("after.id"))), null);
        var drop = new Step.Inline("drop", from, new TransformBody.MapProjection(
                Map.of("copy_id", new FieldRule.Drop())), null);
        var keepCopy = new Step.Inline("keep_copy", from, new TransformBody.MapProjection(
                Map.of("id", new FieldRule.Drop())), null);
        var key = List.of("site", "id");
        assertThat(StoreBackedDagSource.projectedReplicaKey("items", key, List.of(copy, drop))).isEqualTo(key);
        assertThat(StoreBackedDagSource.projectedReplicaKey("items", key, List.of(copy, keepCopy)))
                .containsExactly("site", "copy_id");
        assertThatThrownBy(() -> StoreBackedDagSource.projectedReplicaKey("items", key,
                List.of(copy, keepCopy, drop))).isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(NestError.INPUT_NOT_REPLAYABLE));
    }

    @Test void aCompositeKeyMayBeRenamedButCannotBeDroppedOrReplacedBeforeNest() {
        var key = List.of("site", "id");
        var from = io.tapstate.core.model.FromClause.list(io.tapstate.core.model.FromRef.literal("items"));
        var rename = new io.tapstate.core.model.Step.Inline("rename", from, new TransformBody.MapProjection(
                Map.of("line_id", new io.tapstate.core.model.FieldRule.Rename("id"))), null);
        assertThat(StoreBackedDagSource.projectedReplicaKey("items", key, List.of(rename)))
                .containsExactly("site", "line_id");
        for (var body : List.<TransformBody>of(new TransformBody.Filter("op == 'i'"),
                new TransformBody.MapProjection(Map.of("derived", new io.tapstate.core.model.FieldRule.Computed("ts"))))) {
            var eventDependent = new io.tapstate.core.model.Step.Inline("event_only", from, body, null);
            assertThatThrownBy(() -> StoreBackedDagSource.projectedReplicaKey("items", key, List.of(eventDependent)))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(NestError.INPUT_NOT_REPLAYABLE));
        }
        for (var rule : List.of(new io.tapstate.core.model.FieldRule.Drop(),
                new io.tapstate.core.model.FieldRule.Literal("private-sentinel"))) {
            var remove = new io.tapstate.core.model.Step.Inline("remove", from,
                    new TransformBody.MapProjection(Map.of("line_id", rule)), null);
            var failure = catchThrowableOfType(TapstateException.class,
                    () -> StoreBackedDagSource.projectedReplicaKey("items", key, List.of(rename, remove)));
            var reported = PipelineFailures.of("p", failure);
            assertThat(reported.code()).isEqualTo("TS0490046");
            for (var locale : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
                var text = MessageCatalog.bundled().render(reported.code(), new HashMap<>(reported.params()), locale);
                assertThat(text.message()).contains("items", "remove").doesNotContain("private-sentinel");
                assertThat(text.solution()).contains("Nest", "Filter", "Map");
            }
        }
    }

    @Test void aLiveConflictReachesThePipelineFailureWithConfigurationOnly() {
        var catalog = MessageCatalog.bundled();
        for (var shape : List.of(EmbedAs.OBJECT, EmbedAs.FLAT)) {
            var embed = new Embed("patients", Map.of("owner", "case_id", "site", "region"), shape,
                    shape == EmbedAs.FLAT ? null : "patient", List.of("id"), null, null, null, null);
            var body = new TransformBody.Nest(null, null,
                    new NestRoot("cases", List.of("case_id"), null, null, List.of(embed)));
            var tree = NestTopology.compile("p", "doc", body, alias -> new NestTable(alias, List.of()));
            var root = new RootAssembly();
            root.applyRoot(Map.of("case_id", "private-case", "region", "private-region"), new SourceOrder(1, 40));
            for (int i = 1; i <= 2; i++) {
                var ref = new ElementRef(List.of(embed.treeSegment()), null, List.of(i), null);
                root.applyElement(ref, Map.of("owner", "private-case", "site", "private-region",
                        "id", i, "note", "private-patient"), new SourceOrder(1, 40 + i), Map.of());
            }
            var failure = catchThrowableOfType(TapstateException.class, () -> root.render(tree.slots()));
            assertThat(failure).isNotNull();
            var publicFailure = PipelineFailures.of("p", new RuntimeException("private-wrapper", failure), Map.of());
            assertThat(publicFailure.code()).isEqualTo(shape == EmbedAs.FLAT ? "TS0490014" : "TS0490044");
            assertThat(publicFailure.params()).containsEntry("rows", "2");
            for (var locale : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
                var text = catalog.render(publicFailure.code(), new HashMap<>(publicFailure.params()), locale);
                assertThat(text.message()).contains(shape.yaml(), embed.treeSegment(), "patients.owner",
                        "cases.case_id", "patients.site", "cases.region", "2").doesNotContain("private-", "Exception");
                assertThat(text.solution()).contains("on", "array").doesNotContain("arrayKey");
            }
        }
    }

    @Test void savedAppendRootsExplainTheMigrationInEachLocale() {
        var definition = new TransformBody.Nest(null, null, new NestRoot("orders", List.of("id"), "append", null, null));
        var failure = catchThrowableOfType(TapstateException.class,
                () -> NestTopology.compile("p", "doc", definition, alias -> null));
        var reported = PipelineFailures.of("p", failure);
        assertThat(reported.code()).isEqualTo("TS0490045");
        var catalog = MessageCatalog.bundled();
        for (var locale : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
            var text = catalog.render(reported.code(), new HashMap<>(reported.params()), locale);
            assertThat(text.message()).contains("root.mode", "append", "orders");
            assertThat(text.solution()).contains("root.mode").doesNotContain("write_mode", "trackKeyChanges");
        }
    }

    @Test void conflictRemediesIdentifyTheOffendingIdentitySetting() {
        var catalog = MessageCatalog.bundled();
        var params = Map.<String, Object>of("alias", "cards", "table", "bank_cards", "path", "accounts.cards",
                "fields", "number");
        for (var locale : List.of(Locale.ENGLISH, Locale.SIMPLIFIED_CHINESE, Locale.TRADITIONAL_CHINESE)) {
            var observed = PipelineFailures.of("p", new TapstateException(NestError.ROW_KEY_COLLISION, params, null));
            var global = catalog.render(observed.code(), new HashMap<>(observed.params()), locale);
            var element = PipelineFailures.of("p", new TapstateException(NestError.ELEMENT_KEY_COLLISION, params, null));
            var local = catalog.render(element.code(), new HashMap<>(element.params()), locale);
            assertThat(global.message()).contains("bank_cards", "accounts.cards", "number");
            assertThat(local.message()).contains("bank_cards", "accounts.cards", "number").isNotEqualTo(global.message());
            assertThat(global.solution()).contains("key").doesNotContain("arrayKey");
            assertThat(local.solution()).contains("arrayKey");
        }
    }

    @Test void remainingDefinitionsKeepParametersSeverityAndHistoricalRecovery() {
        var codes = new ArrayList<TapstateErrorCode>();
        codes.addAll(List.of(NestError.values()));
        assertThat(codes).hasSize(38);
        var canonicalOnly = Set.of(NestError.ROOT_HANDOVER_UNCONFIRMED,
                NestError.UNSUPPORTED_KEY_TYPE, NestError.STATE_VALUE_NOT_SERIALIZABLE,
                NestError.LEAF_DEPARTURE_LIMIT_EXCEEDED, NestError.ROOT_DELETE_UNPROVEN,
                NestError.ROW_KEY_COLLISION, NestError.ELEMENT_KEY_COLLISION,
                NestError.OBJECT_CARDINALITY_VIOLATION, NestError.APPEND_MODE_REMOVED, NestError.INPUT_NOT_REPLAYABLE);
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
