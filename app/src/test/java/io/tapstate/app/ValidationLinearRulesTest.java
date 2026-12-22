package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.adapters.transform.ValidationScript;
import io.tapstate.adapters.transform.StatelessTransforms;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationRootReader;
import io.tapstate.runtime.engine.validation.ValidationOrderedGroups;
import io.tapstate.runtime.engine.validation.ValidationOrderedMerge;
import io.tapstate.spi.store.ValidationRowCursor;
import io.tapstate.spi.transform.TransformPort;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class ValidationLinearRulesTest {
    @Test
    void aRenameAfterExpansionTracksOnlyTheParentKey() {
        var pipeline = """
                transforms:
                  - {id: expanded, from: src.orders, type: unwind, path: items, element_key: sku}
                  - {id: priced, from: expanded, type: map, fields: {new_id: $id, total: '=after.amount + 1'%s}}
                serve: {from: priced, sync: [{id: output, source: target, match_fields: [new_id, sku]}]}
                """;
        var parent = row(Map.of("id", 7L, "amount", 9L, "items", List.of(Map.of("sku", 3L))));
        try (var replay = new ValidationReplay(declarations(pipeline.formatted("")), List.of("id"), "orders", () -> {})) {
            assertThat(replay.apply(parent)).singleElement().satisfies(item -> assertThat(item.fields())
                    .containsEntry("new_id", 7L).containsEntry("sku", 3L).containsEntry("total", 10L));
        }
        try (var replay = new ValidationReplay(declarations(pipeline.formatted(", other: $sku")), List.of("id"), "orders", () -> {})) {
            assertThatThrownBy(() -> replay.apply(parent)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.args()).containsEntry("field", "validation.replayIdentity"));
        }
    }

    @Test
    void aParentRenameCannotAuthorizeShiftedElementKeysOrOrdinals() {
        var parent = row(Map.of("id", 7L, "items", List.of(Map.of("sku", 1L), Map.of("sku", 2L))));
        for (String locator : List.of("sku", "seq")) {
            var definition = declarations("""
                    transforms:
                      - {id: expanded, from: src.orders, type: unwind, path: items, %s}
                      - {id: priced, from: expanded, type: map, fields: {new_id: $id, %s: '=after.%s + 1'}}
                    serve: {from: priced, sync: [{id: output, source: target, match_fields: [new_id, %s]}]}
                    """.formatted(locator.equals("sku") ? "element_key: sku" : "include_array_index: seq",
                            locator, locator, locator));
            assertThatThrownBy(() -> {
                try (var replay = new ValidationReplay(definition, List.of("id"), "orders", () -> {})) {
                    replay.applyForPairing(parent);
                }
            }).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.args()).containsEntry("field", "validation.replayIdentity"));
        }
    }

    @Test
    void computedMapRetainsTheRenamedPhysicalParentKey() {
        for (String match : List.of("", ", match_fields: [new_id]")) {
            var definition = declarations("""
                    transforms: [{id: priced, from: src.orders, type: map, fields: {new_id: $id, total: '=after.amount + 1'}}]
                    serve: {from: priced, sync: [{id: output, source: target%s}]}
                    """.formatted(match));
            var key = new ValidationValues.Typed("exact-number", "bigint", "binding", "builtin", 9007199254740993L);
            try (var program = new ValidationReplay(definition, List.of("id"), "orders", () -> {})) {
                var result = program.apply(row(Map.of("id", key, "amount", 9L)));
                assertThat(result).singleElement().satisfies(item -> assertThat(item.fields())
                        .containsEntry("new_id", key).containsEntry("total", 10L).doesNotContainKey("id"));
                assertThat(program.outputFields()).containsExactly("new_id");
            }
        }
    }

    private static final ValidationValues.Limits ROW = new ValidationValues.Limits(8192, 256, 20);
    private static final ValidationLinearRules.Limits LIMITS = new ValidationLinearRules.Limits(
            new ValidationPredicate.Limits(ROW, 2000, false), 16, 65536);
    private static final String CHAIN = """
            transforms:
              - { id: renamed, use: rename_price, from: src.orders }
              - { id: eligible, from: renamed, type: filter, expr: "after.price >= 10 && after.tag == 'checked'" }
              - { id: projected, from: eligible, type: map, fields: { total: $price, obsolete: false } }
            serve: { from: projected, sync: [{ id: output, source: target }] }
            """;

    @Test
    void decodedArrayCardinalityIsChargedBeforeTheExpansionCanPublishAnyRow() {
        var definition = declarations("""
                transforms:
                  - { id: expanded, type: unwind, from: src.orders, path: items, include_array_index: seq }
                serve: { from: expanded, sync: [{ id: output, source: target }] }
                """);
        var body = "[" + "1,".repeat(1023) + "1]";
        var input = row(Map.of("id", 7L, "items", body));
        try (var replay = new ValidationReplay(definition, List.of("id"), "orders", () -> {}, java.util.Set.of("expanded"))) {
            assertThatThrownBy(() -> replay.apply(input)).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(ValidationError.VALUE_LIMIT_EXCEEDED);
                assertThat(error.args()).containsEntry("limit", "validation.replay");
            });
        }
        try (var plain = new ValidationReplay(definition, List.of("id"), "orders", () -> {})) {
            assertThat(plain.apply(input)).singleElement().satisfies(value -> assertThat(value.fields()).containsEntry("items", body));
        }
    }

    @Test
    void anElementKeyIdentifiesEachChildWhileAnOrdinalKeepsItsOriginalPosition() {
        var steps = declarations("""
                transforms:
                  - {id: expanded, from: src.orders, type: unwind, path: items, element_key: sku, include_array_index: pos}
                  - {id: kept, from: expanded, type: filter, expr: 'after.pos > 0'}
                serve: {from: kept, sync: [{id: output, source: target}]}
                """);
        try (var replay = new ValidationReplay(steps, List.of("id"), "orders", () -> {})) {
            assertThat(replay.outputFields()).containsExactly("id", "sku");
            var item = Map.of("sku", 15L);
            var parent = row(Map.of("id", 7L, "items", List.of(Map.of("sku", 11L), item)));
            assertThat(replay.apply(parent)).singleElement().satisfies(result ->
                    assertThat(result.fields()).containsEntry("sku", 15L).containsEntry("pos", 1L).containsEntry("items", item));
            var duplicate = row(Map.of("id", 7L, "items", List.of(item, item, item)));
            assertThatThrownBy(() -> replay.apply(duplicate)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.args()).containsEntry("field", "validation.replayIdentity"));
        }
    }

    @Test
    void elementKeysPairWithinTheirOwnParentWithoutRenumberingOrReorderingPhysicalRows() {
        var definition = declarations("""
                transforms:
                  - {id: expanded, from: src.orders, type: unwind, path: items, element_key: sku, include_array_index: pos}
                serve: {from: expanded, sync: [{id: output, source: target}]}
                """);
        var mapping = elementMapping();
        var first = row(Map.of("id", 7L, "items", List.of(Map.of("sku", 40L), Map.of("sku", 30L), Map.of("sku", 50L))));
        var second = row(Map.of("id", 8L, "items", List.of(Map.of("sku", 30L))));
        try (var replay = new ValidationReplay(definition, List.of("id"), "orders", () -> {});
             var expanded = new ValidationDerivedRows(new Cursor(List.of(first, second)), mapping, replay, () -> {});
             var groups = new ValidationOrderedGroups("expanded", expanded, expanded::key, ROW.bytes())) {
            for (long[] expected : List.of(new long[]{7, 30, 1}, new long[]{7, 40, 0}, new long[]{7, 50, 2}, new long[]{8, 30, 0})) {
                try (var group = groups.next().orElseThrow()) {
                    assertThat(group.occurrences()).isOne();
                    assertThat(group.key().physical().actualKey().parts()).containsExactly(ValidationKey.Part.number(expected[0]));
                    assertThat(group.key().comparison().parts()).containsExactly(
                            ValidationKey.Part.number(expected[0]), ValidationKey.Part.number(expected[1]));
                    assertThat(group.sampleValues().fields()).containsEntry("sku", expected[1]).containsEntry("pos", expected[2]);
                    assertThat(group.key().original()).isSameAs(expected[0] == 7 ? first : second);
                }
            }
            assertThat(groups.next()).isEmpty();
        }
        try (var replay = new ValidationReplay(definition, List.of("id"), "orders", () -> {});
             var expanded = new ValidationDerivedRows(new Cursor(List.of(second, first)), mapping, replay, () -> {})) {
            expanded.next().orElseThrow().close();
            assertThatThrownBy(expanded::next).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(ValidationError.READ_PROTOCOL_VIOLATION));
        }
    }

    private static ValidationTaskSpec.Mapping elementMapping() {
        var table = new ValidationTaskSpec.Table("src", "src", null, null, "orders", "model", "codec");
        var pk = binding(List.of("id")).components();
        var result = List.of(pk.getFirst(), binding(List.of("sku")).components().getFirst());
        var operator = new ValidationOperatorBinding(
                new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN, pk, "1".repeat(64), "2".repeat(64)),
                new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN, result, "1".repeat(64), "2".repeat(64)),
                result.stream().map(field -> new ValidationOperatorBinding.Component(ValidationOperatorBinding.Origin.FIELD, null, field)).toList(),
                List.of(), List.of());
        return new ValidationTaskSpec.Mapping("mapping", ValidationTaskSpec.OutputKind.SYNC, "output", table, table, null, operator);
    }

    @Test
    void repeatedElementsReachTheRootCheckWithoutLettingCountsPickAWinner() {
        var definition = declarations("""
                transforms:
                  - {id: expanded, from: src.orders, type: unwind, path: items, element_key: sku, include_array_index: pos}
                serve: {from: expanded, sync: [{id: output, source: target}]}
                """);
        var mapping = elementMapping();
        var second = row(Map.of("id", 8L, "items", List.of(Map.of("sku", 30L))));
        var repeated = row(Map.of("id", 7L, "items", List.of(Map.of("sku", 30L), Map.of("sku", 40L), Map.of("sku", 30L))));
        for (var method : List.of(ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
            try (var replay = new ValidationReplay(definition, List.of("id"), "orders", () -> {});
                 var expanded = new ValidationDerivedRows(new Cursor(List.of(repeated, second)), mapping, replay, () -> {});
                 var merge = new ValidationOrderedMerge(
                         new ValidationOrderedGroups("expanded", expanded, expanded::key, ROW.bytes()),
                         new ValidationOrderedGroups("target", new Cursor(List.of()), row -> {
                             throw new AssertionError("The target is empty");
                         }, ROW.bytes()))) {
                assertThatThrownBy(() -> replay.apply(repeated)).isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.args()).containsEntry("field", "validation.replayIdentity"));
                try (var pair = merge.next().orElseThrow()) {
                    var group = pair.source().orElseThrow();
                    assertThat(group.key().comparison().parts()).containsExactly(ValidationKey.Part.number(7), ValidationKey.Part.number(30));
                    assertThat(group.occurrences()).isEqualTo(2);
                    assertThat(group.key().original()).isSameAs(repeated);
                    var result = checkExpandedRoot(method, pair);
                    assertThat(result.counts()).containsExactly(Map.entry(ValidationRootCheck.Kind.SOURCE_DUPLICATE, 1L));
                    assertThat(result.findings().keySet()).singleElement().satisfies(finding ->
                            assertThat(finding.multiplicity()).contains(new ValidationRootCheck.Multiplicity(2, true)));
                    var blocked = java.util.EnumSet.of(ValidationRootCheck.Check.IDENTITY,
                            ValidationRootCheck.Check.PARTICIPATION, ValidationRootCheck.Check.STRUCTURE);
                    if (method == ValidationMethod.FULL_COLUMN) blocked.add(ValidationRootCheck.Check.VALUES);
                    assertThat(result.notCompared()).extracting(ValidationRootCheck.Blocked::check).containsExactlyInAnyOrderElementsOf(blocked);
                }
                try (var pair = merge.next().orElseThrow()) {
                    var group = pair.source().orElseThrow();
                    assertThat(group.key().comparison().parts().getLast()).isEqualTo(ValidationKey.Part.number(40));
                    assertThat(group.occurrences()).isOne();
                    assertThat(checkExpandedRoot(method, pair).counts()).containsExactly(Map.entry(ValidationRootCheck.Kind.TARGET_MISSING, 1L));
                }
                try (var pair = merge.next().orElseThrow()) {
                    var group = pair.source().orElseThrow();
                    assertThat(group.key().original()).isSameAs(second);
                    assertThat(group.occurrences()).isOne();
                    assertThat(checkExpandedRoot(method, pair).counts()).containsExactly(Map.entry(ValidationRootCheck.Kind.TARGET_MISSING, 1L));
                }
                assertThat(merge.next()).isEmpty();
            }
        }
    }

    private static ValidationRootCheck checkExpandedRoot(ValidationMethod method, ValidationOrderedMerge.Pair pair) {
        var key = pair.source().orElseThrow().key().comparison();
        var observed = new ValidationObservation(observation().run(), new ValidationRoot("mapping", "output", key, List.of()), 1);
        return ValidationOperatorScan.check(observed, method, pair,
                new ValidationRootCheck.Limits(1048576, 100, 100, 20, 2), source -> new ValidationRootReader.Source(
                        new io.tapstate.runtime.engine.validation.ValidationRelationReader.Evaluation(ValidationRelationRows.Disposition.INCLUDED,
                                source.sampleValues(), Optional.of(source.key().physical())), List.of()), () -> {},
                (values, root) -> { throw new AssertionError("No root has comparable target content"); });
    }

    @Test
    void missingAndRewrittenElementKeysStillFailDuringPairing() {
        var missing = row(Map.of("id", 7L, "items", List.of(Map.of("other", 1L))));
        var valid = row(Map.of("id", 7L, "items", List.of(Map.of("sku", 1L), Map.of("sku", 2L))));
        var definition = declarations("""
                transforms:
                  - {id: expanded, from: src.orders, type: unwind, path: items, element_key: sku}
                serve: {from: expanded, sync: [{id: output, source: target}]}
                """);
        try (var replay = new ValidationReplay(definition, List.of("id"), "orders", () -> {})) {
            assertThatThrownBy(() -> replay.applyForPairing(missing)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.args()).containsEntry("field", "validation.replayIdentity"));
        }
        for (String rewrite : List.of("sku: 1", "sku: '=after.id'", "id: 8")) {
            var rewritten = declarations("""
                    transforms:
                      - {id: expanded, from: src.orders, type: unwind, path: items, element_key: sku}
                      - {id: replaced, from: expanded, type: map, fields: {%s}}
                    serve: {from: replaced, sync: [{id: output, source: target}]}
                    """.formatted(rewrite));
            try (var replay = new ValidationReplay(rewritten, List.of("id"), "orders", () -> {})) {
                assertThatThrownBy(() -> replay.applyForPairing(valid)).isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.args()).containsEntry("field", "validation.replayIdentity"));
            }
        }
    }

    @Test
    void preservingAnEmptyArrayMustNotInventAnOrdinalForAnUpsertKey() {
        var definition = """
                transforms:
                  - {id: expanded, from: src.orders, type: unwind, path: items, include_array_index: pos, preserve_null_and_empty_arrays: true}
                serve: {from: expanded, sync: [{id: output, source: target, write_mode: %s}]}
                """;
        var empty = row(Map.of("id", 7L, "items", List.of()));
        try (var append = new ValidationReplay(declarations(definition.formatted("append")), List.of("id"), "orders", () -> {});
             var upsert = new ValidationReplay(declarations(definition.formatted("upsert")), List.of("id"), "orders", () -> {})) {
            assertThat(append.apply(empty)).singleElement().satisfies(value ->
                    assertThat(value.fields()).containsEntry("items", null).containsEntry("pos", null));
            assertThatThrownBy(() -> upsert.apply(empty)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.args()).containsEntry("field", "validation.replayIdentity"));
            var nullMember = row(Map.of("id", 7L, "items", java.util.Collections.singletonList(null)));
            assertThat(upsert.apply(nullMember)).singleElement().satisfies(value ->
                    assertThat(value.fields()).containsEntry("items", null).containsEntry("pos", 0L));
        }
    }

    @Test
    void twoExpansionsRetainBothOrdinalsAcrossParents() {
        var definition = declarations("""
                transforms:
                  - {id: lines, from: src.orders, type: unwind, path: items, include_array_index: line_no}
                  - {id: labels, from: lines, type: unwind, path: tags, include_array_index: tag_no}
                serve: {from: labels, sync: [{id: output, source: target}]}
                """);
        try (var replay = new ValidationReplay(definition, List.of("id"), "orders", () -> {})) {
            assertThat(replay.outputFields()).containsExactly("id", "line_no", "tag_no");
            for (long id : List.of(7L, 8L)) {
                var parent = row(Map.of("id", id, "items", List.of(11L, 12L), "tags", List.of("a", "b")));
                assertThat(replay.apply(parent)).extracting(value -> List.of(value.fields().get("id"),
                        value.fields().get("line_no"), value.fields().get("tag_no")))
                        .containsExactly(List.of(id, 0L, 0L), List.of(id, 0L, 1L), List.of(id, 1L, 0L), List.of(id, 1L, 1L));
            }
        }
    }

    @Test
    void malformedDeclaredArrayIdentifiesItsSourceWithoutEchoingTheRow() {
        var definition = declarations("""
                transforms: [{id: open_items, from: src.orders, type: unwind, path: items, include_array_index: seq}]
                serve: {from: open_items, sync: [{id: output, source: target}]}
                """);
        try (var replay = new ValidationReplay(definition, List.of("id"), "orders", () -> {}, java.util.Set.of("open_items"), "mysql")) {
            assertThatThrownBy(() -> replay.apply(row(Map.of("id", 1L, "items", "[1,private_value"))))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ValidationError.CODEC_FAILED);
                        assertThat(failure.args()).containsEntry("field", "orders.items");
                        assertThat(failure.args()).containsEntry("connector", "mysql");
                        assertThat(failure.getMessage()).doesNotContain("private_value");
                        assertThat(failure.getCause()).isInstanceOf(java.io.IOException.class);
                    });
        }
    }

    @Test
    void onlyDeclaredArrayExpansionsSurviveRenameAndRetainPhysicalSamples() {
        var declaration = declarations("""
                transforms:
                  - { id: renamed, type: map, from: src.orders, fields: { items: $payload } }
                  - { id: expanded, type: unwind, from: renamed, path: items, include_array_index: seq }
                  - { id: kept, type: filter, from: expanded, expr: 'after.seq == 1' }
                serve: { from: kept, sync: [{ id: output, source: target }] }
                """);
        var steps = declaration.routes().getFirst().steps();
        var input = new ValidationValues.Typed("text", "json", "codec", "builtin", "[9,9007199254740993]");
        var record = row(Map.of("id", 102L, "payload", input));
        for (var type : List.of(io.tapstate.core.common.TapstateType.JSON, io.tapstate.core.common.TapstateType.STRING)) {
            var table = new io.tapstate.spi.store.SourceTable("orders",
                    List.of(new io.tapstate.spi.store.SourceField("payload", "same-spelling", type)), List.of("id"), List.of());
            var declared = DeclaredJsonUnwind.steps(table, steps);
            try (var replay = new ValidationReplay(declaration, List.of("id"), "orders", () -> {}, declared)) {
                if (type == io.tapstate.core.common.TapstateType.JSON) {
                    assertThat(replay.apply(record)).singleElement().satisfies(result ->
                            assertThat(result.fields()).containsEntry("seq", 1L).containsEntry("items", 9007199254740993L));
                    assertThat(record.fields()).containsEntry("payload", input);
                } else assertThat(replay.apply(record)).isEmpty();
            }
        }
        var overwritten = new io.tapstate.core.model.TransformBody.MapProjection(
                Map.of("items", io.tapstate.core.model.FieldRule.literal("[9,10]")));
        assertThat(DeclaredJsonUnwind.through(java.util.Set.of("items"), overwritten)).isEmpty();
    }

    @Test
    void declaredReusableMapFilterMapUsesTheSourceInOrderAndPreservesOriginalFacts() {
        var rules = compile(CHAIN);
        var source = row(Map.of("id", 7, "amount", 9007199254740993L, "obsolete", "old"));
        var result = rules.evaluate(source, () -> {});
        assertThat(result.disposition()).isEqualTo(ValidationRelationRows.Disposition.INCLUDED);
        assertThat(result.working().fields()).containsExactlyInAnyOrderEntriesOf(
                Map.of("id", 7, "total", 9007199254740993L, "tag", "checked"));
        assertThat(source.fields()).containsOnlyKeys("id", "amount", "obsolete");
        assertThat(result.problem()).isNull();
        assertThat(rules.retainedBytes()).isPositive().isLessThan(LIMITS.programBytes());
        assertThat(rules.executionReservationBytes(source)).isGreaterThan(source.accountedBytes());
    }

    @Test
    void aMissingFieldIsIndeterminateAndLocatedAtTheFilterRatherThanExcluded() {
        var result = compile(CHAIN).evaluate(row(Map.of("id", 7)), () -> {});
        assertThat(result.disposition()).isEqualTo(ValidationRelationRows.Disposition.INDETERMINATE);
        assertThat(result.problem().node()).isEqualTo("eligible");
        assertThat(result.problem().predicate().kind()).isEqualTo(ValidationPredicate.ProblemKind.MISSING_FIELD);
        assertThat(result.problem().predicate().path()).containsExactly("price");
        assertThat(result.working().fields()).containsEntry("tag", "checked").doesNotContainKey("total");
    }

    @Test
    void configuredComputedRulesAreRejectedEvenAfterAnAlwaysFalseFilter() {
        assertThatThrownBy(() -> compile("""
                transforms:
                  - { id: excluded, from: src.orders, type: filter, expr: "false" }
                  - { id: computed, from: excluded, type: map, fields: { total: '=1' } }
                serve: { from: computed, sync: [{ id: output, source: target }] }
                """))
                .isInstanceOf(TapstateException.class).hasMessageContaining("TS0300007")
                .hasMessageContaining("computed");
    }

    @Test
    void unresolvedReferencesAndMultipleRoutesCannotEnterTheSingleRouteInterpreter() {
        for (String from : List.of("/.*/", "[src.orders, src.archive]")) {
            assertThatThrownBy(() -> compile("serve: { from: " + from + ", sync: [{ id: output, source: target }] }\n"))
                    .isInstanceOf(TapstateException.class).hasMessageContaining("linear.single-resolved-route-required");
        }
        assertThatThrownBy(() -> compile("""
                transforms:
                  - { id: script, from: src.orders, type: js, script: "return event;" }
                serve: { from: script, sync: [{ id: output, source: target }] }
                """))
                .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.args()).containsEntry("rule", "js"));
    }

    @Test
    void lossOfAuthorityBetweenOperationsPreventsAResultFromEscaping() {
        var calls = new AtomicInteger();
        var loss = new IllegalStateException("lost test authority");
        assertThatThrownBy(() -> compile(CHAIN).evaluate(row(Map.of("id", 7, "amount", 20)), () -> {
            if (calls.incrementAndGet() == 3) throw loss;
        })).isSameAs(loss);
        assertThat(calls).hasValue(3);
    }

    @Test
    void stepProgramAndPassthroughInputBudgetsAreEnforced() {
        var declarations = declarations(CHAIN);
        assertThatThrownBy(() -> ValidationLinearRules.compile(declarations,
                new ValidationLinearRules.Limits(LIMITS.predicate(), 2, 65536)))
                .isInstanceOf(TapstateException.class).hasMessageContaining("validation.linear.steps");
        assertThatThrownBy(() -> ValidationLinearRules.compile(declarations,
                new ValidationLinearRules.Limits(LIMITS.predicate(), 16, 300)))
                .isInstanceOf(TapstateException.class).hasMessageContaining("validation.linear.programBytes");
        var pass = compile("serve: { from: src.orders, sync: [{ id: output, source: target }] }\n");
        var oversized = ValidationValues.ownRow(Map.of("payload", "x".repeat(8192)), new ValidationValues.Limits(65536, 256, 20));
        assertThatThrownBy(() -> pass.evaluate(oversized, () -> {}))
                .isInstanceOf(TapstateException.class).hasMessageContaining("validation.linear.input");
    }

    @Test
    void completeRootReadsUseTheCompiledDeclarationAndUnfilteredTargetCardinality() {
        var rules = compile(CHAIN);
        var source = new Cursor(List.of(row(Map.of("id", 7, "amount", 2)), row(Map.of("id", 7, "amount", 20))));
        var target = new Cursor(List.of(row(Map.of("id", 7, "total", 20, "tag", "checked"))));
        var result = read(rules, source, target);
        assertThat(result.observedAgreement()).isTrue();
        assertThat(source.closedRows).isEqualTo(2);
        assertThat(target.closedRows).isEqualTo(1);
        assertThat(source.closed && target.closed).isTrue();

        var duplicate = read(rules, new Cursor(List.of(row(Map.of("id", 7, "amount", 20)))),
                new Cursor(List.of(row(Map.of("id", 7, "total", 20, "tag", "checked")), row(Map.of("id", 7, "total", -1)))));
        assertThat(duplicate.counts()).containsEntry(ValidationRootCheck.Kind.TARGET_DUPLICATE, 1L);
        assertThat(duplicate.observedAgreement()).isFalse();
    }

    @Test
    void sourceExclusionReportsTargetExtraButUnknownParticipationDoesNotReadTheTarget() {
        var rules = compile(CHAIN);
        var extra = read(rules, new Cursor(List.of(row(Map.of("id", 7, "amount", 2)))),
                new Cursor(List.of(row(Map.of("id", 7, "total", 999, "tag", "checked")))));
        assertThat(extra.counts()).containsExactly(Map.entry(ValidationRootCheck.Kind.TARGET_EXTRA, 1L));
        var target = new Cursor(List.of(row(Map.of("id", 7, "total", 999))));
        var unknown = read(rules, new Cursor(List.of(row(Map.of("id", 7)))), target);
        assertThat(unknown.counts()).containsExactly(Map.entry(ValidationRootCheck.Kind.SOURCE_FIELD_MISSING, 1L));
        assertThat(unknown.observedAgreement()).isFalse();
        assertThat(target.opened).isZero();
        var invalidTarget = new Cursor(List.of(row(Map.of("id", 7, "total", 999))));
        var invalid = read(rules, new Cursor(List.of(row(Map.of("id", 7, "amount", "not-a-number")))), invalidTarget);
        assertThat(invalid.counts()).containsExactly(Map.entry(ValidationRootCheck.Kind.SOURCE_FIELD_INVALID, 1L));
        assertThat(invalidTarget.opened).isZero();
    }

    @Test
    void explicitEndpointBindingsCheckActualRenamedValuesWithoutInferringAMapping() {
        var rules = compile("""
                transforms:
                  - { id: first, from: src.orders, type: map, fields: { temporary: $id } }
                  - { id: final_map, from: first, type: map, fields: { final_key: $temporary } }
                serve: { from: final_map, sync: [{ id: output, source: target }] }
                """);
        var observation = observation();
        var identity = new ValidationLinearRules.Identity(observation.run(), observation.root().mappingId(), observation.root().outputId(), binding(List.of("id")), binding(List.of("final_key")));
        var original = row(Map.of("id", 7, "value", "kept"));
        var result = rules.classify(original, identity("src"), observation, identity, () -> {});
        assertThat(result.row().disposition()).isEqualTo(ValidationRelationRows.Disposition.INCLUDED);
        assertThat(result.row().working().fields()).containsEntry("final_key", 7).doesNotContainKey("id");
        assertThat(original.fields()).containsEntry("id", 7).doesNotContainKey("final_key");
        assertThat(rules.executionReservationBytes(original, identity))
                .isGreaterThanOrEqualTo(rules.executionReservationBytes(original) + 2L * ValidationKey.MAX_KEY_BYTES);
    }

    @Test
    void changedOrMissingProjectedKeysFailBeforeTheyCanBeMispaired() {
        for (String assignment : List.of("9", "false")) {
            var rules = compile("transforms: [{ id: key_change, from: src.orders, type: map, fields: { id: " + assignment
                    + " } }]\nserve: { from: key_change, sync: [{ id: output, source: target }] }\n");
            var source = new Cursor(List.of(row(Map.of("id", 7))));
            var target = new Cursor(List.of(row(Map.of("id", 7))));
            assertThatThrownBy(() -> read(rules, source, target)).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);
                assertThat(error.args()).containsEntry("node", "output").containsEntry("field", List.of("id"));
                assertThat(error.args().get("rule")).isEqualTo(assignment.equals("9")
                        ? "identity.projected-key-changed" : "identity.projected-key-unavailable");
            });
            assertThat(source.closed).isTrue(); assertThat(target.opened).isZero();
        }
    }

    @Test
    void aSourceKeyOutsideTheOriginalScopeAndAnIdentityFromAnotherRunAreRefused() {
        var rules = compile("serve: { from: src.orders, sync: [{ id: output, source: target }] }\n");
        var observation = observation();
        var identity = new ValidationLinearRules.Identity(observation.run(), observation.root().mappingId(), observation.root().outputId(), binding(List.of("id")), binding(List.of("id")));
        assertThatThrownBy(() -> rules.classify(row(Map.of("id", 8)), identity("src"), observation, identity, () -> {}))
                .isInstanceOf(TapstateException.class).hasMessageContaining("linear.sourceKeyScope");
        assertThatThrownBy(() -> rules.classify(row(Map.of("id", "7")), identity("src"), observation, identity, () -> {}))
                .isInstanceOf(TapstateException.class).hasMessageContaining("identity.source-key-unavailable");
        var wrongMapping = new ValidationLinearRules.Identity(observation.run(), "other-mapping", observation.root().outputId(),
                binding(List.of("id")), binding(List.of("id")));
        assertThatThrownBy(() -> rules.classify(row(Map.of("id", 7)), identity("src"), observation, wrongMapping, () -> {}))
                .isInstanceOf(TapstateException.class).hasMessageContaining("linear.identityRunScope");
        var wrongOutput = new ValidationLinearRules.Identity(observation.run(), observation.root().mappingId(), "other-output",
                binding(List.of("id")), binding(List.of("id")));
        assertThatThrownBy(() -> rules.classify(row(Map.of("id", 7)), identity("src"), observation, wrongOutput, () -> {}))
                .isInstanceOf(TapstateException.class).hasMessageContaining("linear.identityRunScope");
        var old = observation.run();
        var other = new ValidationRunIdentity(old.owner(), old.taskId(), "another-run", old.mode(), old.specHash(),
                old.keyMappingRevision(), old.comparisonRulesVersion());
        var foreign = new ValidationLinearRules.Identity(other, observation.root().mappingId(), observation.root().outputId(), binding(List.of("id")), binding(List.of("id")));
        assertThatThrownBy(() -> rules.classify(row(Map.of("id", 7)), identity("src"), observation, foreign, () -> {}))
                .isInstanceOf(TapstateException.class).hasMessageContaining("linear.identityRunScope");
    }

    @Test
    void nestedAndLiteralDottedEndpointPathsKeepTheirDistinctMeaning() {
        var rules = compile("transforms: [{ id: renamed, from: src.orders, type: map, fields: { user: $profile } }]\n"
                + "serve: { from: renamed, sync: [{ id: output, source: target }] }\n");
        var observation = observation();
        var original = row(Map.of("profile", Map.of("id", 7), "user.id", 9));
        var identity = new ValidationLinearRules.Identity(observation.run(), observation.root().mappingId(), observation.root().outputId(), binding(List.of("profile", "id")), binding(List.of("user", "id")));
        var physical = new ValidationPhysicalIdentity("src", "db", null, "orders", List.of(List.of("profile", "id")), key());
        assertThat(rules.classify(original, physical, observation, identity, () -> {}).row().disposition())
                .isEqualTo(ValidationRelationRows.Disposition.INCLUDED);
        var literal = new ValidationLinearRules.Identity(observation.run(), observation.root().mappingId(), observation.root().outputId(), binding(List.of("profile", "id")), binding(List.of("user.id")));
        assertThatThrownBy(() -> rules.classify(original, physical, observation, literal, () -> {}))
                .isInstanceOf(TapstateException.class).hasMessageContaining("identity.projected-key-changed");
    }

    @Test
    void aLaterCompoundComponentCannotChangeOrDisappearBehindAnEqualFirstComponent() {
        var parts = List.of(new ValidationKeyBinding.Component(List.of("first"), ValidationKey.Kind.EXACT_NUMBER, java.util.Set.of("exact-number")),
                new ValidationKeyBinding.Component(List.of("second"), ValidationKey.Kind.EXACT_NUMBER, java.util.Set.of("exact-number")));
        var binding = new ValidationKeyBinding("compound", parts, java.util.Set.of(), ROW);
        var key = new ValidationKey(List.of(ValidationKey.Part.number(7), ValidationKey.Part.number(11)));
        var observation = new ValidationObservation(observation().run(), new ValidationRoot("mapping", "output", key, List.of()), 1);
        var physical = new ValidationPhysicalIdentity("src", "db", null, "orders", List.of(List.of("first"), List.of("second")), key);
        var identity = new ValidationLinearRules.Identity(observation.run(), "mapping", "output", binding, binding);
        for (String assignment : List.of("99", "false")) {
            var rules = compile("transforms: [{ id: change_tail, from: src.orders, type: map, fields: { second: " + assignment
                    + " } }]\nserve: { from: change_tail, sync: [{ id: output, source: target }] }\n");
            assertThatThrownBy(() -> rules.classify(row(Map.of("first", 7, "second", 11)), physical, observation, identity, () -> {}))
                    .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.args()).containsEntry("field", List.of("second")));
        }
    }

    @Test
    void arrayPositionsCountTheSelectedRowsAndKeepUnavailableMembersAsSourceProblems() {
        var rules = compile("""
                transforms: [{id: chosen, from: src.orders, type: filter, expr: 'after.items[0] >= 5'}]
                serve: {from: chosen, sync: [{id: output, source: target}]}
                """);
        var included = row(Map.of("id", 2, "items", List.of(8L, 3L)));
        var excluded = row(Map.of("id", 1, "items", List.of(3L, 8L)));
        var key = binding(List.of("id"));
        var rows = new Cursor(List.of(excluded, included));
        assertThat(ValidationOperatorScan.count(rows, key, rules, "orders", () -> {})).isOne();
        assertThat(rows.closedRows).isEqualTo(2);
        for (var items : List.of(List.of(), List.of("8"))) {
            var invalid = row(Map.of("id", 7, "items", items));
            var stream = new Cursor(List.of(excluded, included, invalid));
            assertThatThrownBy(() -> ValidationOperatorScan.count(stream, key, rules, "orders", () -> {}))
                    .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(ValidationError.READ_FAILED));
            assertThat(stream.closedRows).isEqualTo(3);
            for (var method : List.of(ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
                var observation = ordered(rules, List.of(invalid), List.of(), method);
                var expected = items.isEmpty() ? ValidationRootCheck.Kind.SOURCE_FIELD_MISSING : ValidationRootCheck.Kind.SOURCE_FIELD_INVALID;
                assertThat(observation.counts()).containsExactly(Map.entry(expected, 1L));
                assertThat(observation.findings().keySet()).singleElement().satisfies(finding ->
                        assertThat(finding.location().fieldPath()).containsExactly("items", 0));
                assertThat(observation.notCompared()).extracting(ValidationRootCheck.Blocked::check)
                        .contains(ValidationRootCheck.Check.PARTICIPATION, ValidationRootCheck.Check.STRUCTURE);
                if (method == ValidationMethod.FULL_COLUMN)
                    assertThat(observation.notCompared()).extracting(ValidationRootCheck.Blocked::check).contains(ValidationRootCheck.Check.VALUES);
            }
        }
    }

    @Test
    void scanCountsOnlyIncludedRowsAndRejectsReplayMissingFactsAndOverflow() {
        var rules = compile(CHAIN);
        var key = binding(List.of("id"));
        var cursor = new Cursor(List.of(row(Map.of("id", 1, "amount", 2)), row(Map.of("id", 2, "amount", 10))));
        assertThat(ValidationOperatorScan.count(cursor, key, rules, "orders", () -> {})).isOne();
        assertThat(cursor.closedRows).isEqualTo(2);
        var repeated = row(Map.of("id", 1, "amount", 20));
        for (var rows : List.of(List.of(repeated, repeated), List.of(row(Map.of("id", 2)), repeated),
                List.of(row(Map.of("id", 1))))) {
            var broken = new Cursor(rows);
            assertThatThrownBy(() -> ValidationOperatorScan.count(broken, key, rules, "orders", () -> {}))
                    .isInstanceOf(TapstateException.class);
            assertThat(broken.closedRows).isEqualTo(broken.index);
        }
        var first = row(Map.of("id", 1, "contribution", Long.MAX_VALUE - 1));
        var second = row(Map.of("id", 2, "contribution", 1L));
        var maximum = new Cursor(List.of(first, second));
        assertThat(ValidationOperatorScan.fold(maximum, key, "orders", () -> {},
                input -> (long) input.fields().get("contribution"))).isEqualTo(Long.MAX_VALUE);
        assertThat(maximum.closedRows).isEqualTo(2);

        var unreachable = row(Map.of("id", 4, "contribution", 1L));
        var overflow = new Cursor(List.of(first, second, row(Map.of("id", 3, "contribution", 1L)), unreachable));
        assertThatThrownBy(() -> ValidationOperatorScan.fold(overflow, key, "orders", () -> {},
                input -> (long) input.fields().get("contribution")))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ValidationError.VALUE_LIMIT_EXCEEDED);
                    assertThat(error.args()).containsEntry("limit", "validation.count");
                });
        assertThat(overflow.closedRows).isEqualTo(3);
        assertThat(overflow.index).isEqualTo(3);
    }

    @Test
    void orderedChainRetainsOriginalRowsAndChecksParticipationDuplicatesAndBothTails() {
        var rules = compile(CHAIN);
        var included = row(Map.of("id", 7, "amount", 20));
        var target = row(Map.of("id", 7, "total", 20, "tag", "checked"));
        assertThat(ordered(rules, List.of(included), List.of(target)).observedAgreement()).isTrue();
        assertThat(ordered(rules, List.of(included), List.of()).counts()).containsEntry(ValidationRootCheck.Kind.TARGET_MISSING, 1L);
        assertThat(ordered(rules, List.of(), List.of(target)).counts()).containsEntry(ValidationRootCheck.Kind.TARGET_EXTRA, 1L);
        assertThat(ordered(rules, List.of(row(Map.of("id", 7, "amount", 4))), List.of(target)).counts())
                .containsEntry(ValidationRootCheck.Kind.TARGET_EXTRA, 1L);
        assertThat(ordered(rules, List.of(included, included), List.of(target)).counts())
                .containsEntry(ValidationRootCheck.Kind.SOURCE_DUPLICATE, 1L);
        assertThat(ordered(rules, List.of(row(Map.of("id", 7))), List.of(target)).counts())
                .containsExactly(Map.entry(ValidationRootCheck.Kind.SOURCE_FIELD_MISSING, 1L));
        assertThat(ordered(rules, List.of(included), List.of(target, target)).counts())
                .containsEntry(ValidationRootCheck.Kind.TARGET_DUPLICATE, 1L);
        var wrong = ordered(rules, List.of(included), List.of(row(Map.of("id", 7, "total", 19, "tag", "checked"))));
        assertThat(wrong.observedAgreement()).isFalse();
        assertThat(wrong.samples().getFirst().source().orElseThrow().row().fields()).containsEntry("amount", 20);
    }

    private static ValidationRootCheck ordered(ValidationLinearRules rules, List<ValidationValues.Row> source,
                                                List<ValidationValues.Row> target) {
        return ordered(rules, source, target, ValidationMethod.FULL_COLUMN);
    }

    private static ValidationRootCheck ordered(ValidationLinearRules rules, List<ValidationValues.Row> source,
                                                List<ValidationValues.Row> target, ValidationMethod method) {
        var observation = observation();
        var key = binding(List.of("id"));
        var identity = new ValidationLinearRules.Identity(observation.run(), "mapping", "output", key, key);
        try (var merge = new ValidationOrderedMerge(
                new ValidationOrderedGroups("source", new Cursor(source), row -> new ValidationOrderedGroups.Key(key(), identity("src")), ROW.bytes()),
                new ValidationOrderedGroups("target", new Cursor(target), row -> new ValidationOrderedGroups.Key(key(), identity("target")), ROW.bytes()));
             var pair = merge.next().orElseThrow()) {
            return ValidationOperatorScan.check(observation, method, pair,
                    new ValidationRootCheck.Limits(1048576, 100, 100, 20, 2), rules, identity, () -> {},
                    (values, root) -> ValidationFieldCheck.check(observation, List.of(), values.source().working(), values.target().working(),
                            values.sourceSample(), values.targetSample(), Optional.empty(), String::equals,
                            new ValidationValueComparison.TraversalLimits(ROW, 10000), root));
        }
    }

    @Test
    void aggregatePredicateUsesThePipelineIntegerWidthBeforeDecidingItsEmptyGroup() {
        var totals = new io.tapstate.core.model.TransformBody.Aggregate(List.of("id"), "=after.qty > 1000", Map.of(),
                Map.of("n", io.tapstate.core.model.RollupField.of(io.tapstate.core.model.RollupFunction.COUNT, true, null, null, null)));
        var type = io.tapstate.core.dsl.aggregate.ValueType.INT64;
        var spec = io.tapstate.core.dsl.AggregateStepRules.compile("totals", totals,
                Map.of("id", type, "qty", type), true, List.of("id"), "orders");
        for (int qty : List.of(2, 1001)) {
            var fields = ValidationReplay.plain(Map.of("id", 102L, "qty",
                    new ValidationValues.Typed("exact-number", "int", "binding", "builtin", qty)));
            assertThat(io.tapstate.core.dsl.AggregateRow.of(spec, fields).isPresent()).isEqualTo(qty > 1000);
        }
    }

    @Test
    void streamsContiguousGroupsAndPreservesAnEmptyGlobalAtTrueEof() {
        var table=new ValidationTaskSpec.Table("src","src",null,null,"orders","model","codec");
        var key=List.of(binding(List.of("region")).components().getFirst(),binding(List.of("id")).components().getFirst());
        var side=new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN,key,"1".repeat(64),"2".repeat(64));
        var mapping=new ValidationTaskSpec.Mapping("mapping",ValidationTaskSpec.OutputKind.SYNC,"output",table,table,null,
                new ValidationOperatorBinding(side,side,List.of(),List.of(),List.of()));
        for(boolean global:List.of(false,true)){
            var totals=new io.tapstate.core.model.TransformBody.Aggregate(List.of("region","id"),null,
                    global?Map.of():Map.of("region","$region"),Map.of(
                    "n",io.tapstate.core.model.RollupField.of(io.tapstate.core.model.RollupFunction.COUNT,true,null,null,null),
                    "total",io.tapstate.core.model.RollupField.of(io.tapstate.core.model.RollupFunction.SUM,"$amount",null,null,null)));
            var type=io.tapstate.core.dsl.aggregate.ValueType.INT64;
            var spec=io.tapstate.core.dsl.AggregateStepRules.compile("totals",totals,Map.of("region",type,"id",type,"amount",type),
                    true,List.of("region","id"),"orders");
            var input=new Cursor(global?List.of():List.of(row(Map.of("region",1L,"id",1L,"amount",9007199254740993L)),
                    row(Map.of("region",1L,"id",2L,"amount",2L)),row(Map.of("region",2L,"id",3L,"amount",4L))));
            try(var groups=new ValidationAggregateRows(input,mapping,spec,true,()->{})){
                try(var first=groups.next().orElseThrow()){
                    if(global)assertThat(first.values().fields()).containsEntry("n",0L).containsEntry("aggregate","totals").containsEntry("total",null);
                    else assertThat(first.values().fields()).containsEntry("n",2L).containsEntry("region",1L).containsEntry("total",9007199254740995L);
                }
                if(!global)try(var tail=groups.next().orElseThrow()){
                    assertThat(tail.values().fields()).containsEntry("n",1L).containsEntry("region",2L).containsEntry("total",4L);
                }
                assertThat(groups.next()).isEmpty();
            }
            assertThat(input.closedRows).isEqualTo(global?0:3);
        }
    }

    @Test
    void nestedExpansionPreservesOriginalOrdinalsAndAppliesTheSavedFilter() {
        var declaration=declarations("""
                transforms:
                  - { id: outerrows, type: unwind, from: src.orders, path: a, include_array_index: outerIndex }
                  - { id: innerrows, type: unwind, from: outerrows, path: b, include_array_index: innerIndex }
                  - { id: selected, type: filter, from: innerrows, expr: 'after.innerIndex == 1' }
                serve: { from: selected, sync: [{ id: output, source: target }] }
                """);
        try(var program=new ValidationReplay(declaration,List.of("id"),"orders",()->{})){
            var rows=program.apply(row(Map.of("id",7L,"a",List.of(3L,4L),"b",List.of(5L,6L))));
            assertThat(rows).hasSize(2);
            assertThat(rows.getFirst().fields()).containsEntry("outerIndex",0L).containsEntry("innerIndex",1L).containsEntry("b",6L);
            assertThat(rows.getLast().fields()).containsEntry("outerIndex",1L).containsEntry("innerIndex",1L).containsEntry("a",4L);
        }
    }

    @Test
    void replayAttemptsEveryCloseAndPreservesTheFirstFailure() {
        var definition = declarations("""
                transforms:
                  - { id: active, type: filter, from: src.orders, expr: 'after.id > 0' }
                  - { id: valid, type: filter, from: active, expr: 'after.id < 50' }
                  - { id: selected, type: filter, from: valid, expr: 'after.id != 7' }
                  - { id: copied, type: js, from: selected, script: 'function process(r){return r;}' }
                serve: { from: copied, sync: [{ id: output, source: target }] }
                """);
        var first = Mockito.mock(TransformPort.class);
        var second = Mockito.mock(TransformPort.class);
        var third = Mockito.mock(TransformPort.class);
        var failure = new IllegalStateException("first close");
        var secondary = new IllegalStateException("second close");
        Mockito.doThrow(failure).when(first).close();
        Mockito.doThrow(secondary).when(second).close();
        try (var transforms = Mockito.mockStatic(StatelessTransforms.class);
             var scripts = Mockito.mockConstruction(ValidationScript.class)) {
            transforms.when(() -> StatelessTransforms.filter(Mockito.anyString()))
                    .thenReturn(first, second, third);
            var replay = new ValidationReplay(definition, List.of("id"), "orders", () -> {});
            assertThatThrownBy(replay::close).isSameAs(failure);
            Mockito.verify(second).close();
            Mockito.verify(third).close();
            Mockito.verify(scripts.constructed().getFirst()).close();
            assertThat(failure.getSuppressed()).containsExactly(secondary);

            var preparation = new IllegalArgumentException("third step");
            transforms.when(() -> StatelessTransforms.filter(Mockito.anyString()))
                    .thenReturn(first, second).thenThrow(preparation);
            assertThatThrownBy(() -> new ValidationReplay(definition, List.of("id"), "orders", () -> {}))
                    .isSameAs(preparation);
            Mockito.verify(first, Mockito.times(2)).close();
            Mockito.verify(second, Mockito.times(2)).close();
            assertThat(preparation.getSuppressed()).containsExactly(failure, secondary);
        }
    }

    @Test
    void replayPreservesTheLogicalTypeOfUntouchedSlots() {
        var script=declarations("""
                transforms: [{ id: untouched, from: src.orders, type: js, script: 'function process(r){return r;}' }]
                serve: { from: untouched, sync: [{ id: output, source: target }] }
                """);
        var id=new ValidationValues.Typed("object-id","ObjectId","codec","aa0011223344556677889900");
        try(var program=new ValidationReplay(script,List.of("id"),"orders",()->{})){
            var result=program.apply(row(Map.of("id",7L,"token",id)));
            assertThat(result.getFirst().fields()).containsEntry("token",id);
        }
    }

    @Test
    void directIntegerKeyProjectionKeepsTheExactPhysicalIdentity() {
        var definition = declarations("""
                transforms: [{ id: copied, from: src.orders, type: map, fields: { id: '=after.id' } }]
                serve: { from: copied, sync: [{ id: output, source: target, match_fields: [id] }] }
                """);
        try (var program = new ValidationReplay(definition, List.of("id"), "orders", () -> {})) {
            for (Number key : List.of(Byte.MIN_VALUE, Short.MAX_VALUE, Integer.MIN_VALUE, 9007199254740993L, Long.MIN_VALUE, Long.MAX_VALUE)) {
                var typed = new ValidationValues.Typed("exact-number", "integer", "binding", "builtin", key);
                var source = row(Map.of("id", typed));
                assertThat(program.apply(source).getFirst().fields()).containsEntry("id", key.longValue());
                assertThat(source.fields()).containsEntry("id", typed);
            }
            var integer = new ValidationValues.Typed("exact-number", "int", "binding", "builtin", 7);
            var wrapped = new ValidationValues.Typed("exact-number", "integer", "binding", "builtin", integer);
            assertThat(program.apply(row(Map.of("id", wrapped))).getFirst().fields()).containsEntry("id", 7L);
            var text = new ValidationValues.Typed("text", "varchar", "binding", "builtin", "7");
            assertThatThrownBy(() -> program.apply(row(Map.of("id", text)))).isInstanceOf(TapstateException.class);
        }
    }

    @Test
    void unrelatedOrChainedCalculationsDoNotAuthorizeAParentKeyReplacement() {
        var typed = new ValidationValues.Typed("exact-number", "bigint", "binding", "builtin", 7L);
        var input = row(Map.of("id", typed, "other", 7L));
        for (String steps : List.of(
                "{ id: mapped, from: src.orders, type: map, fields: { id: '=after.other' } }",
                "{ id: mapped, from: src.orders, type: map, fields: { id: '=after.id + 1' } }",
                "{ id: mapped, from: src.orders, type: map, fields: { id: '=after.id + 0' } }",
                "{ id: first, from: src.orders, type: filter, expr: 'after.other == 7' }, "
                        + "{ id: mapped, from: first, type: map, fields: { id: '=after.id' } }")) {
            var definition = declarations("""
                    transforms: [%s]
                    serve: { from: mapped, sync: [{ id: output, source: target, match_fields: [id] }] }
                    """.formatted(steps));
            try (var program = new ValidationReplay(definition, List.of("id"), "orders", () -> {})) {
                assertThatThrownBy(() -> program.apply(input)).isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.args()).containsEntry("field", "validation.replayIdentity"));
            }
        }
    }

    @Test
    void changingParentKeysCannotCertifyAReplayCount() {
        var script=declarations("""
                transforms: [{ id: constant, from: src.orders, type: js, script: 'function process(r){r.after.id=1;return r;}' }]
                serve: { from: constant, sync: [{ id: output, source: target }] }
                """);
        assertThatThrownBy(()->{
            try(var program=new ValidationReplay(script,List.of("id"),"orders",()->{})){
                var cursor=new Cursor(List.of(row(Map.of("id",1L)),row(Map.of("id",2L))));
                ValidationOperatorScan.fold(cursor,binding(List.of("id")),"orders",()->{},input->program.apply(input).size());
            }
        }).isInstanceOf(TapstateException.class);
    }

    @Test
    void unionChecksPhysicalOrderEvenForExcludedRowsAndClosesEveryDeliveredRow() {
        var filter = ValidationLinearRules.compile("out", List.of(io.tapstate.core.model.Step.inline(
                "eligible", io.tapstate.core.model.FromClause.list(io.tapstate.core.model.FromRef.literal("src.orders")),
                new io.tapstate.core.model.TransformBody.Filter("after.score >= 80"), null)), LIMITS);
        var table = new ValidationTaskSpec.Table("src","src",null,null,"orders","model","codec");
        var keys = binding(List.of("id"));
        var excluded = row(Map.of("id", 7L, "score", 70L));
        var included = row(Map.of("id", 8L, "score", 80L));
        var cursor = new Cursor(List.of(excluded, included));
        var branch = new ValidationUnionRows.Input(table, keys, cursor, filter);
        assertThat(ValidationUnionRows.count(List.of(branch), io.tapstate.core.model.WriteMode.APPEND, () -> {})).isOne();
        assertThat(cursor.closedRows).isEqualTo(2);
        assertThat(cursor.closed).isTrue();
        var duplicate = new Cursor(List.of(excluded, excluded));
        var invalid = new ValidationUnionRows.Input(table, keys, duplicate, filter);
        assertThatThrownBy(() -> ValidationUnionRows.count(List.of(invalid), io.tapstate.core.model.WriteMode.APPEND, () -> {}))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(ValidationError.READ_PROTOCOL_VIOLATION));
        assertThat(duplicate.closedRows).isEqualTo(2);
        assertThat(duplicate.closed).isTrue();
        var missing = new Cursor(List.of(row(Map.of("id", 7L))));
        var unknown = new ValidationUnionRows.Input(table, keys, missing, filter);
        assertThatThrownBy(() -> ValidationUnionRows.count(List.of(unknown), io.tapstate.core.model.WriteMode.APPEND, () -> {}))
                .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(ValidationError.READ_FAILED));
        assertThat(missing.closedRows).isOne();
        assertThat(missing.closed).isTrue();
    }

    @Test
    void closingAnOrderedUnionReleasesBothTheCurrentBranchAndItsLookahead() {
        var first = new Cursor(List.of(row(Map.of("id", 7L))));
        var other = new Cursor(List.of(row(Map.of("id", 8L))));
        var key = binding(List.of("id"));
        var inputs = List.of(
                new ValidationUnionRows.Input(new ValidationTaskSpec.Table("src", "src", null, null, "orders", "model", "codec"), key, first),
                new ValidationUnionRows.Input(new ValidationTaskSpec.Table("src", "src", null, null, "history", "model", "codec"), key, other));
        try (var groups = ValidationUnionRows.orderedGroups(new ValidationUnionRows(inputs, false, () -> {}), ROW.bytes(), Clock.systemUTC())) {
            try (var group = groups.next().orElseThrow()) {
                assertThat(first.closed).isFalse();
                assertThat(other.closed).isFalse();
            }
        }
        assertThat(first.closed).isTrue();
        assertThat(other.closed).isTrue();
        assertThat(first.closedRows).isOne();
        assertThat(other.closedRows).isOne();
    }

    @Test
    void rejectedOrderedGroupAdmissionClosesEveryUnconsumedUnionBranch() {
        var first = new Cursor(List.of(row(Map.of("id", 7L))));
        var second = new Cursor(List.of(row(Map.of("id", 8L))));
        var key = binding(List.of("id"));
        var branches = List.of(
                new ValidationUnionRows.Input(new ValidationTaskSpec.Table("src", "src", null, null, "orders", "model", "codec"), key, first),
                new ValidationUnionRows.Input(new ValidationTaskSpec.Table("src", "src", null, null, "history", "model", "codec"), key, second));
        var union = new ValidationUnionRows(branches, false, () -> {});
        assertThatThrownBy(() -> ValidationUnionRows.orderedGroups(union, 0, Clock.systemUTC()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ordered-group admission");
        assertThat(first.closed).isTrue();
        assertThat(second.closed).isTrue();
        assertThat(first.closedRows + second.closedRows).isZero();
    }

    @Test
    void scanUnionRespectsAppendAndUpsertForTheSameOverlappingBranches() {
        for(var mode:io.tapstate.core.model.WriteMode.values()){
            var branches=List.of("orders","history").stream().map(table -> new ValidationUnionRows.Input(
                    new ValidationTaskSpec.Table("src","src",null,null,table,"model","codec"),binding(List.of("id")),
                    new Cursor(List.of(row(Map.of("id",7L)))))).toList();
            assertThat(ValidationUnionRows.count(branches,mode,()->{})).as(mode.name())
                    .isEqualTo(mode==io.tapstate.core.model.WriteMode.APPEND?2:1);
        }
    }

    @Test
    void replayMultipliesNarrowIntegralInputsAndRetainsOriginalTypedFields() {
        var definition = declarations("""
                transforms:
                  - { id: computed, from: src.orders, type: map, fields: { total: '=after.qty * after.price' } }
                serve: { from: computed, sync: [{ id: output, source: target }] }
                """);
        var qty = new ValidationValues.Typed("exact-number", "int", "binding", "builtin", 2);
        var price = new ValidationValues.Typed("exact-number", "int", "binding", "builtin", 10);
        var original = row(Map.of("id", 102L, "qty", qty, "price", price));
        try (var program = new ValidationReplay(definition, List.of("id"), "orders", () -> {})) {
            var fields = program.apply(original).getFirst().fields();
            assertThat(fields).containsEntry("total", 20L).containsEntry("qty", qty).containsEntry("price", price);
            assertThat(original.fields()).doesNotContainKey("total");
        }
    }

    @Test
    void twoEmitsCompareTheSecondComputedAmountAgainstItsOwnPhysicalParent() {
        var definition=declarations("""
                transforms:
                  - { id: computed, from: src.orders, type: map, fields: { total: '=after.qty * after.price' } }
                  - id: fanout
                    type: js
                    from: computed
                    script: 'function process(r,c){r.after.seq=1;c.emit(r);r.after.seq=2;c.emit(r);return null;}'
                serve: { from: fanout, sync: [{ id: output, source: target, match_fields: [id, seq] }] }
                """);
        var table=new ValidationTaskSpec.Table("src","src",null,null,"orders","model","codec");
        var pk=binding(List.of("id")).components();
        var finalKey=List.of(pk.getFirst(),binding(List.of("seq")).components().getFirst());
        var targetKey=new ValidationKeyBinding("result",finalKey,java.util.Set.of(),ROW);
        var binding=new ValidationOperatorBinding(
                new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN,pk,"1".repeat(64),"2".repeat(64)),
                new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN,finalKey,"1".repeat(64),"2".repeat(64)),
                finalKey.stream().map(field->new ValidationOperatorBinding.Component(ValidationOperatorBinding.Origin.FIELD,null,field)).toList(),
                List.of(),List.of());
        var mapping=new ValidationTaskSpec.Mapping("mapping",ValidationTaskSpec.OutputKind.SYNC,"output",table,table,null,binding);
        var original=row(Map.of("id",7L,"qty",2L,"price",10L,"items",List.of(Map.of("code",5L))));
        var expected=new java.util.ArrayList<ValidationValues.Row>();
        for(long seq:List.of(1L,2L)){
            var fields=new java.util.LinkedHashMap<String,Object>(original.fields());
            fields.put("seq",seq);
            fields.put("total",seq==1?20L:21L);
            expected.add(row(fields));
        }
        try(var program=new ValidationReplay(definition,List.of("id"),"orders",()->{});
            var expanded=new ValidationDerivedRows(new Cursor(List.of(original)),mapping,program,()->{});
            var merge=new ValidationOrderedMerge(new ValidationOrderedGroups("source",expanded,expanded::key,ROW.bytes()),
                    new ValidationOrderedGroups("target",new Cursor(expected),row->{
                        var key=((ValidationKeyBinding.Bound)targetKey.read(row)).key();
                        return new ValidationOrderedGroups.Key(key,new ValidationPhysicalIdentity("target",null,null,"orders",
                                List.of(List.of("id"),List.of("seq")),key));
                    },ROW.bytes()))){
            for(int seq=1;seq<=2;seq++)try(var pair=merge.next().orElseThrow()){
                var root=pair.source().orElseThrow().key();
                assertThat(root.physical().actualKey()).isEqualTo(key());
                assertThat(root.comparison().parts().getLast()).isEqualTo(ValidationKey.Part.number(seq));
                var observed=new ValidationObservation(observation().run(),new ValidationRoot("mapping","output",root.comparison(),List.of()),1);
                var result=ValidationOperatorScan.check(observed,ValidationMethod.FULL_COLUMN,pair,
                        new ValidationRootCheck.Limits(1048576,100,100,20,2),source->new ValidationRootReader.Source(
                                new io.tapstate.runtime.engine.validation.ValidationRelationReader.Evaluation(ValidationRelationRows.Disposition.INCLUDED,
                                        source.sampleValues(),Optional.of(source.key().physical())),List.of()),()->{},(values,check)->{
                            check.comparisonRule("fanout");
                            ValidationFieldCheck.check(observed,List.of(),values.source().working(),values.target().working(),
                                    values.sourceSample(),values.targetSample(),Optional.empty(),String::equals,
                                    new ValidationValueComparison.TraversalLimits(ROW,10000),check);
                        });
                assertThat(result.observedAgreement()).isEqualTo(seq==1);
                if(seq==2){
                    assertThat(result.operands()).singleElement().satisfies(fact->{
                        assertThat(fact.finding().location().fieldPath()).containsExactly("total");
                        assertThat(fact.source().value()).isEqualTo(20L);
                        assertThat(fact.target().value()).isEqualTo(21L);
                    });
                    assertThat(result.samples().getFirst().source().orElseThrow().row().fields()).doesNotContainKeys("seq","total");
                }
            }
            assertThat(merge.next()).isEmpty();
        }
    }

    private static ValidationKeyBinding binding(List<String> path) {
        return new ValidationKeyBinding("explicit-key", List.of(new ValidationKeyBinding.Component(path,
                ValidationKey.Kind.EXACT_NUMBER, java.util.Set.of("exact-number"))), java.util.Set.of("json"), ROW);
    }

    private static ValidationRootCheck read(ValidationLinearRules rules, Cursor source, Cursor target) {
        var observation = observation();
        return ValidationRootReader.read(observation, ValidationMethod.FULL_COLUMN,
                new ValidationRootReader.Query("source", "complete", source::open),
                new ValidationRootReader.Query("target", "complete", target::open),
                new ValidationRelationRows.Limits(65536, ROW), new ValidationRootCheck.Limits(1048576, 100, 100, 20, 2),
                Clock.fixed(Instant.EPOCH, ZoneOffset.UTC), () -> {},
                original -> rules.classify(original, identity("src"), observation,
                        new ValidationLinearRules.Identity(observation.run(), observation.root().mappingId(), observation.root().outputId(), binding(List.of("id")), binding(List.of("id"))), () -> {}), row -> new ValidationRootReader.Target(row, identity("target")), (pair, root) ->
                    ValidationFieldCheck.check(observation, List.of(), pair.source().working(), pair.target().working(),
                            pair.sourceSample(), pair.targetSample(), Optional.empty(), String::equals,
                            new ValidationValueComparison.TraversalLimits(ROW, 10000), root));
    }
    private static ValidationLinearRules compile(String body) { return ValidationLinearRules.compile(declarations(body), LIMITS); }
    private static ValidationDeclarations.Inspection declarations(String body) {
        PipelineResource pipeline = (PipelineResource) parse("kind: pipeline\nid: pipeline\nsource: src\n" + body);
        Resource source = parse("kind: source\nid: src\nconnector: mysql\nmode: cdc\nconfig: {}\ntables: [orders, archive]\n");
        Resource target = parse("kind: source\nid: target\nconnector: mongodb\nconfig: {}\n");
        Resource rename = parse("kind: transform\nid: rename_price\ntype: map\nfields: { price: $amount, tag: checked }\n");
        return ValidationDeclarations.inspect(pipeline, Map.of("src", source, "target", target, "rename_price", rename),
                new ValidationDeclarations.Output(ValidationDeclarations.OutputKind.SYNC, "output"), ValidationDeclarations.Limits.defaults());
    }
    private static Resource parse(String body) { return new DslParser().parse("version: tapstate/v1\n" + body); }
    private static ValidationValues.Row row(Map<String, ?> fields) { return ValidationValues.ownRow(fields, ROW); }
    private static ValidationKey key() { return new ValidationKey(List.of(ValidationKey.Part.number(7))); }
    private static ValidationObservation observation() {
        return new ValidationObservation(new ValidationRunIdentity(new ValidationOwner("cluster", "pipeline", "node", "boot", 1, 1, 0),
                "task", "run", ValidationMode.FULL, "spec", 1, "rules"), new ValidationRoot("mapping", "output", key(), List.of()), 1);
    }
    private static ValidationPhysicalIdentity identity(String source) {
        return new ValidationPhysicalIdentity(source, "db", null, "orders", List.of(List.of("id")), key());
    }
    private static final class Cursor implements ValidationRowCursor {
        private final List<ValidationValues.Row> rows;
        private int index;
        private int closedRows;
        private int opened;
        private boolean closed;
        private Cursor(List<ValidationValues.Row> rows) { this.rows = rows; }
        private ValidationRowCursor open() { opened++; return this; }
        @Override public Optional<Row> next() {
            if (index == rows.size()) return Optional.empty();
            int ordinal = index++;
            return Optional.of(new Row() {
                @Override public long ordinal() { return ordinal; }
                @Override public ValidationValues.Row values() { return rows.get(ordinal); }
                @Override public void close() { closedRows++; }
            });
        }
        @Override public void close() { closed = true; }
    }
}
