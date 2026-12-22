package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.NodeColumns;
import io.tapstate.core.dsl.NodeModelDerivation;
import io.tapstate.core.dsl.NodeModelEvidence;
import io.tapstate.core.dsl.aggregate.ValueType;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.RollupFunction;
import io.tapstate.core.model.RollupPick;
import io.tapstate.core.model.RollupResultType;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.tapstate.runtime.engine.nest.NestFixtures.at;
import static io.tapstate.runtime.engine.nest.NestFixtures.noPositions;
import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.RollupFieldsAreCheckedWithTheTreeTest.compile;
import static io.tapstate.runtime.engine.nest.RollupFieldsAreCheckedWithTheTreeTest.itemRollups;
import static io.tapstate.runtime.engine.nest.RollupFieldsAreCheckedWithTheTreeTest.items;
import static io.tapstate.runtime.engine.nest.RollupFieldsAreCheckedWithTheTreeTest.ratings;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Rollup fields are computed in the render that writes the rows they summarize, from those rows as rendered:
 * after references resolve, in the same document, so an array and its total can never be seen disagreeing.
 */
class RollupFieldsAreRenderedWithTheRowsTheySummarizeTest {

    private static final NestTopology TREE = compile(items(itemRollups()), ratings());
    private static final String PRIZES = TREE.slots().getFirst().children().getFirst().lookupMap();
    private static final List<String> ITEMS = List.of("item_movement");
    private static final List<String> RATINGS = List.of("$rollup[r]");

    private static NodeModelEvidence inferredModel(List<Embed> declared) {
        var tables = RollupFieldsAreCheckedWithTheTreeTest.TABLES;
        var sources = new java.util.ArrayList<NodeModelDerivation.SourceNode>();
        var constraints = new LinkedHashMap<String, List<NodeModelEvidence.SourceIdentity>>();
        var bindings = new LinkedHashMap<String, FromRef>();
        tables.forEach((alias, table) -> {
            var columns = new LinkedHashMap<String, String>();
            table.types().forEach((column, type) -> columns.put(column, type.type().name() + " NULL"));
            sources.add(new NodeModelDerivation.SourceNode(alias, alias, alias, table.name(), table.name(), NodeColumns.known(columns)));
            constraints.put(alias, List.of(new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, table.primaryKey(), true)));
            bindings.put(alias, FromRef.literal(alias));
        });
        var nest = new TransformBody.Nest(null, null, new NestRoot("t", List.of("id"), null, null, declared));
        var pipeline = new PipelineResource("transactions", null, bindings.keySet().stream().<SourceRef>map(SourceRef::bare).toList(),
                List.of(Step.inline("doc", FromClause.aliases(bindings), nest, null)), null, null, null, null);
        return NodeModelDerivation.deriveWithEvidence(pipeline, sources, tables.keySet(), Map.of(), false, constraints).outputs().get("doc");
    }

    @Test
    void aReferencedSubtreeExposesItsOwnRollupInBothModels() {
        var count = new Embed("r", Map.of("trans_id", "prize_value"), EmbedAs.ROLLUP, null,
                List.of("trans_id", "rating_type"), null, null, null, null,
                Map.of("ratings", RollupField.of(RollupFunction.COUNT, true, null, null, null)));
        var shared = new Embed("pd", Map.of("id", "prize_definition_id"), EmbedAs.OBJECT,
                "prize", List.of("id"), null, null, null, List.of(count));
        var rows = new Embed("i", Map.of("transaction_id", "id"), EmbedAs.ARRAY, "items",
                List.of("id"), null, null, null, List.of(shared),
                Map.of("total", RollupField.of(RollupFunction.SUM, "$prize.ratings", null, null, 99),
                        "item_count", RollupField.of(RollupFunction.COUNT, true, null, null, null)));
        var model = inferredModel(List.of(rows));
        var tree = compile(rows);
        var spec = tree.slots().getFirst().rollups().stream()
                .filter(field -> field.field().equals("total")).findFirst().orElseThrow();
        assertThat(spec.references()).containsExactly("prize");
        assertThat(spec.resultType()).isEqualTo(ValueType.INT64);
        assertThat(model.fields().get("total").type()).isEqualTo(TapstateType.INT64);
        assertThat(tree.snapshotBranches().getLast().parentFields()).containsExactly("prize_value");
        var root = new RootAssembly();
        root.applyRoot(row("id", 1L), at(1));
        var item = new ElementRef(List.of("items"), null, List.of(2L), List.of(2L));
        root.applyElement(item, itemRow(2L, 1L, 9L, 1L), at(2), noPositions());
        assertThat(root.render(tree.slots()).orElseThrow()).containsEntry("item_count", 1L)
                .containsEntry("total", null);
        var prize = new ElementRef(List.of("items", "prize"), List.of(2L), List.of(9L), List.of(9L));
        root.applyElement(prize, row("id", 9L, "prize_value", 7L), at(3), noPositions());
        assertThat(root.render(tree.slots()).orElseThrow()).containsEntry("total", 0L);
        root.applyElement(new ElementRef(List.of("items", "prize", "$rollup[r]"), List.of(9L),
                List.of(7L, "A"), null), row("trans_id", 7L, "rating_type", "A"), at(4), noPositions());
        assertThat(root.render(tree.slots()).orElseThrow()).containsEntry("total", 1L);
        root.deleteElement(prize, at(5), noPositions());
        assertThat(root.render(tree.slots()).orElseThrow()).containsEntry("total", null);
    }

    @Test
    void childKeyMatchesContributeToBothArrayAndPathlessCounts() {
        var count = RollupField.of(RollupFunction.COUNT, true, null, null, null);
        for (var shape : List.of(EmbedAs.ROLLUP, EmbedAs.ARRAY)) {
            var path = shape == EmbedAs.ARRAY ? "prizes" : null;
            var tree = compile(new Embed("pd", Map.of("id", "player_id"), shape, path,
                    null, null, null, null, null, Map.of("n", count)));
            var root = new RootAssembly();
            root.applyRoot(row("id", 1L, "player_id", 9L), at(1), noPositions());
            var empty = root.render(tree.slots(), Map.of()).orElseThrow();
            assertThat(empty).containsEntry("n", 0L);
            var prize = row("id", 9L, "prize_value", 42L);
            var result = root.render(tree.slots(),
                    Map.of(tree.lookups().getFirst().mapName(), Map.of(List.of(9L), prize))).orElseThrow();
            assertThat(result).containsEntry("n", 1L);
            if (path == null) {
                assertThat(result).containsOnlyKeys("id", "player_id", "n");
            } else {
                assertThat(empty).containsEntry(path, List.of());
                assertThat(result).containsEntry(path, List.of(prize));
            }
        }
    }

    @Test
    void derivedRollupFieldsAgreeWithTheRenderedEmptyAndMissingReferenceDocuments() {
        var rules = new LinkedHashMap<>(itemRollups());
        rules.put("item_count", RollupField.of(RollupFunction.COUNT, true, null, null, null));
        rules.put("reward_count", RollupField.of(RollupFunction.COUNT, true,
                "=after.prize_definition.prize_code == 'reward-points'", null, -1));
        rules.put("average_amount", RollupField.of(RollupFunction.AVG, "$amount", null, null, null));
        rules.put("distinct_prizes", RollupField.of(RollupFunction.COUNT_DISTINCT, "$prize_definition_id", null, null, null));
        rules.put("least_amount", RollupField.of(RollupFunction.MIN, "$amount", null, RollupResultType.DOUBLE, null));
        rules.put("greatest_amount", RollupField.of(RollupFunction.MAX, "$amount", null, null, -1));
        rules.put("first_amount", RollupField.of(RollupFunction.FIRST, new RollupPick("$amount", List.of("$id")), null, null, -1));
        var declared = List.of(items(rules), ratings());
        var tree = compile(declared.toArray(Embed[]::new));
        var model = inferredModel(declared);
        var empty = new RootAssembly();
        empty.applyRoot(row("id", 1L, "player_id", 9L), at(1), noPositions());
        var emptyDocument = empty.render(tree.slots(), Map.of(), "t1").orElseThrow();
        var missingReference = transaction().render(tree.slots(), Map.of(), "t1").orElseThrow();
        assertThat(emptyDocument).containsEntry("item_count", 0L).containsEntry("qty", 0L)
                .containsEntry("amount", 0L).containsEntry("average_amount", null).containsEntry("latest_score", null)
                .containsEntry("distinct_prizes", 0L).containsEntry("least_amount", null)
                .containsEntry("greatest_amount", -1L).containsEntry("first_amount", -1L);
        assertThat(missingReference).containsEntry("item_count", 2L).containsEntry("qty", 3L)
                .containsEntry("amount", null).containsEntry("reward_count", null);
        empty.applyElement(item(4L), row("id", 4L, "transaction_id", 1L), at(2), noPositions());
        assertThat(empty.render(tree.slots(), Map.of(), "t1").orElseThrow()).containsEntry("first_amount", null);
        for (var slot : tree.slots()) {
            for (var spec : slot.rollups()) {
                var field = model.fields().get(spec.field());
                assertThat(field.type()).as(spec.field()).isEqualTo(spec.resultType().type());
                assertThat(field.presence()).as(spec.field()).isEqualTo(NodeModelEvidence.Presence.REQUIRED);
                assertThat(field.origin()).isNull();
            }
        }
        assertThat(model.fields().get("qty").nullability()).isEqualTo(NodeModelEvidence.Nullability.NON_NULL);
        assertThat(model.fields().get("item_count").nullability()).isEqualTo(NodeModelEvidence.Nullability.NON_NULL);
        assertThat(model.fields().get("reward_count").nullability()).isEqualTo(NodeModelEvidence.Nullability.MAY_BE_NULL);
        assertThat(model.fields().get("amount").nullability()).isEqualTo(NodeModelEvidence.Nullability.MAY_BE_NULL);
        assertThat(model.fields().get("average_amount").nullability()).isEqualTo(NodeModelEvidence.Nullability.MAY_BE_NULL);
        assertThat(model.fields().get("latest_score").nullability()).isEqualTo(NodeModelEvidence.Nullability.MAY_BE_NULL);
        assertThat(model.fields().get("first_amount").nullability()).isEqualTo(NodeModelEvidence.Nullability.MAY_BE_NULL);
        assertThat(model.fields().get("greatest_amount").nullability()).isEqualTo(NodeModelEvidence.Nullability.NON_NULL);
        assertThat(model.fields().get("least_amount").type()).isEqualTo(TapstateType.DOUBLE);
        assertThat(model.identities()).singleElement().satisfies(key -> assertThat(key.matches(List.of("id"))).isTrue());
    }

    @Test
    void aTransactionCarriesItsTotalsBesideItsItemsAndItsLatestRatingWithoutTheRatings() {
        RootAssembly t1 = transaction();
        Map<String, Object> document = t1.render(TREE.slots(), prizes(5L, 3L), "t1").orElseThrow();

        assertThat((List<?>) document.get("item_movement")).hasSize(2);
        assertThat(document).containsEntry("qty", 3L).containsEntry("amount", 13L)
                .containsEntry("reward_qty", 2L).containsEntry("latest_score", 690L)
                .doesNotContainKey("$rollup[r]");
        assertThat(document.keySet()).containsExactly("id", "player_id", "item_movement", "qty", "amount",
                "reward_qty", "latest_score");
    }

    @Test
    void aChangeToAReferencedRowChangesTheTotalOnTheNextRender() {
        Map<String, Object> document = transaction().render(TREE.slots(), prizes(10L, 3L), "t1").orElseThrow();
        assertThat(document).containsEntry("amount", 23L).containsEntry("qty", 3L);
    }

    @Test
    void aReferenceAnItemNamesButThatIsMissingMakesTheDependentTotalNullAndLeavesTheOthers() {
        Map<String, Map<Object, Map<String, Object>>> onlyOne = new HashMap<>();
        onlyOne.put(PRIZES, Map.of(List.of(1L), row("id", 1L, "prize_code", "reward-points", "prize_value", 5L)));
        Map<String, Object> document = transaction().render(TREE.slots(), onlyOne, "t1").orElseThrow();
        assertThat(document).containsEntry("amount", null).containsEntry("reward_qty", null)
                .containsEntry("qty", 3L);
    }

    @Test
    void aTotalThatTestsItsReferenceWithHasCountsAMissingRowAsItsExpressionSays() {
        Map<String, RollupField> rollups = new LinkedHashMap<>();
        rollups.put("amount", RollupField.of(RollupFunction.SUM,
                "=has(after.prize_definition) ? after.amount * after.prize_definition.prize_value : 0",
                null, null, null));
        NestTopology tree = compile(items(rollups));
        Map<String, Map<Object, Map<String, Object>>> onlyOne = new HashMap<>();
        onlyOne.put(tree.slots().getFirst().children().getFirst().lookupMap(),
                Map.of(List.of(1L), row("id", 1L, "prize_code", "reward-points", "prize_value", 5L)));

        Map<String, Object> document = transaction().render(tree.slots(), onlyOne, "t1").orElseThrow();

        assertThat(document).as("item 2's prize is missing and contributes 0").containsEntry("amount", 10L);
    }

    @Test
    void anItemThatNamesNoReferenceAtAllIsNotMissingOne() {
        RootAssembly t1 = new RootAssembly();
        t1.applyRoot(row("id", 1L, "player_id", 9L), at(1));
        t1.applyElement(item(1L), row("id", 1L, "transaction_id", 1L, "prize_definition_id", null, "amount", 4L),
                at(2), noPositions());
        Map<String, Object> document = t1.render(TREE.slots(), prizes(5L, 3L), "t1").orElseThrow();
        assertThat(document).containsEntry("qty", 4L).containsEntry("amount", 0L).containsEntry("reward_qty", null);
    }

    @Test
    void aDeletedItemLeavesTheTotalsAndTheLastOneLeavesTheDefaults() {
        RootAssembly t1 = transaction();
        t1.deleteElement(item(2L), at(10), noPositions());
        assertThat(t1.render(TREE.slots(), prizes(5L, 3L), "t1").orElseThrow())
                .containsEntry("qty", 2L).containsEntry("amount", 10L);
        t1.deleteElement(item(1L), at(11), noPositions());
        assertThat(t1.render(TREE.slots(), prizes(5L, 3L), "t1").orElseThrow())
                .containsEntry("qty", 0L).containsEntry("amount", 0L).containsEntry("reward_qty", null);
    }

    @Test
    void anItemMovedToAnotherTransactionTakesItsShareOfTheTotalsWithIt() {
        RootAssembly t1 = transaction();
        RootAssembly t2 = new RootAssembly();
        t2.applyRoot(row("id", 2L, "player_id", 9L), at(1));
        // a re-parent arrives as the old document losing the element and the new one gaining it
        t1.deleteElement(item(2L), at(10), noPositions());
        t2.applyElement(item(2L), itemRow(2L, 2L, 2L, 1L), at(10), noPositions());
        assertThat(t1.render(TREE.slots(), prizes(5L, 3L), "t1").orElseThrow())
                .containsEntry("qty", 2L).containsEntry("amount", 10L);
        assertThat(t2.render(TREE.slots(), prizes(5L, 3L), "t2").orElseThrow())
                .containsEntry("qty", 1L).containsEntry("amount", 3L).containsEntry("latest_score", null);
    }

    @Test
    void aConvertedValueIsFoldedAsTheValueItCarriesWhileTheArrayKeepsTheCarrier() {
        RootAssembly t1 = new RootAssembly();
        t1.applyRoot(row("id", 1L, "player_id", 9L), at(1));
        t1.applyElement(item(1L), row("id", 1L, "transaction_id", 1L, "prize_definition_id", 1L,
                "amount", new io.tapstate.core.event.ConvertedValue(4L, "INT")), at(2), noPositions());
        t1.applyElement(rating("A"), row("trans_id", 1L, "rating_type", "A", "model_date",
                new io.tapstate.core.event.ConvertedValue(LocalDate.parse("2026-01-01"), "DATE"), "score", 5L),
                at(3), noPositions());
        t1.applyElement(rating("B"), row("trans_id", 1L, "rating_type", "B", "model_date",
                new io.tapstate.core.event.ConvertedValue(LocalDate.parse("2026-02-01"), "DATE"), "score", 6L),
                at(4), noPositions());
        Map<String, Object> document = t1.render(TREE.slots(), prizes(5L, 3L), "t1").orElseThrow();
        assertThat(document).containsEntry("qty", 4L).containsEntry("amount", 20L).containsEntry("latest_score", 6L);
        assertThat(((Map<?, ?>) ((List<?>) document.get("item_movement")).getFirst()).get("amount"))
                .isInstanceOf(io.tapstate.core.event.ConvertedValue.class);
    }

    @Test
    void theLatestRatingFallsBackWhenTheWinnerIsDeleted() {
        RootAssembly t1 = transaction();
        t1.deleteElement(rating("B"), at(10), noPositions());
        assertThat(t1.render(TREE.slots(), prizes(5L, 3L), "t1").orElseThrow()).containsEntry("latest_score", 650L);
    }

    /**
     * A rollup level stores its elements as whole rows, exactly as an array does: what is kept never depends on
     * how the level renders or which fields are computed over it, so adding a field or turning an array into a
     * rollup level reads rows that hold every column.
     */
    @Test
    void theStoredElementIsTheSameWhateverTheLevelRendersAs() throws IOException {
        NestTopology plain = compile(new Embed("i", Map.of("transaction_id", "id"), EmbedAs.ARRAY,
                "item_movement", null, List.of("id"), null, null,
                List.of(RollupFieldsAreCheckedWithTheTreeTest.prize()), null, null));
        RootAssembly withRollups = transaction();
        RootAssembly withoutRollups = transaction();
        withRollups.render(TREE.slots(), prizes(5L, 3L), "t1");
        withoutRollups.render(plain.slots(), prizes(5L, 3L), "t1");
        assertThat(serialized(withRollups)).isEqualTo(serialized(withoutRollups));
    }

    @Test
    void anItemWhoseAlternativeNamesAMissingRowMakesTheDependentTotalNull() {
        Map<String, NestTable> tables = new HashMap<>(RollupFieldsAreCheckedWithTheTreeTest.TABLES);
        tables.put("i", new NestTable("items", List.of("id"), List.of(),
                List.of("id", "transaction_id", "prize_definition_id", "prize_code_ref", "amount"),
                Map.of("id", ValueType.INT64, "transaction_id", ValueType.INT64,
                        "prize_definition_id", ValueType.INT64,
                        "prize_code_ref", ValueType.of(TapstateType.STRING), "amount", ValueType.INT64)));
        Embed prize = new Embed("pd", Map.of("id", "prize_definition_id"), EmbedAs.OBJECT, "prize_definition",
                null, null, null, null, null, List.of(Map.of("prize_code", "prize_code_ref")));
        Map<String, RollupField> rollups = new LinkedHashMap<>();
        rollups.put("amount", RollupField.of(RollupFunction.SUM,
                "=after.amount * after.prize_definition.prize_value", null, null, 0));
        NestTopology tree = RollupFieldsAreCheckedWithTheTreeTest.compile(tables::get,
                new Embed("i", Map.of("transaction_id", "id"), EmbedAs.ARRAY, "item_movement", null,
                        List.of("id"), null, null, List.of(prize), rollups));

        assertThat(withItem(tree, "GONE")).as("the code names a row that is not there").containsEntry("amount", null);
        assertThat(withItem(tree, null)).as("an item naming nothing by either key is missing nothing")
                .containsEntry("amount", 0L);
    }

    private static Map<String, Object> withItem(NestTopology tree, String code) {
        RootAssembly t1 = new RootAssembly();
        t1.applyRoot(row("id", 1L, "player_id", 9L), at(1));
        t1.applyElement(item(1L), row("id", 1L, "transaction_id", 1L, "prize_definition_id", null,
                "prize_code_ref", code, "amount", 4L), at(2), noPositions());
        return t1.render(tree.slots(), Map.of(), "t1").orElseThrow();
    }

    // ---- fixtures -------------------------------------------------------------------------------------

    /** Transaction 1: items (amount 2, prize 1) and (amount 1, prize 2); ratings A and B on one day and A earlier. */
    private static RootAssembly transaction() {
        RootAssembly t1 = new RootAssembly();
        t1.applyRoot(row("id", 1L, "player_id", 9L), at(1));
        t1.applyElement(item(1L), itemRow(1L, 1L, 1L, 2L), at(2), noPositions());
        t1.applyElement(item(2L), itemRow(2L, 1L, 2L, 1L), at(3), noPositions());
        t1.applyElement(rating("B"), ratingRow("B", "2026-03-05", 690L), at(4), noPositions());
        t1.applyElement(rating("A"), ratingRow("A", "2026-03-05", 650L), at(5), noPositions());
        return t1;
    }

    private static ElementRef item(long id) {
        return new ElementRef(ITEMS, null, List.of(id), id);
    }

    private static ElementRef rating(String type) {
        return new ElementRef(RATINGS, null, List.of(1L, type), List.of(1L, type));
    }

    private static Map<String, Object> itemRow(long id, long transaction, long prize, long amount) {
        return row("id", id, "transaction_id", transaction, "prize_definition_id", prize, "amount", amount);
    }

    private static Map<String, Object> ratingRow(String type, String day, long score) {
        return row("trans_id", 1L, "rating_type", type, "model_date", LocalDate.parse(day), "score", score);
    }

    /** Prize 1 is reward points worth {@code first}; prize 2 is cash worth {@code second}. */
    private static Map<String, Map<Object, Map<String, Object>>> prizes(long first, long second) {
        return Map.of(PRIZES, Map.of(
                List.of(1L), row("id", 1L, "prize_code", "reward-points", "prize_value", first),
                List.of(2L), row("id", 2L, "prize_code", "cash", "prize_value", second)));
    }

    private static byte[] serialized(RootAssembly assembly) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(assembly);
        }
        return bytes.toByteArray();
    }
}
