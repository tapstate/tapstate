package io.tapstate.app;

import io.tapstate.core.dsl.NodeColumns;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.TransformBody;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetTable;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Which columns a published target is keyed on once a node in the chain expands a list.
 *
 * <p>Every node before this one produced one output row per input row, so the rows a target
 * received were identified by whatever of the source table's own key still travelled - one rule,
 * applied where the target model is published, reading nothing from the nodes themselves. An
 * expansion breaks that: the parent's key is the same value on all of one row's output rows, and
 * the thing that tells them apart is a column the source table never had. Nothing in the derivation
 * vocabulary could say so, so the column arrived as an ordinary one and the target came out keyed
 * on the parent alone - which an upsert target answers by collapsing every expanded row of a parent
 * into one, filling the table, reporting nothing, and looking exactly like a step that did not run.
 *
 * <p><b>So the derivation now carries what each node adds to the key, and the published rule
 * composes.</b> The two halves are held together here on purpose: adding the expansion's column is
 * worth nothing if the seven kinds that add none start keying differently, and a run over rows that
 * happen to be unique either way tells the two apart nowhere.
 */
class UnwindDerivedKeyTest {

    /** A source table as the sink sees it: the store's own type tokens, one key column. */
    private static TargetTable orders() {
        return new TargetTable("orders", List.of(
                new TargetField("o_id", "bigint", true),
                new TargetField("o_region", "text", false),
                new TargetField("items", "json", false)));
    }

    private static NodeColumns atTheSource() {
        return shared("o_id", "INT64 NOT NULL", "o_region", "STRING NULL", "items", "ARRAY NULL");
    }

    private static NodeColumns shared(String... namesAndTypes) {
        Map<String, String> columns = new LinkedHashMap<>();
        for (int i = 0; i < namesAndTypes.length; i += 2) {
            columns.put(namesAndTypes[i], namesAndTypes[i + 1]);
        }
        return NodeColumns.known(columns);
    }

    private static Map<String, NodeColumns> one(NodeColumns upstream) {
        return Map.of("in", upstream);
    }

    private static TransformBody.Unwind unwind(String includeArrayIndex, String elementKey) {
        return new TransformBody.Unwind("items", includeArrayIndex, false, elementKey, null);
    }

    private static List<String> keyOf(TargetTable published) {
        return published.fields().stream()
                .filter(TargetField::primaryKey).map(TargetField::name).toList();
    }

    /** The whole chain in one line: what a node works out, published against the source's target. */
    private static List<String> publishedKey(NodeColumns produced) {
        return keyOf(StoreBackedDagSource.publishedAs(orders(), produced, atTheSource()));
    }

    @Test
    @DisplayName("the ordinal column an expansion invents is part of the key it publishes")
    void anInventedOrdinalColumnReachesTheTargetKey() {
        NodeColumns produced = NodeColumns.of(unwind("item_no", null), one(atTheSource()), null);

        assertThat(produced.columns()).containsKey("item_no");
        assertThat(publishedKey(produced)).containsExactly("o_id", "item_no");
    }

    /**
     * An element's own field identifies the row it becomes, and the element sits inside one column,
     * so the field is written beside it as a column of its own. Without that the declared key names
     * something no target table has: the published rule matches key names against the fields it is
     * publishing and passes over one it cannot find, which leaves the parent's key alone as the key
     * and says nothing.
     */
    @Test
    @DisplayName("an element's own key field is published as a column and keyed on")
    void anElementKeyIsLiftedIntoAColumnOfItsOwn() {
        NodeColumns produced = NodeColumns.of(unwind(null, "sku"), one(atTheSource()), null);

        assertThat(produced.columns()).containsKey("sku");
        assertThat(publishedKey(produced)).containsExactly("o_id", "sku");
    }

    @Test
    void aPlainMapPreservesTheSourcePrimaryKeyUnderItsOutputName() {
        NodeColumns renamed = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("order_id", FieldRule.rename("o_id"))), one(atTheSource()), null);

        assertThat(renamed.expanded()).isFalse();
        assertThat(renamed.columns()).containsKey("order_id").doesNotContainKey("o_id");
        assertThat(renamed.origins()).containsEntry("order_id", "o_id");
        assertThat(publishedKey(renamed)).containsExactly("order_id");
    }

    @Test
    void aPlainMapPreservesTheSourcePrimaryKeyUnderPureReadComputedExpression() {
        NodeColumns sameName = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("o_id", FieldRule.computed("after.o_id"))), one(atTheSource()), null);
        assertThat(sameName.origins()).containsEntry("o_id", "o_id");
        assertThat(publishedKey(sameName)).containsExactly("o_id");

        Map<String, FieldRule> rules = new LinkedHashMap<>();
        rules.put("order_id", FieldRule.computed("after.o_id"));
        rules.put("o_id", FieldRule.drop());
        NodeColumns renamed = NodeColumns.of(new TransformBody.MapProjection(rules), one(atTheSource()), null);
        assertThat(renamed.origins()).containsEntry("order_id", "o_id");
        assertThat(publishedKey(renamed)).containsExactly("order_id");
    }

    @Test
    void anUnwindKeyFollowsAPureReadComputedExpressionInASubsequentMap() {
        NodeColumns expanded = NodeColumns.of(unwind("item_no", null), one(atTheSource()), null);
        assertThat(expanded.key()).contains("item_no");

        NodeColumns mapped = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("renamed_item_no", FieldRule.computed("after.item_no"))), one(expanded), null);

        assertThat(mapped.key()).containsExactly("renamed_item_no");
    }

    @Test
    void anUnwindKeySurvivesDroppingAnAliasInALaterMap() {
        NodeColumns expanded = NodeColumns.of(unwind("item_no", null), one(atTheSource()), null);
        NodeColumns aliased = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("alias_no", FieldRule.computed("after.item_no"))), one(expanded), null);
        NodeColumns dropped = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("alias_no", FieldRule.drop())), one(aliased), null);
        assertThat(dropped.key()).containsExactly("item_no");
        NodeColumns originalDropped = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("item_no", FieldRule.drop())), one(aliased), null);
        assertThat(originalDropped.key()).containsExactly("alias_no");
        NodeColumns merged = NodeColumns.merged(List.of(aliased, aliased));
        NodeColumns afterMerge = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("alias_no", FieldRule.drop())), one(merged), null);
        assertThat(afterMerge.key()).containsExactly("item_no");
    }

    @Test
    void aCommonLocatorAliasSurvivesConvergenceIntoASecondUnwind() {
        NodeColumns source = shared("o_id", "INT64 NOT NULL", "items", "ARRAY NULL", "tags", "ARRAY NULL");
        NodeColumns outer = NodeColumns.of(unwind("item_no", null), one(source), null);
        List<NodeColumns> branches = List.of("left_no", "right_no").stream().map(branchAlias -> {
            Map<String, FieldRule> rules = new LinkedHashMap<>();
            rules.put(branchAlias, FieldRule.computed("after.item_no"));
            rules.put("shared_no", FieldRule.computed("after.item_no"));
            rules.put("item_no", FieldRule.drop());
            return NodeColumns.of(new TransformBody.MapProjection(rules), one(outer), null);
        }).toList();
        NodeColumns inner = NodeColumns.of(new TransformBody.Unwind("tags", "tag_no", false, null, null),
                one(NodeColumns.merged(branches)), null);

        assertThat(publishedKey(inner)).containsExactly("o_id", "shared_no", "tag_no");
    }

    @Test
    void anUnwindKeyIgnoresAModifiedComputedExpressionInASubsequentMap() {
        NodeColumns expanded = NodeColumns.of(unwind("item_no", null), one(atTheSource()), null);
        Map<String, FieldRule> rules = new LinkedHashMap<>();
        rules.put("renamed_item_no", FieldRule.computed("after.item_no + 1"));
        rules.put("item_no", FieldRule.drop());
        NodeColumns mapped = NodeColumns.of(new TransformBody.MapProjection(rules), one(expanded), null);

        assertThat(mapped.key()).isEmpty();
    }

    @Test
    void aPureReadComputedExpressionWithMissingSourceEmitsNoOrigin() {
        NodeColumns projected = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("missing_alias", FieldRule.computed("after.absent"))), one(atTheSource()), null);

        assertThat(projected.origins()).doesNotContainKey("missing_alias");
    }

    @Test
    void aRenamePublishesTheUnwindLocatorOnlyWhenTheRenamesSourceIsAbsent() {
        NodeColumns expanded = NodeColumns.of(unwind("item_no", null), one(atTheSource()), null);
        NodeColumns overwritten = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("item_no", FieldRule.rename("o_region"))), one(expanded), null);
        assertThat(publishedKey(overwritten)).isEmpty();

        NodeColumns preserved = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("item_no", FieldRule.rename("absent"))), one(expanded), null);
        assertThat(publishedKey(preserved)).containsExactly("o_id", "item_no");
    }

    @Test
    void aBeforeImageReadDoesNotInheritSourceIdentity() {
        Map<String, FieldRule> rules = new LinkedHashMap<>();
        rules.put("order_id", FieldRule.computed("before.o_id"));
        rules.put("o_id", FieldRule.drop());
        NodeColumns projected = NodeColumns.of(new TransformBody.MapProjection(rules), one(atTheSource()), null);
        assertThat(projected.origins()).doesNotContainKey("order_id");
        assertThat(publishedKey(projected)).isEmpty();
        NodeColumns expanded = NodeColumns.of(unwind("item_no", null), one(atTheSource()), null);
        NodeColumns overwritten = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("item_no", FieldRule.computed("before.item_no"))), one(expanded), null);
        assertThat(overwritten.key()).isEmpty();
        assertThat(publishedKey(overwritten)).isEmpty();
        assertThat(publishedKey(NodeColumns.merged(List.of(overwritten, overwritten)))).isEmpty();
    }

    @Test
    void aParentKeyMovedByPureReadComputedExpressionReachesTheTarget() {
        Map<String, FieldRule> rules = new LinkedHashMap<>();
        rules.put("order_id", FieldRule.computed("after.o_id"));
        rules.put("o_id", FieldRule.drop());
        NodeColumns renamed = NodeColumns.of(new TransformBody.MapProjection(rules), one(atTheSource()), null);
        NodeColumns expanded = NodeColumns.of(unwind(null, "sku"), one(renamed), null);

        assertThat(publishedKey(expanded)).containsExactly("order_id", "sku");
        assertThat(publishedKey(renamed)).containsExactly("order_id");
    }

    @Test
    void aParentKeyRenamedBeforeExpansionReachesTheTarget() {
        NodeColumns renamed = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("order_id", FieldRule.rename("o_id"))), one(atTheSource()), null);
        NodeColumns expanded = NodeColumns.of(unwind(null, "sku"), one(renamed), null);

        assertThat(publishedKey(expanded)).containsExactly("order_id", "sku");
        assertThat(publishedKey(renamed)).containsExactly("order_id");
    }

    @Test
    void aPlainMapPreservesRenamedCompositeKeys() {
        TargetTable source = new TargetTable("orders", List.of(
                new TargetField("o_id", "bigint", true),
                new TargetField("o_region", "text", true),
                new TargetField("items", "json", false)));
        Map<String, FieldRule> rules = new LinkedHashMap<>();
        rules.put("order_id", FieldRule.rename("o_id"));
        rules.put("region", FieldRule.rename("o_region"));
        NodeColumns renamed = NodeColumns.of(new TransformBody.MapProjection(rules), one(atTheSource()), null);

        assertThat(keyOf(StoreBackedDagSource.publishedAs(source, renamed, atTheSource())))
                .containsExactly("order_id", "region");
    }

    @Test
    void aPlainMapDoesNotInheritIdentityForADroppedOrOverwrittenKey() {
        for (FieldRule rule : List.of(FieldRule.drop(), FieldRule.literal(0),
                FieldRule.computed("after.o_id + 1"), FieldRule.rename("o_region"))) {
            NodeColumns projected = NodeColumns.of(new TransformBody.MapProjection(Map.of("o_id", rule)),
                    one(atTheSource()), null);

            assertThat(publishedKey(projected)).as("key rule %s", rule).isEmpty();
        }
    }

    @Test
    void aPlainMapUsesTheLastAliasForSourceIdentity() {
        Map<String, FieldRule> rules = new LinkedHashMap<>();
        rules.put("first_id", FieldRule.rename("o_id"));
        rules.put("last_id", FieldRule.rename("o_id"));
        NodeColumns projected = NodeColumns.of(new TransformBody.MapProjection(rules), one(atTheSource()), null);

        assertThat(projected.columns()).containsKeys("first_id", "last_id").doesNotContainKey("o_id");
        assertThat(publishedKey(projected)).containsExactly("last_id");
    }

    @Test
    void aPlainMapKeepsUnchangedKeysIncludingAMissingRenameSource() {
        for (FieldRule rule : List.of(FieldRule.rename("o_id"), FieldRule.rename("absent"))) {
            NodeColumns projected = NodeColumns.of(new TransformBody.MapProjection(Map.of("o_id", rule)),
                    one(atTheSource()), null);

            assertThat(publishedKey(projected)).as("key rule %s", rule).containsExactly("o_id");
        }
    }

    @Test
    void aParentKeyRenamedAfterExpansionReachesTheTarget() {
        NodeColumns expanded = NodeColumns.of(unwind(null, "sku"), one(atTheSource()), null);
        NodeColumns renamed = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("order_id", FieldRule.rename("o_id"))), one(expanded), null);

        assertThat(publishedKey(renamed)).containsExactly("order_id", "sku");
    }

    @Test
    void aRenameWithNoSourcePreservesTheColumnThatPassesThrough() {
        NodeColumns projected = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("o_id", FieldRule.rename("absent"))), one(atTheSource()), null);

        assertThat(publishedKey(NodeColumns.of(unwind(null, "sku"), one(projected), null)))
                .containsExactly("o_id", "sku");
    }

    @Test
    void multipleAliasesUseTheSameLastNameAsTheExpansionPort() {
        Map<String, FieldRule> rules = new LinkedHashMap<>();
        rules.put("first_id", FieldRule.rename("o_id"));
        rules.put("last_id", FieldRule.rename("o_id"));
        NodeColumns renamed = NodeColumns.of(new TransformBody.MapProjection(rules),
                one(atTheSource()), null);

        assertThat(publishedKey(NodeColumns.of(unwind(null, "sku"), one(renamed), null)))
                .containsExactly("last_id", "sku");
    }

    @Test
    void successiveRenamesKeepTheParentIdentityThroughAFilter() {
        NodeColumns first = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("order_id", FieldRule.rename("o_id"))), one(atTheSource()), null);
        NodeColumns kept = NodeColumns.of(new TransformBody.Filter("true"), one(first), null);
        NodeColumns second = NodeColumns.of(new TransformBody.MapProjection(
                Map.of("parent_id", FieldRule.rename("order_id"))), one(kept), null);

        assertThat(publishedKey(NodeColumns.of(unwind("item_no", null), one(second), null)))
                .containsExactly("parent_id", "item_no");
    }

    /**
     * Declaring both is not a conflict and not two key columns: the element's own field is the
     * identity, the ordinal is an ordinary column beside it. Keying on the ordinal too would undo
     * the reason an author reaches for a stable field - insert an element ahead of another and
     * every later row's key moves.
     */
    @Test
    @DisplayName("declaring both keys on the element's field, and the ordinal is an ordinary column")
    void theOrdinalIsNotPartOfTheKeyWhenTheElementCarriesOne() {
        NodeColumns produced = NodeColumns.of(unwind("item_no", "sku"), one(atTheSource()), null);

        assertThat(produced.columns()).containsKeys("item_no", "sku");
        assertThat(publishedKey(produced)).containsExactly("o_id", "sku");
    }

    /**
     * A declaration naming neither is refused where it is written, so nothing here has to cope with
     * it - but inventing a key for one would turn a refusal into a pipeline that runs and collapses,
     * which is the failure this whole rule exists to remove.
     */
    @Test
    @DisplayName("an expansion naming no element locator adds nothing to the key")
    void namingNoLocatorAddsNothing() {
        NodeColumns produced = NodeColumns.of(unwind(null, null), one(atTheSource()), null);

        assertThat(publishedKey(produced)).containsExactly("o_id");
    }

    /**
     * The reverse half, and the more important one. Every kind that does not expand adds nothing, so
     * the published key is what it has always been - whatever of the table's own key still travels.
     */
    @Test
    @DisplayName("a kind that expands nothing publishes the key it always did")
    void theKindsThatExpandNothingKeyExactlyAsBefore() {
        assertThat(publishedKey(NodeColumns.of(
                new TransformBody.Filter("after.o_id > 1"), one(atTheSource()), null)))
                .containsExactly("o_id");
        assertThat(publishedKey(NodeColumns.of(
                new TransformBody.Union(), one(atTheSource()), null)))
                .containsExactly("o_id");
        assertThat(publishedKey(NodeColumns.of(
                new TransformBody.MapProjection(Map.of("region", FieldRule.rename("o_region"))),
                one(atTheSource()), null)))
                .containsExactly("o_id");
        // A projection that drops the key column publishes rows with nothing to match on, which is
        // reported at the sink against the table being written rather than invented back here.
        assertThat(publishedKey(NodeColumns.of(
                new TransformBody.MapProjection(Map.of("o_id", FieldRule.drop())),
                one(atTheSource()), null)))
                .isEmpty();
    }

    @Test
    void aDroppedLocatorLeavesThePublishedIdentityUnresolved() {
        NodeColumns expanded = NodeColumns.of(unwind("item_no", null), one(atTheSource()), null);

        NodeColumns projected = NodeColumns.of(
                new TransformBody.MapProjection(Map.of("item_no", FieldRule.drop())),
                one(expanded), null);

        assertThat(projected.columns()).doesNotContainKey("item_no");
        assertThat(projected.key()).isEmpty();
        assertThat(publishedKey(projected)).isEmpty();

        NodeColumns reused = NodeColumns.of(
                new TransformBody.MapProjection(Map.of("item_no", FieldRule.literal(0))),
                one(projected), null);
        assertThat(reused.columns()).containsKey("item_no");
        assertThat(publishedKey(reused)).isEmpty();
    }

    @Test
    void aCompositeParentKeyStillNeedsTheUnwindLocator() {
        TargetTable source = new TargetTable("orders", List.of(
                new TargetField("o_id", "bigint", true),
                new TargetField("o_region", "text", true),
                new TargetField("items", "json", false)));
        NodeColumns upstream = atTheSource();
        NodeColumns expanded = NodeColumns.of(unwind("item_no", null), one(upstream), null);

        for (FieldRule rule : List.of(FieldRule.drop(), FieldRule.literal(0),
                FieldRule.computed("after.o_id + 1"), FieldRule.rename("items"))) {
            NodeColumns projected = NodeColumns.of(new TransformBody.MapProjection(Map.of("item_no", rule)),
                    one(expanded), null);
            assertThat(keyOf(StoreBackedDagSource.publishedAs(source, projected, upstream)))
                    .as("locator rule %s", rule).isEmpty();
        }

        NodeColumns renamed = NodeColumns.of(new TransformBody.MapProjection(Map.of("line_no", FieldRule.rename("item_no"))),
                one(expanded), null);
        assertThat(keyOf(StoreBackedDagSource.publishedAs(source, renamed, upstream)))
                .containsExactly("o_id", "o_region", "line_no");
    }

    /** A projection that keeps it keeps it: the pass-through half of the case above. */
    @Test
    @DisplayName("a projection downstream of an expansion carries the expansion's key on")
    void aProjectionCarriesTheKeyOn() {
        NodeColumns expanded = NodeColumns.of(unwind("item_no", null), one(atTheSource()), null);

        NodeColumns projected = NodeColumns.of(
                new TransformBody.MapProjection(Map.of("o_region", FieldRule.drop())),
                one(expanded), null);

        assertThat(publishedKey(projected)).containsExactly("o_id", "item_no");
    }

    /**
     * Two expansions in a row identify a row by both of their locators. The second does not fall
     * back to the table's own key, which would be the parent's alone and would collapse every row
     * the first one produced.
     */
    @Test
    @DisplayName("a second expansion keys on both locators, not on the table's key alone")
    void aSecondExpansionInheritsTheFirstsKey() {
        NodeColumns first = NodeColumns.of(unwind("item_no", null), one(atTheSource()), null);

        NodeColumns second = NodeColumns.of(
                new TransformBody.Unwind("items", "tag_no", false, null, null), one(first), null);

        assertThat(publishedKey(second)).containsExactly("o_id", "item_no", "tag_no");
    }

    /**
     * A rename is not a loss. The column is the same column under another name, and forgetting that
     * leaves the rows an expansion made distinct keyed on the parent alone again - the collapse this
     * rule exists to remove, arriving through a rule that only renamed something.
     */
    @Test
    @DisplayName("a projection that renames the expansion's column keys on the new name")
    void aRenamedColumnIsFollowedIntoTheKey() {
        NodeColumns expanded = NodeColumns.of(unwind("item_no", null), one(atTheSource()), null);

        NodeColumns projected = NodeColumns.of(
                new TransformBody.MapProjection(Map.of("line_no", FieldRule.rename("item_no"))),
                one(expanded), null);

        assertThat(projected.columns()).containsKey("line_no").doesNotContainKey("item_no");
        assertThat(publishedKey(projected)).containsExactly("o_id", "line_no");
    }

    /**
     * A merge forwards each input's rows as they arrive rather than reshaping them, so an added key
     * column is a claim about every row leaving the node only where every input makes it. One branch
     * that expanded a list and one that did not produce rows told apart by different things, and
     * keying on either branch's answer describes the other branch's rows wrongly.
     */
    @Test
    @DisplayName("a merge keeps an added key column only where every input adds the same one")
    void aMergeCarriesOnlyTheKeyItsInputsAgreeOn() {
        NodeColumns expanded = NodeColumns.of(unwind("item_no", null), one(atTheSource()), null);

        Map<String, NodeColumns> disagreeing = new LinkedHashMap<>();
        disagreeing.put("a", expanded);
        disagreeing.put("b", atTheSource());
        assertThat(publishedKey(NodeColumns.of(new TransformBody.Union(), disagreeing, null)))
                .containsExactly("o_id");

        Map<String, NodeColumns> agreeing = new LinkedHashMap<>();
        agreeing.put("a", expanded);
        agreeing.put("b", expanded);
        assertThat(publishedKey(NodeColumns.of(new TransformBody.Union(), agreeing, null)))
                .containsExactly("o_id", "item_no");
    }

    /**
     * The reverse half stated as the invariant rather than case by case: an expansion is the only
     * kind that adds anything, so every other kind leaves the published rule exactly what it was.
     * A join is not built here - its answer comes from a compiled query rather than from what
     * reaches it, and its arm builds its columns the same way the two below do.
     */
    @Test
    @DisplayName("no kind but an expansion adds anything to the key")
    void onlyAnExpansionAddsToTheKey() {
        assertThat(NodeColumns.of(new TransformBody.Filter("true"), one(atTheSource()), null).key())
                .isEmpty();
        assertThat(NodeColumns.of(new TransformBody.Union(), one(atTheSource()), null).key())
                .isEmpty();
        assertThat(NodeColumns.of(
                new TransformBody.MapProjection(Map.of("region", FieldRule.rename("o_region"))),
                one(atTheSource()), null).key()).isEmpty();
        assertThat(NodeColumns.of(new TransformBody.Js("emit(record)"), one(atTheSource()), null)
                .key()).isEmpty();
        assertThat(NodeColumns.of(
                new TransformBody.Nest(null, null,
                        new NestRoot("orders", List.of("o_id"), null, null, null)),
                Map.of("orders", atTheSource()), null).key()).isEmpty();
    }

    /** An unknown upstream is still unknown, and an unknown never reaches the published rule. */
    @Test
    @DisplayName("an expansion over a node nobody can describe stays undescribed")
    void anExpansionOverAnUnknownStaysUnknown() {
        NodeColumns dark = NodeColumns.unknown("js: nobody can say");

        assertThat(NodeColumns.of(unwind("item_no", "sku"), one(dark), null)).isEqualTo(dark);
    }
}
