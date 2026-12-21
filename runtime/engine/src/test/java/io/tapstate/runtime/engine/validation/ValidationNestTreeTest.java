package io.tapstate.runtime.engine.validation;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.*;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.ValidationRowCursor;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static io.tapstate.core.validation.ValidationRootCheck.*;
import static org.assertj.core.api.Assertions.*;

class ValidationNestTreeTest {
    private static final ValidationValues.Limits ROW = new ValidationValues.Limits(256 * 1024, 2000, 24);
    private static final Clock CLOCK = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
    private static final ValidationObservation ROOT = new ValidationObservation(new ValidationRunIdentity(
            new ValidationOwner("cluster", "pipeline", "node", "boot", 1, 1, 0), "task", "run", ValidationMode.FULL, "spec", 1, "rules"),
            new ValidationRoot("mapping", "output", key(102), List.of()), 1);
    private static final ValidationKeyBinding ID = keys("id");

    @Test void rootReaderTraversesObjectArrayObjectAndSiblingWithActualUnorderedTarget() {
        var fixture = new Fixture(); var result = fixture.read(List.of(target(false, false)));
        assertThat(result.observedAgreement()).isTrue();
        assertThat(fixture.opened).containsExactly("root", "customer", "items", "product", "product", "shipping", "target");
        assertThat(fixture.cursors).allSatisfy(cursor -> {
            assertThat(cursor.closed).isTrue(); assertThat(cursor.borrowed).isEqualTo(cursor.released);
        });
        assertThat(result.reads()).hasSize(7);
    }

    @Test void wrongNestedValueAndIndependentSiblingRemainAtTheirOriginalRootAndAncestor() {
        var fixture = new Fixture(); var result = fixture.read(List.of(target(true, false)));
        assertThat(result.counts()).containsEntry(Kind.TARGET_VALUE, 2L);
        assertThat(result.findings().keySet()).anySatisfy(finding -> {
            assertThat(finding.location().scope().rootKey()).isEqualTo(key(102));
            assertThat(finding.location().scope().ancestors()).containsExactly(new ValidationRoot.Ancestor(List.of("customer", "items"), key(11)));
            assertThat(finding.location().fieldPath()).containsExactly("product", "name");
        }).anySatisfy(finding -> {
            assertThat(finding.location().scope().ancestors()).isEmpty();
            assertThat(finding.location().fieldPath()).containsExactly("shipping", "label");
        });
    }

    @Test void wholeUnknownChildRetainsDefinedLiteralAndSourceProblemEvenWithoutUniqueTargetRoot() {
        var fixture = new Fixture(); fixture.partialProduct = true;
        var result = fixture.read(List.of(target(false, true)));
        assertThat(result.counts()).containsEntry(Kind.SOURCE_FIELD_INVALID, 1L).containsEntry(Kind.TARGET_VALUE, 1L);
        assertThat(result.findings().keySet()).anySatisfy(finding -> {
            assertThat(finding.kind()).isEqualTo(Kind.TARGET_VALUE);
            assertThat(finding.location().fieldPath()).containsExactly("product", "known");
            assertThat(finding.location().scope().ancestors()).containsExactly(new ValidationRoot.Ancestor(List.of("customer", "items"), key(11)));
        });
        assertThat(result.notCompared()).isNotEmpty();
        for (var targets : List.of(List.<Map<String, Object>>of(), List.of(target(false, true), target(false, true)))) {
            var other = new Fixture(); other.partialProduct = true;
            var withoutUniqueTarget = other.read(targets);
            assertThat(withoutUniqueTarget.counts()).containsEntry(Kind.SOURCE_FIELD_INVALID, 1L);
            assertThat(withoutUniqueTarget.observedAgreement()).isFalse();
        }
    }

    @Test void invalidArrayIdentityIsARootProblemAndDoesNotHideSiblingDifferences() {
        var fixture = new Fixture();
        fixture.data.put("items", List.of(Map.of("customer_id", 9, "product_id", 501, "amount", 5)));
        var result = fixture.read(List.of(target(true, false)));
        assertThat(result.counts()).containsKey(Kind.SOURCE_FIELD_MISSING);
        assertThat(result.findings().keySet()).anySatisfy(finding -> {
            assertThat(finding.kind()).isEqualTo(Kind.TARGET_VALUE);
            assertThat(finding.location().fieldPath()).containsExactly("shipping", "label");
        });
        assertThat(fixture.opened).doesNotContain("product");
    }

    @Test void nullReferenceOmitsTheObjectAndMissingReferenceStaysASourceProblem() {
        var fixture = new Fixture(); var raw = new HashMap<>(order()); raw.put("customer_id", null);
        fixture.data.put("root", List.of(raw)); var target = new HashMap<>(target(false, false)); target.put("customer_id", null); target.remove("customer");
        assertThat(fixture.read(List.of(target)).observedAgreement()).isTrue();
        assertThat(fixture.opened).doesNotContain("customer", "items", "product");
        var missing = new Fixture(); raw = new HashMap<>(order()); raw.remove("customer_id"); missing.data.put("root", List.of(raw));
        assertThat(missing.read(List.of(target)).counts()).containsKey(Kind.SOURCE_FIELD_MISSING);
        assertThat(missing.opened).doesNotContain("customer", "items", "product");
    }

    @Test void parentConflictAndReadFailureCannotTurnIntoAnEmptySuccessfulTree() {
        var conflict = new Fixture(); var raw = new HashMap<>(order()); raw.put("customer", Map.of("legacy", 1)); conflict.data.put("root", List.of(raw));
        var result = conflict.read(List.of(target(true, false)));
        assertThat(result.counts()).containsKey(Kind.SOURCE_FIELD_CONFLICT);
        assertThat(conflict.opened).doesNotContain("customer", "items", "product");
        var failed = new Fixture(); failed.failProduct = true;
        assertThatThrownBy(() -> failed.read(List.of(target(false, false)))).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(ValidationError.READ_FAILED));
        assertThat(failed.opened).doesNotContain("target");
        assertThat(failed.cursors).allSatisfy(cursor -> assertThat(cursor.closed).isTrue());
    }

    @Test void excludedArrayRowsDoNotRequireTheirUnusedElementIdentity() {
        var fixture = new Fixture(); fixture.excludeItems = true; fixture.sourceElement = "unused-element";
        var target = new HashMap<>(target(false, false));
        target.put("customer", Map.of("id", 9, "name", "Ada", "items", List.of()));
        var result = fixture.read(List.of(target));
        assertThat(result.observedAgreement()).isTrue();
        assertThat(fixture.opened).doesNotContain("product");
    }

    @Test void duplicateTargetRootsStillReserveTheirProjectedRowsBeforeRetention() {
        var fixture = new Fixture(); fixture.noChildren = true; fixture.bytes = 512 * 1024; fixture.wideTarget = true;
        assertThatThrownBy(() -> fixture.read(List.of(order(), order()))).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.args()).containsEntry("limit", "nestTree.bytes"));
        assertThat(fixture.opened).containsExactly("root", "target");
        assertThat(fixture.cursors).allSatisfy(cursor -> assertThat(cursor.closed).isTrue());
    }

    @Test void childRuleEvidenceCannotMaskAnotherAncestorOrSiblingObject() {
        var fixture = new Fixture(); fixture.foreignEvidence = true;
        assertThatThrownBy(() -> fixture.read(List.of(target(true, false)))).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.args()).containsEntry("field", "nestTree.ruleEvidenceScope"));
        assertThat(fixture.opened).doesNotContain("target");
    }

    @Test void arrayMemberProjectionKeepsDefinedLiteralAndRebindsItsUnknownScope() {
        var fixture = new Fixture(); fixture.partialItem = true;
        var target = new HashMap<>(target(false, false));
        var item = new HashMap<>(item(11)); item.put("known", 8);
        target.put("customer", Map.of("id", 9, "name", "Ada", "items", List.of(item,
                Map.of("id", 12, "customer_id", 9, "product_id", 502, "amount", 6, "product", Map.of("id", 502, "name", "P2")))));
        var result = fixture.read(List.of(target));
        assertThat(result.counts()).containsEntry(Kind.SOURCE_FIELD_INVALID, 1L).containsEntry(Kind.TARGET_VALUE, 1L);
        assertThat(result.findings().keySet()).anySatisfy(finding -> {
            assertThat(finding.kind()).isEqualTo(Kind.TARGET_VALUE);
            assertThat(finding.location().fieldPath()).containsExactly("known");
            assertThat(finding.location().scope().ancestors()).containsExactly(new ValidationRoot.Ancestor(List.of("customer", "items"), key(11)));
        });
    }

    @Test void targetTraversalAlsoConsumesTheSameRootRowBudget() {
        var fixture = new Fixture(); fixture.rowLimit = 8;
        assertThatThrownBy(() -> fixture.read(List.of(target(false, false)))).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.args()).containsEntry("limit", "nestTree.rows"));
    }

    @Test void malformedTargetElementsStillConsumeRootRowsAndValidElementsAreChargedOnce() {
        var fixture = new Fixture(); fixture.rootArrayOnly = true; fixture.rowLimit = 3; fixture.data.put("items", List.of());
        var target = new HashMap<>(order()); target.put("items", List.of(Map.of("amount", 1), Map.of("amount", 2), Map.of("amount", 3), Map.of("amount", 4)));
        assertThatThrownBy(() -> fixture.read(List.of(target))).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.args()).containsEntry("limit", "nestTree.rows"));
        var exact = new Fixture(); exact.rowLimit = 14;
        assertThat(exact.read(List.of(target(false, false))).observedAgreement()).isTrue();
        var shortByOne = new Fixture(); shortByOne.rowLimit = 13;
        assertThatThrownBy(() -> shortByOne.read(List.of(target(false, false)))).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.args()).containsEntry("limit", "nestTree.rows"));
    }

    @Test void completeRootQueryBudgetIncludesSourceAndTargetWithoutOpeningBeyondTheLimit() {
        var fixture = new Fixture(); fixture.queryLimit = 6;
        assertThatThrownBy(() -> fixture.read(List.of(target(false, false)))).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.args()).containsEntry("limit", "nestTree.queries"));
        assertThat(fixture.opened).hasSize(6).doesNotContain("target");
    }

    @Test void fullFlatContributesOneRowAndKeepsConflictsLocal() {
        var fixture = new Fixture();
        fixture.flat = true;
        var child = Map.<String, Object>of("ship_key", 77, "order_id", 102, "zip", "02101");
        fixture.data.put("shipping", List.of(child));
        var flattened = new HashMap<>(order());
        flattened.putAll(child);
        assertThat(fixture.read(List.of(flattened)).observedAgreement()).isTrue();

        var collision = new HashMap<>(child);
        collision.put("label", "child label");
        fixture.data.put("shipping", List.of(collision));
        flattened.put("zip", "wrong");
        var result = fixture.read(List.of(flattened));
        assertThat(result.counts()).containsEntry(Kind.SOURCE_FIELD_CONFLICT, 1L).containsEntry(Kind.TARGET_VALUE, 1L);
        assertThat(result.findings().keySet()).anySatisfy(finding -> {
            assertThat(finding.kind()).isEqualTo(Kind.SOURCE_FIELD_CONFLICT);
            assertThat(finding.location().fieldPath()).containsExactly("label");
        });
        assertThat(result.notCompared()).anySatisfy(skipped -> assertThat(skipped.location().fieldPath()).containsExactly("label"));

        fixture.data.put("shipping", List.of(child, Map.of("ship_key", 78, "order_id", 102, "zip", "02102")));
        result = fixture.read(List.of(flattened));
        assertThat(result.counts()).containsOnlyKeys(Kind.SOURCE_CARDINALITY);
        assertThat(result.findings().keySet()).singleElement().satisfies(finding ->
                assertThat(finding.multiplicity()).contains(new Multiplicity(2, true)));

        fixture.data.put("shipping", List.of());
        assertThat(fixture.read(List.of(order())).observedAgreement()).isTrue();
    }

    @Test void flatLiftsAnArrayWithMemberIdentityAndKeepsFieldConflictsLocal() {
        var fixture = new Fixture();
        fixture.flat = true;
        fixture.flatChildren = true;
        var shipment = Map.<String, Object>of("ship_key", 77, "order_id", 102, "zip", "02101");
        var first = Map.<String, Object>of("id", 501, "ship_ref", 77, "weight", 2);
        var second = Map.<String, Object>of("id", 502, "ship_ref", 77, "weight", 4);
        fixture.data.put("shipping", List.of(shipment));
        fixture.data.put("product", List.of(first, second));
        var target = new HashMap<>(order());
        target.putAll(shipment);
        target.put("packages", List.of(second, first));
        assertThat(fixture.read(List.of(target)).observedAgreement()).isTrue();

        target.put("packages", List.of(second, Map.of("id", 501, "ship_ref", 77, "weight", 3)));
        var mismatch = fixture.read(List.of(target));
        assertThat(mismatch.findings().keySet()).singleElement().satisfies(finding -> {
            assertThat(finding.kind()).isEqualTo(Kind.TARGET_VALUE);
            assertThat(finding.location().scope().ancestors()).containsExactly(new ValidationRoot.Ancestor(List.of("packages"), key(501)));
            assertThat(finding.location().fieldPath()).containsExactly("weight");
        });

        var parent = new HashMap<>(order());
        parent.put("packages", Map.of("legacy", true));
        fixture.data.put("root", List.of(parent));
        target.put("zip", "wrong");
        var conflict = fixture.read(List.of(target));
        assertThat(conflict.counts()).containsOnlyKeys(Kind.SOURCE_FIELD_CONFLICT, Kind.TARGET_VALUE);
        assertThat(conflict.findings().keySet()).anySatisfy(finding -> {
            assertThat(finding.kind()).isEqualTo(Kind.TARGET_VALUE);
            assertThat(finding.location().fieldPath()).containsExactly("zip");
        });
    }

    @Test void flatOmitsANullObjectReferenceWithoutClaimingTheParentField() {
        var fixture = new Fixture();
        fixture.flat = true;
        fixture.flatOptionalObject = true;
        var parent = new HashMap<>(order());
        parent.put("profile", Map.of("name", "parent"));
        fixture.data.put("root", List.of(parent));
        var shipment = new HashMap<String, Object>(Map.of("ship_key", 77, "order_id", 102, "zip", "02101"));
        shipment.put("profile_ref", null);
        fixture.data.put("shipping", List.of(shipment));
        var target = new HashMap<>(parent);
        target.putAll(shipment);
        assertThat(fixture.read(List.of(target)).counts()).isEmpty();
        assertThat(fixture.opened).doesNotContain("product");
    }

    @Test void childPredicateUsesTheMemberIdentityAndReportsAMissingInputAtThatMember() {
        var fixture = new Fixture(); fixture.rootArrayOnly = true;
        fixture.data.put("items", List.of(rootItem(11), rootItem(12)));
        fixture.predicate = "after.items.exists(e, e.amount >= 6)";
        assertThat(fixture.participates()).isTrue();
        var absent = new HashMap<>(rootItem(11)); absent.remove("amount");
        fixture = new Fixture(); fixture.rootArrayOnly = true; fixture.data.put("items", List.of(absent));
        fixture.predicate = "after.items.exists(e, e.amount >= 6)";
        var result = fixture.read(List.of(order()));
        assertThat(result.counts()).containsEntry(Kind.SOURCE_FIELD_MISSING, 1L);
        assertThat(result.findings().keySet()).anySatisfy(finding -> {
            assertThat(finding.kind()).isEqualTo(Kind.SOURCE_FIELD_MISSING);
            assertThat(finding.location().scope().ancestors()).containsExactly(new ValidationRoot.Ancestor(List.of("items"), key(11)));
            assertThat(finding.location().fieldPath()).containsExactly("amount");
        });
        assertThat(result.notCompared()).isNotEmpty();
        assertThat(result.observedAgreement()).isFalse();
    }

    @Test void countParticipationCannotTurnMissingPredicateInputIntoAnExcludedRoot() {
        var included = new Fixture(); included.predicate = "after.customer.name == 'Ada'";
        assertThat(included.participates()).isTrue();
        var excluded = new Fixture(); excluded.predicate = "after.shipping.label == 'other'";
        assertThat(excluded.participates()).isFalse();
        var missing = new Fixture(); missing.predicate = "after.customer.unknown == 'Ada'";
        assertThatThrownBy(missing::participates).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(ValidationError.READ_FAILED));
        assertThat(missing.cursors).allSatisfy(cursor -> {
            assertThat(cursor.closed).isTrue(); assertThat(cursor.borrowed).isEqualTo(cursor.released);
        });
    }

    @Test void objectFiltersRetainMissingReferencesAndDistinguishAbsentFieldsFromFalse() {
        var fixture = new Fixture();
        fixture.predicate = "after.customer.tier == 'gold'";
        fixture.data.put("customer", List.of());
        var missing = fixture.read(List.of());
        assertThat(missing.counts()).containsOnlyKeys(Kind.SOURCE_REFERENCE_MISSING);
        assertThat(missing.notCompared()).isNotEmpty();

        fixture.data.put("customer", List.of(Map.of("id", 9)));
        var absent = fixture.read(List.of());
        assertThat(absent.counts()).containsOnlyKeys(Kind.SOURCE_FIELD_MISSING);
        assertThat(absent.findings().keySet()).singleElement().satisfies(finding ->
                assertThat(finding.location().fieldPath()).containsExactly("customer", "tier"));
        assertThatThrownBy(fixture::participates).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(ValidationError.READ_FAILED));
        fixture.predicate = "has(after.customer.tier)";
        assertThat(fixture.participates()).isFalse();
    }

    @Test void aGatherExpandedByOrdinalCountsCompleteMembersOnly() {
        var fixture = new Fixture();
        fixture.singleGather = true;
        fixture.data.put("items", List.of(rootItem(12), rootItem(11), item(13)));
        assertThat(fixture.expanded()).isEqualTo(2);
        assertThat(fixture.opened).containsExactly("items");
        fixture.data.put("items", List.of());
        assertThat(fixture.expanded()).isZero();
        fixture.data.put("items", List.of(rootItem(11), rootItem(11)));
        assertThatThrownBy(fixture::expanded).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ValidationError.READ_FAILED));
        fixture.sourceElement = "absent";
        fixture.data.put("items", List.of(rootItem(12)));
        assertThatThrownBy(fixture::expanded).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ValidationError.READ_FAILED));
        fixture.cursors.forEach(cursor -> {
            assertThat(cursor.closed).isTrue();
            assertThat(cursor.borrowed).isEqualTo(cursor.released);
        });
    }

    @Test void anExpansionCannotCountPastTheMemberBudgetOrOpenAfterCancellation() {
        var fixture = new Fixture();
        fixture.singleGather = true;
        fixture.rowLimit = 2;
        fixture.data.put("items", List.of(rootItem(11), rootItem(12)));
        var stopped = new TapstateException(ValidationError.READ_CANCELLED, Map.of("table", "items"), null);
        var tree = fixture.tree();
        assertThatThrownBy(() -> tree.countExpandedMembers(ROOT, "root-source", row(order()), CLOCK,
                () -> { throw stopped; }, fixture.rule("root"), "seq")).isSameAs(stopped);
        assertThat(fixture.opened).isEmpty();
        assertThatThrownBy(fixture::expanded).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ValidationError.VALUE_LIMIT_EXCEEDED));
        assertThat(fixture.cursors).isNotEmpty().allSatisfy(cursor -> {
            assertThat(cursor.closed).isTrue();
            assertThat(cursor.borrowed).isEqualTo(cursor.released);
        });
    }

    @Test void arraySizeCannotChooseAWinnerForDuplicateSourceMemberKeys() {
        var fixture = new Fixture(); fixture.rootArrayOnly = true;
        fixture.data.put("items", List.of(rootItem(11), rootItem(11)));
        fixture.predicate = "size(after.items) == 1";
        var result = fixture.read(List.of(order()));
        assertThat(result.counts()).containsEntry(Kind.SOURCE_DUPLICATE, 1L);
        assertThat(result.notCompared()).isNotEmpty();
        assertThat(result.observedAgreement()).isFalse();
        var empty = new Fixture(); empty.rootArrayOnly = true; empty.data.put("items", List.of());
        empty.predicate = "size(after.items) == 0";
        assertThat(empty.participates()).isTrue();
    }

    @Test void orderedDuplicateRootsDoNotOpenChildLookupsOrChooseAContentWinner() {
        var fixture = new Fixture();
        try (var merge = new ValidationOrderedMerge(
                new ValidationOrderedGroups("source", fixture.cursor("root", List.of(order(), order())),
                        row -> new ValidationOrderedGroups.Key(key(102), identity("root", 102)), ROW.bytes(), CLOCK),
                new ValidationOrderedGroups("target", fixture.cursor("target", List.of(target(false, false))),
                        row -> new ValidationOrderedGroups.Key(key(102), identity("target", 102)), ROW.bytes(), CLOCK));
             var pair = merge.next().orElseThrow()) {
            var result = fixture.tree().readOrdered(ROOT, pair, ValidationMethod.FULL_COLUMN, CLOCK, () -> {}, fixture.rule("root"),
                    raw -> new ValidationRootReader.Target(raw, identity("target", 102)));
            assertThat(result.counts()).containsOnlyKeys(Kind.SOURCE_DUPLICATE);
            assertThat(fixture.opened).containsExactly("root", "target");
        }
        assertThat(fixture.cursors).allSatisfy(cursor -> {
            assertThat(cursor.closed).isTrue(); assertThat(cursor.borrowed).isEqualTo(cursor.released);
        });
    }

    @Test void flatKeyChecksDistinguishWrongMissingAndInvalidTargetIdentityWithoutComparingValues() {
        for (Object actual : List.of(78, "wrong-domain", "absent")) {
            var fixture = new Fixture(); fixture.flat = true; fixture.flatKeys = true;
            var shipment = Map.<String, Object>of("ship_key", 77, "order_id", 102, "zip", "02101");
            fixture.data.put("shipping", List.of(shipment));
            var target = new HashMap<>(order()); target.putAll(shipment); target.put("zip", "unrelated-value");
            if (actual.equals("absent")) target.remove("ship_key"); else target.put("ship_key", actual);
            try (var merge = new ValidationOrderedMerge(
                    new ValidationOrderedGroups("source", fixture.cursor("root", List.of(order())),
                            row -> new ValidationOrderedGroups.Key(key(102), identity("root", 102)), ROW.bytes(), CLOCK),
                    new ValidationOrderedGroups("target", fixture.cursor("target", List.of(target)),
                            row -> new ValidationOrderedGroups.Key(key(102), identity("target", 102)), ROW.bytes(), CLOCK));
                 var pair = merge.next().orElseThrow()) {
                var result = fixture.tree().readOrdered(ROOT, pair, ValidationMethod.UNIQUE_KEY, CLOCK, () -> {}, fixture.rule("root"),
                        raw -> new ValidationRootReader.Target(raw, identity("target", 102)));
                var expected = actual.equals("absent") ? Kind.TARGET_MISSING : actual instanceof Number ? Kind.TARGET_IDENTITY : Kind.TARGET_KEY_INVALID;
                assertThat(result.counts()).containsOnlyKeys(expected);
                assertThat(result.findings().keySet()).singleElement().satisfies(finding ->
                        assertThat(finding.location().fieldPath()).containsExactly("ship_key"));
            }
        }
    }

    @Test void aSplitRootRetainsFlatKeysFromEitherStage() {
        for (boolean first : List.of(true, false)) {
            var fixture = new Fixture();
            fixture.flat = true;
            fixture.flatKeys = true;
            fixture.flatStage = first ? 1 : 2;
            fixture.data.put("items", List.of());
            var shipment = Map.<String, Object>of("ship_key", 77, "order_id", 102, "zip", "02101");
            fixture.data.put("shipping", List.of(shipment));
            var target = new HashMap<>(order());
            target.putAll(shipment);
            target.put("items", List.of());
            target.put("zip", "unrelated");
            for (int actual : List.of(77, 78)) {
                target.put("ship_key", actual);
                try (var merge = new ValidationOrderedMerge(
                        new ValidationOrderedGroups("source", fixture.cursor("root", List.of(order())),
                                row -> new ValidationOrderedGroups.Key(key(102), identity("root", 102)), ROW.bytes(), CLOCK),
                        new ValidationOrderedGroups("target", fixture.cursor("target", List.of(target)),
                                row -> new ValidationOrderedGroups.Key(key(102), identity("target", 102)), ROW.bytes(), CLOCK));
                     var pair = merge.next().orElseThrow()) {
                    var result = fixture.tree().readOrdered(ROOT, pair, ValidationMethod.UNIQUE_KEY, CLOCK, () -> {}, fixture.rule("root"),
                            raw -> new ValidationRootReader.Target(raw, identity("target", 102)));
                    if (actual == 77) assertThat(result.observedAgreement()).isTrue();
                    else assertThat(result.counts()).containsOnlyKeys(Kind.TARGET_IDENTITY);
                }
            }
        }
    }

    @Test void orderedRootOperandsNameTheLastFilter() {
        var f = new Fixture();
        f.noChildren = true;
        f.predicate = "after.id == 102";
        var target = new HashMap<>(order());
        target.put("label", "wrong");
        try (var merge = new ValidationOrderedMerge(
                new ValidationOrderedGroups("source", f.cursor("root", List.of(order())),
                        row -> new ValidationOrderedGroups.Key(key(102), identity("root", 102)), ROW.bytes(), CLOCK),
                new ValidationOrderedGroups("target", f.cursor("target", List.of(target)),
                        row -> new ValidationOrderedGroups.Key(key(102), identity("target", 102)), ROW.bytes(), CLOCK));
             var pair = merge.next().orElseThrow()) {
            var result = f.tree().readOrdered(ROOT, pair, ValidationMethod.FULL_COLUMN, CLOCK, () -> {}, f.rule("root"),
                    raw -> new ValidationRootReader.Target(raw, identity("target", 102)));
            assertThat(result.operands()).singleElement().satisfies(operand -> {
                assertThat(operand.finding().location().fieldPath()).containsExactly("label");
                assertThat(operand.ruleStepId()).isEqualTo("eligible");
            });
        }
    }

    @Test void uncertainRollupParticipationBlocksTheTotalAndPreservesOtherComparisons() {
        var f = new Fixture();
        f.data.put("items", List.of(rootItem(11), rootItem(12)));
        var items = new Embed("items", Map.of("customer_id", "id"), EmbedAs.ROLLUP, null, List.of("id"), null,
                true, true, List.of(), Map.of("n", RollupField.of(RollupFunction.COUNT, true, null, null, null)));
        var plan = ValidationNestRelations.compileFull("tree", new NestRoot("root", List.of("id"), null, null, List.of(items)),
                f.data.keySet(), Map.of(), new ValidationNestRelations.Limits(16, 8, 1024 * 1024));
        var bindings = new LinkedHashMap<List<String>, ValidationNestTree.Binding>();
        f.bind(plan.children(), bindings);
        var path = plan.children().getFirst().treePath();
        var original = bindings.get(path);
        var cause = new Finding(Kind.SOURCE_FIELD_MISSING, new Location(ROOT.root(), List.of("eligible")));
        bindings.put(path, new ValidationNestTree.Binding(original.lookup(), original.queries(), (context, raw) -> {
            var row = original.rule().apply(context, raw);
            if (raw.fields().get("id").equals(11)) return row;
            return new ValidationNestTree.Row(new ValidationRootReader.Source(new ValidationRelationReader.Evaluation(
                    ValidationRelationRows.Disposition.INDETERMINATE, row.projection().row(), row.source().row().physical()),
                    List.of(cause)), row.projection());
        }, Optional.empty()));
        var type = io.tapstate.core.dsl.aggregate.ValueType.INT64;
        var spec = new io.tapstate.core.dsl.aggregate.RollupSpec("n", RollupFunction.COUNT, null, List.of(), null,
                type, type, null, null, Set.of());
        var tree = ValidationNestTree.forFull(new ValidationNestObjectProjection.Scope(ROOT.run(), "mapping", "output"), plan,
                new ValidationNestObjectProjection.RootKeys(ID, ID), bindings,
                new ValidationNestTree.Limits(ROW, f.bytes, 64 * 1024 * 1024, 100_000, 20, 100, 8, 20,
                        new Limits(4 * 1024 * 1024, 100, 100, 256, 20)), Set.of(), String::equals, Optional.empty(),
                Map.of(path, new ValidationNestTree.Contribution(List.of("n"), List.of(spec))));
        var target = new HashMap<>(order());
        target.put("n", 99L);
        target.put("label", "wrong");
        var result = tree.read(ROOT, new ValidationRootReader.Query("root-source", "v1", () -> f.cursor("root", List.of(order()))),
                new ValidationRootReader.Query("target", "v1", () -> f.cursor("target", List.of(target))),
                CLOCK, () -> {}, f.rule("root"), raw -> new ValidationRootReader.Target(raw, identity("target", 102)));
        assertThat(result.findings()).containsKey(cause);
        assertThat(result.notCompared()).anySatisfy(skipped -> assertThat(skipped.location().fieldPath()).containsExactly("n"));
        assertThat(result.findings().keySet()).filteredOn(finding -> finding.kind() == Kind.TARGET_VALUE)
                .singleElement().satisfies(finding -> assertThat(finding.location().fieldPath()).containsExactly("label"));
        assertThat(f.cursors).allSatisfy(cursor -> assertThat(cursor.closed).isTrue());
    }

    private static final class Fixture {
        final Map<String, List<Map<String, Object>>> data = new HashMap<>();
        final List<String> opened = new ArrayList<>(); final List<Cursor> cursors = new ArrayList<>();
        final AtomicInteger queryIds = new AtomicInteger(); boolean partialProduct; boolean failProduct; int queryLimit = 20;
        boolean excludeItems; String sourceElement = "id"; boolean noChildren; long bytes = 32 * 1024 * 1024;
        boolean singleGather;
        int flatStage;
        boolean wideTarget; boolean foreignEvidence; boolean partialItem; int rowLimit = 100; boolean rootArrayOnly; boolean flat; boolean flatChildren; boolean flatOptionalObject; boolean flatKeys; String predicate;
        Fixture() {
            data.put("root", List.of(order())); data.put("customer", List.of(Map.of("id", 9, "name", "Ada")));
            data.put("items", List.of(item(11), item(12)));
            data.put("product", List.of(Map.of("id", 501, "name", "P1"), Map.of("id", 502, "name", "P2")));
            data.put("shipping", List.of(Map.of("id", 77, "label", "ship")));
        }
        ValidationRootCheck read(List<Map<String, Object>> targets) {
            return tree().read(ROOT, new ValidationRootReader.Query("root-source", "v1", () -> cursor("root", data.get("root"))),
                    new ValidationRootReader.Query("target", "v1", () -> cursor("target", targets)), CLOCK, () -> {}, rule("root"), raw -> {
                        var fields = new HashMap<String, Object>(raw.fields()); if (wideTarget) fields.put("payload", "x".repeat(90_000));
                        return new ValidationRootReader.Target(wideTarget ? row(fields) : raw,
                                identity("target", ((Number) raw.fields().get("id")).longValue()));
                    });
        }
        long expanded() {
            return tree().countExpandedMembers(ROOT, "root-source", row(order()), CLOCK, () -> {}, rule("root"), "seq");
        }
        boolean participates() { return tree().countParticipation(ROOT, "root-source", row(data.get("root").getFirst()), CLOCK, () -> {}, rule("root")); }
        ValidationNestTree tree() {
            var product = embed("product", Map.of("id", "product_id"), EmbedAs.OBJECT, List.of());
            var items = embed("items", Map.of("customer_id", "id"), EmbedAs.ARRAY, singleGather ? List.of() : List.of(product));
            var customer = embed("customer", Map.of("id", "customer_id"), EmbedAs.OBJECT, List.of(items));
            var shipping = embed("shipping", Map.of("id", "shipping_id"), EmbedAs.OBJECT, List.of());
            if (flat) {
                var packages = new Embed("product", Map.of("ship_ref", "ship_key"), EmbedAs.ARRAY,
                        "packages", List.of("id"), List.of("id"), null, null, List.of());
                var profile = new Embed("product", Map.of("id", "profile_ref"), EmbedAs.OBJECT,
                        "profile", List.of("id"), null, null, null, List.of());
                var children = flatChildren ? List.of(packages) : flatOptionalObject ? List.of(profile) : List.<Embed>of();
                shipping = new Embed("shipping", Map.of("order_id", "id"), EmbedAs.FLAT,
                        null, List.of("ship_key"), null, null, null, children);
            }
            var root = new NestRoot("root", List.of("id"), null, null, noChildren ? List.of()
                    : rootArrayOnly || singleGather ? List.of(items) : flat ? List.of(shipping) : List.of(customer, shipping));
            if (flatStage != 0) {
                var other = embed("items", Map.of("order_id", "id"), EmbedAs.ARRAY, List.of());
                root = new NestRoot("root", List.of("id"), null, null,
                        flatStage == 1 ? List.of(shipping, other) : List.of(other, shipping));
            }
            var plan = ValidationNestRelations.compile("tree", root,
                    data.keySet(), Map.of(), new ValidationNestRelations.Limits(16, 8, 1024 * 1024));
            var bindings = new LinkedHashMap<List<String>, ValidationNestTree.Binding>(); bind(plan.children(), bindings);
            return ValidationNestTree.forFull(new ValidationNestObjectProjection.Scope(ROOT.run(), "mapping", "output"), plan,
                    new ValidationNestObjectProjection.RootKeys(ID, ID), bindings,
                    new ValidationNestTree.Limits(ROW, bytes, 64 * 1024 * 1024, 100_000,
                            queryLimit, rowLimit, 8, 20, new Limits(4 * 1024 * 1024, 100, 100, 256, 20)), Set.of(), String::equals,
                    Optional.empty(), flat ? Map.of(List.of("$flat[shipping]"),
                            new ValidationNestTree.Contribution(List.of("ship_key", "order_id", "zip"), List.of())) : Map.of(),
                    predicate == null ? Optional.empty() : Optional.of(ValidationNestFilter.compile(List.of(new Step.Inline("eligible",
                            FromClause.list(FromRef.literal("root")), new TransformBody.Filter(predicate), null)), new ValidationPredicate.Limits(ROW, 2000, false))),
                    new io.tapstate.core.dsl.RollupFold.Validation(),
                    new ValidationNestTree.RootStages(flatStage != 0 ? 1 : 0, Optional.empty(), 0));
        }
        void bind(List<ValidationNestRelations.Relation> relations, Map<List<String>, ValidationNestTree.Binding> bindings) {
            for (var relation : relations) {
                var lookup = new ValidationNestLookupBinding("tree", relation,
                        relation.join().stream().map(pair -> component(pair.parent())).toList(),
                        keys(relation.join().getFirst().child()), ROW);
                var array = relation.shape() == EmbedAs.ARRAY
                        ? Optional.of(new ValidationNestTree.ArrayKeys(ID, keys(sourceElement), ID, Optional.of(ID))) : Optional.<ValidationNestTree.ArrayKeys>empty();
                bindings.put(relation.treePath(), new ValidationNestTree.Binding(lookup, request -> {
                    var selected = data.get(relation.alias()).stream().filter(fields ->
                            key(((Number) fields.get(relation.join().getFirst().child())).longValue()).equals(request.key())).toList();
                    return new ValidationRootReader.Query("child-" + queryIds.incrementAndGet(), "v1", () -> cursor(relation.alias(), selected));
                }, rule(relation.alias()), array, flatKeys && relation.shape() == EmbedAs.FLAT
                        ? Optional.of(new ValidationNestTree.FlatKeys(keys("ship_key"), keys("ship_key"))) : Optional.empty()));
                bind(relation.children(), bindings);
            }
        }
        ValidationNestTree.Rule rule(String alias) {
            return (context, raw) -> {
                if (failProduct && alias.equals("product")) throw new TapstateException(ValidationError.READ_FAILED, Map.of("table", "product"), null);
                var identityMap = ValidationStaticMap.compile("identity", new TransformBody.MapProjection(Map.of()), ROW);
                var view = identityMap.apply(raw, List.of()); var evidence = ValidationRootReader.SourceEvidence.empty();
                if (excludeItems && alias.equals("items")) return new ValidationNestTree.Row(new ValidationRootReader.Source(
                        new ValidationRelationReader.Evaluation(ValidationRelationRows.Disposition.EXCLUDED, view.row(), Optional.empty()), List.of()), view);
                if (foreignEvidence && alias.equals("product") && ((Number) raw.fields().get("id")).intValue() == 501) {
                    var at = new Location(context.root().root(), List.of("shipping", "label")); var cause = new Finding(Kind.SOURCE_FIELD_INVALID, at);
                    evidence = new ValidationRootReader.SourceEvidence(context.root(), List.of(),
                            List.of(new ValidationRootReader.SourceIssue(cause, Optional.empty(), List.of(at))));
                }
                if (partialProduct && alias.equals("product") && ((Number) raw.fields().get("id")).intValue() == 501
                        || partialItem && alias.equals("items") && ((Number) raw.fields().get("id")).intValue() == 11) {
                    view = ValidationStaticMap.compile("literal", new TransformBody.MapProjection(Map.of("known", new FieldRule.Literal(7))), ROW)
                            .apply(identityMap.apply(raw, List.of(List.of())));
                    var at = context.scope().location(List.of()); var cause = new Finding(Kind.SOURCE_FIELD_INVALID, at);
                    evidence = new ValidationRootReader.SourceEvidence(context.root(), List.of(), List.of(new ValidationRootReader.SourceIssue(cause,
                            Optional.of(new SampledSide(identity(alias, ((Number) raw.fields().get("id")).longValue()), raw, context.readId())), List.of(at))));
                }
                String physicalKey = flat && alias.equals("shipping") ? "ship_key" : "id";
                return new ValidationNestTree.Row(new ValidationRootReader.Source(new ValidationRelationReader.Evaluation(
                        ValidationRelationRows.Disposition.INCLUDED, view.row(), raw.fields().get(physicalKey) instanceof Number actualId
                                ? Optional.of(new ValidationPhysicalIdentity("connection", "db", null, alias,
                                        List.of(List.of(physicalKey)), key(actualId.longValue()))) : Optional.empty()),
                        List.of(), evidence), view);
            };
        }
        Cursor cursor(String alias, List<Map<String, Object>> rows) {
            opened.add(alias); var cursor = new Cursor(rows.stream().map(ValidationNestTreeTest::row).toList()); cursors.add(cursor); return cursor;
        }
    }
    private static final class Cursor implements ValidationRowCursor {
        final List<ValidationValues.Row> values; int borrowed; int released; boolean closed;
        Cursor(List<ValidationValues.Row> values) { this.values = values; }
        @Override public Optional<ValidationRowCursor.Row> next() {
            if (closed || borrowed != released) throw new IllegalStateException("cursor ownership");
            if (borrowed == values.size()) return Optional.empty();
            int index = borrowed++;
            return Optional.of(new ValidationRowCursor.Row() {
                @Override public long ordinal() { return index; }
                @Override public ValidationValues.Row values() { return values.get(index); }
                @Override public void close() { released++; }
            });
        }
        @Override public void close() { closed = true; }
    }
    private static Embed embed(String name, Map<String, String> on, EmbedAs as, List<Embed> children) {
        return new Embed(name, on, as, name, List.of("id"), null, null, null, children);
    }
    private static Map<String, Object> order() { return Map.of("id", 102, "customer_id", 9, "shipping_id", 77, "label", "ok"); }
    private static Map<String, Object> rootItem(int id) { var row = new HashMap<>(item(id)); row.put("customer_id", 102); return row; }
    private static Map<String, Object> item(int id) { return Map.of("id", id, "customer_id", 9, "product_id", id + 490, "amount", id - 6); }
    private static Map<String, Object> target(boolean wrong, boolean partial) {
        var root = new HashMap<>(order()); var customer = new HashMap<String, Object>(Map.of("id", 9, "name", "Ada"));
        var items = new ArrayList<Map<String, Object>>();
        for (int id : List.of(12, 11)) {
            var item = new HashMap<>(item(id)); var product = new HashMap<String, Object>(Map.of("id", id + 490, "name", id == 11 ? wrong ? "wrong" : "P1" : "P2"));
            if (partial && id == 11) product.put("known", 8);
            item.put("product", product); items.add(item);
        }
        customer.put("items", items); root.put("customer", customer);
        root.put("shipping", Map.of("id", 77, "label", wrong ? "wrong" : "ship")); return root;
    }
    private static ValidationKeyBinding keys(String field) { return new ValidationKeyBinding(field, List.of(component(field)), Set.of(), ROW); }
    private static ValidationKeyBinding.Component component(String field) { return new ValidationKeyBinding.Component(List.of(field), ValidationKey.Kind.EXACT_NUMBER, Set.of()); }
    private static ValidationPhysicalIdentity identity(String table, long id) { return new ValidationPhysicalIdentity("connection", "db", null, table, List.of(List.of("id")), key(id)); }
    private static ValidationKey key(long value) { return new ValidationKey(List.of(ValidationKey.Part.number(value))); }
    private static ValidationValues.Row row(Map<String, ?> value) { return ValidationValues.ownRow(value, ROW); }
}
