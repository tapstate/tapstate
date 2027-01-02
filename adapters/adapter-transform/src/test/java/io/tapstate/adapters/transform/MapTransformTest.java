package io.tapstate.adapters.transform;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.core.dsl.NodeColumns;
import io.tapstate.core.dsl.NodeModelDerivation;
import io.tapstate.core.dsl.NodeModelEvidence;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.spi.transform.TransformPort;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The {@code map} port: a field projection over the row image. Each declared output is a rule —
 * rename a source field ({@code $src}), drop it ({@code false}), set a literal, or compute a CEL
 * value; unlisted source fields pass through. Declared fields come first in declared order, then the
 * passed-through fields. Both of an event's rows are projected; only a {@code ddl}, which carries
 * no row at all, bypasses untouched.
 */
class MapTransformTest {

    @Test
    void filteringAndRenamingRetainWidthWhileExpressionsReturnTheirOwnTypes() {
        var qty = new ConvertedValue(25L, null, "Int32", null, null);
        var input = Envelope.insert(1L, "orders", Map.of("qty", qty, "wide", 25L), null);
        var filtered = StatelessTransforms.filter("after.qty == after.wide").transform(input).getFirst();
        var result = map(fields("renamed", FieldRule.rename("qty"),
                "calculated", FieldRule.computed("after.qty + 0"),
                "cast", FieldRule.computed("double(after.qty)"))).transform(filtered).getFirst();
        assertThat(result.after()).containsExactlyInAnyOrderEntriesOf(
                Map.of("renamed", qty, "wide", 25L, "calculated", 25L, "cast", 25.0d));
    }

    @Test
    void identityEvidenceAgreesWithTheCarriersInBothProjectedCdcImages() {
        var rules = fields("order_no", FieldRule.rename("id"), "evaluated", FieldRule.computed("after.id"),
                "maybe", FieldRule.computed("null"));
        var projection = new TransformBody.MapProjection(rules);
        var pipeline = new PipelineResource("orders_sync", null, List.of(SourceRef.bare("db")),
                List.of(Step.inline("mapped", FromClause.list(FromRef.literal("db")), projection, null)), null, null, null, null);
        var source = new NodeModelDerivation.SourceNode("db", "db", "db", "orders", "orders",
                NodeColumns.known(Map.of("tenant", "STRING NULL", "id", "INT64 NULL")));
        var key = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("tenant", "id"), true);
        var evidence = NodeModelDerivation.deriveWithEvidence(pipeline, List.of(source), Set.of("db"), Map.of(), false,
                Map.of("db", List.of(key))).outputs().get("mapped");

        var oldId = new ConvertedValue(9_007_199_254_740_992L, "source_int64");
        var newId = new ConvertedValue(9_007_199_254_740_993L, "source_int64");
        var event = new Envelope(Op.UPDATE, 1L, "orders", Map.of("tenant", "t", "id", oldId),
                Map.of("tenant", "t", "id", newId), null);
        var actual = map(rules).transform(event).getFirst();
        assertThat(actual.before()).containsEntry("order_no", oldId).containsEntry("evaluated", oldId.value());
        assertThat(actual.after()).containsEntry("order_no", newId).containsEntry("evaluated", newId.value()).containsEntry("maybe", null);
        assertThat(evidence.identities().getFirst().matches(List.of("tenant", "order_no"))).isTrue();
        assertThat(evidence.identities().getFirst().matches(List.of("tenant", "evaluated"))).isFalse();
        assertThat(evidence.fields().get("evaluated").origin()).isNull();
        assertThat(evidence.fields().get("maybe").presence()).isEqualTo(NodeModelEvidence.Presence.REQUIRED);
        assertThat(evidence.fields().get("maybe").nullability()).isEqualTo(NodeModelEvidence.Nullability.MAY_BE_NULL);
    }

    @Test
    void rebuildingNestedCustomerAfterAssemblyExcludesFutureFieldsAndPreservesOrderItems() {
        var items = List.of(Map.of("product", "keyboard", "quantity", 2, "price", 299),
                Map.of("product", "mouse", "quantity", 1, "price", 129));
        var customer = Map.of("id", 2048, "name", "Ada", "phone", "555-0100",
                "city", "London", "level", "gold", "future_field", "must-not-escape");
        var order = Map.<String, Object>of("id", 10086, "customer_id", 2048, "total", 727,
                "customer", customer, "items", items);
        var transform = map(fields("customer", FieldRule.computed(
                "{'name': after.customer.name, 'phone': after.customer.phone}")));
        var output = transform.transform(Envelope.insert(1L, "orders", order, null));
        assertThat(output).hasSize(1);
        assertThat(output.getFirst().after()).containsEntry("id", 10086).containsEntry("total", 727)
                .containsEntry("customer_id", 2048).containsEntry("items", items)
                .containsEntry("customer", Map.of("name", "Ada", "phone", "555-0100"));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "{'name': after.customer.name, 'phone': after.customer.phone}",
            "after.customer.name", "after.customer['name']", "string(after.customer.name)"
    })
    void unguardedNestedProjectionDiagnosesAnUnmatchedCustomer(String expression) {
        var transform = map(fields("customer", FieldRule.computed(expression)));
        var unmatched = Envelope.insert(1L, "orders", Map.of("id", 10086, "customer_id", 2048), null);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> transform.transform(unmatched))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(TransformError.EXPRESSION_FAILED);
                    assertThat(failure.getCause()).isNotNull();
                });
    }

    @Test
    void snapshotFilterExcludesUnmatchedCustomersBeforeProjection() {
        var filter = StatelessTransforms.filter("op == 'r' && has(after.customer)");
        var project = map(fields("customerName", FieldRule.computed("after.customer.name")));
        var unmatched = Envelope.read(1L, "orders", Map.of("id", 10086), null);
        var matched = Envelope.read(2L, "orders", Map.of("id", 10086, "customer", Map.of("name", "Ada")), null);

        assertThat(filter.transform(unmatched)).isEmpty();
        assertThat(project.transform(filter.transform(matched).getFirst()).getFirst().after())
                .containsEntry("customerName", "Ada");

        var afterOnly = StatelessTransforms.filter("has(after.customer)");
        var document = Envelope.insert(2L, "orders", matched.after(), null);
        assertThat(afterOnly.transform(unmatched)).isEmpty();
        assertThat(project.transform(afterOnly.transform(document).getFirst()).getFirst().after())
                .containsEntry("customerName", "Ada");

        var update = Envelope.update(3L, "orders", unmatched.after(), matched.after(), null);
        assertThat(filter.transform(update)).isEmpty();
        assertThat(afterOnly.transform(update)).containsExactly(update);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> project.transform(update))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(TransformError.EXPRESSION_FAILED));
    }

    @Test
    void guardedNestedProjectionHandlesUnmatchedRowsAndCustomerArrivalAndDeletion() {
        var transform = map(fields("customer", FieldRule.computed(
                "has(after.customer) ? {'name': after.customer.name, 'phone': after.customer.phone} : dyn(null)")));
        var items = List.of(Map.of("product", "keyboard", "quantity", 2));
        var unmatched = Map.<String, Object>of("id", 10086, "customer_id", 2048, "items", items);
        var matched = new LinkedHashMap<>(unmatched);
        matched.put("customer", Map.of("id", 2048, "name", "Ada", "phone", "555-0100",
                "future_field", "must-not-escape"));
        var absentOutput = new LinkedHashMap<>(unmatched);
        absentOutput.put("customer", null);
        var presentOutput = new LinkedHashMap<>(unmatched);
        presentOutput.put("customer", Map.of("name", "Ada", "phone", "555-0100"));

        assertThat(transform.transform(Envelope.insert(1L, "orders", unmatched, null)).getFirst().after())
                .isEqualTo(absentOutput);
        var arrival = transform.transform(new Envelope(Op.UPDATE, 2L, "orders", unmatched, matched, null)).getFirst();
        assertThat(arrival.before()).isEqualTo(absentOutput);
        assertThat(arrival.after()).isEqualTo(presentOutput);
        var deletion = transform.transform(new Envelope(Op.UPDATE, 3L, "orders", matched, unmatched, null)
                .withRemoved(Set.of("customer"))).getFirst();
        assertThat(deletion.before()).isEqualTo(presentOutput);
        assertThat(deletion.after()).isEqualTo(absentOutput);
        assertThat(deletion.removed()).isEmpty();

        var refine = map(fields("customer", FieldRule.computed(
                "has(after.customer) && after.customer != null ? {'name': after.customer.name} : dyn(null)")));
        var refined = refine.transform(arrival).getFirst();
        assertThat(refined.before()).isEqualTo(absentOutput);
        assertThat(refined.after()).containsEntry("customer", Map.of("name", "Ada")).containsEntry("items", items);
        assertThat(refine.transform(deletion).getFirst().after()).isEqualTo(absentOutput);
    }

    @Test
    void unrelatedConditionsAndPresenceAloneCannotProtectMaterializedNulls() {
        var unmatched = Envelope.insert(1L, "orders", Map.of("id", 10086), null);
        var first = map(fields("customer", FieldRule.computed(
                "has(after.customer) ? {'name': after.customer.name} : dyn(null)")));
        var projected = first.transform(unmatched).getFirst();
        assertThat(projected.after()).containsEntry("customer", null);
        for (String expression : List.of("after.id > 0 ? after.customer.name : ''",
                "has(after.customer) ? after.customer.name : ''", "after.customer.name")) {
            var next = map(fields("customerName", FieldRule.computed(expression)));
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> next.transform(projected))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(TransformError.EXPRESSION_FAILED);
                        assertThat(failure.getCause()).isNotNull();
                    });
        }
        var guarded = map(fields("customerName", FieldRule.computed(
                "has(after.customer) && after.customer != null ? after.customer.name : ''")));
        var matched = Map.<String,Object>of("id", 10086, "customer", Map.of("name", "Ada"));
        var arrival = first.transform(Envelope.update(2L, "orders", unmatched.after(), matched, null)).getFirst();
        var result = guarded.transform(arrival).getFirst();
        assertThat(result.before()).containsEntry("customerName", "");
        assertThat(result.after()).containsEntry("customerName", "Ada");
        var deletion = first.transform(Envelope.update(3L, "orders", matched, unmatched.after(), null)).getFirst();
        assertThat(guarded.transform(deletion).getFirst().after()).containsEntry("customerName", "");
    }

    @Test
    void aliasedObjectProjectionMaterializesNullForAnUnmatchedCustomer() {
        var project = map(fields("client", FieldRule.computed(
                "has(after.customer) ? {'name': after.customer.name} : dyn(null)")));
        var unmatched = project.transform(Envelope.insert(1L, "orders", Map.of("id", 10086), null)).getFirst();
        assertThat(unmatched.after()).containsEntry("client", null);
        var read = map(fields("clientName", FieldRule.computed("after.client.name")));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> read.transform(unmatched))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(TransformError.EXPRESSION_FAILED);
                    assertThat(failure.getCause()).isNotNull();
                });
        var guarded = map(fields("clientName", FieldRule.computed(
                "after.client != null ? after.client.name : ''")));
        assertThat(guarded.transform(unmatched).getFirst().after()).containsEntry("clientName", "");
        var matched = project.transform(Envelope.insert(2L, "orders",
                Map.of("id", 10086, "customer", Map.of("name", "Ada")), null)).getFirst();
        assertThat(guarded.transform(matched).getFirst().after()).containsEntry("clientName", "Ada");
    }

    @Test
    void renamedProjectionKeysRetainTheRuntimeNullability() {
        var project = map(fields("client", FieldRule.computed(
                "has(after.customer) ? {'label': after.customer.name} : dyn(null)")));
        var unmatched = project.transform(Envelope.insert(1L, "orders", Map.of("id", 10086), null)).getFirst();
        assertThat(unmatched.after()).containsEntry("client", null);
        var read = map(fields("clientName", FieldRule.computed("after.client.label")));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> read.transform(unmatched))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(TransformError.EXPRESSION_FAILED);
                    assertThat(failure.getCause()).isNotNull();
                });
        var guarded = map(fields("clientName", FieldRule.computed(
                "after.client != null ? after.client.label : ''")));
        assertThat(guarded.transform(unmatched).getFirst().after()).containsEntry("clientName", "");
        var matched = project.transform(Envelope.insert(2L, "orders",
                Map.of("id", 10086, "customer", Map.of("name", "Ada")), null)).getFirst();
        assertThat(guarded.transform(matched).getFirst().after()).containsEntry("clientName", "Ada");
        var evidence = io.tapstate.core.dsl.RowExpressions.valueMemberReads(
                "has(after.customer) ? {'label': after.customer.name} : dyn(null)",
                Set.of(), Set.of("customer"), Set.of());
        assertThat(evidence.unsafe()).isFalse();
        assertThat(evidence.nullableProjection()).isTrue();
    }

    private static TransformPort map(LinkedHashMap<String, FieldRule> fields) {
        return StatelessTransforms.map(MapSpec.from(new TransformBody.MapProjection(fields)));
    }

    private static LinkedHashMap<String, FieldRule> fields(Object... pairs) {
        LinkedHashMap<String, FieldRule> f = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            f.put((String) pairs[i], (FieldRule) pairs[i + 1]);
        }
        return f;
    }

    private static Map<String, Object> afterOf(Envelope out) {
        return out.after();
    }

    /**
     * That a removal declared upstream survives this projection.
     *
     * <p><b>A projection rebuilds the row, and rebuilding it is where a removal declared before it gets
     * lost.</b> What travels beside a row is the set of fields the producer said the row no longer has -
     * the only way a target ever hears that a field went, because a row that stopped carrying a field and
     * one that never had it are the same row. A step that builds a fresh row and does not carry that set
     * forward silently withdraws the statement: the target keeps the old value, and the pipeline that
     * shows it is one with an extra step in the middle, which is the last place anyone would look.
     *
     * <p><b>This does not make a dropped field into a removal, and must not.</b> Dropping a field here
     * means it is not carried onward, not that a target should delete what it already holds. The set is
     * passed through exactly as received - never added to.
     */
    @Test
    @DisplayName("a removal declared upstream is still declared after the projection")
    void aRemovalDeclaredUpstreamSurvivesTheProjection() {
        Envelope in = new Envelope(Op.INSERT, 1L, "orders", null,
                Map.of("id", 1, "name", "Ada"), null)
                .withRemoved(java.util.Set.of("customer"));

        Envelope out = map(fields("id", FieldRule.rename("id"))).transform(in).get(0);

        assertThat(out.removed())
                .describedAs("the upstream step said this field is gone; a projection that forgets it "
                        + "leaves the target holding the old value, with every row that arrives correct")
                .containsExactly("customer");
    }

    /**
     * That dropping a field here does not turn into an instruction to delete it in the target.
     *
     * <p>Dropping means the field is not carried onward. Whether a target should also lose what it
     * already holds is a different promise, and this port does not make it.
     */
    @Test
    @DisplayName("dropping a field does not declare it removed")
    void droppingAFieldIsNotARemoval() {
        Envelope in = new Envelope(Op.INSERT, 1L, "orders", null,
                Map.of("id", 1, "ssn", "123"), null);

        Envelope out = map(fields("ssn", FieldRule.drop())).transform(in).get(0);

        assertThat(afterOf(out)).doesNotContainKey("ssn");
        assertThat(out.removed())
                .describedAs("dropping is 'not carried onward', not 'delete it where it already is'")
                .isEmpty();
    }

    @Test
    @DisplayName("renames a source field and consumes it from the passthrough")
    void renamesAndConsumesSource() {
        TransformPort map = map(fields("full_name", FieldRule.rename("name")));
        Envelope row = Envelope.insert(1L, "t",
                new LinkedHashMap<>(Map.of("name", "ada", "age", 30)), null);

        Map<String, Object> after = afterOf(map.transform(row).get(0));

        assertThat(after).containsEntry("full_name", "ada").containsEntry("age", 30);
        assertThat(after).doesNotContainKey("name");
    }

    @Test
    @DisplayName("drops a field named false")
    void dropsField() {
        TransformPort map = map(fields("secret", FieldRule.drop()));
        Envelope row = Envelope.insert(1L, "t",
                new LinkedHashMap<>(Map.of("id", 1, "secret", "x")), null);

        Map<String, Object> after = afterOf(map.transform(row).get(0));

        assertThat(after).containsEntry("id", 1).doesNotContainKey("secret");
    }

    @Test
    @DisplayName("sets a literal value")
    void setsLiteral() {
        TransformPort map = map(fields("stage", FieldRule.literal("prod")));
        Envelope row = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("id", 1)), null);

        Map<String, Object> after = afterOf(map.transform(row).get(0));

        assertThat(after).containsEntry("stage", "prod").containsEntry("id", 1);
    }

    @Test
    @DisplayName("computes a CEL value from the row")
    void computesCelValue() {
        TransformPort map = map(fields("greeting", FieldRule.computed("'hi ' + after.name")));
        Envelope row = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("name", "ada")), null);

        Map<String, Object> after = afterOf(map.transform(row).get(0));

        assertThat(after).containsEntry("greeting", "hi ada");
    }

    @Test
    @DisplayName("passes unlisted fields through")
    void passesUnlistedThrough() {
        TransformPort map = map(fields("stage", FieldRule.literal("prod")));
        LinkedHashMap<String, Object> src = new LinkedHashMap<>();
        src.put("id", 1);
        src.put("region", "eu");
        Envelope row = Envelope.insert(1L, "t", src, null);

        Map<String, Object> after = afterOf(map.transform(row).get(0));

        assertThat(after).containsEntry("id", 1).containsEntry("region", "eu");
    }

    @Test
    @DisplayName("outputs declared fields first in declared order, then the passthrough")
    void declaredOrderThenPassthrough() {
        LinkedHashMap<String, FieldRule> f = fields(
                "b", FieldRule.literal(2),
                "a", FieldRule.literal(1));
        LinkedHashMap<String, Object> src = new LinkedHashMap<>();
        src.put("z", 26);
        Envelope row = Envelope.insert(1L, "t", src, null);

        Map<String, Object> after = afterOf(map(f).transform(row).get(0));

        assertThat(after.keySet()).containsExactly("b", "a", "z");
    }

    @Test
    @DisplayName("a rule referencing a missing source field is a no-op passthrough, not an error")
    void ruleMissIsNoop() {
        TransformPort map = map(fields("full_name", FieldRule.rename("missing")));
        Envelope row = Envelope.insert(1L, "t", new LinkedHashMap<>(Map.of("id", 1)), null);

        Map<String, Object> after = afterOf(map.transform(row).get(0));

        assertThat(after).containsEntry("id", 1).doesNotContainKey("full_name");
    }

    @Test
    @DisplayName("a rename whose source is missing leaves a same-named existing field untouched")
    void renameMissPreservesSameNamedField() {
        // The output name collides with an existing source field, but the rename source is absent:
        // the rule is a no-op, so the existing field must pass through, not be dropped.
        TransformPort map = map(fields("id", FieldRule.rename("external_id")));
        LinkedHashMap<String, Object> src = new LinkedHashMap<>();
        src.put("id", 5);
        src.put("name", "x");
        Envelope row = Envelope.insert(1L, "t", src, null);

        Map<String, Object> after = afterOf(map.transform(row).get(0));

        assertThat(after).containsEntry("id", 5).containsEntry("name", "x");
    }

    @Test
    @DisplayName("bypasses a ddl event (no row image to project)")
    void bypassesDdl() {
        TransformPort map = map(fields("stage", FieldRule.literal("prod")));
        Envelope ddl = Envelope.ddl(1L, "t", Map.of("kind", "add-column"));

        assertThat(map.transform(ddl)).containsExactly(ddl);
    }

    /**
     * A delete carries only the row that is going, and that row is projected like any other. It used
     * to pass through whole, which left a target addressing a row by a column name the projection had
     * already renamed away.
     */
    @Test
    @DisplayName("projects a delete's row, the one row it has")
    void projectsTheRowOfADelete() {
        TransformPort map = map(fields("stage", FieldRule.literal("prod")));
        Envelope delete = Envelope.delete(1L, "t", Map.of("id", 1), null);

        Envelope out = map.transform(delete).get(0);

        assertThat(out.op()).isEqualTo(Op.DELETE);
        assertThat(out.after()).isNull();
        assertThat(out.before()).containsEntry("stage", "prod").containsEntry("id", 1);
    }

    @Test
    @DisplayName("preserves op, ts, src, before and schema; replaces after")
    void preservesEnvelopeSpine() {
        TransformPort map = map(fields("stage", FieldRule.literal("prod")));
        Envelope update = Envelope.update(7L, "orders",
                new LinkedHashMap<>(Map.of("id", 1)),
                new LinkedHashMap<>(Map.of("id", 1)),
                Map.of("v", 2));

        Envelope out = map.transform(update).get(0);

        assertThat(out.op()).isEqualTo(Op.UPDATE);
        assertThat(out.ts()).isEqualTo(7L);
        assertThat(out.src()).isEqualTo("orders");
        assertThat(out.before()).containsEntry("id", 1);
        assertThat(out.schema()).containsEntry("v", 2);
        assertThat(out.after()).containsEntry("stage", "prod");
    }
}
