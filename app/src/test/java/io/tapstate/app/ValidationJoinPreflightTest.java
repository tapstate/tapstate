package io.tapstate.app;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.JoinEngine;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceTable;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ValidationJoinPreflightTest {
    private static final ValidationTaskSpec.Table FACT = table("o", "source_orders", "orders");
    private static final ValidationTaskSpec.Table DIMENSION = table("c", "source_customers", "customers");
    private static final ValidationTaskSpec.Mapping MAPPING = new ValidationTaskSpec.Mapping("orders", ValidationTaskSpec.OutputKind.SYNC,
            "out", FACT, table("out", "target", "orders"), null);

    @Test
    void retainsJoinKindAndPhysicalDimensionIdentity() {
        for (var kind : List.of("LEFT", "INNER")) {
            var result = ValidationJoinPreflight.inspect(step(kind, "o.customer_id = c.id", "o.id, c.name"), MAPPING,
                    Map.of("o", FACT, "c", DIMENSION), observed(TapstateType.INT64));
            assertThat(result.findings()).isEmpty();
            assertThat(result.relations()).singleElement().satisfies(relation -> {
                assertThat(relation.alias()).isEqualTo("c");
                assertThat(relation.parentAlias()).isEqualTo("o");
                assertThat(relation.direction()).isEqualTo(kind);
                assertThat(relation.source().sourceId()).isEqualTo("source_customers");
                assertThat(relation.source().table()).isEqualTo("customers");
                assertThat(relation.physicalIdentity()).containsExactly("id");
                assertThat(relation.memberIdentity()).isEmpty();
                assertThat(relation.lookup()).singleElement().satisfies(pair -> {
                    assertThat(pair.parentField()).isEqualTo("customer_id");
                    assertThat(pair.sourceField()).isEqualTo("id");
                    assertThat(pair.domain()).isEqualTo("EXACT_NUMBER");
                });
            });
        }
    }

    @Test
    void observesTwoAliasesOfOnePhysicalTableAsSeparateRelationships() {
        var team=table("c","source_orders","orders");
        var model=observed(TapstateType.INT64).get("o");
        var statement=Step.inline("joined",FromClause.aliases(Map.of("o",FromRef.literal("source_orders.orders"),
                "c",FromRef.literal("source_orders.orders"))),new TransformBody.Join(JoinEngine.BUILTIN,
                "SELECT o.id FROM orders o LEFT JOIN orders c ON o.customer_id = c.id"),null);
        var result=ValidationJoinPreflight.inspect(statement,MAPPING,Map.of("o",FACT,"c",team),Map.of("o",model,"c",model));
        assertThat(result.findings()).isEmpty();
        assertThat(result.relations()).singleElement().satisfies(relation -> {
            assertThat(relation.alias()).isEqualTo("c");
            assertThat(relation.parentAlias()).isEqualTo("o");
            assertThat(relation.source().sourceId()).isEqualTo("source_orders");
            assertThat(relation.source().table()).isEqualTo("orders");
        });
    }

    @Test
    void doesNotBindIncompatibleJoinKeyDomains() {
        var result = ValidationJoinPreflight.inspect(step("LEFT", "o.customer_id = c.id", "o.id, c.name"), MAPPING,
                Map.of("o", FACT, "c", DIMENSION), observed(TapstateType.DOUBLE));
        assertThat(result.relations()).isEmpty();
        assertThat(result.findings()).singleElement().satisfies(finding ->
                assertThat(finding.params()).containsEntry("field", "c/on/id"));
    }

    @Test
    void requiresTheFactKeyToBePublishedVerbatim() {
        var result = ValidationJoinPreflight.inspect(step("LEFT", "o.customer_id = c.id", "o.id + 1 AS id, c.name"), MAPPING,
                Map.of("o", FACT, "c", DIMENSION), observed(TapstateType.INT64));
        assertThat(result.findings()).anySatisfy(finding -> assertThat(finding.params()).containsEntry("field", "join.factKey"));
    }

    @Test
    void doesNotDiscardAnUncapturedJoinCondition() {
        var result = ValidationJoinPreflight.inspect(step("LEFT", "o.customer_id = c.id AND c.id > 0", "o.id, c.name"), MAPPING,
                Map.of("o", FACT, "c", DIMENSION), observed(TapstateType.INT64));
        assertThat(result.relations()).isEmpty();
        assertThat(result.findings()).isNotEmpty();
    }

    @Test
    void declaredJoinInputsAreNotEvidenceOfACompleteOrCurrentLookup() {
        var join = step("LEFT", "c.id = o.customer_id", "o.id, c.name");
        var sources = Map.of("o", FACT, "c", DIMENSION);
        var declared = ValidationJoinPreflight.declarations(join, sources);
        assertThat(declared.relations()).extracting(row -> row.alias()).containsExactlyInAnyOrder("o", "c");
        assertThat(declared.relations()).allSatisfy(row -> {
            assertThat(row.source().modelVersion()).isNull();
            assertThat(row.lookup()).isEmpty();
        });
        var models = observed(TapstateType.INT64);
        var plans = new java.util.ArrayList<io.tapstate.core.sql.JoinPlan>();
        var fact = models.get("o");
        var dimension = models.get("c");
        var stale = new ValidationJoinPreflight.Model(dimension.table(), "previous", "codec", "a".repeat(64), false);
        for (var incomplete : List.of(Map.of("o", fact), Map.of("o", fact, "c", fact), Map.of("o", fact, "c", stale))) {
            var result = ValidationJoinPreflight.inspect(join, MAPPING, sources, incomplete, plans::add);
            assertThat(result.findings()).isNotEmpty();
            assertThat(result.relations()).allSatisfy(row -> assertThat(row.physicalIdentity()).isEmpty());
            assertThat(plans).isEmpty();
        }
        var current = ValidationJoinPreflight.inspect(join, MAPPING, sources, models, plans::add);
        assertThat(plans).hasSize(1);
        assertThat(current.relations()).singleElement().satisfies(row -> {
            assertThat(row.physicalIdentity()).containsExactly("id");
            assertThat(row.lookup().getFirst().parentField()).isEqualTo("customer_id");
            assertThat(row.lookup().getFirst().sourceField()).isEqualTo("id");
        });
    }

    @Test
    void aWithdrawnDimensionIdentityDoesNotReuseTheFactKeyOrAnUnrelatedModel() {
        var models = observed(TapstateType.INT64);
        var inputs = Map.of("o", FACT, "c", DIMENSION);
        var unkeyed = new SourceTable("customers", models.get("c").table().fields(), List.of(), List.of());
        var updated = Map.of("o", models.get("o"), "c", side(unkeyed));
        var join = step("INNER", "o.customer_id = c.id", "o.id, c.name");
        var missing = ValidationJoinPreflight.inspect(join, MAPPING, inputs, updated);
        assertThat(missing.findings()).singleElement().satisfies(item -> assertThat(item.params()).containsEntry("field", "c/key"));
        assertThat(missing.relations().getFirst().physicalIdentity()).isEmpty();
        var wrongFact = new ValidationTaskSpec.Mapping("customers", MAPPING.outputKind(), "out", DIMENSION, MAPPING.target(), null);
        var wrong = ValidationJoinPreflight.inspect(join, wrongFact, inputs, models);
        assertThat(wrong.findings()).singleElement().satisfies(item -> assertThat(item.params()).containsEntry("field", "join.fact"));
        assertThat(wrong.relations()).isEmpty();
    }

    private static Step.Inline step(String kind, String condition, String projection) {
        return Step.inline("joined", FromClause.aliases(Map.of("o", FromRef.literal("source_orders.orders"),
                "c", FromRef.literal("source_customers.customers"))), new TransformBody.Join(JoinEngine.BUILTIN,
                "SELECT " + projection + " FROM orders o " + kind + " JOIN customers c ON " + condition), null);
    }

    private static Map<String, ValidationJoinPreflight.Model> observed(TapstateType customerKey) {
        var orders = new SourceTable("orders", List.of(new SourceField("id", "int", TapstateType.INT64),
                new SourceField("customer_id", "int", TapstateType.INT64)), List.of("id"), List.of());
        var customers = new SourceTable("customers", List.of(new SourceField("id", "numeric", customerKey),
                new SourceField("name", "text", TapstateType.STRING)), List.of("id"), List.of());
        return Map.of("o", side(orders), "c", side(customers));
    }

    private static ValidationJoinPreflight.Model side(SourceTable model) {
        return new ValidationJoinPreflight.Model(model, "model", "codec", "a".repeat(64), true);
    }

    private static ValidationTaskSpec.Table table(String node, String source, String table) {
        return new ValidationTaskSpec.Table(node, source, "db", null, table, "model", "codec");
    }
}
