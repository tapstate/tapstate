package io.tapstate.app;

import io.tapstate.adapters.pdk.PdkValidationReads;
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

    private static Step.Inline step(String kind, String condition, String projection) {
        return Step.inline("joined", FromClause.aliases(Map.of("o", FromRef.literal("source_orders.orders"),
                "c", FromRef.literal("source_customers.customers"))), new TransformBody.Join(JoinEngine.BUILTIN,
                "SELECT " + projection + " FROM orders o " + kind + " JOIN customers c ON " + condition), null);
    }

    private static Map<String, NativeValidationMetadata.Side> observed(TapstateType customerKey) {
        var orders = new SourceTable("orders", List.of(new SourceField("id", "int", TapstateType.INT64),
                new SourceField("customer_id", "int", TapstateType.INT64)), List.of("id"), List.of());
        var customers = new SourceTable("customers", List.of(new SourceField("id", "numeric", customerKey),
                new SourceField("name", "text", TapstateType.STRING)), List.of("id"), List.of());
        return Map.of("o", side(orders), "c", side(customers));
    }

    private static NativeValidationMetadata.Side side(SourceTable model) {
        return new NativeValidationMetadata.Side(new PdkValidationReads.Metadata(model,
                new PdkValidationReads.Binding("model", "codec")), null, "a".repeat(64));
    }

    private static ValidationTaskSpec.Table table(String node, String source, String table) {
        return new ValidationTaskSpec.Table(node, source, "db", null, table, "model", "codec");
    }
}
