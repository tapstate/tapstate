package io.tapstate.runtime.engine.join;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.sql.Expr;
import io.tapstate.core.sql.JoinKey;
import io.tapstate.core.sql.JoinKind;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.core.sql.JoinTree;
import io.tapstate.core.sql.OutputField;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class JoinProjectionTest {
    private final MapJoinStores stores = new MapJoinStores();
    private final JoinPlan plan = plan();
    private final JoinProjection projection = new JoinProjection(plan, List.of("id"), "joined", stores);

    @Test
    void directAlternativeColumnsPreserveTheSelectedValueButArithmeticDoesNot() {
        var fields = List.of(new io.tapstate.core.sql.SourceColumn("id", TapstateType.INT64, false),
                new io.tapstate.core.sql.SourceColumn("hub", TapstateType.INT64, true),
                new io.tapstate.core.sql.SourceColumn("qty", TapstateType.INT64, true),
                new io.tapstate.core.sql.SourceColumn("stamp", TapstateType.DATETIME, true));
        var selected = io.tapstate.core.sql.SqlFrontEnd.derive(
                "SELECT c.qty AS units, c.qty+1 AS increased, c.stamp, "
                        + "CASE WHEN o.id=1 THEN c.qty ELSE 0 END AS chosen FROM orders o LEFT JOIN customers c "
                        + "ON o.id=c.id OR o.hub=c.hub",
                List.of(new io.tapstate.core.sql.SourceTable("orders", fields), new io.tapstate.core.sql.SourceTable("customers", fields)));
        var driver = new JoinDriver(selected, List.of("id"), "joined", stores);
        var qty = new ConvertedValue(25L, null, "Int32", null, null);
        var stamp = new ConvertedValue(java.time.Instant.EPOCH, null, "ZonedDateTime", "Asia/Kathmandu", null);
        var event = Envelope.insert(1, "customers", Map.of("id", 1L, "hub", 2L, "qty", qty, "stamp", stamp), null);
        for (var source : selected.from().sources()) {
            if (!source.equals(selected.factSource())) driver.absorb(List.of(new SourceChange(source.name(), event)));
        }
        for (var id : List.of(1L, 3L)) {
            assertThat(driver.rowEvent(Map.of("id", id, "hub", 2L), 1L, false).after())
                    .containsEntry("units", qty).containsEntry("increased", 26L).containsEntry("stamp", stamp)
                    .containsEntry("chosen", id == 1 ? 25L : 0L);
        }
    }

    @Test
    void directColumnsCoerceLogicalValuesAndRetainUnchangedCarriers() {
        var amount = new Expr.Column(new JoinTree.ColumnRef("o", "amount"));
        var selected = new JoinPlan(List.of(
                new OutputField("decimal", TapstateType.DECIMAL, false, amount),
                new OutputField("label", TapstateType.STRING, false, amount),
                new OutputField("price", TapstateType.DOUBLE, false, amount)),
                plan.from(), Map.of("o", List.of("id", "customer_id", "amount"), "c", List.of("id")));
        var driver = new JoinDriver(selected, List.of("id"), "joined", stores);
        for (Object value : List.of(new ConvertedValue(25L, null, "Int32", null, null),
                new ConvertedValue(10L, null, "BigInteger", null, null),
                new ConvertedValue(java.math.BigInteger.ONE.shiftLeft(65), null, "WideInteger", null, null),
                new java.math.BigDecimal("25.00"))) {
            var raw = (Number) ConvertedValue.unwrap(value);
            var row = driver.rowEvent(Map.of("id", 1L, "amount", value), 1L, false).after();
            assertThat(row).containsEntry("decimal", new java.math.BigDecimal(raw.toString()))
                    .containsEntry("label", raw.toString()).containsEntry("price", raw.doubleValue());
        }
        var original = new ConvertedValue(new java.math.BigDecimal("25.00"), null, "ExactNumber", null, null);
        assertThat(driver.rowEvent(Map.of("id", 1L, "amount", original), 1L, false).after())
                .containsEntry("decimal", original).containsEntry("label", "25.00");
    }

    @Test
    void anUnsignedSourceIntegerCannotWrapWhenRenamed() {
        var amount = new Expr.Column(new JoinTree.ColumnRef("o", "amount"));
        var selected = new JoinPlan(List.of(new OutputField("renamed", TapstateType.INT64, false, amount)),
                plan.from(), Map.of("o", List.of("id", "customer_id", "amount"), "c", List.of("id")));
        var driver = new JoinDriver(selected, List.of("id"), "joined", stores);
        for (var integer : List.of(java.math.BigInteger.valueOf(Long.MIN_VALUE).subtract(java.math.BigInteger.ONE),
                java.math.BigInteger.ONE.shiftLeft(63),
                java.math.BigInteger.ONE.shiftLeft(64).subtract(java.math.BigInteger.ONE))) {
            var wide = new ConvertedValue(integer, null, "WideInteger", null, null);
            var row = driver.rowEvent(Map.of("id", 1L, "amount", wide), 1L, false).after();
            assertThat(row).containsEntry("renamed", wide);
            var decimal = new java.math.BigDecimal(integer);
            for (var value : List.of(decimal, new ConvertedValue(decimal, null, "ExactNumber", null, null))) {
                assertThat(driver.rowEvent(Map.of("id", 1L, "amount", value), 1L, false).after())
                        .containsEntry("renamed", value);
            }
        }
    }

    @Test
    void evaluateCarriedNumbersButKeepTheOriginalProjectedColumn() {
        var qty = new ConvertedValue(2L, null, "Int32", null, null);
        var price = new ConvertedValue(10L, null, "Int16", null, null);
        var left = new Expr.Column(new JoinTree.ColumnRef("o", "qty"));
        var right = new Expr.Column(new JoinTree.ColumnRef("c", "price"));
        var selected = new JoinPlan(List.of(
                new OutputField("quantity", TapstateType.INT64, false, left),
                new OutputField("total", TapstateType.INT64, false, new Expr.Call("*", List.of(left, right))),
                new OutputField("smaller", TapstateType.BOOLEAN, false, new Expr.Call("<", List.of(left, right)))),
                plan.from(), Map.of("o", List.of("id", "customer_id", "qty"), "c", List.of("id", "price")));
        var driver = new JoinDriver(selected, List.of("id"), "joined", stores);
        driver.absorb(List.of(new SourceChange("c", Envelope.insert(1, "customers", Map.of("id", 25L, "price", price), null)),
                new SourceChange("o", Envelope.insert(2, "orders", Map.of("id", 1L, "customer_id", 25L, "qty", qty), null))));
        var updates = new ArrayList<JoinUpdate>();
        driver.drainUpdates(updates::add);
        assertThat(updates.getLast().event().after()).containsEntry("quantity", qty)
                .containsEntry("total", 20L).containsEntry("smaller", true);
        var refreshed = new JoinProjection(selected, List.of("id"), "joined", stores).refresh(updates);
        assertThat(refreshed.getLast().after()).isEqualTo(updates.getLast().event().after());
    }

    @Test
    void aLateOutboxImageCannotOverwriteTheMatchThatAlreadyArrived() {
        JoinDriver facts = new JoinDriver(plan, List.of("id"), "joined", stores);
        JoinDriver dimensions = new JoinDriver(plan, List.of("id"), "joined", stores);
        List<JoinUpdate> delayed = new ArrayList<>();
        facts.absorb(List.of(new SourceChange("o", Envelope.insert(1, "orders",
                Map.of("id", 10L, "customer_id", 1L), null))));
        facts.drainUpdates(delayed::add);
        List<JoinUpdate> newer = new ArrayList<>();
        dimensions.absorb(List.of(new SourceChange("c", Envelope.insert(1, "customers",
                Map.of("id", 1L, "name", "Ada"), null))));
        dimensions.drainUpdates(newer::add);

        // Both drivers have already emitted into separate outboxes. Deliver the newer match first,
        // then the older null image, exactly the cross-partition order that used to lose the match.
        assertThat(delayed.getFirst().event().after()).containsEntry("customer_name", null);
        assertThat(projection.refresh(newer).getLast().after()).containsEntry("customer_name", "Ada");
        assertThat(projection.refresh(delayed).getLast().after()).containsEntry("customer_name", "Ada");
    }

    @Test
    void aDelayedInsertCannotResurrectADeletedFact() {
        Envelope stale = Envelope.insert(1, "joined", Map.of("order_id", 10L), null);
        assertThat(projection.refresh(List.of(new JoinUpdate(JoinKey.of(List.of(10L)).name(), stale)))).singleElement()
                .satisfies(event -> {
                    assertThat(event.op()).isEqualTo(Op.DELETE);
                    assertThat(event.before()).containsEntry("order_id", 10L);
                });
    }

    @Test
    void theRoutingKeyDoesNotHaveToBePublishedAsAColumn() {
        JoinPlan keyless = new JoinPlan(List.of(plan.outputFields().get(1)), plan.from(), plan.readColumns());
        JoinDriver driver = new JoinDriver(keyless, List.of("id"), "joined", stores);
        stores.putDimensionRow("c", JoinKey.of(List.of(1L)).name(), Map.of("id", 1L, "name", "Ada"));
        driver.absorb(List.of(new SourceChange("o", Envelope.insert(1, "orders",
                Map.of("id", 10L, "customer_id", 1L), null))));
        List<JoinUpdate> updates = new ArrayList<>();
        driver.drainUpdates(updates::add);

        assertThat(updates).singleElement().satisfies(update ->
                assertThat(update.factKey()).isEqualTo(JoinKey.of(List.of(10L)).name()));
        assertThat(new JoinProjection(keyless, List.of("id"), "joined", stores).refresh(updates))
                .singleElement().satisfies(event ->
                        assertThat(event.after()).containsOnlyKeys("customer_name").containsEntry("customer_name", "Ada"));
    }

    @Test
    void aDelayedDeleteCannotEraseAReinsertedFact() {
        stores.putFact(JoinKey.of(List.of(10L)).name(), Map.of("id", 10L, "customer_id", 1L));
        stores.putDimensionRow("c", JoinKey.of(List.of(1L)).name(), Map.of("id", 1L, "name", "New"));
        Envelope stale = Envelope.delete(1, "joined", Map.of("order_id", 10L), null);
        assertThat(projection.refresh(List.of(new JoinUpdate(JoinKey.of(List.of(10L)).name(), stale)))).singleElement()
                .satisfies(event -> {
                    assertThat(event.op()).isEqualTo(Op.INSERT);
                    assertThat(event.after()).containsEntry("customer_name", "New");
                });
    }

    static JoinPlan plan() {
        JoinTree from = new JoinTree.Join(new JoinTree.Source("o", "orders"),
                new JoinTree.Source("c", "customers"), JoinKind.LEFT,
                List.of(new JoinTree.KeyPair(new JoinTree.ColumnRef("o", "customer_id"),
                        new JoinTree.ColumnRef("c", "id"))), false);
        return new JoinPlan(List.of(
                new OutputField("order_id", TapstateType.INT64, false,
                        new Expr.Column(new JoinTree.ColumnRef("o", "id"))),
                new OutputField("customer_name", TapstateType.STRING, true,
                        new Expr.Column(new JoinTree.ColumnRef("c", "name")))),
                from, Map.of("o", List.of("id", "customer_id"), "c", List.of("id", "name")));
    }

    @Test
    void losingAnInnerDimensionRemovesThePreviouslyPublishedRow() {
        JoinTree.Join left = (JoinTree.Join) plan.from();
        JoinPlan inner = new JoinPlan(plan.outputFields(),
                new JoinTree.Join(left.left(), left.right(), JoinKind.INNER, left.on(), false),
                plan.readColumns());
        stores.putFact(JoinKey.of(List.of(10L)).name(), Map.of("id", 10L, "customer_id", 1L));
        Envelope stale = Envelope.insert(1, "joined", Map.of("order_id", 10L, "customer_name", "Old"), null);
        assertThat(new JoinProjection(inner, List.of("id"), "joined", stores).refresh(List.of(new JoinUpdate(JoinKey.of(List.of(10L)).name(), stale))))
                .singleElement().satisfies(event -> {
                    assertThat(event.op()).isEqualTo(Op.DELETE);
                    assertThat(event.before()).containsEntry("order_id", 10L);
                });
    }

    @Test
    void aliasedCompositeKeysKeepFactsWithTheSameIdSeparate() {
        List<OutputField> fields = new ArrayList<>(plan.outputFields());
        fields.add(new OutputField("account", TapstateType.STRING, false,
                new Expr.Column(new JoinTree.ColumnRef("o", "tenant"))));
        JoinPlan composite = new JoinPlan(fields, plan.from(), plan.readColumns());
        for (String tenant : List.of("a", "b")) {
            stores.putFact(JoinKey.of(List.of(tenant, 10L)).name(),
                    Map.of("tenant", tenant, "id", 10L, "customer_id", tenant.equals("a") ? 1L : 2L));
        }
        stores.putDimensionRow("c", JoinKey.of(List.of(1L)).name(), Map.of("id", 1L, "name", "Ada"));
        stores.putDimensionRow("c", JoinKey.of(List.of(2L)).name(), Map.of("id", 2L, "name", "Bo"));
        List<Envelope> refreshed = new JoinProjection(composite, List.of("tenant", "id"), "joined", stores)
                .refresh(List.of(
                        new JoinUpdate(JoinKey.of(List.of("a", 10L)).name(),
                                Envelope.insert(1, "joined", Map.of("account", "a", "order_id", 10L), null)),
                        new JoinUpdate(JoinKey.of(List.of("b", 10L)).name(),
                                Envelope.insert(1, "joined", Map.of("account", "b", "order_id", 10L), null))));
        assertThat(refreshed).extracting(event -> event.after().get("customer_name")).containsExactly("Ada", "Bo");
    }
}
