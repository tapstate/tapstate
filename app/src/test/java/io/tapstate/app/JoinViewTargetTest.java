package io.tapstate.app;

import com.hazelcast.function.SupplierEx;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.Workspace;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.Resource;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.core.common.TapstateException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A join feeding a {@code view:} block, which is the shape the validator's own valid corpus writes.
 *
 * <p>What feeds a view is resolved by walking its from-reference to leaves, and a join used to be
 * walked through to the tables under it - so a view fed by one join counted as a view fed by two
 * tables and was refused as such. Measured before the fix: {@code TS0360025}
 * with {@code tables=orders, customers}. The validator accepted the pipeline and the builder would
 * not build it, which is the one disagreement between the two halves that nothing else looks for.
 *
 * <p>A join is one stream, and its target model is registered for the step rather than for either
 * table below it. Its published fact key is the identity the view must preserve unless another
 * independently unique identity is available.
 */
class JoinViewTargetTest {

    @Test
    void directJoinColumnsCarryNumericDescriptorsIntoTheView() {
        var number = new io.tapstate.core.common.NumericType(null, true, false, null,
                new java.math.BigDecimal("-99999999999999.9999"), new java.math.BigDecimal("99999999999999.9999"), 18, 4);
        for (boolean computed : List.of(false, true)) {
        String pipeline = computed ? VIEW_PIPELINE.replace("o.region AS region", "o.region + o.region AS region") : VIEW_PIPELINE;
        InMemoryStorePort store = validated(ORDERS_SRC, CUSTOMERS_SRC, STATE_STORE, pipeline);
        discovered(store, "orders_src", "orders", List.of("id"),
                new SourceField("id", "bigint"),
                new SourceField("region", "decimal(18,4)", io.tapstate.core.common.TapstateType.DECIMAL, null, number),
                new SourceField("customer_ref", "bigint"));
        discovered(store, "customers_src", "customers", List.of("id"),
                new SourceField("id", "bigint"), new SourceField("cust_ref", "bigint"), new SourceField("name", "varchar"));
        List<TargetTable> captured = new ArrayList<>();
        new StoreBackedDagSource(store, (connector, settings, mode, ddl, target, node) -> {
            captured.add(target);
            return (SupplierEx<SinkWriter>) () -> null;
        }).dagFor("cust_stats");
        assertThat(captured).singleElement().satisfies(target ->
                assertThat(target.fields().stream().filter(field -> field.name().equals("region")).findFirst().orElseThrow()
                        .numericType()).isEqualTo(computed ? null : number));
        }
    }

    @Test
    void alternativeJoinSelectionKeepsItsDeclaredDecimalWhileAnExpressionIsComputed() {
        var number = new io.tapstate.core.common.NumericType(null, true, false, null,
                new java.math.BigDecimal("-99999999.99"), new java.math.BigDecimal("99999999.99"), 10, 2);
        var sql = VIEW_PIPELINE.replace("o.region AS region",
                "c.price AS region, CASE WHEN o.id = 1 THEN c.price ELSE c.price + 1 END AS adjusted")
                .replace("FROM o JOIN c ON o.customer_ref = c.cust_ref",
                        "FROM o LEFT JOIN c ON o.customer_ref = c.cust_ref OR o.id = c.id");
        var store = validated(ORDERS_SRC, CUSTOMERS_SRC, STATE_STORE, sql);
        discovered(store, "orders_src", "orders", List.of("id"),
                new SourceField("id", "bigint"), new SourceField("customer_ref", "bigint"));
        discovered(store, "customers_src", "customers", List.of("id"),
                new SourceField("id", "bigint"), new SourceField("cust_ref", "bigint"),
                new SourceField("price", "decimal(10,2)", io.tapstate.core.common.TapstateType.DECIMAL, null, number),
                new SourceField("name", "varchar"));
        var captured = new ArrayList<TargetTable>();
        new StoreBackedDagSource(store, (connector, settings, mode, ddl, target, node) -> {
            captured.add(target);
            return (SupplierEx<SinkWriter>) () -> null;
        }).dagFor("cust_stats");
        assertThat(captured).singleElement().satisfies(target -> {
            var direct = target.fields().stream().filter(f -> f.name().equals("region")).findFirst().orElseThrow();
            var computed = target.fields().stream().filter(f -> f.name().equals("adjusted")).findFirst().orElseThrow();
            assertThat(computed.numericType()).isNull();
            assertThat(direct.numericType()).isEqualTo(number);
            assertThat(direct.type()).isEqualTo("decimal(10,2)");
            var write = io.tapstate.adapters.pdk.SyntheticSinkJars.writeTable(new TargetTable(target.name(), List.of(direct)));
            assertThat(write.getNameFieldMap().get("region").getTapType())
                    .isInstanceOfSatisfying(io.tapdata.entity.schema.type.TapNumber.class, decimal -> {
                        assertThat(decimal.getPrecision()).isEqualTo(10);
                        assertThat(decimal.getScale()).isEqualTo(2);
                        assertThat(decimal.getMinValue()).isEqualByComparingTo(number.minValue());
                        assertThat(decimal.getMaxValue()).isEqualByComparingTo(number.maxValue());
                    });
        });
    }

    @Test
    void aJoinFeedingAViewIsOneFeedAndBuilds() {
        assertThat(build(VIEW_PIPELINE, List.of("id"))).isTrue();
    }

    @Test
    void aViewKeyedOnLessThanTheJoinsIdentityIsRefused() {
        assertThatThrownBy(() -> build(VIEW_PIPELINE, List.of("region", "id")))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code().code())
                        .isEqualTo("TS0360024"));
    }

    private static boolean build(String pipeline, List<String> factKey) {
        InMemoryStorePort store = validated(ORDERS_SRC, CUSTOMERS_SRC, STATE_STORE, pipeline);
        discovered(store, "orders_src", "orders", factKey,
                new SourceField("id", "bigint"), new SourceField("region", "varchar"),
                new SourceField("customer_ref", "bigint"));
        discovered(store, "customers_src", "customers", List.of("id"),
                new SourceField("id", "bigint"), new SourceField("cust_ref", "bigint"),
                new SourceField("name", "varchar"));
        new StoreBackedDagSource(store, discarding()).dagFor("cust_stats");
        return true;
    }

    private static final String ORDERS_SRC = """
            version: tapstate/v1
            kind: source
            id: orders_src
            connector: mysql
            config: { host: h }
            mode: cdc
            tables: [ orders ]
            """;

    private static final String CUSTOMERS_SRC = """
            version: tapstate/v1
            kind: source
            id: customers_src
            connector: mysql
            config: { host: h }
            mode: cdc
            tables: [ customers ]
            """;

    private static final String STATE_STORE = """
            version: tapstate/v1
            kind: source
            id: views
            connector: mongodb
            config: { uri: u }
            """;

    private static final String VIEW_PIPELINE = """
            version: tapstate/v1
            kind: pipeline
            id: cust_stats
            source: [ orders_src, customers_src ]
            transforms:
              - id: cust_orders
                type: join
                from: { o: orders, c: customers }
                engine: builtin
                sql: |
                  SELECT o.id AS order_id, o.region AS region, c.name AS customer_name
                  FROM o JOIN c ON o.customer_ref = c.cust_ref
            view:
              id: cust_stats
              from: cust_orders
              primary_key: order_id
              storage: { warm: { collection: cust_stats } }
            """;

    private static StoreBackedDagSource.SinkWriterBinder discarding() {
        return new StoreBackedDagSource.SinkWriterBinder() {
            @Override
            public SupplierEx<SinkWriter> bind(String connectorId,
                    Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                    TargetTable target, PipelineNode node) {
                return (SupplierEx<SinkWriter>) () -> null;
            }
        };
    }

    private static InMemoryStorePort validated(String... documents) {
        DslParser parser = new DslParser();
        List<Resource> resources = new ArrayList<>();
        for (String document : documents) {
            resources.add(parser.parse(document));
        }
        Workspace.of(resources);
        InMemoryStorePort store = new InMemoryStorePort();
        resources.forEach(store.artifacts()::save);
        OpenRingGenerations.forSources(store, "orders_src", "customers_src");
        return store;
    }

    private static void discovered(InMemoryStorePort store, String connectionId, String table,
            List<String> key, SourceField... fields) {
        store.schemas().save(new DiscoveredSourceModel(connectionId, "mysql", 0L,
                new SourceModel(List.of(new SourceTable(table, List.of(fields), key, null)))));
    }
}
