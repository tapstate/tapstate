package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import com.hazelcast.function.SupplierEx;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.Workspace;
import io.tapstate.control.core.PipelineDraftCompiler.ModelBranch;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.Resource;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetIndex;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * What key a join's output is written under.
 *
 * <p>A join publishes under the id of the step that produced it, the way a nest does, so nothing that
 * resolves a target per source table says anything about it. Left unregistered the sink resolves no
 * model for that stream at all and writes it through a bare descriptor: no columns, no key, no
 * indexes. An upsert with nothing to match on is the failure this whole file is about, and it is
 * silent -- the write succeeds, the target fills, and every count looks right.
 *
 * <p><b>The key is the fact table's primary key, under the names the projection publishes it by.</b>
 * The driver publishes exactly one row per fact row, so the fact row's key already identifies the
 * result row; a dimension's key adds no discrimination and, where the dimension is outer-joined, adds
 * a null that a SQL target silently duplicates on rather than converges on.
 */
class JoinOutputTargetTest {

    @Test
    void replicaKeysFollowCardinalityAndSavedSelectionsOnTheFinalTable() {
        String many = DIMENSION_KEY_PUBLISHED_PIPELINE.replace("LEFT JOIN", "JOIN");
        assertThat(replicaTarget(many).writeKey()).containsExactly("order_id", "customer_id");
        assertThat(replicaTarget(many.replace("c.cust_ref", "c.id")).writeKey()).containsExactly("order_id");
        assertThat(replicaTarget(DIMENSION_KEY_PUBLISHED_PIPELINE).writeKey()).isEmpty();
        assertThat(replicaTarget(JOIN_PIPELINE.replace("c.cust_ref", "c.id OR o.id = c.id")).writeKey()).isEmpty();
        assertThat(replicaTarget(JOIN_PIPELINE).writeKey()).isEmpty();
        assertThat(replicaTarget(many.replace("source: orders_dest }",
                "source: orders_dest, match_fields: [order_id, customer_id] }")).writeKey())
                .containsExactly("order_id", "customer_id");
        String manual = many.replace("source: orders_dest }",
                "source: orders_dest, match_fields: [customer_name], match_fields_by_table: { orders: [customer_id, order_id] } }");
        for (int attempt = 0; attempt < 2; attempt++) {
            var table = replicaTarget(manual);
            assertThat(table.writeKey()).containsExactly("customer_id", "order_id");
            assertThat(table.matchOriginHash()).isNotBlank();
        }
    }

    private static TargetTable replicaTarget(String yaml) {
        var store = validated(ORDERS_SRC, CUSTOMERS_SRC, TARGET, yaml);
        discovered(store, "orders_src", "orders", List.of("id"),
                new SourceField("id", "bigint", TapstateType.INT64),
                new SourceField("customer_ref", "bigint", TapstateType.INT64));
        discovered(store, "customers_src", "customers", List.of("id"),
                new SourceField("id", "bigint", TapstateType.INT64),
                new SourceField("cust_ref", "bigint", TapstateType.INT64),
                new SourceField("name", "varchar", TapstateType.STRING));
        var dag = new StoreBackedDagSource(store, capturing(new LinkedHashMap<>()));
        var targets = new ArrayList<TargetTable>();
        dag.replicaWriteTargets((io.tapstate.core.model.PipelineResource) new DslParser().parse(yaml),
                (coordinate, stream, table) -> targets.add(table));
        return targets.getFirst();
    }

    @Test
    void temporaryDiscoveryReadFailuresReachTheWorkerRetryLoop() {
        var store = new InMemoryStorePort();
        var parser = new DslParser();
        store.artifacts().save(parser.parse(ORDERS_SRC));
        var definition = (PipelineResource) parser.parse(JOIN_PIPELINE);
        var schemas = Mockito.mock(io.tapstate.spi.store.SchemaStore.class);
        var unavailable = new TapstateException(io.tapstate.spi.store.IoError.STORE_UNAVAILABLE,
                Map.of("detail", "transient read"), null);
        Mockito.when(schemas.get("orders_src")).thenThrow(unavailable);
        var inputs = new DraftModelInputs(store.artifacts(), schemas);
        var draft = new StoreBackedDagSource(store, capturing(new LinkedHashMap<>())).forDraftModels(inputs);
        var branch = new ModelBranch(definition, List.of(FromRef.literal("widen")), null);
        assertThatThrownBy(() -> draft.draftModelOutputs("target", branch, inputs, null)).isSameAs(unavailable);
    }

    @Test
    void editingAJoinIndexesTheDiscoveredCatalogOnceForBothAliases() {
        var pipeline = JOIN_PIPELINE.replace("[ orders_src, customers_src ]", "orders_src");
        var store = new InMemoryStorePort();
        var parser = new DslParser();
        var definition = (PipelineResource) parser.parse(pipeline);
        store.artifacts().save(parser.parse(ORDERS_SRC.replace("[ orders ]", "[ orders, customers ]")));
        var tables = new ArrayList<SourceTable>();
        for (int i = 0; i < 100; i++) {
            tables.add(new SourceTable("unrelated_" + i, List.of(field("id", "bigint")), List.of("id"), List.of()));
        }
        tables.add(new SourceTable("orders", List.of(field("id", "bigint"), field("customer_ref", "bigint")),
                List.of("id"), List.of()));
        tables.add(new SourceTable("customers", List.of(field("id", "bigint"), field("cust_ref", "bigint"),
                field("name", "varchar")), List.of("id"), List.of()));
        var discovery = Mockito.spy(new SourceModel(tables));
        store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 1L, discovery));
        var inputs = new DraftModelInputs(store.artifacts(), store.schemas());
        var draft = new StoreBackedDagSource(store, capturing(new LinkedHashMap<>())).forDraftModels(inputs);
        var branch = new ModelBranch(definition, List.of(FromRef.literal("widen")), null);

        var model = draft.draftModelOutputs("target", branch, inputs, null).getFirst();
        assertThat(model.diagnostic()).isNull();
        assertThat(model.deriveJson().get()).contains("order_id", "customer_name");
        Mockito.verify(discovery).tables();
    }

    @Test
    void theJoinsOutputReachesTheSinkKeyedOnTheFactTablesPublishedKey() {
        Map<String, TargetTable> targets = bind(JOIN_PIPELINE);

        // The join's own stream, and only it: the source tables feed the join rather than the sink,
        // so handing the sink their models would key the wide rows on a table they are not.
        assertThat(targets).containsOnlyKeys("widen");
        assertThat(keyOf(targets.get("widen"))).containsExactly("order_id");
        assertThat(namesOf(targets.get("widen"))).containsExactly("order_id", "customer_name");
    }

    @Test
    void aMapAfterJoinPublishesItsProjectedFieldsAndKeyToTheSyncTarget() {
        String pipeline = JOIN_PIPELINE.replace("serve:\n  from: widen\n", """
                  - id: project
                    type: map
                    from: widen
                    fields: { order_key: $order_id, customer_name: false, tag: x }
                serve:
                  from: project
                """);

        Map<String, TargetTable> targets = bind(pipeline);

        assertThat(targets).containsOnlyKeys("widen");
        assertThat(targets.get("widen").fields()).extracting(TargetField::name, TargetField::primaryKey)
                .containsExactlyInAnyOrder(tuple("order_key", true), tuple("tag", false));
    }

    @ParameterizedTest
    @CsvSource({
            "amount, =after.amount",
            "total, =after.amount",
            "total, =before.amount",
            "total, $amount"
    })
    void aMapCopyOfAJoinedDecimalKeepsItsLegacyDeclaration(String output, String rule) {
        String join = pipeline("SELECT o.id AS order_id, o.price AS amount, c.name AS customer_name");
        String projected = join.replace("serve:\n  from: widen\n", """
                  - id: project
                    type: map
                    from: widen
                    fields: { %s: '%s' }
                serve:
                  from: project
                """.formatted(output, rule));
        for (String pipeline : List.of(join, projected)) {
            String column = pipeline.equals(join) ? "amount" : output;
            assertThat(bindJoinedDecimal(pipeline).fields())
                    .contains(new TargetField(column, "decimal(10,2)", false, TapstateType.DECIMAL));
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "[widen, project] | false | decimal(10,2)",
            "[project, widen] | false | decimal(10,2)",
            "[widen, project] | $amount | decimal(10,2)",
            "[widen, project] | $other_amount |",
            "[widen, project] | $undeclared_amount |"
    })
    void aServedJoinedDecimalKeepsItsDeclarationWhenAllCarryingBranchesAgree(
            String branches, String rule, String declaration) {
        String pipeline = pipeline("SELECT o.id AS order_id, o.price AS amount, "
                + "o.other_price AS other_amount, o.undeclared_price AS undeclared_amount")
                .replace("serve:\n  from: widen\n", """
                          - id: project
                            type: map
                            from: widen
                            fields: { amount: %s }
                        serve:
                          from: %s
                        """.formatted(rule, branches));

        assertThat(bindJoinedDecimal(pipeline).fields())
                .contains(new TargetField("amount", declaration, false, TapstateType.DECIMAL));
    }

    @Test
    void aComputedFieldAfterJoinReplacesTheJoinedColumnsType() {
        String pipeline = JOIN_PIPELINE.replace("serve:\n  from: widen\n", """
                  - id: project
                    type: map
                    from: widen
                    fields: { customer_name: "=size(after.customer_name)" }
                serve:
                  from: project
                """);
        InMemoryStorePort store = validated(ORDERS_SRC, CUSTOMERS_SRC, TARGET, pipeline);
        discovered(store, "orders_src", "orders", List.of("id"),
                new SourceField("id", "bigint", TapstateType.INT64), field("customer_ref", "bigint"));
        discovered(store, "customers_src", "customers", List.of("id"),
                field("id", "bigint"), field("cust_ref", "bigint"),
                new SourceField("name", "varchar", TapstateType.STRING));
        Map<String, Map<String, TargetTable>> captured = new LinkedHashMap<>();

        new StoreBackedDagSource(store, capturing(captured)).dagFor("wide");

        assertThat(captured.get("mongodb").get("widen").fields()).containsExactly(
                new TargetField("order_id", "bigint", true, TapstateType.INT64),
                new TargetField("customer_name", null, false, TapstateType.INT64));
    }

    @Test
    void aMapAfterJoinCannotPublishAnIncompleteOrReplacedFactKey() {
        for (String rule : List.of("false", "'=after.region + \"-copy\"'")) {
            String pipeline = COMPOSITE_KEY_PIPELINE.replace("serve:\n  from: widen\n", """
                      - id: project
                        type: map
                        from: widen
                        fields: { order_key: $order_id, region: %s }
                    serve:
                      from: project
                    """.formatted(rule));
            assertThatThrownBy(() -> bind(pipeline, List.of("id", "region")))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(ActuationError.SYNC_OUTPUT_IDENTITY_UNRESOLVED));

            assertThatThrownBy(() -> bind(pipeline.replace("source: orders_dest }",
                    "source: orders_dest, write_mode: append }"), List.of("id", "region")))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(ActuationError.JOIN_APPEND_UNSUPPORTED));
        }
    }

    @Test
    void publishedAliasesKeepInferredTypesAndDeclareTheFactKeyIndex() {
        for (String pipeline : List.of(JOIN_PIPELINE, ALIASED_FROM_PIPELINE)) {
            InMemoryStorePort store = validated(ORDERS_SRC, CUSTOMERS_SRC, TARGET, pipeline);
            discovered(store, "orders_src", "orders", List.of("id"),
                    new SourceField("id", "bigint", TapstateType.INT64),
                    new SourceField("customer_ref", "bigint", TapstateType.INT64));
            discovered(store, "customers_src", "customers", List.of("id"),
                    new SourceField("id", "bigint", TapstateType.INT64),
                    new SourceField("cust_ref", "bigint", TapstateType.INT64),
                    new SourceField("name", "datetime", TapstateType.DATETIME));
            Map<String, Map<String, TargetTable>> captured = new LinkedHashMap<>();
            new StoreBackedDagSource(store, capturing(captured)).dagFor("wide");
            TargetTable target = captured.get("mongodb").get("widen");
            assertThat(target.fields()).containsExactly(
                    new TargetField("order_id", "bigint", true, TapstateType.INT64),
                    new TargetField("customer_name", "datetime", false, TapstateType.DATETIME));
            assertThat(target.indexes()).containsExactly(new TargetIndex(List.of("order_id"), true));
        }
    }

    @Test
    void compositeFactKeyIndexesExcludePublishedDimensionKeys() {
        TargetTable target = bind(pipeline(
                "SELECT o.region AS region, o.id AS order_id, c.id AS customer_id"),
                List.of("region", "id")).get("widen");
        assertThat(target.indexes()).containsExactly(new TargetIndex(List.of("region", "order_id"), true));
        assertThat(target.fields()).filteredOn(field -> field.name().equals("customer_id"))
                .singleElement().satisfies(field -> assertThat(field.primaryKey()).isFalse());
    }

    /** The widened rows are the fact table's, so they land in the fact table's name unless renamed. */
    @Test
    void theTargetTableIsTheFactTablesNameNotTheStepsAlias() {
        assertThat(bind(JOIN_PIPELINE).get("widen").name()).isEqualTo("orders");
    }

    /**
     * The key column carries the type the fact table declared for it, so the sink can create the
     * column. A column no source declares - one computed by an expression - carries none and is left
     * for the connector to infer, which is what the view path already does with a type it cannot
     * resolve.
     */
    @Test
    void aPublishedSourceColumnCarriesItsDeclaredTypeAndAComputedOneCarriesNone() {
        Map<String, TargetTable> targets = bind(COMPUTED_COLUMN_PIPELINE);

        assertThat(typeOf(targets.get("widen"), "order_id")).isEqualTo("bigint");
        assertThat(typeOf(targets.get("widen"), "shout")).isNull();
        assertThat(targets.get("widen").fields()).filteredOn(field -> field.name().equals("shout"))
                .singleElement().satisfies(field -> assertThat(field.inferredType()).isNull());
        assertThat(targets.get("widen").indexes()).containsExactly(new TargetIndex(List.of("order_id"), true));
    }

    /**
     * The fact key is not in the SELECT. Nothing then identifies a result row: every fact row would
     * write the same target row and the target would hold one row however many orders there are, with
     * no error anywhere. Refused with a code naming the column to add.
     */
    @Test
    void aJoinThatDoesNotPublishItsFactKeyIsRefusedWithACode() {
        assertThatThrownBy(() -> bind(UNKEYED_PIPELINE))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code().code())
                        .isEqualTo("TS0360015"));
    }

    /**
     * <b>The discriminating case.</b> The fact key column is named in the SELECT, but through an
     * expression: {@code UPPER(o.id) AS order_id}. A reader matching on the column being mentioned
     * anywhere would accept it, and the result is a key that is a function of the real key - two
     * different orders whose ids differ only in case collapse onto one target row, silently. Only a
     * bare column reference publishes the key.
     */
    @Test
    void aFactKeyReachingTheOutputOnlyThroughAnExpressionDoesNotCountAsPublished() {
        assertThatThrownBy(() -> bind(EXPRESSION_KEY_PIPELINE))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code().code())
                        .isEqualTo("TS0360015"));
    }

    /** A composite fact key has to be published whole; publishing half of it identifies nothing. */
    @Test
    void aCompositeFactKeyIsPublishedWholeOrRefused() {
        Map<String, TargetTable> whole = bind(COMPOSITE_KEY_PIPELINE, List.of("region", "id"));
        assertThat(keyOf(whole.get("widen"))).containsExactly("region", "order_id");

        assertThatThrownBy(() -> bind(HALF_COMPOSITE_KEY_PIPELINE, List.of("region", "id")))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code().code())
                        .isEqualTo("TS0360015"));
    }

    /**
     * A dimension's key is published like any other column and stays out of the target key. Measured
     * on postgres 16 and mysql 8.0: under a unique index over a key column holding null - which is
     * what an outer-joined dimension publishes for a fact row it did not match - the same logical row
     * written twice leaves two rows rather than one, because SQL compares nulls as distinct. The
     * duplication is unbounded (one row per republication) and reads as ordinary output.
     */
    @Test
    void aPublishedDimensionKeyIsAnOrdinaryColumnRatherThanPartOfTheKey() {
        Map<String, TargetTable> targets = bind(DIMENSION_KEY_PUBLISHED_PIPELINE);

        assertThat(keyOf(targets.get("widen"))).containsExactly("order_id");
        assertThat(namesOf(targets.get("widen"))).contains("customer_id");
    }

    /**
     * The other spelling. {@code FROM orders o} makes the plan call the source by its alias while the
     * table behind it is {@code orders}; {@code FROM o} makes both the alias. The key is resolved
     * against the name the plan uses and the target is named after the real table, so the two have to
     * be looked up separately - conflating them names the target after an alias, or fails to find the
     * key at all and refuses a perfectly ordinary query.
     */
    @Test
    void theAliasedFromSpellingResolvesTheSameKeyAndTheSameTable() {
        Map<String, TargetTable> targets = bind(ALIASED_FROM_PIPELINE);

        assertThat(keyOf(targets.get("widen"))).containsExactly("order_id");
        assertThat(targets.get("widen").name()).isEqualTo("orders");
    }

    @Test void mixedAppendRefusalLeavesThePipelineUnchangedAcrossRetries() {
        String pipeline = JOIN_PIPELINE.replace("source: orders_dest }",
                "source: orders_dest }, { id: history, source: orders_dest, write_mode: append, rename: { prefix: log_ } }");
        assertThat(pipeline).contains("write_mode: append");
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThatThrownBy(() -> bind(pipeline)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ActuationError.JOIN_APPEND_UNSUPPORTED));
        }
    }

    @Test
    void joinRefusesAppendAndStillValidatesAnUpsertKey() {
        assertThatThrownBy(() -> bind(unkeyedInto("append")))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(ActuationError.JOIN_APPEND_UNSUPPORTED));

        assertThatThrownBy(() -> bind(unkeyedInto("upsert")))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code().code())
                        .isEqualTo("TS0360015"));
    }

    /** The same, with the mode left out entirely - which is how the upsert default is written. */
    @Test
    void anAbsentWriteModeIsTheUpsertItDefaultsToAndStillNeedsTheKey() {
        assertThatThrownBy(() -> bind(UNKEYED_PIPELINE))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code().code())
                        .isEqualTo("TS0360015"));
    }

    // ---- fixtures ----------------------------------------------------------------------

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

    private static final String TARGET = """
            version: tapstate/v1
            kind: source
            id: orders_dest
            connector: mongodb
            config: { uri: u }
            """;

    private static String pipeline(String select) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: wide
                source: [ orders_src, customers_src ]
                transforms:
                  - id: widen
                    type: join
                    from: { o: orders, c: customers }
                    engine: builtin
                    sql: |
                      %s
                      FROM o LEFT JOIN c ON o.customer_ref = c.cust_ref
                serve:
                  from: widen
                  sync: [ { id: sync_1, source: orders_dest } ]
                """.formatted(select);
    }

    /** {@code FROM orders o} rather than {@code FROM o}: the alias and the table differ. */
    private static final String ALIASED_FROM_PIPELINE = """
            version: tapstate/v1
            kind: pipeline
            id: wide
            source: [ orders_src, customers_src ]
            transforms:
              - id: widen
                type: join
                from: { o: orders, c: customers }
                engine: builtin
                sql: |
                  SELECT o.id AS order_id, c.name AS customer_name
                  FROM orders o LEFT JOIN customers c ON o.customer_ref = c.cust_ref
            serve:
              from: widen
              sync: [ { id: sync_1, source: orders_dest } ]
            """;

    /** A projection with no fact key in it, written into a sink with the given write mode. */
    private static String unkeyedInto(String writeMode) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: wide
                source: [ orders_src, customers_src ]
                transforms:
                  - id: widen
                    type: join
                    from: { o: orders, c: customers }
                    engine: builtin
                    sql: |
                      SELECT o.region AS total, c.name AS customer_name
                      FROM o LEFT JOIN c ON o.customer_ref = c.cust_ref
                serve:
                  from: widen
                  sync: [ { id: sync_1, source: orders_dest, write_mode: %s } ]
                """.formatted(writeMode);
    }

    private static final String JOIN_PIPELINE =
            pipeline("SELECT o.id AS order_id, c.name AS customer_name");

    private static final String COMPUTED_COLUMN_PIPELINE =
            pipeline("SELECT o.id AS order_id, UPPER(c.name) AS shout");

    private static final String UNKEYED_PIPELINE =
            pipeline("SELECT o.customer_ref AS ref_out, c.name AS customer_name");

    private static final String EXPRESSION_KEY_PIPELINE =
            pipeline("SELECT UPPER(o.id) AS order_id, c.name AS customer_name");

    private static final String DIMENSION_KEY_PUBLISHED_PIPELINE =
            pipeline("SELECT o.id AS order_id, c.id AS customer_id, c.name AS customer_name");

    private static final String COMPOSITE_KEY_PIPELINE =
            pipeline("SELECT o.region AS region, o.id AS order_id, c.name AS customer_name");

    private static final String HALF_COMPOSITE_KEY_PIPELINE =
            pipeline("SELECT o.id AS order_id, c.name AS customer_name");

    /** Builds the pipeline and returns the target models the serve sink was bound with. */
    private static Map<String, TargetTable> bind(String pipeline) {
        return bind(pipeline, List.of("id"));
    }

    /** The same, with the fact table declaring {@code factKey} as its primary key. */
    private static Map<String, TargetTable> bind(String pipeline, List<String> factKey) {
        InMemoryStorePort store = validated(ORDERS_SRC, CUSTOMERS_SRC, TARGET, pipeline);
        discovered(store, "orders_src", "orders", factKey,
                field("id", "bigint"), field("region", "varchar"), field("customer_ref", "bigint"));
        discovered(store, "customers_src", "customers", List.of("id"),
                field("id", "bigint"), field("cust_ref", "bigint"), field("name", "varchar"));

        Map<String, Map<String, TargetTable>> captured = new LinkedHashMap<>();
        new StoreBackedDagSource(store, capturing(captured)).dagFor("wide");
        return captured.getOrDefault("mongodb", Map.of());
    }

    private static TargetTable bindJoinedDecimal(String pipeline) {
        InMemoryStorePort store = validated(ORDERS_SRC, CUSTOMERS_SRC, TARGET, pipeline);
        discovered(store, "orders_src", "orders", List.of("id"),
                new SourceField("id", "bigint", TapstateType.INT64), field("customer_ref", "bigint"),
                new SourceField("price", "decimal(10,2)", TapstateType.DECIMAL),
                new SourceField("other_price", "decimal(12,3)", TapstateType.DECIMAL),
                new SourceField("undeclared_price", null, TapstateType.DECIMAL));
        discovered(store, "customers_src", "customers", List.of("id"),
                field("id", "bigint"), field("cust_ref", "bigint"), field("name", "varchar"));
        Map<String, Map<String, TargetTable>> captured = new LinkedHashMap<>();

        new StoreBackedDagSource(store, capturing(captured)).dagFor("wide");

        return captured.get("mongodb").get("widen");
    }

    private static StoreBackedDagSource.SinkWriterBinder capturing(
            Map<String, Map<String, TargetTable>> into) {
        return new StoreBackedDagSource.SinkWriterBinder() {
            @Override
            public SupplierEx<SinkWriter> bind(String connectorId,
                    Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                    TargetTable target, PipelineNode node) {
                return (SupplierEx<SinkWriter>) () -> null;
            }

            @Override
            public SupplierEx<SinkWriter> bind(String connectorId,
                    Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                    Map<String, TargetTable> targets, PipelineNode node) {
                into.put(connectorId, targets);
                return (SupplierEx<SinkWriter>) () -> null;
            }
        };
    }

    private static List<String> keyOf(TargetTable target) {
        List<String> key = new ArrayList<>();
        for (TargetField field : target.fields()) {
            if (field.primaryKey()) {
                key.add(field.name());
            }
        }
        return key;
    }

    private static List<String> namesOf(TargetTable target) {
        return target.fields().stream().map(TargetField::name).toList();
    }

    private static String typeOf(TargetTable target, String name) {
        for (TargetField field : target.fields()) {
            if (field.name().equals(name)) {
                return field.type();
            }
        }
        throw new IllegalStateException("no field named '" + name + "'");
    }

    private static SourceField field(String name, String type) {
        return new SourceField(name, type);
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
