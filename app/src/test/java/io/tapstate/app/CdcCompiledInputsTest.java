package io.tapstate.app;

import io.tapstate.control.core.CdcStartEvidence;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceIndex;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class CdcCompiledInputsTest {
    private final DslParser parser = new DslParser();
    private final InMemoryStorePort stores = new InMemoryStorePort();

    @Test
    void filterRetractionUsesUpdateEvidenceEvenIfTheSourceDoesNotEmitDeletes() {
        var subjects = compile("""
                transforms:
                  - { id: guarded, type: filter, from: orders, expr: "after.category == 'retained'" }
                serve:
                  from: guarded
                  sync: [{ source: sink }]
                """);
        assertThat(subjects).hasSize(1);
        var input = subjects.getFirst();
        assertThat(input.selection().sourceId()).isEqualTo("src");
        assertThat(input.table()).isEqualTo("orders");
        assertThat(input.requirement().event()).isEqualTo(Op.UPDATE);
        assertThat(input.requirement().path()).contains("id", "category");
        assertThat(CdcStartEvidence.evaluate(input.requirement().requirement(), input.requirement().pathEvidence(),
                false, CdcEventCapability.Emission.UNKNOWN,
                new CdcEventCapability(CdcEventCapability.Emission.SUPPORTED, CdcEventCapability.BeforeImage.NONE)))
                .isEqualTo(CdcStartEvidence.Decision.BLOCK);
    }

    @Test
    void anOperationOnlyFilterDoesNotInventAnOldValueRequirement() {
        assertThat(compile("""
                transforms:
                  - { id: guarded, type: filter, from: orders, expr: "op == 'u'" }
                serve:
                  from: guarded
                  sync: [{ source: sink }]
                """)).isEmpty();
    }

    @Test
    void unwindBlocksMissingBeforeOnUpdatesThatAnOperationFilterForwards() {
        String unwind = "  - { id: expanded, type: unwind, from: %s, path: items, include_array_index: ordinal, element_type: string }\n";
        String sink = "serve: { from: expanded, sync: [{ source: sink }] }\n";
        var direct = compile("transforms:\n" + unwind.formatted("orders") + sink);
        var filtered = compile("""
                transforms:
                  - { id: selected, type: filter, from: orders, expr: "op == 'u'" }
                """ + unwind.formatted("selected") + sink);
        var missing = new CdcEventCapability(CdcEventCapability.Emission.SUPPORTED, CdcEventCapability.BeforeImage.NONE);
        for (var route : List.of(direct, filtered)) {
            assertThat(route).filteredOn(input -> input.requirement().step().equals("expanded")
                    && input.requirement().event() == Op.UPDATE).singleElement().satisfies(input ->
                    assertThat(CdcStartEvidence.evaluate(input.requirement().requirement(), input.requirement().pathEvidence(),
                            false, CdcEventCapability.Emission.UNKNOWN, missing)).isEqualTo(CdcStartEvidence.Decision.BLOCK));
        }
        assertThat(filtered).noneMatch(input -> input.requirement().step().equals("expanded")
                && input.requirement().event() == Op.DELETE);
    }

    @Test
    void anUnprovenPredicateCannotTurnMissingImagesIntoAHardRefusal() {
        var subjects = compile("""
                transforms:
                  - { id: guarded, type: filter, from: orders, expr: "after.category == after.category" }
                serve:
                  from: guarded
                  sync: [{ source: sink }]
                """);
        assertThat(subjects).singleElement().satisfies(input -> {
            assertThat(input.requirement().pathEvidence()).isEqualTo(CdcStartEvidence.PathEvidence.UNKNOWN);
            assertThat(CdcStartEvidence.evaluate(input.requirement().requirement(), input.requirement().pathEvidence(),
                    false, CdcEventCapability.Emission.UNKNOWN,
                    new CdcEventCapability(CdcEventCapability.Emission.SUPPORTED, CdcEventCapability.BeforeImage.NONE)))
                    .isEqualTo(CdcStartEvidence.Decision.WARN);
        });
    }

    @Test
    void softDeleteNeedsTheSourceRowIdentityAndDefaultSyncDoesNotAddAnUpdateRequirement() {
        var subjects = compile("""
                transforms:
                  - { id: guarded, type: map, from: orders, soft_delete: deleted }
                serve:
                  from: guarded
                  sync: [{ source: sink }]
                """);
        assertThat(subjects).singleElement().satisfies(input -> {
            assertThat(input.requirement().event()).isEqualTo(Op.DELETE);
            assertThat(input.requirement().path()).isEqualTo("id");
            assertThat(input.requirement().requirement()).isEqualTo(CdcStartEvidence.Requirement.OLD_COLUMNS);
        });
    }

    @Test
    void defaultKeyedSyncNeedsOldIdentityOnlyForDelete() {
        assertThat(compile("""
                serve:
                  from: orders
                  sync: [{ source: sink, write_mode: upsert }]
                """)).singleElement().satisfies(input -> {
            assertThat(input.requirement().event()).isEqualTo(Op.DELETE);
            assertThat(input.requirement().path()).isEqualTo("id");
        });
    }

    @Test
    void appendSyncDoesNotRequireOldIdentity() {
        assertThat(compile("""
                serve:
                  from: orders
                  sync: [{ source: sink, write_mode: append }]
                """)).isEmpty();
    }

    @Test
    void explicitMatchRequiresTheOldKeyForSingleAndParallelWriters() {
        for (int parallelism : List.of(1, 4)) {
            var subjects = compile("""
                    serve:
                      from: orders
                      sync:
                        - { source: sink, write_mode: upsert, match_fields: [id], execution: { parallelism: %d } }
                    """.formatted(parallelism));
            assertThat(subjects).hasSize(2).allSatisfy(input -> {
                assertThat(input.requirement().path()).isEqualTo("id");
                assertThat(input.requirement().pathEvidence()).isEqualTo(CdcStartEvidence.PathEvidence.AVAILABLE);
            });
            assertThat(subjects).extracting(input -> input.requirement().event())
                    .containsExactlyInAnyOrder(Op.UPDATE, Op.DELETE);
        }
    }

    @Test
    void onlyTheSelectedFilterGuardMakesItsUnprovenOldPredicateAStartRefusal() {
        String pipeline = """
                transforms:
                  - { id: admitted, type: filter, from: orders, expr: "after.id >= 0" }
                serve:
                  from: admitted
                  sync: [{ source: sink, write_mode: upsert%s }]
                """;
        assertThat(compile(pipeline.formatted(""))).singleElement().satisfies(input ->
                assertThat(input.requirement().pathEvidence()).isEqualTo(CdcStartEvidence.PathEvidence.UNKNOWN));
        assertThat(compile(pipeline.formatted(", match_fields: [id]"))).singleElement().satisfies(input -> {
            assertThat(input.requirement().event()).isEqualTo(Op.UPDATE);
            assertThat(input.requirement().path()).isEqualTo("id");
            assertThat(input.requirement().pathEvidence()).isEqualTo(CdcStartEvidence.PathEvidence.AVAILABLE);
        });
    }

    @Test
    void theAlternateViewIdentityUsesTheSelectedColumnForUpdateAndDelete() {
        var subjects = compile("""
                view:
                  id: order_view
                  from: orders
                  primary_key: category
                  storage: { warm: { collection: order_view } }
                """);
        assertThat(subjects).hasSize(2).allSatisfy(input -> {
            assertThat(input.requirement().step()).isEqualTo("order_view");
            assertThat(input.requirement().path()).isEqualTo("category");
        });
        assertThat(subjects).extracting(input -> input.requirement().event())
                .containsExactlyInAnyOrder(Op.UPDATE, Op.DELETE);
    }

    @Test
    void aggregateDeleteNeedsTheMemberKeyWithoutRequiringOldMeasureValues() {
        var subjects = compile("""
                transforms:
                  - id: totals
                    type: aggregate
                    from: orders
                    key: [id]
                    groupBy: { category: $category }
                    fields: { total: { count: true } }
                serve:
                  from: totals
                  sync: [{ source: sink }]
                """);
        assertThat(subjects).hasSize(2).allSatisfy(input -> {
            assertThat(input.requirement().path()).isEqualTo("id");
            assertThat(input.requirement().pathEvidence()).isEqualTo(CdcStartEvidence.PathEvidence.AVAILABLE);
        });
        assertThat(subjects).filteredOn(input -> input.requirement().event() == Op.DELETE)
                .singleElement().satisfies(input -> assertThat(input.requirement().requirement())
                        .isEqualTo(CdcStartEvidence.Requirement.OLD_COLUMNS));
        assertThat(subjects).filteredOn(input -> input.requirement().event() == Op.UPDATE)
                .singleElement().satisfies(input -> assertThat(input.requirement().requirement())
                        .isEqualTo(CdcStartEvidence.Requirement.OLD_COLUMNS_IF_KEY_MOVES));
    }

    @Test
    void joinRetractionsUseEachCompiledInputAndKeepPotentialMovesUnproven() {
        stores.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: dimension
                connector: fixture
                tables: [categories]
                """));
        var subjects = compile("[src, dimension]", """
                transforms:
                  - id: joined
                    type: join
                    from: { o: orders, c: categories }
                    engine: builtin
                    sql: |
                      SELECT o.id AS order_id, c.category AS category
                      FROM o LEFT JOIN c ON o.category = c.category
                serve:
                  from: joined
                  sync: [{ source: sink }]
                """);
        assertThat(subjects).filteredOn(input -> input.requirement().event() == Op.DELETE)
                .hasSize(2)
                .anySatisfy(input -> {
                    assertThat(input.table()).isEqualTo("orders");
                    assertThat(input.requirement().path()).isEqualTo("id");
                })
                .anySatisfy(input -> {
                    assertThat(input.table()).isEqualTo("categories");
                    assertThat(input.requirement().path()).contains("category");
                });
        assertThat(subjects).filteredOn(input -> input.requirement().event() == Op.UPDATE)
                .hasSize(2).allSatisfy(input -> assertThat(input.requirement().requirement())
                        .isEqualTo(CdcStartEvidence.Requirement.OLD_COLUMNS_IF_KEY_MOVES));
    }

    @Test
    void aSharedSubtreeNeedsTheParentAndChildColumnsAtEachLevel() {
        stores.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: dimension
                connector: fixture
                tables: [categories]
                """));
        var inputs = compile("[src, dimension]", """
                transforms:
                  - id: assembled
                    type: nest
                    from: { root: src.orders, category: dimension.categories, peers: src.orders }
                    root:
                      from: root
                      embed:
                        - from: category
                          on: {category: category}
                          as: object
                          path: shared
                          trackKeyChanges: true
                          embed:
                            - from: peers
                              on: {category: category}
                              as: array
                              path: peers
                              trackKeyChanges: true
                serve:
                  from: assembled
                  sync: [{ source: sink, write_mode: upsert }]
                """);
        var guards = inputs.stream().filter(i -> i.requirement().event() == Op.UPDATE
                && i.requirement().step().equals("assembled")).toList();
        assertThat(guards).filteredOn(i -> i.table().equals("orders")).extracting(i -> i.requirement().path())
                .contains("id, category");
        assertThat(guards).filteredOn(i -> i.table().equals("categories")).extracting(i -> i.requirement().path())
                .contains("category");
    }

    @Test
    void aTrackedNestRequiresTheSelectedRootKeyOnTheOriginalSourceTable() {
        stores.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: dimension
                connector: fixture
                tables: [categories]
                """));
        var inputs = compile("[src, dimension]", """
                transforms:
                  - id: assembled
                    type: nest
                    from: { root: src.orders, child: dimension.categories }
                    root:
                      from: root
                      key: [id]
                      trackKeyChanges: true
                      embed:
                        - { from: child, on: {category: category}, as: array, path: children, key: [category] }
                serve:
                  from: assembled
                  sync: [{ source: sink, write_mode: upsert }]
                """);
        assertThat(inputs).filteredOn(item -> item.requirement().step().equals("assembled")
                && item.requirement().event() == Op.UPDATE && item.table().equals("orders"))
                .isNotEmpty().allSatisfy(item -> {
                    assertThat(item.selection().sourceId()).isEqualTo("src");
                    assertThat(item.requirement().path()).contains("id");
                });
    }

    @Test
    void aComputedPriorValueIsAnUpdateObligationEvenWhenOtherFieldsUseOnlyTheCurrentRow() {
        var inputs = compile("""
                transforms:
                  - id: projected
                    type: map
                    from: orders
                    fields: { previous: "=before.category", current: "=after.category", renamed: $id }
                    soft_delete: deleted
                serve: { from: projected, sync: [{ source: sink }] }
                """);
        assertThat(inputs).filteredOn(item -> item.requirement().step().equals("projected"))
                .anySatisfy(item -> {
                    assertThat(item.requirement().event()).isEqualTo(Op.UPDATE);
                    assertThat(item.requirement().path()).isEqualTo("category");
                }).anySatisfy(item -> {
                    assertThat(item.requirement().event()).isEqualTo(Op.DELETE);
                    assertThat(item.requirement().path()).contains("id", "category");
                });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void anUnwindNeedsANonNullUniqueColumnToProveFullSourceShape(boolean proven) {
        var inputs = compile("[{ id: src, srs: false }]", """
                transforms:
                  - { id: expanded, from: orders, type: unwind, path: items, include_array_index: ordinal, element_type: string }
                serve: { from: expanded, sync: [{ source: sink }] }
                """, proven ? List.of(List.of("category")) : List.of());
        assertThat(inputs).filteredOn(item -> item.requirement().step().equals("expanded"))
                .hasSize(2).allSatisfy(item -> {
                    assertThat(item.table()).isEqualTo("orders");
                    assertThat(item.requirement().requirement()).isEqualTo(CdcStartEvidence.Requirement.FULL_OLD_ROW);
                    assertThat(item.requirement().pathEvidence()).isEqualTo(proven
                            ? CdcStartEvidence.PathEvidence.AVAILABLE : CdcStartEvidence.PathEvidence.SPARSE_UNPROVEN);
                });
    }

    @Test
    void aSingleTableAliasedNestInputResolvesItsDiscoveredKeyForCdcStartInputs() {
        stores.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: hpi
                connector: fixture
                """));
        stores.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: sink
                connector: mongodb
                """));
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: aliased_nest_cdc
                source:
                  - id: hpi
                    as: input_root
                    srs: false
                    nodeConfig: { batchReadThreadSize: 4 }
                  - id: hpi
                    srs: false
                transforms:
                  - id: assembled
                    type: nest
                    from:
                      root: input_root.orders
                      child: hpi.categories
                    root:
                      from: root
                      trackKeyChanges: true
                      embed:
                        - { from: child, on: { category: category }, as: array, path: children }
                serve:
                  from: assembled
                  sync: [{ source: sink, write_mode: upsert }]
                """);
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 1);
        var orders = new SourceTable("orders",
                List.of(new SourceField("id", "integer", TapstateType.INT64),
                        new SourceField("category", "string", TapstateType.STRING)),
                List.of("id"), List.of());
        var categories = new SourceTable("categories",
                List.of(new SourceField("category", "string", TapstateType.STRING)),
                List.of("category"), List.of());
        var reader = new StoreBackedDagSource(stores, NestSettings.defaults(), stores.artifacts());

        var inputs = reader.cdcStartInputs(pipeline, stores.artifacts(),
                source -> new SourceModel(List.of(orders, categories)), scope);

        assertThat(inputs).filteredOn(item -> item.requirement().step().equals("assembled")
                && item.requirement().event() == Op.UPDATE && item.table().equals("orders"))
                .isNotEmpty().allSatisfy(item -> {
                    assertThat(item.selection().sourceId()).isEqualTo("input_root");
                    assertThat(item.requirement().path()).contains("id");
                });
    }

    @Test
    void appendSyncStillCompilesCdcRequirementsForStatefulTransforms() {
        stores.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: dimension
                connector: fixture
                tables: [categories]
                """));
        assertThat(compile("""
                transforms:
                  - { id: scripted, type: js, from: orders, script: "return row;" }
                serve:
                  from: scripted
                  sync: [{ source: sink, write_mode: append }]
                """)).isEmpty();
        assertThat(compile("""
                transforms:
                  - { id: projected, type: map, from: orders, fields: { previous: "=before.category" } }
                serve:
                  from: projected
                  sync: [{ source: sink, write_mode: append }]
                """)).isEmpty();
        assertThat(compile("""
                transforms:
                  - { id: guarded, type: filter, from: orders, expr: "after.category == 'retained'" }
                serve:
                  from: guarded
                  sync: [{ source: sink, write_mode: append }]
                """)).isEmpty();
        assertThat(compile("""
                transforms:
                  - id: totals
                    type: aggregate
                    from: orders
                    groupBy: { category: $category }
                    fields: { total: { count: true } }
                serve:
                  from: totals
                  sync: [{ source: sink, write_mode: append }]
                """)).hasSize(2);
        assertThat(compile("[src, dimension]", """
                transforms:
                  - id: joined
                    type: join
                    from: { o: orders, c: categories }
                    engine: builtin
                    sql: |
                      SELECT o.id AS order_id, c.category AS category
                      FROM o LEFT JOIN c ON o.category = c.category
                serve:
                  from: joined
                  sync: [{ source: sink, write_mode: append }]
                """)).isNotEmpty();
        assertThat(compile("""
                transforms:
                  - { id: expanded, type: unwind, from: orders, path: items, include_array_index: ordinal, element_type: string }
                serve:
                  from: expanded
                  sync: [{ source: sink, write_mode: append }]
                """)).isNotEmpty();
        var chainedNests = compile("[src, dimension]", """
                transforms:
                  - id: first_nest
                    type: nest
                    from: { root: src.orders, child: dimension.categories }
                    root:
                      from: root
                      trackKeyChanges: true
                      embed:
                        - { from: child, on: { category: category }, as: array, path: children }
                  - id: second_nest
                    type: nest
                    from: { root: src.orders, child: dimension.categories }
                    root:
                      from: root
                      trackKeyChanges: true
                      embed:
                        - { from: child, on: { category: category }, as: array, path: copies }
                serve:
                  from: [first_nest, second_nest]
                  sync: [{ source: sink, write_mode: append }]
                """);
        assertThat(chainedNests).extracting(input -> input.requirement().step())
                .contains("first_nest", "second_nest");
    }

    @Test
    void primaryKeyAndAppendViewsAndAlternateAggregateKeysCompileExactRequirements() {
        assertThat(compile("""
                view:
                  id: primary_view
                  from: orders
                  primary_key: id
                  storage: { warm: { collection: primary_view } }
                """)).singleElement().satisfies(input -> {
            assertThat(input.requirement().event()).isEqualTo(Op.DELETE);
            assertThat(input.requirement().path()).isEqualTo("id");
        });
        assertThat(compile("""
                view:
                  id: append_view
                  from: orders
                  primary_key: id
                  write_mode: append
                  storage: { warm: { collection: append_view } }
                """)).isEmpty();
        assertThat(compile("""
                transforms:
                  - id: totals_by_category
                    type: aggregate
                    from: orders
                    key: [category]
                    groupBy: { category: $category }
                    fields: { total: { count: true } }
                serve:
                  from: totals_by_category
                  sync: [{ source: sink, write_mode: append }]
                """)).hasSize(2).allSatisfy(input -> {
            assertThat(input.requirement().path()).isEqualTo("category");
            assertThat(input.requirement().pathEvidence()).isEqualTo(CdcStartEvidence.PathEvidence.SPARSE_UNPROVEN);
        });
    }

    private List<StoreBackedDagSource.CdcStartInput> compile(String body) {
        return compile("[{ id: src, srs: false }]", body);
    }

    private List<StoreBackedDagSource.CdcStartInput> compile(String sources, String body) {
        return compile(sources, body, List.of());
    }

    private List<StoreBackedDagSource.CdcStartInput> compile(String sources, String body, List<List<String>> requiredKeys) {
        stores.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: src
                connector: fixture
                tables: [orders]
                """));
        stores.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: sink
                connector: mongodb
                """));
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: orders_flow
                source: %s
                """.formatted(sources) + body);
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 1);
        var table = new SourceTable("orders",
                List.of(new SourceField("id", "integer", TapstateType.INT64), new SourceField("category", "string", TapstateType.STRING)),
                List.of("id"), List.of(new SourceIndex(
                        """
                        __t__{"v":2,"key":{"category":1},"name":"category_key","unique":true}""",
                        List.of("category"), true)), null, requiredKeys);
        var reader = new StoreBackedDagSource(stores, NestSettings.defaults(), stores.artifacts());
        var category = new SourceTable("categories",
                List.of(new SourceField("category", "string", TapstateType.STRING)),
                List.of("category"), List.of());
        return reader.cdcStartInputs(pipeline, stores.artifacts(),
                source -> new SourceModel(List.of("dimension".equals(source.id()) ? category : table)), scope);
    }
}
