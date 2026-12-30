package io.tapstate.core.dsl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.aggregate.AggregateError;
import io.tapstate.core.dsl.aggregate.AggregateStepSpec;
import io.tapstate.core.dsl.aggregate.ValueType;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class AggregateStepRulesTest {

    private static final String SOURCE = """
            version: tapstate/v1
            kind: source
            id: src_orders
            connector: mysql
            mode: cdc
            tables: [ orders, refunds ]
            """;
    private static final String TARGET = """
            version: tapstate/v1
            kind: source
            id: tgt
            connector: postgres
            """;

    private static final Map<String, ValueType> ORDERS = columns();

    private static Map<String, ValueType> columns() {
        Map<String, ValueType> columns = new LinkedHashMap<>();
        columns.put("id", ValueType.INT64);
        columns.put("region", ValueType.of(TapstateType.STRING));
        columns.put("status", ValueType.of(TapstateType.STRING));
        columns.put("amount", ValueType.decimal(2));
        columns.put("qty", ValueType.INT64);
        columns.put("updated_at", ValueType.of(TapstateType.DATETIME));
        return columns;
    }

    private static String pipeline(String transforms) {
        return pipeline(transforms, "sync: [ { id: dw, source: tgt, write_mode: upsert, on_full_load: clear } ]");
    }

    private static String pipeline(String transforms, String sync) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: sales
                source: src_orders
                transforms:
                %s
                serve:
                  from: by_region
                  %s
                """.formatted(transforms.stripTrailing(), sync);
    }

    private static List<Resource> batch(String transforms, String sync) {
        DslParser parser = new DslParser();
        return List.of(parser.parse(SOURCE), parser.parse(TARGET), parser.parse(pipeline(transforms, sync)));
    }

    private static final String BY_REGION = """
              - id: by_region
                from: [ orders ]
                type: aggregate
                key: [ id ]
                fields: { orders: { count: true } }
            """;

    @Test
    void aReplacementCannotEraseAnAggregateName() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> Workspace.of(batch(BY_REGION,
                "sync: [{id: dw, source: tgt, write_mode: upsert, on_full_load: clear,"
                        + " rename: {replace: {from: by_region, to: ''}}}]")))
                .isInstanceOfSatisfying(DslException.class, failure ->
                        org.assertj.core.api.Assertions.assertThat(failure.code()).isEqualTo(DslError.ILLEGAL_VALUE));
        Workspace.of(batch(BY_REGION, "sync: [{id: dw, source: tgt, write_mode: upsert, on_full_load: clear,"
                + " rename: {map: {src_orders.by_region: summary}, replace: {from: by_region, to: ''}}}]"));
    }

    @Test
    @DisplayName("a target that keeps its rows through a full load is refused, whether it says append or says nothing")
    void aTargetThatKeepsItsRowsIsRefused() {
        refused(() -> Workspace.of(batch(BY_REGION, "sync: [ { id: dw, source: tgt, write_mode: upsert } ]")),
                AggregateError.REBUILD_NEEDS_CLEAR, Map.of("step", "by_region", "target", "dw", "policy", "append"));
        refused(() -> Workspace.of(batch(BY_REGION,
                        "sync: [ { id: dw, source: tgt, write_mode: upsert, on_full_load: append } ]")),
                AggregateError.REBUILD_NEEDS_CLEAR, Map.of("step", "by_region", "target", "dw", "policy", "append"));
    }

    @Test
    @DisplayName("a target reading the step through a pattern is refused as if it named the step")
    void aTargetReadingTheStepThroughAPatternIsRefused() {
        refused(() -> Workspace.of(servedFrom("/by_.*/")),
                AggregateError.REBUILD_NEEDS_CLEAR, Map.of("step", "by_region", "target", "dw", "policy", "append"));
        refused(() -> Workspace.of(servedFrom("/.*/")),
                AggregateError.REBUILD_NEEDS_CLEAR, Map.of("step", "by_region", "target", "dw", "policy", "append"));
    }

    private static List<Resource> servedFrom(String from) {
        DslParser parser = new DslParser();
        return List.of(parser.parse(SOURCE), parser.parse(TARGET), parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: sales
                source: src_orders
                transforms:
                %s
                serve:
                  from: [ %s ]
                  sync: [ { id: dw, source: tgt, write_mode: upsert } ]
                """.formatted(BY_REGION.stripTrailing(), from)));
    }

    @Test
    @DisplayName("a target that clears, or refuses a full load while it holds rows, is accepted")
    void aTargetThatClearsOrFailsIsAccepted() {
        assertThatCode(() -> Workspace.of(batch(BY_REGION,
                "sync: [ { id: dw, source: tgt, write_mode: upsert, on_full_load: clear } ]")))
                .doesNotThrowAnyException();
        assertThatCode(() -> Workspace.of(batch(BY_REGION,
                "sync: [ { id: dw, source: tgt, write_mode: upsert, on_full_load: fail } ]")))
                .doesNotThrowAnyException();
    }

    private static List<Resource> batch(String transforms) {
        DslParser parser = new DslParser();
        return List.of(parser.parse(SOURCE), parser.parse(TARGET), parser.parse(pipeline(transforms)));
    }

    private static TransformBody.Aggregate step(String payload) {
        PipelineResource pipeline = (PipelineResource) new DslParser().parse(pipeline("""
                  - id: by_region
                    from: [ orders ]
                    type: aggregate
                """ + payload));
        return (TransformBody.Aggregate) ((Step.Inline) pipeline.transforms().getFirst()).body();
    }

    private static void refused(Runnable action, AggregateError code, Map<String, Object> args) {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(TapstateException.class, error -> {
            assertThat(error.code()).isEqualTo(code);
            assertThat(error.args()).containsOnlyKeys(code.placeholders()).containsAllEntriesOf(args);
        });
    }

    @Test
    @DisplayName("a filter above the step is refused, naming the filter and pointing at where")
    void aFilterAboveTheStepIsRefused() {
        refused(() -> Workspace.of(batch("""
                  - { id: open, from: [ orders ], type: filter, expr: "after.status == 'open'" }
                  - { id: slim, from: [ open ], type: map, fields: { note: false } }
                  - id: by_region
                    from: [ slim ]
                    type: aggregate
                    key: [ id ]
                    fields: { orders: { count: true } }
                """)), AggregateError.UPSTREAM_FILTER_UNSAFE,
                Map.of("step", "by_region", "filter", "open", "source", "src_orders"));
    }

    @Test
    @DisplayName("a filter downstream of the step is refused because aggregate output updates carry no before image")
    void aFilterDownstreamOfTheStepIsRefused() {
        assertThatThrownBy(() -> Workspace.of(batch("""
                  - id: by_region
                    from: [ orders ]
                    type: aggregate
                    key: [ id ]
                    groupBy: { region: $region }
                    fields: { order_count: { count: true } }
                  - { id: enriched, from: [ by_region ], type: map, fields: { label: $region } }
                  - { id: big_only, from: [ enriched ], type: filter, expr: "after.order_count > 1" }
                """)))
                .isInstanceOfSatisfying(DslException.class, error -> {
                    assertThat(error.code()).isEqualTo(DslError.COMPOSITION);
                    assertThat(error.path()).isEqualTo("transforms[2].from");
                    assertThat(String.valueOf(error.args().get("detail")))
                            .contains("big_only", "by_region");
                });
    }

    @Test
    @DisplayName("a source table, and a map or union over source tables, are inputs the step accepts")
    void statelessInputsAreAccepted() {
        assertThatCode(() -> Workspace.of(batch("""
                  - { id: both, from: [ orders, refunds ], type: union }
                  - { id: slim, from: [ both ], type: map, fields: { note: false } }
                  - id: by_region
                    from: [ slim ]
                    type: aggregate
                    key: [ id ]
                    fields: { orders: { count: true } }
                """))).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("an expansion anywhere between the tables and the step is refused, naming the step and its kind")
    void aStepThatChangesRowCountIsRefusedAsInput() {
        refused(() -> Workspace.of(batch("""
                  - { id: lines, from: [ orders ], type: unwind, path: items, element_key: sku }
                  - { id: kept, from: [ lines ], type: map, fields: { note: false } }
                  - id: by_region
                    from: [ kept ]
                    type: aggregate
                    key: [ id ]
                    fields: { orders: { count: true } }
                """)), AggregateError.INPUT_NOT_SUPPORTED,
                Map.of("step", "by_region", "from", "lines", "kind", "unwind"));
    }

    @Test
    @DisplayName("two inputs are refused: the rows have to be merged by a union the author wrote")
    void twoInputsAreRefused() {
        refused(() -> Workspace.of(batch("""
                  - id: by_region
                    from: [ orders, refunds ]
                    type: aggregate
                    key: [ id ]
                    fields: { orders: { count: true } }
                """)), AggregateError.INPUT_NOT_SUPPORTED, Map.of("step", "by_region"));
    }

    @Test
    @DisplayName("a name used for a group and for a field is refused")
    void aNameUsedTwiceIsRefused() {
        refused(() -> Workspace.of(batch("""
                  - id: by_region
                    from: [ orders ]
                    type: aggregate
                    groupBy: { region: $region }
                    fields: { region: { count: true } }
                """)), AggregateError.NAME_CONFLICT, Map.of("step", "by_region", "name", "region"));
    }

    @Test
    @DisplayName("a step with more fields than one row can carry is refused before it runs")
    void aStepWithTooManyFieldsIsRefused() {
        StringBuilder fields = new StringBuilder();
        for (int i = 0; i < 65; i++) {
            fields.append(i == 0 ? "" : ", ").append("n").append(i).append(": { count: true }");
        }
        refused(() -> Workspace.of(batch("""
                  - id: by_region
                    from: [ orders ]
                    type: aggregate
                    groupBy: { region: $region }
                    fields: { %s }
                """.formatted(fields))), AggregateError.TOO_MANY_FIELDS,
                Map.of("step", "by_region", "count", 65, "limit", 64));
        assertThatCode(() -> Workspace.of(batch("""
                  - id: by_region
                    from: [ orders ]
                    type: aggregate
                    groupBy: { region: $region }
                    fields: { %s }
                """.formatted(fields.substring(0, fields.lastIndexOf(", ")))))).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("the output is the group names in order as the key, then the fields with their result types")
    void theOutputShapeIsGroupsThenTypedFields() {
        AggregateStepSpec spec = AggregateStepRules.compile("by_region", step("""
                    where: "=after.status != 'cancelled'"
                    groupBy:
                      region: $region
                      big: "=after.qty > 10"
                    fields:
                      orders: { count: true }
                      revenue: { sum: $amount }
                      units: { sum: $qty }
                      latest: { last: { value: $status, by: $updated_at } }
                """), ORDERS, true, List.of("id"), "orders");

        assertThat(spec.key()).containsExactly("id");
        assertThat(spec.where()).isEqualTo("after.status != 'cancelled'");
        assertThat(spec.outputKey()).containsExactly("region", "big");
        assertThat(spec.outputColumns()).containsExactly(
                Map.entry("region", ValueType.of(TapstateType.STRING)),
                Map.entry("big", ValueType.of(TapstateType.BOOLEAN)),
                Map.entry("orders", ValueType.INT64),
                Map.entry("revenue", ValueType.decimal(2)),
                Map.entry("units", ValueType.INT64),
                Map.entry("latest", ValueType.of(TapstateType.STRING)));
    }

    @Test
    @DisplayName("with no group names the one row is keyed by a column holding the step's id")
    void noGroupNamesIsOneGroupKeyedByTheStep() {
        AggregateStepSpec spec = AggregateStepRules.compile("totals",
                step("    fields: { orders: { count: true } }\n"), ORDERS, true, List.of("id"), "orders");

        assertThat(spec.global()).isTrue();
        assertThat(spec.groupNames()).isEmpty();
        assertThat(spec.outputKey()).as("a row with no key column is written as a new row every time")
                .containsExactly("aggregate");
        assertThat(spec.outputColumns()).containsExactly(
                Map.entry("aggregate", ValueType.of(TapstateType.STRING)),
                Map.entry("orders", ValueType.INT64));
    }

    @Test
    @DisplayName("with no group names a field cannot take the name of the column that keys the row")
    void aFieldNamedAsTheKeyOfTheOneRowIsRefused() {
        refused(() -> Workspace.of(batch("""
                  - id: by_region
                    from: [ orders ]
                    type: aggregate
                    fields: { aggregate: { count: true } }
                """)), AggregateError.NAME_CONFLICT, Map.of("step", "by_region", "name", "aggregate"));
    }

    @Test
    @DisplayName("the step's own key wins over the input's, and an input without a key needs one")
    void theKeyIsTheStepsOrTheInputs() {
        TransformBody.Aggregate keyed = step("""
                    key: [ id, region ]
                    fields: { orders: { count: true } }
                """);
        TransformBody.Aggregate unkeyed = step("    fields: { orders: { count: true } }\n");

        assertThat(AggregateStepRules.compile("s", keyed, ORDERS, true, List.of("id"), "orders").key())
                .containsExactly("id", "region");
        refused(() -> AggregateStepRules.compile("s", unkeyed, ORDERS, true, List.of(), "orders"),
                AggregateError.KEY_REQUIRED, Map.of("step", "s", "from", "orders"));
    }

    @Test
    @DisplayName("a key column the input does not have is refused when the input's columns are known")
    void aKeyColumnTheInputLacksIsRefused() {
        TransformBody.Aggregate body = step("""
                    key: [ order_id ]
                    fields: { orders: { count: true } }
                """);

        refused(() -> AggregateStepRules.compile("s", body, ORDERS, true, List.of("id"), "orders"),
                AggregateError.EXPRESSION_INVALID, Map.of("step", "s", "field", "key", "part", "key"));
        assertThatCode(() -> AggregateStepRules.compile("s", body, Map.of(), false, List.of(), "orders"))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("a group expression that does not check against the input is refused under the group's name")
    void aGroupExpressionThatDoesNotCheckIsRefused() {
        TransformBody.Aggregate body = step("""
                    groupBy: { bucket: "=after.region + 1" }
                    fields: { orders: { count: true } }
                """);

        refused(() -> AggregateStepRules.compile("s", body, ORDERS, true, List.of("id"), "orders"),
                AggregateError.EXPRESSION_INVALID, Map.of("step", "s", "field", "bucket", "part", "groupBy"));
    }

    @Test
    @DisplayName("a field's refusal is restated under the step: a sum over a string, and a sum of unknown type")
    void aFieldRefusalNamesTheStep() {
        TransformBody.Aggregate overString = step("    fields: { total: { sum: $region } }\n");
        TransformBody.Aggregate overUnknown = step("    fields: { total: { sum: $mystery } }\n");

        refused(() -> AggregateStepRules.compile("s", overString, ORDERS, true, List.of("id"), "orders"),
                AggregateError.EXPRESSION_INVALID, Map.of("step", "s", "field", "total"));
        refused(() -> AggregateStepRules.compile("s", overUnknown, Map.of(), false, List.of("id"), "orders"),
                AggregateError.TYPE_UNKNOWN, Map.of("step", "s", "field", "total", "expression", "$mystery"));
    }

    @Test
    @DisplayName("the filter steps above the step are found through maps and unions, nearest first")
    void filtersUpstreamAreFound() {
        List<Resource> batch = batch("""
                  - { id: open, from: [ orders ], type: filter, expr: "after.status == 'open'" }
                  - { id: slim, from: [ open ], type: map, fields: { note: false } }
                  - { id: paid, from: [ slim ], type: filter, expr: "after.qty > 0" }
                  - id: by_region
                    from: [ paid ]
                    type: aggregate
                    key: [ id ]
                    fields: { orders: { count: true } }
                """);
        Map<String, Resource> byId = new LinkedHashMap<>();
        batch.forEach(resource -> byId.put(resource.id(), resource));

        assertThat(AggregateStepRules.filtersUpstream("by_region", (PipelineResource) byId.get("sales"), byId))
                .containsExactly("paid", "open");
    }
}
