package io.tapstate.app;

import io.tapstate.adapters.transform.JsOutputAnalysis;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.NodeColumns;
import io.tapstate.core.dsl.NodeModelDerivation;
import io.tapstate.core.dsl.NodeModelEvidence;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class DraftModelScriptTest {
    @Test void executionProofFollowsTheScriptWhileRecordedColumnsKeepTheirOriginalInputs() {
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: scripted
                source: orders
                transforms:
                  - { id: reshape, from: orders, type: js, script: "function process(r){if(r.after){r.after.new_field='yes'; delete r.after.legacy;} return r;}" }
                  - { id: projected, from: reshape, type: map, fields: { published: "$new_field" } }
                  - { id: separate, from: orders, type: filter, expr: "true" }
                serve: { from: projected, sync: [{source: target}] }
                """);
        var input = new NodeModelDerivation.SourceNode("orders.t", "orders", "orders", "t", "t",
                NodeColumns.known(Map.of("id", "INT64 NOT NULL", "legacy", "STRING NOT NULL")));
        var sources = List.of(input);
        var bindings = Set.of("orders");
        var legacy = NodeModelDerivation.derive(pipeline, sources, bindings, Map.of(), false);
        var editor = NodeModelDerivation.deriveWithEvidence(pipeline, sources, bindings, Map.of(), false,
                Map.of(), JsOutputAnalysis.forDerivation());

        try (var calls = Mockito.mockStatic(NodeColumns.class, Mockito.CALLS_REAL_METHODS)) {
            var published = NodeModelDerivation.deriveForRecording(pipeline, sources, bindings, Map.of(), false,
                    Map.of(input.key(), NodeModelEvidence.source(input, List.of())), JsOutputAnalysis.forDerivation());
            assertThat(published.derivation()).isEqualTo(legacy);
            assertThat(published.outputs()).isEqualTo(editor.outputs());
            assertThat(published.outputs().get("reshape").fields()).containsKey("new_field").doesNotContainKey("legacy");
            assertThat(published.outputs().get("projected").fields().get("published").type()).isEqualTo(TapstateType.STRING);
            calls.verify(() -> NodeColumns.of(Mockito.eq("separate"), Mockito.any(), Mockito.anyMap(), Mockito.isNull()),
                    Mockito.times(1));
        }
    }

    @Test void twoTablesShareOneParsedScriptAndKeepSeparateOutputModels() {
        var store = new InMemoryStorePort();
        var names = List.of("orders", "contacts");
        store.artifacts().save(new SourceResource("input", null, "mysql", Map.of("host", "fixture"), SourceMode.CDC,
                names.stream().<TableRef>map(TableRef::literal).toList(), null, null));
        store.schemas().save(new DiscoveredSourceModel("input", "mysql", 1, new SourceModel(names.stream().map(name ->
                new SourceTable(name, List.of(new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField(name + "_only", "varchar", TapstateType.STRING)), List.of("id"), List.of())).toList())));
        String script = "function process(r){if(r.after){r.after.flag=true;} return r;}";
        var nodes = List.of(
                new PipelineDraft.Node("a", "source", "input", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("b", "source", "input", "contacts", Map.of(), Map.of()),
                new PipelineDraft.Node("script", "js", null, null, Map.of("script", script), Map.of()),
                new PipelineDraft.Node("target", "target", null, null, Map.of(), Map.of()));
        var graph = new PipelineDraft.Graph(nodes, List.of(new PipelineDraft.Edge("a-js", "a", "script"),
                new PipelineDraft.Edge("b-js", "b", "script"), new PipelineDraft.Edge("js-target", "script", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("shared_js", 1, 1, PipelineDraft.Mode.DAG, "shared", null, graph,
                null, null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        try (var parsing = Mockito.mockStatic(JsOutputAnalysis.class, Mockito.CALLS_REAL_METHODS)) {
            var plans = new DraftModelPlanner(store).plan(draft, Set.of("target"));
            assertThat(plans).hasSize(2);
            for (var plan : plans) {
                var json = (Map<?, ?>) JsonReader.parse(plan.deriveJson().get());
                assertThat(((Map<?, ?>) json.get("fieldEvidence")).keySet())
                        .isEqualTo(Set.of("id", "flag", plan.output().stream() + "_only"));
                assertThat((List<?>) json.get("candidateKeys")).hasSize(1);
            }
            parsing.verify(() -> JsOutputAnalysis.prepare(script), Mockito.times(1));
        }
    }

    @Test void opaqueAndDynamicScriptsKeepDownstreamModelsSafeAndStripWithdrawnUniqueIndexes() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("input", null, "mysql", Map.of("host", "fixture"), SourceMode.CDC,
                List.of(TableRef.literal("orders")), null, null));
        var uniqueOrderNo = new io.tapstate.spi.store.SourceIndex("uk_order_no", List.of("order_no"), true);
        store.schemas().save(new DiscoveredSourceModel("input", "mysql", 1, new SourceModel(List.of(
                new SourceTable("orders", List.of(
                        new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField("order_no", "varchar", TapstateType.STRING),
                        new SourceField("amount", "bigint", TapstateType.INT64)),
                        List.of("id"), List.of(uniqueOrderNo), null, List.of(List.of("order_no")))))));

        // 1. Opaque JS upstream of Aggregate must not throw AggregateError when columns are unproven.
        var opaqueAgg = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: opaque_agg
                source: input
                transforms:
                  - { id: js, from: input, type: js, script: "function process(r){ if(r.after){ helper(r); } return r; }" }
                  - id: agg
                    from: js
                    type: aggregate
                    key: [id]
                    groupBy: { g: "$id" }
                    fields: { total: { sum: "$amount" } }
                serve: { from: agg, sync: [{source: target}] }
                """);
        var sourceNode = new NodeModelDerivation.SourceNode("input.orders", "input", "input", "orders", "orders",
                NodeColumns.known(Map.of("id", "INT64 NOT NULL", "order_no", "STRING NOT NULL", "amount", "INT64 NOT NULL")));
        var aggResult = NodeModelDerivation.deriveWithEvidence(opaqueAgg, List.of(sourceNode), Set.of("input"), Map.of(),
                false, Map.of(), JsOutputAnalysis.forDerivation());
        assertThat(aggResult.derivation().nodes().get("js").authoredOutput().known()).isFalse();
        assertThat(aggResult.outputs().get("agg").uncertainty()).isEqualTo(NodeModelEvidence.Reason.UNKNOWN_OUTPUT);
        assertThat(aggResult.outputs().get("agg").scripts()).containsKey("js");

        // 1b. Arithmetic JS expressions now derive known output models and retain upstream keys.
        var arithmeticDraft = linearDraft("arith_js",
                "function process(r){ if(r.after){ r.after.x = r.after.amount + 1; } return r; }");
        var arithmeticJson = (Map<?, ?>) JsonReader.parse(new DraftModelPlanner(store).plan(arithmeticDraft, Set.of("target")).getFirst().deriveJson().get());
        assertThat(arithmeticJson.get("modelUncertainty")).isNull();
        assertThat(((Map<?, ?>) arithmeticJson.get("fieldEvidence")).keySet()).isEqualTo(Set.of("id", "order_no", "amount", "x"));
        assertThat((List<?>) arithmeticJson.get("candidateKeys")).isNotEmpty();

        // 2. Dynamic JS overwriting PK type and writing unknown keys strips indexes and updates TargetField type.
        var dynamicDraft = linearDraft("dynamic_js",
                "function process(r){ if(r.after){ r.after[r.after.order_no] = 1; r.after.id = 'text'; r.after.known = true; } return r; }");
        var dynamicJson = (Map<?, ?>) JsonReader.parse(new DraftModelPlanner(store).plan(dynamicDraft, Set.of("target")).getFirst().deriveJson().get());
        assertThat(dynamicJson.get("modelUncertainty")).isEqualTo("JS_PARTIAL");
        assertThat((List<?>) dynamicJson.get("candidateKeys")).isEmpty();
        assertThat((List<?>) dynamicJson.get("indexes")).isEmpty();
        var dynamicFields = (List<?>) dynamicJson.get("fields");
        assertThat(dynamicFields).anySatisfy(entry -> {
            var map = (Map<?, ?>) entry;
            assertThat(map.get("name")).isEqualTo("id");
            assertThat(map.get("inferredType")).isEqualTo("STRING");
            assertThat(map.get("primaryKey")).isEqualTo(false);
        });

        // 3. ABSENT_IMAGE on DELETE or mutated before image must strip unique indexes alongside candidateKeys.
        for (String script : List.of(
                "function process(r){ r.after.tag = 'ok'; return r; }",
                "function process(r){ if (r.op === 'd') { r.before.order_no = 'mutated'; } return r; }")) {
            var draft = linearDraft("withdrawn_idx", script);
            var json = (Map<?, ?>) JsonReader.parse(new DraftModelPlanner(store).plan(draft, Set.of("target")).getFirst().deriveJson().get());
            var indexes = (List<?>) json.get("indexes");
            assertThat(indexes).as("unique index on order_no must not survive for script: %s", script)
                    .noneMatch(entry -> Boolean.TRUE.equals(((Map<?, ?>) entry).get("unique"))
                            && List.of("order_no").equals(((Map<?, ?>) entry).get("fields")));
        }

        // 4. Legacy JS -> Unwind publish/start derivation must not fail when JS conditionally writes an index field.
        var unwindPipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: legacy_js_unwind
                source: input
                transforms:
                  - { id: js, from: input, type: js, script: "function process(r){ if(r.after && r.after.amount){ r.after.idx = 1; } return r; }" }
                  - { id: unpack, from: js, type: unwind, path: order_no, include_array_index: idx }
                serve: { from: unpack, sync: [{source: target}] }
                """);
        var legacyUnwind = NodeModelDerivation.derive(unwindPipeline, List.of(sourceNode), Set.of("input"), Map.of(), false);
        var recordedUnwind = NodeModelDerivation.deriveForRecording(unwindPipeline, List.of(sourceNode), Set.of("input"),
                Map.of(), false, Map.of(sourceNode.key(), NodeModelEvidence.source(sourceNode, List.of())),
                JsOutputAnalysis.forDerivation());
        assertThat(recordedUnwind.derivation()).isEqualTo(legacyUnwind);
        assertThat(recordedUnwind.outputs().get("unpack").uncertainty()).isEqualTo(NodeModelEvidence.Reason.UNKNOWN_OUTPUT);
    }

    @Test void chainedScriptsPropagateMissingAfterDeleteOnlyStreamsAndSyntaxLocations() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("input", null, "mysql", Map.of("host", "fixture"), SourceMode.CDC,
                List.of(TableRef.literal("orders")), null, null));
        store.schemas().save(new DiscoveredSourceModel("input", "mysql", 1, new SourceModel(List.of(
                new SourceTable("orders", List.of(
                        new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField("vip", "boolean", TapstateType.BOOLEAN)), List.of("id"), List.of())))));

        // 1. JS1 emits INSERT with after=null -> JS2 guarded write must remain CONDITIONAL.
        var missingAfterChain = chainedDraft("missing_after_chain",
                "function process(r){ if(r.op === 'i') return { before: r.before }; return r; }",
                "function process(r){ if(r.after){ r.after.tag = 'ok'; } return r; }");
        var missingAfterJson = (Map<?, ?>) JsonReader.parse(new DraftModelPlanner(store).plan(missingAfterChain, Set.of("target")).getFirst().deriveJson().get());
        var tagEvidence = (Map<?, ?>) ((Map<?, ?>) missingAfterJson.get("fieldEvidence")).get("tag");
        assertThat(tagEvidence.get("presence")).isEqualTo("CONDITIONAL");
        assertThat((List<?>) missingAfterJson.get("candidateKeys")).isEmpty();

        // 2. Delete-only JS1 must NOT emit JS_NO_ROWS and must analyze JS2 (which reshapes DELETE into INSERT).
        var deleteOnlyChain = chainedDraft("delete_only_chain",
                "function process(r){ if(r.op === 'd') return r; return null; }",
                "function process(r){ return { op: 'i', after: r.before }; }");
        var deleteOnlyJson = (Map<?, ?>) JsonReader.parse(new DraftModelPlanner(store).plan(deleteOnlyChain, Set.of("target")).getFirst().deriveJson().get());
        assertThat(deleteOnlyJson.get("modelUncertainty")).isEqualTo("JS_PARTIAL");
        var js2Exits = (Map<?, ?>) ((Map<?, ?>) deleteOnlyJson.get("scriptExits")).get("js2");
        assertThat(((Map<?, ?>) js2Exits.get("DELETE")).get("diagnostic")).isEqualTo("UNSUPPORTED");

        // 3. True zero-event JS1 (return null) must still parse JS2 and expose structured SYNTAX line/column.
        var zeroThenSyntax = chainedDraft("zero_then_syntax",
                "function process(r){ return null; }",
                "function process( {");
        var syntaxJson = (Map<?, ?>) JsonReader.parse(new DraftModelPlanner(store).plan(zeroThenSyntax, Set.of("target")).getFirst().deriveJson().get());
        assertThat(syntaxJson.get("modelUncertainty")).isEqualTo("JS_PARTIAL");
        var syntaxInsert = (Map<?, ?>) ((Map<?, ?>) ((Map<?, ?>) syntaxJson.get("scriptExits")).get("js2")).get("INSERT");
        assertThat(syntaxInsert.get("diagnostic")).isEqualTo("SYNTAX");
        assertThat(((Number) syntaxInsert.get("line")).intValue()).isEqualTo(1);
        assertThat(((Number) syntaxInsert.get("column")).intValue()).isEqualTo(19);
        // Non-syntax exits omit line/column while preserving backward-compatible wire keys.
        var js1Insert = (Map<?, ?>) ((Map<?, ?>) ((Map<?, ?>) syntaxJson.get("scriptExits")).get("js1")).get("INSERT");
        assertThat(js1Insert.containsKey("line")).isFalse();
        assertThat(js1Insert.containsKey("column")).isFalse();

        // DraftStreamState restores both new syntax locations and older snapshots lacking line/column.
        var syntaxModelJson = new DraftModelPlanner(store).plan(zeroThenSyntax, Set.of("target")).getFirst().deriveJson().get();
        var state = DraftStreamState.encode(new NodeModelDerivation.StreamOutput(
                NodeColumns.known(Map.of()), new NodeModelEvidence(Map.of(), List.of(), NodeModelEvidence.Reason.JS_PARTIAL)), null);
        var restored = DraftStreamState.restore(new io.tapstate.spi.store.DraftModelStore.SavedStage(syntaxModelJson, state));
        assertThat(restored).isNotNull();
        var restoredExit = restored.evidence().scripts().get("js2").get(io.tapstate.core.dsl.JsNodeModel.Case.INSERT);
        assertThat(restoredExit.line()).isEqualTo(1);
        assertThat(restoredExit.column()).isEqualTo(19);
        var legacyJson = syntaxModelJson.replace(",\"line\":1,\"column\":19", "");
        var restoredLegacy = DraftStreamState.restore(new io.tapstate.spi.store.DraftModelStore.SavedStage(legacyJson, state));
        assertThat(restoredLegacy).isNotNull();
        var restoredLegacyExit = restoredLegacy.evidence().scripts().get("js2").get(io.tapstate.core.dsl.JsNodeModel.Case.INSERT);
        assertThat(restoredLegacyExit.diagnostic()).isEqualTo(io.tapstate.core.dsl.JsNodeModel.Diagnostic.SYNTAX);
        assertThat(restoredLegacyExit.line()).isNull();
        assertThat(restoredLegacyExit.column()).isNull();
    }

    @Test void flattenNestedCustomerAfterNestRetainsCompositePrimaryKeyAndExposesExtractedFields() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("tpcc", null, "mysql", Map.of("host", "fixture"), SourceMode.CDC,
                List.of(TableRef.literal("orders"), TableRef.literal("customer")), null, null));
        store.schemas().save(new DiscoveredSourceModel("tpcc", "mysql", 1, new SourceModel(List.of(
                new SourceTable("orders", List.of(
                        new SourceField("o_w_id", "int", TapstateType.INT64),
                        new SourceField("o_d_id", "int", TapstateType.INT64),
                        new SourceField("o_id", "int", TapstateType.INT64),
                        new SourceField("o_c_id", "int", TapstateType.INT64)),
                        List.of("o_w_id", "o_d_id", "o_id"), List.of()),
                new SourceTable("customer", List.of(
                        new SourceField("c_w_id", "int", TapstateType.INT64),
                        new SourceField("c_d_id", "int", TapstateType.INT64),
                        new SourceField("c_id", "int", TapstateType.INT64),
                        new SourceField("c_first", "varchar", TapstateType.STRING),
                        new SourceField("c_last", "varchar", TapstateType.STRING),
                        new SourceField("c_phone", "varchar", TapstateType.STRING)),
                        List.of("c_w_id", "c_d_id", "c_id"), List.of())))));

        String flattenScript = """
                function process(record, ctx) {
                  if (record.op !== 'd' && record.op !== 'ddl' && record.after && record.after.customer) {
                    var c = record.after.customer;
                    if (c.c_id != null) record.after.customer_id = c.c_id;
                    if (c.c_first != null) record.after.customer_first = c.c_first;
                    if (c.c_last != null) record.after.customer_last = c.c_last;
                    if (c.c_phone != null) record.after.customer_phone = c.c_phone;
                  }
                  return record;
                }
                """;
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("ordersSrc", "source", "tpcc", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("customerSrc", "source", "tpcc", "customer", Map.of(), Map.of()),
                new PipelineDraft.Node("nestOrders", "nest", null, null, Map.of(
                        "from", Map.of("o", "tpcc.orders", "c", "tpcc.customer"),
                        "root", Map.of(
                                "from", "o",
                                "key", List.of("o_w_id", "o_d_id", "o_id"),
                                "embed", List.of(Map.of(
                                        "from", "c",
                                        "as", "object",
                                        "path", "customer",
                                        "on", Map.of("o_w_id", "c_w_id", "o_d_id", "c_d_id", "o_c_id", "c_id"),
                                        "key", List.of("c_w_id", "c_d_id", "c_id"))))), Map.of()),
                new PipelineDraft.Node("flattenCustomer", "js", null, null, Map.of("script", flattenScript), Map.of()),
                new PipelineDraft.Node("target", "target", null, "orders_enriched", Map.of(), Map.of())),
                List.of(
                        new PipelineDraft.Edge("e1", "ordersSrc", "nestOrders"),
                        new PipelineDraft.Edge("e2", "customerSrc", "nestOrders"),
                        new PipelineDraft.Edge("e3", "nestOrders", "flattenCustomer"),
                        new PipelineDraft.Edge("e4", "flattenCustomer", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("nest_flatten_customer", 1, 1, PipelineDraft.Mode.DAG, "nest_flatten_customer",
                null, graph, null, null, null, null, Instant.EPOCH, Instant.EPOCH, "author");

        var plans = new DraftModelPlanner(store).plan(draft, Set.of("target"));
        assertThat(plans).hasSize(1);
        assertThat(plans.getFirst().diagnostic()).isNull();
        var json = (Map<?, ?>) JsonReader.parse(plans.getFirst().deriveJson().get());
        assertThat(json.get("modelUncertainty")).isNull();
        assertThat(((Map<?, ?>) json.get("fieldEvidence")).keySet()).isEqualTo(Set.of(
                "o_w_id", "o_d_id", "o_id", "o_c_id", "customer",
                "customer_id", "customer_first", "customer_last", "customer_phone"));
        assertThat((List<?>) json.get("candidateKeys")).singleElement().satisfies(entry -> {
            var key = (Map<?, ?>) entry;
            assertThat(key.get("unavailable")).isNull();
            Object outputNames = key.get("outputNames");
            assertThat(outputNames).isEqualTo(List.of(List.of("o_w_id"), List.of("o_d_id"), List.of("o_id")));
        });
    }

    private static PipelineDraft linearDraft(String id, String script) {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s", "source", "input", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("js", "js", null, null, Map.of("script", script), Map.of()),
                new PipelineDraft.Node("target", "target", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("1", "s", "js"), new PipelineDraft.Edge("2", "js", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        return new PipelineDraft(id, 1, 1, PipelineDraft.Mode.DAG, id, null, graph,
                null, null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
    }

    private static PipelineDraft chainedDraft(String id, String firstScript, String secondScript) {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s", "source", "input", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("js1", "js", null, null, Map.of("script", firstScript), Map.of()),
                new PipelineDraft.Node("js2", "js", null, null, Map.of("script", secondScript), Map.of()),
                new PipelineDraft.Node("target", "target", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("1", "s", "js1"), new PipelineDraft.Edge("2", "js1", "js2"),
                        new PipelineDraft.Edge("3", "js2", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        return new PipelineDraft(id, 1, 1, PipelineDraft.Mode.DAG, id, null, graph,
                null, null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
    }
}
