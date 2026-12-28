package io.tapstate.core.dsl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ValidationDeclarationsTest {
    private static final ValidationDeclarations.Limits LIMITS = ValidationDeclarations.Limits.defaults();

    @Test
    void wholeBindingSiblingReservesDottedPhysicalNames() {
        var resources = definitions();
        resources.put("other", parse("kind: source\nid: other\nconnector: mysql\ntables: [src.orders]\n"));
        var pipeline = (PipelineResource) parse("""
                kind: pipeline
                id: pipeline
                source: [src, other]
                view: {id: sibling, from: other, primary_key: id}
                serve: {from: src.orders, sync: [{id: selected, source: target,
                  rename: {map: {src.orders: archive}, prefix: live_}}]}
                """);
        var output = inspect(pipeline, resources, ValidationDeclarations.OutputKind.SYNC, "selected");
        assertThat(output.destination(output.routes().getFirst(), "orders")).isEqualTo("live_orders");
        assertThat(output.requiredResourceIds()).contains("other");
        assertThat(output.upstreamSourceIds()).containsExactly("src");
    }

    @Test
    void siblingSelectorTraversalHasReferenceAndMetadataBudgets() {
        var resources = definitions();
        var tables = java.util.stream.IntStream.range(0, 100).mapToObj(i -> "table_" + i + "x".repeat(200)).toList();
        resources.put("left", parse("kind: source\nid: left\nconnector: mysql\ntables: [" + String.join(",", tables) + "]\n"));
        var pipeline = (PipelineResource) parse("""
                kind: pipeline
                id: pipeline
                source: [src, {id: left, as: first}, {id: left, as: second}]
                transforms: [{id: joined, type: join, from: {o: src.orders, c: src.orders}, engine: builtin,
                  sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}]
                view: {id: sibling, from: first, primary_key: id}
                serve: {from: joined, sync: [{id: selected, source: target}]}
                """);
        assertThatThrownBy(() -> ValidationDeclarations.inspect(pipeline, resources,
                new ValidationDeclarations.Output(ValidationDeclarations.OutputKind.SYNC, "selected"),
                new ValidationDeclarations.Limits(1024, 40, 1024, 128, LIMITS.metadataBytes())))
                .isInstanceOf(TapstateException.class).hasMessageContaining("validation.declarations.references");
        assertThatThrownBy(() -> ValidationDeclarations.inspect(pipeline, resources,
                new ValidationDeclarations.Output(ValidationDeclarations.OutputKind.SYNC, "selected"),
                new ValidationDeclarations.Limits(1024, 16384, 1024, 128, 12000)))
                .isInstanceOf(TapstateException.class).hasMessageContaining("validation.declarations.bytes");
    }

    @Test
    void joinQualificationPinsWholeBindingDeclarationsOutsideTheSelectedOutput() {
        var resources = definitions();
        resources.put("right", source("right"));
        resources.put("left", source("left"));
        var pipeline = (PipelineResource) parse("""
                kind: pipeline
                id: pipeline
                source: [right, left]
                transforms: [{id: joined, type: join, from: {o: right.orders, c: right.orders}, engine: builtin,
                  sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}]
                view: {id: unrelated, from: left, primary_key: id}
                serve: {from: joined, sync: [{id: selected, source: target,
                  rename: {replace: {from: right.orders, to: summary}}}]}
                """);
        var inspected = inspect(pipeline, resources, ValidationDeclarations.OutputKind.SYNC, "selected");
        assertThat(inspected.qualifiedJoinInput(FromRef.literal("right.orders"))).isTrue();
        assertThat(inspected.requiredResourceIds()).containsExactlyInAnyOrder("pipeline", "right", "left", "target");
        assertThat(inspected.upstreamSourceIds()).containsExactly("right");
        var retained = new LinkedHashMap<String, Resource>(resources);
        retained.keySet().retainAll(inspected.requiredResourceIds());
        var collected = inspect(pipeline, retained, ValidationDeclarations.OutputKind.SYNC, "selected");
        assertThat(collected.qualifiedJoinInput(FromRef.literal("right.orders"))).isTrue();
        var bounded = new PipelineResource(pipeline.id(), pipeline.metadata(), pipeline.sources(),
                pipeline.transforms(), null, pipeline.serve(), pipeline.settings(), pipeline.experimental());
        assertThatThrownBy(() -> ValidationDeclarations.inspect(bounded, resources,
                new ValidationDeclarations.Output(ValidationDeclarations.OutputKind.SYNC, "selected"),
                new ValidationDeclarations.Limits(3, 1024, 128, 32, LIMITS.metadataBytes())))
                .isInstanceOf(TapstateException.class).hasMessageContaining("validation.declarations.resources");
    }

    @Test
    void malformedSiblingSelectorRefusesQualificationBeforeComparisonAndKeepsItsCause() {
        var resources = definitions();
        resources.put("right", source("right"));
        String malformed = "private-selector[";
        resources.put("left", new io.tapstate.core.model.SourceResource("left", null, "mysql", null, null,
                java.util.List.of(io.tapstate.core.model.TableRef.regex(malformed)), null, null));
        var pipeline = (PipelineResource) parse("""
                kind: pipeline
                id: pipeline
                source: [right, left]
                transforms: [{id: joined, type: join, from: {o: right.orders, c: right.orders}, engine: builtin,
                  sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}]
                view: {id: unrelated, from: left, primary_key: id}
                serve: {from: joined, sync: [{id: selected, source: target}]}
                """);
        assertThatThrownBy(() -> inspect(pipeline, resources, ValidationDeclarations.OutputKind.SYNC, "selected"))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);
                    assertThat(error.args()).containsExactlyInAnyOrderEntriesOf(Map.of(
                            "node", "selected", "field", "tables", "rule", "validation.source-selector"));
                    assertThat(error.getMessage()).doesNotContain(malformed);
                    assertThat(error.getCause()).isInstanceOfSatisfying(java.util.regex.PatternSyntaxException.class,
                            cause -> assertThat(cause.getPattern()).isEqualTo(malformed));
                });
        resources.put("left", new io.tapstate.core.model.SourceResource("left", null, "mysql", null, null,
                java.util.List.of(io.tapstate.core.model.TableRef.regex("customers")), null, null));
        var recovered = inspect(pipeline, resources, ValidationDeclarations.OutputKind.SYNC, "selected");
        assertThat(recovered.qualifiedJoinInput(FromRef.literal("right.orders"))).isFalse();
        assertThat(recovered.upstreamSourceIds()).containsExactly("right");
        assertThat(recovered.routes()).allSatisfy(route ->
                assertThat(recovered.destination(route, "orders")).isEqualTo("orders"));
    }

    @Test
    void separateViewRoutesReservePhysicalNamesForDirectDeclarations() {
        var resources = definitions();
        resources.put("src", parse("kind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: ['/.*/']\n"));
        for (boolean view : java.util.List.of(true, false)) {
            String route = view ? "view: {id: visible, from: src.src.orders, primary_key: id}\n"
                    : "transforms: [{id: separate, from: src.src.orders, type: filter, expr: 'after.id > 0'}]\n";
            var output = inspect(pipeline(route + """
                    serve:
                      from: src.orders
                      sync: [{id: selected, source: target, rename: {map: {src.orders: archive}, prefix: live_}}]
                    """), resources, ValidationDeclarations.OutputKind.SYNC, "selected");
            assertThat(output.routes()).singleElement().satisfies(routeValue ->
                    assertThat(output.destination(routeValue, "orders")).isEqualTo("live_orders"));
            assertThat(output.requiredResourceIds()).doesNotContain("visible", "separate");
        }
    }

    @Test
    void physicalRouteEvidenceKeepsAliasesAndUnvisitedReusableWiring() {
        var resources = definitions();
        resources.put("src", parse("kind: source\nid: src\nconnector: mysql\nmode: cdc\ntables: ['/.*/']\n"));
        resources.put("serve_definition", parse("""
                kind: serve
                id: serve_definition
                sync: [{id: selected, source: target, rename: {map: {left.orders: archive}, prefix: live_}}]
                """));
        var pipeline = (PipelineResource) parse("""
                kind: pipeline
                id: pipeline
                source: [{id: src, as: left}, {id: src, as: right}]
                view: {id: visible, use: view_definition, from: left.left.orders}
                serve: {use: serve_definition, from: left.orders}
                """);
        var output = inspect(pipeline, resources, ValidationDeclarations.OutputKind.SYNC, "selected");
        assertThat(output.routes()).singleElement().satisfies(route -> {
            assertThat(route.binding()).isEqualTo("left");
            assertThat(output.destination(route, "orders")).isEqualTo("live_orders");
        });
        assertThat(output.requiredResourceIds()).contains("serve_definition").doesNotContain("view_definition");
    }

    @Test
    void physicalRouteEvidenceRemainsInsideTheMetadataBudget() {
        var pipeline = pipeline("view: {id: visible, use: view_definition, from: src." + "x".repeat(5000)
                + "}\nserve: {from: src.orders, sync: [{id: selected, source: target}]}\n");
        assertThatThrownBy(() -> ValidationDeclarations.inspect(pipeline, definitions(),
                new ValidationDeclarations.Output(ValidationDeclarations.OutputKind.SYNC, "selected"),
                new ValidationDeclarations.Limits(128, 1024, 128, 32, 8192)))
                .isInstanceOf(TapstateException.class).hasMessageContaining("TS0300012");
    }

    @Test
    void selectedSyncExpandsReusableBodiesAndKeepsLocalWiringExecutionAndRename() {
        PipelineResource pipeline = pipeline("""
                transforms:
                  - id: mapped
                    use: map_definition
                    from: src.orders
                    execution: { parallelism: 3 }
                  - { id: unrelated, use: missing_transform, from: absent.other }
                view: { id: current_view, use: view_definition, from: mapped }
                serve: { use: serve_definition, from: current_view }
                """);
        var result = inspect(pipeline, definitions(), ValidationDeclarations.OutputKind.SYNC, "orders_sink");
        assertThat(result.requiredResourceIds()).containsExactlyInAnyOrder(
                "pipeline", "src", "target", "map_definition", "view_definition", "serve_definition");
        assertThat(result.steps()).containsOnlyKeys("mapped");
        Step.Inline step = result.steps().get("mapped");
        assertThat(step.id()).isEqualTo("mapped");
        assertThat(step.from()).isEqualTo(FromClause.list(FromRef.literal("src.orders")));
        assertThat(step.execution().parallelism()).isEqualTo(3);
        assertThat(step.body()).isInstanceOf(TransformBody.MapProjection.class);
        assertThat(result.view().id()).isEqualTo("current_view");
        assertThat(result.view().from()).isEqualTo(FromRef.literal("mapped"));
        assertThat(result.view().primaryKey()).isEqualTo("id");
        assertThat(result.view().execution().parallelism()).isEqualTo(5);
        assertThat(result.from()).isEqualTo(FromClause.list(FromRef.literal("current_view")));
        assertThat(result.sync().rename().map()).containsEntry("orders", "renamed_orders");
        assertThat(result.sync().source()).isEqualTo("target");
        assertThat(result.routes()).singleElement().satisfies(route -> {
            assertThat(route.source()).isEqualTo("src");
            assertThat(route.table()).isEqualTo("orders");
            assertThat(route.steps()).containsExactly(step);
        });
        assertThat(result.pending()).isEmpty();
    }

    @Test
    void viewSelectionIgnoresUnrelatedServeDefinitionAndTarget() {
        var resources = definitions();
        resources.remove("serve_definition"); resources.remove("target");
        var result = inspect(pipeline("""
                view: { id: current_view, use: view_definition, from: src.orders }
                serve: { use: serve_definition, from: current_view }
                """), resources, ValidationDeclarations.OutputKind.VIEW, "current_view");
        assertThat(result.requiredResourceIds()).containsExactlyInAnyOrder("pipeline", "src", "view_definition");
        assertThat(result.sync()).isNull();
        assertThat(result.view().id()).isEqualTo("current_view");
    }

    @Test
    void selectedSyncIgnoresUnvisitedViewAndOtherSinks() {
        var result = inspect(pipeline("""
                view: { use: missing_view, from: absent.other }
                serve:
                  from: src.orders
                  sync:
                    - { id: selected, source: target }
                    - { id: other, source: absent_target }
                """), definitions(), ValidationDeclarations.OutputKind.SYNC, "selected");
        assertThat(result.view()).isNull();
        assertThat(result.requiredResourceIds()).containsExactlyInAnyOrder("pipeline", "src", "target");
    }

    @Test
    void selectedMissingAndWrongKindReusableDefinitionsFailAtTheirUseLocation() {
        PipelineResource pipeline = pipeline("""
                transforms:
                  - { id: selected, use: unavailable, from: src.orders }
                view: { id: output, from: selected, primary_key: id }
                """);
        var resources = definitions();
        assertThatThrownBy(() -> inspect(pipeline, resources, ValidationDeclarations.OutputKind.VIEW, "output"))
                .isInstanceOf(DslException.class).hasMessageContaining("TS0010005")
                .hasMessageContaining("transforms.selected.use");
        resources.put("unavailable", source("unavailable"));
        assertThatThrownBy(() -> inspect(pipeline, resources, ValidationDeclarations.OutputKind.VIEW, "output"))
                .isInstanceOf(DslException.class).hasMessageContaining("TS0010005");
    }

    @Test
    void dynamicReferenceRetainsDownstreamReusableStepsAndUnresolvedObligation() {
        var result = inspect(pipeline("""
                transforms:
                  - { id: mapped, use: map_definition, from: /step_.*/ }
                  - { id: step_one, use: not_yet_resolved, from: src.orders }
                view: { id: output, from: mapped, primary_key: id }
                """), definitions(), ValidationDeclarations.OutputKind.VIEW, "output");
        assertThat(result.routes()).isEmpty();
        assertThat(result.pending()).singleElement().satisfies(pending -> {
            assertThat(pending.reference()).isEqualTo(FromRef.regex("step_.*"));
            assertThat(pending.downstreamSteps()).extracting(Step.Inline::id).containsExactly("mapped");
        });
        assertThat(result.requiredResourceIds()).containsExactlyInAnyOrder("pipeline", "map_definition");
    }

    @Test
    void mismatchedResourceMapIdentityCannotBecomeARequiredVersionReference() {
        var resources = definitions();
        resources.put("target", source("some_other_connection"));
        assertThatThrownBy(() -> inspect(pipeline("""
                serve: { from: src.orders, sync: [{ id: selected, source: target }] }
                """), resources, ValidationDeclarations.OutputKind.SYNC, "selected"))
                .isInstanceOf(DslException.class).hasMessageContaining("TS0010005");
    }

    @Test
    void aliasInputsCannotBeUsedWithAReusableStreamingBody() {
        PipelineResource pipeline = new PipelineResource("pipeline", null,
                pipeline("").sources().subList(0, 1),
                java.util.List.of(Step.use("mapped", "map_definition",
                        new FromClause.Aliases(Map.of("root", FromRef.literal("src.orders"))))),
                new io.tapstate.core.model.ViewBlock.Inline("output", FromRef.literal("mapped"), "id", null),
                null, null, null);
        assertThatThrownBy(() -> inspect(pipeline, definitions(), ValidationDeclarations.OutputKind.VIEW, "output"))
                .isInstanceOf(DslException.class).hasMessageContaining("TS0010011")
                .hasMessageContaining("transforms.mapped.from");
    }

    @Test
    void missingOutputAndDuplicateSelectedSyncAreRejected() {
        PipelineResource pipeline = pipeline("""
                serve:
                  from: src.orders
                  sync:
                    - { id: duplicate, source: target }
                    - { id: duplicate, source: target }
                """);
        assertThatThrownBy(() -> inspect(pipeline, definitions(), ValidationDeclarations.OutputKind.SYNC, "missing"))
                .isInstanceOf(DslException.class).hasMessageContaining("TS0010005");
        assertThatThrownBy(() -> inspect(pipeline, definitions(), ValidationDeclarations.OutputKind.SYNC, "duplicate"))
                .isInstanceOf(DslException.class).hasMessageContaining("TS0010012");
    }

    @Test
    void reusableExperimentalMetadataIsChargedBeforeTheInlineConstructorCopiesIt() {
        var resources = definitions();
        var definition = (io.tapstate.core.model.TransformResource) resources.get("map_definition");
        var experimental = new LinkedHashMap<String, Object>();
        for (int i = 0; i < 1024; i++) experimental.put("option_" + i, true);
        resources.put("map_definition", new io.tapstate.core.model.TransformResource(
                definition.id(), definition.metadata(), definition.body(), experimental));
        PipelineResource pipeline = pipeline("""
                transforms:
                  - { id: selected, use: map_definition, from: src.orders }
                view: { id: output, from: selected, primary_key: id }
                """);
        assertThatThrownBy(() -> ValidationDeclarations.inspect(pipeline, resources,
                new ValidationDeclarations.Output(ValidationDeclarations.OutputKind.VIEW, "output"),
                new ValidationDeclarations.Limits(128, 1024, 128, 32, 8192)))
                .isInstanceOf(TapstateException.class).hasMessageContaining("TS0300012");
    }

    @Test
    void metadataIsBoundedAndReturnedCollectionsAreReadOnly() {
        PipelineResource pipeline = pipeline("view: { id: output, from: src.orders, primary_key: id }\n");
        assertThatThrownBy(() -> ValidationDeclarations.inspect(pipeline, definitions(),
                new ValidationDeclarations.Output(ValidationDeclarations.OutputKind.VIEW, "output"),
                new ValidationDeclarations.Limits(128, 1024, 128, 32, 1024)))
                .isInstanceOf(TapstateException.class).hasMessageContaining("TS0300012");
        var result = inspect(pipeline, definitions(), ValidationDeclarations.OutputKind.VIEW, "output");
        assertThat(result.accountedMetadataBytes()).isBetween(512L, LIMITS.metadataBytes());
        assertThatThrownBy(() -> result.requiredResourceIds().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> result.steps().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> result.routes().clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    private static ValidationDeclarations.Inspection inspect(PipelineResource pipeline, Map<String, Resource> resources,
            ValidationDeclarations.OutputKind kind, String id) {
        return ValidationDeclarations.inspect(pipeline, resources, new ValidationDeclarations.Output(kind, id), LIMITS);
    }
    private static Map<String, Resource> definitions() {
        var result = new LinkedHashMap<String, Resource>();
        for (Resource resource : java.util.List.of(source("src"), source("target"),
                parse("kind: transform\nid: map_definition\ntype: map\nfields: { amount: 1 }\n"),
                parse("kind: view\nid: view_definition\nprimary_key: id\nexecution: { parallelism: 5 }\n"),
                parse("""
                        kind: serve
                        id: serve_definition
                        sync:
                          - id: orders_sink
                            source: target
                            rename: { map: { orders: renamed_orders } }
                          - { id: other, source: absent_target }
                        """))) result.put(resource.id(), resource);
        return result;
    }
    private static Resource source(String id) {
        return parse("kind: source\nid: " + id + "\nconnector: mysql\nconfig: { host: localhost }\nmode: cdc\ntables: [orders]\n");
    }
    private static PipelineResource pipeline(String body) {
        return (PipelineResource) parse("kind: pipeline\nid: pipeline\nsource: [src, absent]\n" + body);
    }
    private static Resource parse(String body) { return new DslParser().parse("version: tapstate/v1\n" + body); }
}
