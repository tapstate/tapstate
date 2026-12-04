package io.tapstate.core.dsl;

import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NodeModelDerivationTest {
    @Test
    void derivesAUnionFromCapturedModelsWhileOnlyTheMissingBranchIsUnresolved() {
        var graph = pipeline(List.of(SourceRef.bare("left"), SourceRef.bare("right"), SourceRef.bare("missing")),
                List.of(step("union", new TransformBody.Union(), "left.orders", "right.orders"),
                        step("unavailable", new TransformBody.Filter("true"), "missing.orders")));
        var result = derive(graph, List.of(source("left", "left", "orders", Map.of("id", "INT64 NOT NULL", "left_only", "STRING NOT NULL")),
                source("right", "right", "orders", Map.of("id", "INT64 NOT NULL", "right_only", "STRING NOT NULL")),
                new NodeModelDerivation.SourceNode("missing", "missing", "missing", "orders", "missing.orders", null)));

        assertThat(result.models()).containsOnlyKeys("union");
        assertThat(result.models().get("union").columns()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "id", "INT64 NOT NULL", "left_only", "STRING NULL", "right_only", "STRING NULL"));
        assertThat(result.unresolvedBranches()).containsOnlyKeys("unavailable");
        assertThat(result.unresolvedBranches().get("unavailable")).singleElement().satisfies(diagnostic -> {
            assertThat(diagnostic.kind()).isEqualTo(NodeModelDerivation.DiagnosticKind.MISSING_SOURCE_MODEL);
            assertThat(diagnostic.predecessorNode()).isEqualTo("missing");
            assertThat(diagnostic.predecessorNode()).isNotEqualTo(diagnostic.nodeId());
        });
        assertThat(result.resolutionFailures()).isEmpty();
        assertThatThrownBy(() -> result.nodes().clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void retainsTheUnknownAuthoredAnswerAndTheLegacyInheritedModelWithoutExecutingScripts() {
        var script = new TransformBody.Js("throw new Error('model queries must never execute this');");
        var graph = pipeline(List.of(SourceRef.bare("input")), List.of(
                step("script", script, "input"),
                step("renamed", new TransformBody.MapProjection(Map.of("order_no", FieldRule.rename("id"))), "script")));
        var result = derive(graph, List.of(source("input", "input", "orders", Map.of("id", "INT64 NOT NULL"))));

        var authored = result.nodes().get("script");
        assertThat(authored.inherited()).isTrue();
        assertThat(authored.authoredOutput().known()).isFalse();
        assertThat(authored.authoredOutput().unknownBecause()).contains("js");
        assertThat(authored.output().columns()).containsExactlyEntriesOf(Map.of("id", "INT64 NOT NULL"));
        assertThat(result.models().get("renamed").columns()).containsExactlyEntriesOf(Map.of("order_no", "INT64 NOT NULL"));
        assertThat(result.nodes().get("renamed").diagnostics()).singleElement().satisfies(diagnostic -> {
            assertThat(diagnostic.kind()).isEqualTo(NodeModelDerivation.DiagnosticKind.UNKNOWN_OUTPUT);
            assertThat(diagnostic.originNode()).isEqualTo("script");
            assertThat(diagnostic.predecessorNode()).isEqualTo("script");
        });
    }

    @Test
    void localBindingsOfTheSameSourceUseTheirOwnCapturedModels() {
        var graph = pipeline(List.of(SourceRef.of("shared", true, Map.of(), "first"),
                        SourceRef.of("shared", true, Map.of(), "second")),
                List.of(step("a", new TransformBody.Filter("true"), "first"),
                        step("b", new TransformBody.Filter("true"), "second.orders")));
        var result = derive(graph, List.of(source("first", "shared", "orders", Map.of("first_value", "INT64 NOT NULL")),
                source("second", "shared", "orders", Map.of("second_value", "STRING NOT NULL"))));

        assertThat(result.models().get("a").columns()).containsOnlyKeys("first_value");
        assertThat(result.models().get("b").columns()).containsOnlyKeys("second_value");
        assertThat(result.resolutionFailures()).isEmpty();
    }

    @Test
    void anUnknownModelDoesNotBecomeAnEmptyKnownSchema() {
        var graph = pipeline(List.of(SourceRef.bare("input")), List.of(step("filtered", new TransformBody.Filter("true"), "input")));
        var result = derive(graph, List.of(new NodeModelDerivation.SourceNode("input", "input", "input", "orders", "orders",
                NodeColumns.unknown("input metadata unavailable"))));

        assertThat(result.models().get("filtered").known()).isFalse();
        assertThat(result.nodes().get("filtered").diagnostics()).singleElement().satisfies(diagnostic -> {
            assertThat(diagnostic.detail()).isEqualTo("input metadata unavailable");
            assertThat(diagnostic.predecessorNode()).isEqualTo("input");
            assertThat(diagnostic.predecessorNode()).isNotEqualTo(diagnostic.nodeId());
        });
    }

    @Test
    void unknownSourceUncertaintyIsCarriedOnceThroughALongChain() {
        List<Step> steps = new ArrayList<>();
        String previous = "input";
        for (int level = 0; level < 32; level++) {
            String node = "filter_" + level;
            steps.add(step(node, new TransformBody.Filter("true"), previous));
            previous = node;
        }
        var graph = pipeline(List.of(SourceRef.bare("input")), steps);
        var result = derive(graph, List.of(new NodeModelDerivation.SourceNode("input", "input", "input", "orders", "orders",
                NodeColumns.unknown("captured metadata is unknown"))));
        assertThat(result.nodes()).hasSize(32);
        assertThat(result.nodes().values()).allSatisfy(node -> {
            assertThat(node.output().known()).isFalse();
            assertThat(node.diagnostics()).singleElement().satisfies(diagnostic ->
                    assertThat(diagnostic.originNode()).isEqualTo("input"));
        });
    }

    @Test
    void incompleteRegexAndMissingProducerHaveBranchDiagnostics() {
        var graph = pipeline(List.of(SourceRef.bare("input")), List.of(
                Step.inline("regex", FromClause.list(FromRef.regex(".*")), new TransformBody.Union(), null),
                step("missing", new TransformBody.Filter("true"), "not_yet_discovered")));
        var result = NodeModelDerivation.derive(graph, List.of(), Set.of("input"), Map.of(), true);

        assertThat(result.nodes()).isEmpty();
        assertThat(result.unresolvedBranches()).containsOnlyKeys("regex", "missing");
        assertThat(result.unresolvedBranches().get("regex")).singleElement().satisfies(diagnostic ->
                assertThat(diagnostic.kind()).isEqualTo(NodeModelDerivation.DiagnosticKind.INCOMPLETE_REGEX));
        assertThat(result.unresolvedBranches().get("missing")).singleElement().satisfies(diagnostic ->
                assertThat(diagnostic.kind()).isEqualTo(NodeModelDerivation.DiagnosticKind.UNRESOLVED_PRODUCER));
    }

    @Test
    void repeatedDiamondsRetainOneDiagnosticForTheOriginalUnknownNode() {
        List<Step> steps = new ArrayList<>();
        steps.add(step("script", new TransformBody.Js("function transform(record) { return record; }"), "input"));
        String previous = "script";
        for (int level = 0; level < 18; level++) {
            String left = "left_" + level;
            String right = "right_" + level;
            String merged = "merged_" + level;
            steps.add(step(left, new TransformBody.Filter("true"), previous));
            steps.add(step(right, new TransformBody.Filter("true"), previous));
            steps.add(step(merged, new TransformBody.Union(), left, right));
            previous = merged;
        }
        var result = derive(pipeline(List.of(SourceRef.bare("input")), steps),
                List.of(source("input", "input", "orders", Map.of("id", "INT64 NOT NULL"))));

        assertThat(result.nodes()).hasSize(55);
        assertThat(result.nodes().values()).allSatisfy(node ->
                assertThat(node.diagnostics()).singleElement().satisfies(diagnostic ->
                        assertThat(diagnostic.originNode()).isEqualTo("script")));
    }

    @Test
    void aPerStreamTargetKeepsItsOwnFieldsThroughAUnionAndMapRename() {
        var graph = pipeline(List.of(SourceRef.bare("left"), SourceRef.bare("right")), List.of(
                step("union", new TransformBody.Union(), "left", "right"),
                step("renamed", new TransformBody.MapProjection(Map.of("order_no", FieldRule.rename("id"))), "union")));
        var left = source("left", "left", "orders", Map.of("id", "INT64 NOT NULL", "amount", "DECIMAL NULL"));
        var right = source("right", "right", "customers", Map.of("id", "STRING NOT NULL", "name", "STRING NULL"));
        var node = derive(graph, List.of(left, right));
        assertThat(node.models().get("union").columns()).containsEntry("amount", "DECIMAL NULL").containsEntry("name", "STRING NULL");

        var leftResult = NodeModelDerivation.streamInputs(graph, List.of(left, right), Set.of("left", "right"),
                left.stream(), left.model(), FromClause.list(FromRef.literal("renamed")));
        var rightResult = NodeModelDerivation.streamInputs(graph, List.of(left, right), Set.of("left", "right"),
                right.stream(), right.model(), FromClause.list(FromRef.literal("renamed")));
        assertThat(leftResult.inputs()).hasSize(1);
        assertThat(leftResult.inputs().get("0").columns()).containsExactlyInAnyOrderEntriesOf(
                Map.of("order_no", "INT64 NOT NULL", "amount", "DECIMAL NULL"));
        assertThat(rightResult.inputs().get("0").columns()).containsExactlyInAnyOrderEntriesOf(
                Map.of("order_no", "STRING NOT NULL", "name", "STRING NULL"));
        assertThat(leftResult.resolutionFailures()).isEmpty();
        assertThat(rightResult.resolutionFailures()).isEmpty();
    }

    @Test
    void aQualifiedMissingSourceLeavesTheHealthyBranchAvailable() {
        var graph = pipeline(List.of(SourceRef.bare("ready"), SourceRef.bare("pending")), List.of(
                step("healthy", new TransformBody.Filter("true"), "ready.orders"),
                step("waiting", new TransformBody.Filter("true"), "pending.orders")));
        var result = derive(graph, List.of(source("ready", "ready", "orders", Map.of("id", "INT64 NOT NULL"))));
        assertThat(result.models()).containsOnlyKeys("healthy");
        assertThat(result.unresolvedBranches()).containsOnlyKeys("waiting");
        assertThat(result.unresolvedBranches().get("waiting")).anySatisfy(diagnostic -> {
            assertThat(diagnostic.kind()).isEqualTo(NodeModelDerivation.DiagnosticKind.MISSING_SOURCE_MODEL);
            assertThat(diagnostic.predecessorNode()).isEqualTo("pending");
            assertThat(diagnostic.predecessorNode()).isNotEqualTo(diagnostic.nodeId());
        });
        assertThat(result.resolutionFailures()).isEmpty();
    }

    private static NodeModelDerivation.Result derive(PipelineResource graph, List<NodeModelDerivation.SourceNode> sources) {
        return NodeModelDerivation.derive(graph, sources, Set.copyOf(graph.sourceIds()), Map.of(), false);
    }

    private static NodeModelDerivation.SourceNode source(String binding, String source, String table, Map<String, String> columns) {
        return new NodeModelDerivation.SourceNode(binding, binding, source, table, binding + "." + table, NodeColumns.known(columns));
    }

    private static PipelineResource pipeline(List<SourceRef> sources, List<Step> steps) {
        return new PipelineResource("p", null, sources, steps, null, null, null, null);
    }

    private static Step step(String id, TransformBody body, String... from) {
        return Step.inline(id, FromClause.list(java.util.Arrays.stream(from).map(FromRef::literal).toArray(FromRef[]::new)), body, null);
    }
}
