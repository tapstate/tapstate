package io.tapstate.core.dsl;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.JoinEngine;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.sql.SourceColumn;
import io.tapstate.core.sql.SourceTable;
import io.tapstate.core.sql.SqlFrontEnd;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NodeModelDerivationTest {
    @Test
    void streamFingerprintsPreserveInputOrderGroupingAndQualifiedBindingPrecedence() {
        var columns = NodeColumns.known(Map.of("id", "INT64 NOT NULL"));
        var orders = new NodeModelDerivation.SourceNode("a.orders", "a", "crm", "orders", "orders", columns);
        var people = new NodeModelDerivation.SourceNode("a.people", "a", "crm", "people", "people", columns);
        var alias = new NodeModelDerivation.SourceNode("crm.orders", "crm", "backup", "orders", "backupOrders", columns);
        var graph = pipeline(List.of(SourceRef.bare("crm"), SourceRef.bare("backup")), List.of());
        var edit = NodeModelDerivation.prepareEdit(graph, List.of(orders, people, alias), Set.of("crm", "backup"));
        var inputs = edit.projectedInputs(List.of(FromRef.literal("crm.orders"), FromRef.regex("a\\..*"),
                FromRef.literal("a.orders")));
        assertThat(inputs.apply(Set.of("a.orders", "a.people", "crm.orders")))
                .containsExactly(List.of("crm.orders"), List.of("a.orders", "a.people"), List.of("a.orders"));
        assertThat(inputs.apply(Set.of("a.people"))).containsExactly(List.of("a.people"));
        assertThat(inputs.apply(Set.of("unrelated"))).isEmpty();
    }

    @Test
    void editedBranchReusesTheOtherInputAtAUnion() {
        var sources = List.<SourceRef>of(SourceRef.bare("left"), SourceRef.bare("right"));
        var pipeline = pipeline(sources, List.of(
                step("sales", new TransformBody.Filter("true"), "left"),
                step("contacts", new TransformBody.Filter("true"), "right"),
                step("merged", new TransformBody.Union(), "sales", "contacts")));
        var before = source("left", "left", "orders", Map.of("id", "INT64 NOT NULL"));
        var after = source("left", "left", "returns", Map.of("refund", "INT64 NOT NULL"));
        var right = source("right", "right", "people", Map.of("email", "STRING NOT NULL"));
        var original = derive(pipeline, List.of(before, right));
        var edit = NodeModelDerivation.prepareEdit(pipeline, List.of(after, right), Set.of("left", "right"));
        var affected = edit.affectedBy(Set.of(after.key()));
        assertThat(affected).containsExactlyInAnyOrder(after.key(), "sales", "merged");

        var terminal = edit.streamDependencies(List.of(FromRef.literal("merged")));
        assertThat(terminal.apply(after.stream())).containsExactlyInAnyOrder(after.key(), "sales", "merged");
        assertThat(terminal.apply(right.stream())).containsExactlyInAnyOrder(right.key(), "contacts", "merged");
        assertThat(terminal.apply("deleted-table")).isEmpty();

        var reuse = Map.of("contacts", original.nodes().get("contacts"));
        var refreshed = edit.derive(affected, reuse, Map.of(), false);
        assertThat(refreshed.models()).containsOnlyKeys("sales", "merged");
        assertThat(refreshed.models().get("merged"))
                .isEqualTo(derive(pipeline, List.of(after, right)).models().get("merged"));
        assertThat(refreshed.models().get("merged").columns()).containsKeys("refund", "email").doesNotContainKey("id");
        assertThat(edit.derive(affected, Map.of(), Map.of(), false).unresolvedBranches()).containsKey("merged");
        assertThatThrownBy(() -> edit.derive(Set.of("contacts"), reuse, Map.of(), false))
                .isInstanceOf(IllegalArgumentException.class);
    }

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

        var sources = List.of(left, right);
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var counted = new java.util.AbstractList<NodeModelDerivation.SourceNode>() {
            @Override public NodeModelDerivation.SourceNode get(int index) {
                reads.incrementAndGet();
                return sources.get(index);
            }
            @Override public int size() { return sources.size(); }
        };
        var models = NodeModelDerivation.prepareStreams(graph, counted, Set.of("left", "right"));
        var terminal = FromClause.list(FromRef.literal("renamed"));
        var leftResult = models.inputs(left.stream(), left.model(), terminal);
        var rightResult = models.inputs(right.stream(), right.model(), terminal);
        assertThat(reads.get()).isEqualTo(sources.size());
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
        var unrelated = source("other", "ready", "pending.orders", Map.of("unrelated", "STRING NOT NULL"));
        var sources = List.of(source("ready", "ready", "orders", Map.of("id", "INT64 NOT NULL")), unrelated);
        var result = derive(graph, sources);
        assertThat(result.models()).containsOnlyKeys("healthy");
        assertThat(result.unresolvedBranches()).containsOnlyKeys("waiting");
        assertThat(result.unresolvedBranches().get("waiting")).anySatisfy(diagnostic -> {
            assertThat(diagnostic.kind()).isEqualTo(NodeModelDerivation.DiagnosticKind.MISSING_SOURCE_MODEL);
            assertThat(diagnostic.predecessorNode()).isEqualTo("pending");
            assertThat(diagnostic.predecessorNode()).isNotEqualTo(diagnostic.nodeId());
        });
        assertThat(result.resolutionFailures()).isEmpty();
        assertThat(NodeModelDerivation.streamInputs(graph, sources, Set.of("ready", "pending"),
                unrelated.stream(), unrelated.model(), FromClause.list(FromRef.literal("pending.orders")))
                .inputs()).isEmpty();
    }

    @Test
    void aCompiledJoinDoesNotExposeOutputUntilItsInputsResolve() {
        String sql = "SELECT o.id AS order_id FROM o LEFT JOIN c ON o.id = c.id";
        var idColumn = new SourceColumn("id", TapstateType.INT64, false);
        var plan = SqlFrontEnd.derive(sql,
                List.of(new SourceTable("o", List.of(idColumn)), new SourceTable("c", List.of(idColumn))));
        var join = Step.inline("joined", FromClause.aliases(Map.of("o", FromRef.literal("orders"),
                "c", FromRef.literal("customers"))), new TransformBody.Join(JoinEngine.BUILTIN, sql), null);
        var graph = pipeline(List.of(SourceRef.bare("orders"), SourceRef.bare("customers")),
                List.of(step("downstream", new TransformBody.Filter("true"), "joined"), join));
        var orders = source("orders", "orders", "orders", Map.of("id", "INT64 NOT NULL"));
        var missing = new NodeModelDerivation.SourceNode("customers", "customers", "customers", "customers", "customers", null);
        var complete = source("customers", "customers", "customers", Map.of("id", "INT64 NOT NULL"));
        Set<String> sourceIds = Set.copyOf(graph.sourceIds());

        var partial = NodeModelDerivation.derive(graph, List.of(orders, missing), sourceIds, Map.of("joined", plan), false);
        assertThat(partial.models()).isEmpty();
        assertThat(partial.unresolvedBranches()).containsOnlyKeys("joined", "downstream");
        assertThat(partial.unresolvedBranches().get("joined")).anySatisfy(diagnostic ->
                assertThat(diagnostic.kind()).isEqualTo(NodeModelDerivation.DiagnosticKind.MISSING_SOURCE_MODEL));

        var ready = NodeModelDerivation.derive(graph, List.of(orders, complete), sourceIds, Map.of("joined", plan), false);
        assertThat(ready.unresolvedBranches()).isEmpty();
        assertThat(ready.models()).containsOnlyKeys("joined", "downstream");
        assertThat(ready.models().get("downstream").columns()).containsOnlyKeys("order_id");
    }

    @Test
    void aUnionKeepsLiteralAndRegexInputsWithTheSameTextInEitherOrder() {
        var literal = FromRef.literal("orders");
        var regex = FromRef.regex("orders");
        var graph = pipeline(List.of(SourceRef.bare("orders"), SourceRef.bare("warehouse")), List.of(
                Step.inline("regex_first", FromClause.list(regex, literal), new TransformBody.Union(), null),
                Step.inline("literal_first", FromClause.list(literal, regex), new TransformBody.Union(), null)));
        var result = derive(graph, List.of(source("orders", "orders", "sales", Map.of("sale_id", "INT64 NOT NULL")),
                source("warehouse", "warehouse", "orders", Map.of("warehouse_id", "INT64 NOT NULL"))));

        assertThat(result.models().get("regex_first").columns()).containsOnlyKeys("sale_id", "warehouse_id");
        assertThat(result.models().get("literal_first").columns()).isEqualTo(result.models().get("regex_first").columns());
    }

    @Test
    void aNestDerivesTheRootModelUnderItsAuthoredAlias() {
        var nest = Step.inline("nested", FromClause.aliases(Map.of("r", FromRef.literal("ready.orders"))),
                new TransformBody.Nest(null, null, new NestRoot("r", List.of("id"), null, null, List.of())), null);
        var graph = pipeline(List.of(SourceRef.bare("ready")), List.of(nest));
        var result = derive(graph, List.of(source("ready", "ready", "orders", Map.of("id", "INT64 NOT NULL"))));

        assertThat(result.unresolvedBranches()).isEmpty();
        assertThat(result.nodes().get("nested").inputs()).containsOnlyKeys("r");
        assertThat(result.models().get("nested").columns()).containsOnlyKeys("id");
    }

    @Test
    void orderedSourceIdentityFollowsDirectCopiesButNeverShrinksOrRevivesAfterReplacement() {
        var orders = source("db", "db", "orders", Map.of("tenant", "STRING NULL", "id", "INT64 NULL",
                "email", "STRING NULL", "code", "STRING NOT NULL"));
        var graph = pipeline(List.of(SourceRef.bare("db")), List.of(
                step("rename", new TransformBody.MapProjection(Map.of("order_no", FieldRule.rename("id"),
                        "other_alias", FieldRule.rename("id"))), "db"),
                step("filtered", new TransformBody.Filter("true"), "rename"),
                step("replaced", new TransformBody.MapProjection(Map.of("order_no", FieldRule.computed("after.order_no + 1"),
                        "other_alias", FieldRule.drop())), "filtered"),
                step("again", new TransformBody.MapProjection(Map.of("id", FieldRule.rename("order_no"))), "replaced")));
        var primary = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("tenant", "id"), true);
        var nullable = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.UNIQUE_INDEX, List.of("email"), true);
        var partial = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.UNIQUE_INDEX, List.of("code"), false);
        var result = NodeModelDerivation.deriveWithEvidence(graph, List.of(orders), Set.of("db"), Map.of(), false,
                Map.of("db", List.of(primary, nullable, partial)));
        var filtered = result.outputs().get("filtered");
        assertThat(filtered.fields()).containsKeys("tenant", "order_no", "other_alias").doesNotContainKey("id");
        assertThat(filtered.fields().get("order_no").origin()).isEqualTo(new NodeModelEvidence.Origin("db", "orders", "id"));
        var identity = filtered.identities().getFirst();
        assertThat(identity.matches(List.of("tenant", "order_no"))).isTrue();
        assertThat(identity.matches(List.of("tenant", "other_alias"))).isTrue();
        assertThat(identity.matches(List.of("other_alias", "tenant"))).isFalse();
        assertThat(identity.matches(List.of("tenant"))).isFalse();
        assertThat(filtered.identities().get(1).unavailable()).isEqualTo(NodeModelEvidence.Reason.NULLABILITY_UNPROVEN);
        assertThat(filtered.identities().get(2).unavailable()).isEqualTo(NodeModelEvidence.Reason.PARTIAL_OR_UNVERIFIED_INDEX);
        var rewritten = result.outputs().get("again");
        assertThat(rewritten.fields().get("id").origin()).isNull();
        assertThat(rewritten.fields().get("tenant").origin().field()).isEqualTo("tenant");
        assertThat(rewritten.identities().getFirst().unavailable()).isEqualTo(NodeModelEvidence.Reason.INCOMPLETE_COMPONENTS);
        assertThat(rewritten.identities().getFirst().matches(List.of("tenant", "id"))).isFalse();
        assertThat(result.derivation()).isEqualTo(derive(graph, List.of(orders)));
    }

    @Test
    void identityAndFieldEvidenceCannotPassThroughAnUnknownScriptOrCombineIndependentSources() {
        var one = source("one", "one", "orders", Map.of("id", "INT64 NOT NULL"));
        var two = source("two", "two", "other", Map.of("id", "INT64 NOT NULL", "discount", "INT64 NULL"));
        var primary = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("id"), true);
        var graph = pipeline(List.of(SourceRef.bare("one"), SourceRef.bare("two")), List.of(
                step("combined", new TransformBody.Union(), "one", "two"),
                step("js", new TransformBody.Js("function process(r) { return r; }"), "one"),
                step("later", new TransformBody.MapProjection(Map.of("renamed", FieldRule.rename("id"))), "js")));
        var result = NodeModelDerivation.deriveWithEvidence(graph, List.of(one, two), Set.of("one", "two"), Map.of(), false,
                Map.of("one", List.of(primary), "two", List.of(primary)));
        assertThat(result.outputs().get("combined").fields().get("discount").presence()).isEqualTo(NodeModelEvidence.Presence.CONDITIONAL);
        assertThat(result.outputs().get("combined").fields().get("id").presence()).isEqualTo(NodeModelEvidence.Presence.REQUIRED);
        assertThat(result.outputs().get("combined").fields().get("id").origin()).isNull();
        assertThat(result.outputs().get("combined").identities()).isEmpty();
        assertThat(result.outputs().get("combined").uncertainty()).isEqualTo(NodeModelEvidence.Reason.MULTIPLE_INPUTS);
        assertThat(result.outputs().get("later").fields()).isEmpty();
        assertThat(result.outputs().get("later").uncertainty()).isEqualTo(NodeModelEvidence.Reason.UNKNOWN_OUTPUT);
    }

    @Test
    void aSelfJoinCannotReplaceTheFactIdentityWithItsDimensionsIdenticallyNamedKey() {
        String sql = "SELECT f.active AS fact_flag, d.active AS dim_flag, f.id AS row_id "
                + "FROM f LEFT JOIN d ON f.id = d.id";
        var schema = List.of(new SourceColumn("id", TapstateType.INT64, false),
                new SourceColumn("active", TapstateType.BOOLEAN, false));
        var compiled = SqlFrontEnd.derive(sql, List.of(new SourceTable("f", schema), new SourceTable("d", schema)));
        var join = Step.inline("joined", FromClause.aliases(Map.of("f", FromRef.literal("source"),
                "d", FromRef.literal("source"))), new TransformBody.Join(JoinEngine.BUILTIN, sql), null);
        var graph = pipeline(List.of(SourceRef.bare("source")), List.of(join,
                step("project", new TransformBody.MapProjection(Map.of("fact_flag", FieldRule.drop())), "joined")));
        var source = source("source", "source", "flags", Map.of("id", "INT64 NOT NULL", "active", "BOOLEAN NOT NULL"));
        var flag = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("active"), true);
        var numeric = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.UNIQUE_INDEX, List.of("id"), true);
        var result = NodeModelDerivation.deriveWithEvidence(graph, List.of(source), Set.of("source"),
                Map.of("joined", compiled), false, Map.of("source", List.of(flag, numeric)));
        var joined = result.outputs().get("joined");
        assertThat(joined.identities().getFirst().matches(List.of("fact_flag"))).isTrue();
        assertThat(joined.identities().getFirst().matches(List.of("dim_flag"))).isFalse();
        assertThat(joined.fields().get("dim_flag").nullability()).isEqualTo(NodeModelEvidence.Nullability.MAY_BE_NULL);
        assertThat(joined.identities().get(1).matches(List.of("row_id"))).isFalse();
        assertThat(result.outputs().get("project").identities().getFirst().matches(List.of("dim_flag"))).isFalse();
    }

    @Test
    void embeddedChildKeyNeverBecomesRootIdentityAndMapSeesTheRenderedArray() {
        var root = source("orders", "sales", "orders", Map.of("tenant", "STRING NULL", "id", "INT64 NULL"));
        var child = source("lines", "sales_child", "lines", Map.of("id", "INT64 NULL", "order_id", "INT64 NULL"));
        var rootKey = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("tenant", "id"), true);
        var lineKey = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("id"), true);
        var embed = new io.tapstate.core.model.Embed("child", Map.of("id", "order_id"), io.tapstate.core.model.EmbedAs.ARRAY,
                "items", List.of("id"), null, null, null, List.of());
        var from = FromClause.aliases(Map.of("parent", FromRef.literal("orders"), "child", FromRef.literal("lines")));
        var nested = Step.inline("nested", from,
                new TransformBody.Nest(null, null, new NestRoot("parent", null, null, null, List.of(embed))), null);
        var incomplete = Step.inline("weaker", from,
                new TransformBody.Nest(null, null, new NestRoot("parent", List.of("id"), null, null, List.of(embed))), null);
        var graph = pipeline(List.of(SourceRef.bare("orders"), SourceRef.bare("lines")), List.of(nested, incomplete,
                step("project", new TransformBody.MapProjection(Map.of("order_no", FieldRule.rename("id"),
                        "order_lines", FieldRule.rename("items"))), "nested")));
        var result = NodeModelDerivation.deriveWithEvidence(graph, List.of(root, child), Set.of("orders", "lines"), Map.of(), false,
                Map.of("orders", List.of(rootKey), "lines", List.of(lineKey)));
        var document = result.outputs().get("nested");
        assertThat(document.identities()).hasSize(1);
        assertThat(document.identities().getFirst().matches(List.of("tenant", "id"))).isTrue();
        assertThat(document.fields().get("items").type()).isEqualTo(TapstateType.ARRAY);
        assertThat(document.fields().get("items").presence()).isEqualTo(NodeModelEvidence.Presence.REQUIRED);
        var afterMap = result.outputs().get("project");
        assertThat(afterMap.fields()).containsOnlyKeys("tenant", "order_no", "order_lines");
        assertThat(afterMap.fields().get("order_lines").type()).isEqualTo(TapstateType.ARRAY);
        assertThat(afterMap.identities().getFirst().matches(List.of("tenant", "order_no"))).isTrue();
        assertThat(result.outputs().get("weaker").identities()).isEmpty();
        assertThat(result.outputs().get("weaker").uncertainty()).isEqualTo(NodeModelEvidence.Reason.OPERATOR_IDENTITY_UNPROVEN);
    }

    @Test
    void flatChildFieldsAreConditionalAndKeepTheirOriginsWhileOnlyTheRootIdentifiesTheDocument() {
        var root = source("orders", "sales", "orders", Map.of("order_id", "INT64 NULL", "status", "STRING NULL"));
        var child = source("accounts", "billing", "accounts", Map.of("account_no", "INT64 NULL", "customer_name", "STRING NULL"));
        var note = new io.tapstate.core.model.Embed("note", Map.of("account_fk", "account_no"),
                io.tapstate.core.model.EmbedAs.ARRAY, "notes", null, null, null, null);
        var flat = new io.tapstate.core.model.Embed("account", Map.of("account_no", "order_id"),
                io.tapstate.core.model.EmbedAs.FLAT, null, null, null, null, List.of(note));
        var from = FromClause.aliases(Map.of("parent", FromRef.literal("orders"), "account", FromRef.literal("accounts"),
                "note", FromRef.literal("notes")));
        var nested = Step.inline("merged", from, new TransformBody.Nest(null, null,
                new NestRoot("parent", null, null, null, List.of(flat))), null);
        var notes = source("notes", "notes_db", "notes", Map.of("account_fk", "INT64 NULL", "note_id", "INT64 NULL"));
        var graph = pipeline(List.of(SourceRef.bare("orders"), SourceRef.bare("accounts"), SourceRef.bare("notes")), List.of(nested));
        var rootKey = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("order_id"), true);
        var childKey = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("account_no"), true);
        var result = NodeModelDerivation.deriveWithEvidence(graph, List.of(root, child, notes), Set.of("orders", "accounts", "notes"),
                Map.of(), false, Map.of("orders", List.of(rootKey), "accounts", List.of(childKey)));
        var model = result.outputs().get("merged");
        assertThat(model.fields()).containsOnlyKeys("order_id", "status", "account_no", "customer_name", "notes");
        var number = model.fields().get("account_no");
        assertThat(number.presence()).isEqualTo(NodeModelEvidence.Presence.CONDITIONAL);
        assertThat(number.nullability()).isEqualTo(NodeModelEvidence.Nullability.NON_NULL);
        assertThat(number.origin()).isEqualTo(new NodeModelEvidence.Origin("billing", "accounts", "account_no"));
        assertThat(model.fields().get("notes")).isEqualTo(new NodeModelEvidence.Field(TapstateType.ARRAY,
                NodeModelEvidence.Nullability.NON_NULL, NodeModelEvidence.Presence.CONDITIONAL, null));
        assertThat(model.fields().get("status").type()).isEqualTo(TapstateType.STRING);
        assertThat(model.identities()).singleElement().satisfies(key -> assertThat(key.matches(List.of("order_id"))).isTrue());
    }

    @Test
    void unwindRequiresTheCompleteParentAndANonNullableUniqueLocatorAcrossEveryExpansion() {
        var source = source("db", "db", "orders", Map.of("tenant", "STRING NULL", "id", "INT64 NULL",
                "items", "ARRAY NULL", "children", "ARRAY NULL"));
        var parent = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("tenant", "id"), true);
        var graph = pipeline(List.of(SourceRef.bare("db")), List.of(
                step("lines", new TransformBody.Unwind("items", "idx", false, null, null), "db"),
                step("renamed", new TransformBody.MapProjection(Map.of("line_no", FieldRule.rename("idx"))), "lines"),
                step("parts", new TransformBody.Unwind("children", "part_no", false, null, null), "renamed"),
                step("empty", new TransformBody.Unwind("items", "idx", true, null, null), "db"),
                step("by_sku", new TransformBody.Unwind("items", "idx", false, "sku", null), "db")));
        var result = NodeModelDerivation.deriveWithEvidence(graph, List.of(source), Set.of("db"), Map.of(), false,
                Map.of("db", List.of(parent))).outputs();
        var expanded = result.get("parts").identities().getFirst();
        assertThat(expanded.matches(List.of("tenant", "id", "line_no", "part_no"))).isTrue();
        assertThat(expanded.matches(List.of("tenant", "id", "part_no"))).isFalse();
        assertThat(expanded.expansions()).containsExactly(new NodeModelEvidence.Expansion("lines", "items", "idx"),
                new NodeModelEvidence.Expansion("parts", "children", "part_no"));
        assertThat(result.get("lines").identities().getFirst().matches(List.of("tenant", "id"))).isFalse();
        assertThat(result.get("empty").identities().getFirst().unavailable()).isEqualTo(NodeModelEvidence.Reason.NULLABILITY_UNPROVEN);
        var sku = result.get("by_sku");
        assertThat(sku.identities().getFirst().unavailable()).isEqualTo(NodeModelEvidence.Reason.ELEMENT_UNIQUENESS_UNPROVEN);
        assertThat(sku.fields().get("sku").nullability()).isEqualTo(NodeModelEvidence.Nullability.MAY_BE_NULL);
        assertThat(sku.fields().get("sku").presence()).isEqualTo(NodeModelEvidence.Presence.REQUIRED);
    }

    @Test
    void selectedStreamKeepsItsOwnEvidenceAndTwoRoutesOfThatSameStreamCannotClaimUniqueness() {
        var left = source("a", "sales", "orders", Map.of("id", "INT64 NOT NULL", "amount", "DECIMAL NULL"));
        var right = source("b", "sales", "contacts", Map.of("id", "STRING NOT NULL", "phone", "STRING NULL"));
        var graph = pipeline(List.of(SourceRef.bare("a"), SourceRef.bare("b")), List.of(
                step("a_only", new TransformBody.Filter("true"), "a"),
                step("b_only", new TransformBody.Filter("true"), "b"),
                step("union", new TransformBody.Union(), "a_only", "b_only"),
                step("out", new TransformBody.MapProjection(Map.of("external", FieldRule.rename("id"))), "union"),
                step("again", new TransformBody.Union(), "out", "a_only")));
        var captured = NodeModelDerivation.prepareEvidenceStreams(graph, List.of(left, right), Set.of("a", "b"));
        var key = new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("id"), true);
        var terminal = FromClause.list(FromRef.literal("out"));
        for (var source : List.of(left, right)) {
            var origin = new NodeModelDerivation.StreamOutput(source.model(), NodeModelEvidence.source(source, List.of(key)));
            var result = captured.inputs(source.stream(), origin, terminal);
            assertThat(result.resolutionFailures()).isEmpty();
            var output = result.merged();
            assertThat(output.columns()).isEqualTo(NodeModelDerivation.streamInputs(graph, List.of(left, right),
                    Set.of("a", "b"), source.stream(), source.model(), terminal).inputs().get("0"));
            assertThat(output.evidence().identities().getFirst().matches(List.of("external"))).isTrue();
            assertThat(output.evidence().fields().get("external").origin().table()).isEqualTo(source.table());
            if (source == left) {
                var duplicate = captured.inputs(source.stream(), origin, FromClause.list(FromRef.literal("again"))).merged();
                assertThat(duplicate.evidence().identities()).isEmpty();
                assertThat(duplicate.evidence().uncertainty()).isEqualTo(NodeModelEvidence.Reason.MULTIPLE_INPUTS);
            }
        }
    }

    @Test
    void regexUpstreamsMatchBindingWhenDistinctFromSourceId() {
        var graph = pipeline(List.of(SourceRef.of("pg_main", true, Map.of(), "crm")), List.of(
                Step.inline("by_binding_only", FromClause.list(FromRef.regex("crm")), new TransformBody.Filter("true"), null),
                Step.inline("by_binding_table", FromClause.list(FromRef.regex("crm\\..*")), new TransformBody.Filter("true"), null)));
        var aliased = new NodeModelDerivation.SourceNode("crm", "crm", "pg_main", "orders", "crm.orders",
                NodeColumns.known(Map.of("id", "INT64 NOT NULL")));
        var result = NodeModelDerivation.derive(graph, List.of(aliased), Set.of("pg_main", "crm"), Map.of(), false);

        assertThat(result.resolutionFailures()).isEmpty();
        assertThat(result.unresolvedBranches()).isEmpty();
        assertThat(result.models().get("by_binding_only").columns()).containsOnlyKeys("id");
        assertThat(result.models().get("by_binding_table").columns()).containsOnlyKeys("id");
    }

    @Test
    void unresolvedNestRootIsNotRecordedInResolvedInputs() {
        var nest = Step.inline("broken_nest", FromClause.aliases(Map.of("other", FromRef.literal("ready.orders"))),
                new TransformBody.Nest(null, null, new NestRoot("missing_root", List.of("id"), null, null, List.of())), null);
        var graph = pipeline(List.of(SourceRef.bare("ready")), List.of(nest));
        var result = derive(graph, List.of(source("ready", "ready", "orders", Map.of("id", "INT64 NOT NULL"))));

        assertThat(result.models()).doesNotContainKey("broken_nest");
        assertThat(result.resolvedInputs()).doesNotContainKey("broken_nest");
        assertThat(result.unresolvedBranches()).containsOnlyKeys("broken_nest");
        assertThat(result.unresolvedBranches().get("broken_nest")).singleElement().satisfies(diagnostic -> {
            assertThat(diagnostic.kind()).isEqualTo(NodeModelDerivation.DiagnosticKind.UNRESOLVED_PRODUCER);
            assertThat(diagnostic.reference()).isEqualTo("missing_root");
        });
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
