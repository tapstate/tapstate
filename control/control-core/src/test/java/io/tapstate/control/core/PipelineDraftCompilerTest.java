package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TableRename;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.PipelineDraft;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PipelineDraftCompilerTest {

    private final PipelineDraftCompiler compiler = new PipelineDraftCompiler();

    @Test
    void exactBindingsPrecedeBareTablesButDoNotRestrictRegexOrQualifiedInputs() {
        for (String from : List.of("src", "other.src", "/src/")) {
            var graph = new PipelineDraft.Graph(List.of(new PipelineDraft.Node("s", "source", "src", "/ord.*/", Map.of(), Map.of()),
                    new PipelineDraft.Node("o", "source", "other", "src", Map.of(), Map.of()),
                    new PipelineDraft.Node("f", "filter", null, null, Map.of("from", from, "expr", "after.id > 0"), Map.of()),
                    new PipelineDraft.Node("t", "target", "mongo", "live_orders", Map.of("rename", Map.of("prefix", "live_"),
                            "matchFieldsByTable", Map.of("live_orders", List.of("id"), "live_src", List.of("id"))),
                            Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"), Map.of("sourceTable", "src", "targetTable", "live_src"))))),
                    List.of(new PipelineDraft.Edge("s-f", "s", "f"), new PipelineDraft.Edge("o-f", "o", "f"), new PipelineDraft.Edge("f-t", "f", "t")), new PipelineDraft.Viewport(0, 0, 1));
            var draft = dagDraft(graph);
            var result = PipelineDraftCompiler.resolveRetainedKeys(draft, compiler.compile(draft), null, ignored -> null,
                    id -> java.util.Optional.of(java.util.Set.of(id.equals("src") ? "orders" : "src")));
            var keys = ((ServeBlock.Inline) result.serve()).sync().getFirst().matchFieldsByTable();
            if (from.equals("/src/")) assertThat(keys).containsOnlyKeys("live_orders", "live_src");
            else assertThat(keys).containsOnlyKeys(from.equals("src") ? "live_orders" : "live_src");
        }
    }

    @Test
    void aBareLiteralDoesNotInventAnExtraOwnerWhenAnotherScopeResolvesIt() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s", "source", "mysql", "/old_.*/", Map.of(), Map.of()),
                new PipelineDraft.Node("o", "source", "other", "/old_.*/", Map.of(), Map.of()),
                new PipelineDraft.Node("f", "filter", null, null, Map.of("from", "old_orders", "expr", "after.id > 0"), Map.of()),
                new PipelineDraft.Node("t", "target", "mongo", "archive", Map.of("rename", Map.of("prefix", "live_"),
                        "tableMappings", List.of(Map.of("sourceTable", "mysql.old_orders", "targetTable", "archive")),
                        "matchFieldsByTable", Map.of("archive", List.of("id"), "live_old_orders", List.of("external_no"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "mysql.old_orders", "targetTable", "archive"),
                                Map.of("sourceTable", "old_orders", "targetTable", "live_old_orders"))))),
                List.of(new PipelineDraft.Edge("s-f", "s", "f"), new PipelineDraft.Edge("o-f", "o", "f"), new PipelineDraft.Edge("f-t", "f", "t")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = dagDraft(graph);
        var result = PipelineDraftCompiler.resolveRetainedKeys(draft, compiler.compile(draft), null, ignored -> null,
                id -> java.util.Optional.of(java.util.Set.of(id.equals("mysql") ? "old_orders" : "old_items")));
        assertThat(((ServeBlock.Inline) result.serve()).sync().getFirst().matchFieldsByTable()).containsExactlyEntriesOf(Map.of("archive", List.of("id")));
    }

    @Test
    void capturedScopesNarrowPatternsWithoutErasingExplicitLiteralObligations() {
        for (String from : List.of("mysql.old_orders", "old_orders", "/old_orders/")) {
            var graph = new PipelineDraft.Graph(List.of(
                    new PipelineDraft.Node("s", "source", "mysql", "/old_.*/", Map.of(), Map.of()),
                    new PipelineDraft.Node("f", "filter", null, null, Map.of("from", from, "expr", "after.id > 0"), Map.of()),
                    new PipelineDraft.Node("t", "target", "mongo", "live_old_orders", Map.of("rename", Map.of("prefix", "live_"),
                            "matchFieldsByTable", Map.of("live_old_orders", List.of("external_no"))),
                            Map.of("retainedTableNames", List.of(Map.of("sourceTable", "old_orders", "targetTable", "live_old_orders"))))),
                    List.of(new PipelineDraft.Edge("s-f", "s", "f"), new PipelineDraft.Edge("f-t", "f", "t")), new PipelineDraft.Viewport(0, 0, 1));
            var draft = dagDraft(graph);
            var result = PipelineDraftCompiler.resolveRetainedKeys(draft, compiler.compile(draft), null, ignored -> null,
                    ignored -> java.util.Optional.of(java.util.Set.of("old_items")));
            var keys = ((ServeBlock.Inline) result.serve()).sync().getFirst().matchFieldsByTable();
            if (from.startsWith("/")) assertThat(keys).isNullOrEmpty();
            else assertThat(keys).containsExactlyEntriesOf(Map.of("live_old_orders", List.of("external_no")));
        }
    }

    @Test
    void retainedDynamicKeysNeedCapturedMatchingEvidence() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "/orders/", Map.of("tables", List.of("/orders/")), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_orders", Map.of("rename", Map.of("prefix", "live_"),
                        "matchFieldsByTable", Map.of("live_orders", List.of("order_no"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "old_orders", "targetTable", "live_orders"))))),
                List.of(new PipelineDraft.Edge("out", "source", "target")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = dagDraft(graph);
        var candidate = compiler.compile(draft);
        for (var names : List.of(java.util.Optional.<java.util.Set<String>>empty(), java.util.Optional.of(java.util.Set.of("customers")),
                java.util.Optional.of(java.util.Set.of("orders")))) {
            var selected = PipelineDraftCompiler.resolveRetainedKeys(draft, candidate, null, ignored -> null, ignored -> names);
            var keys = ((ServeBlock.Inline) selected.serve()).sync().getFirst().matchFieldsByTable();
            if (names.isPresent() && names.get().contains("orders")) assertThat(keys).isEqualTo(Map.of("live_orders", List.of("order_no")));
            else assertThat(keys).isNullOrEmpty();
        }
    }

    @Test
    void explicitNestRootsIgnoreUnrelatedCanvasIdsInBothNodeOrders() {
        for (boolean reverse : List.of(false, true)) {
            var nodes = new java.util.ArrayList<>(List.of(
                    new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of("tables", List.of("orders", "items")), Map.of()),
                    new PipelineDraft.Node("mysql.orders", "filter", null, null,
                            Map.of("from", "mysql.items", "expr", "after.id > 0"), Map.of("stepId", "kept_items")),
                    new PipelineDraft.Node("assembled", "nest", null, null,
                            Map.of("from", Map.of("o", "mysql.orders"), "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of())), Map.of()),
                    new PipelineDraft.Node("target", "target", "mongo", "live_orders",
                            Map.of("rename", Map.of("prefix", "live_"), "matchFieldsByTable",
                                    Map.of("live_orders", List.of("order_code"), "live_items", List.of("item_code"))),
                            Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"),
                                    Map.of("sourceTable", "items", "targetTable", "live_items"))))));
            if (reverse) java.util.Collections.reverse(nodes);
            var draft = dagDraft(new PipelineDraft.Graph(nodes, List.of(new PipelineDraft.Edge("a-t", "assembled", "target")), new PipelineDraft.Viewport(0, 0, 1)));
            compiler.compileGraphModelBranch(draft, "target");
            var stored = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(draft)));
            assertThat(((ServeBlock.Inline) stored.serve()).sync().getFirst().matchFieldsByTable())
                    .containsExactlyEntriesOf(Map.of("live_orders", List.of("order_code")));
        }
    }

    @Test
    void aliasedRegexRetainsOnlyExecutableBindingMatches() {
        var draft = dagDraft(new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "inventory", "orders", Map.of("tables", List.of("orders", "items")), Map.of("sourceAlias", "east")),
                new PipelineDraft.Node("kept", "filter", null, null, Map.of("from", "/(inventory[.]items|east[.]orders)/", "expr", "after.id > 0"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_orders",
                        Map.of("rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of("live_orders", List.of("order_code"), "live_items", List.of("item_code"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"), Map.of("sourceTable", "items", "targetTable", "live_items"))))),
                List.of(new PipelineDraft.Edge("s-k", "source", "kept"), new PipelineDraft.Edge("k-t", "kept", "target")), new PipelineDraft.Viewport(0, 0, 1)));
        compiler.compileGraphModelBranch(draft, "target");
        var stored = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(draft)));
        assertThat(stored.sourceBindings()).containsExactly("east");
        assertThat(((ServeBlock.Inline) stored.serve()).sync().getFirst().matchFieldsByTable())
                .containsExactlyEntriesOf(Map.of("live_orders", List.of("order_code")));
    }

    @Test
    void twoRelationsCanReadTheSameTableWithDifferentPreprocessingAndAnUnfinishedDestination() {
        var template = wizardDraft();
        var first = template.wizard().related().getFirst();
        var second = new PipelineDraft.Related("other", first.parentId(), first.sourceId(), first.table(),
                first.relation(), List.of(new PipelineDraft.Transform("otherMap", "map", Map.of("external_id", "$id"))));
        var unfinished = new PipelineDraft.Related("unfinished", first.parentId(), null, null,
                first.relation(), List.of());
        var draft = withWizard(template, template.wizard().root(), List.of(first, second, unfinished), List.of(), null);
        var left = compiler.compileWizardRelationModel(draft, first.id());
        var right = compiler.compileWizardRelationModel(draft, second.id());
        assertThat(left.outputs()).containsExactly(FromRef.literal(first.id() + "__pre"));
        assertThat(right.outputs()).containsExactly(FromRef.literal(second.id() + "__pre"));
        assertThat(left.pipeline().transforms()).hasSize(1);
        assertThat(right.pipeline().transforms()).hasSize(1);
        var leftMap = (Step.Inline) left.pipeline().transforms().getFirst();
        var rightMap = (Step.Inline) right.pipeline().transforms().getFirst();
        assertThat(leftMap.from()).isEqualTo(rightMap.from());
        assertThat(leftMap.body()).isNotEqualTo(rightMap.body());
        assertThat(right.pipeline().serve()).isNull();
    }

    @Test
    void wizardTargetUsesThePublishedNestAndGlobalTransformsEvenBeforeChoosingADestinationConnection() {
        var draft = wizardDraft();
        var wizard = draft.wizard();
        var published = compiler.compile(draft);
        var output = new PipelineDraft.Output("atlas", Map.of("table", "customer_archive"));
        var edit = withWizard(draft, wizard.root(), wizard.related(), wizard.transforms(), output);
        var branch = compiler.compileWizardTargetModel(edit);
        assertThat(branch.pipeline().transforms()).isEqualTo(published.transforms());
        assertThat(branch.pipeline().sources()).isEqualTo(published.sources());
        assertThat(branch.outputs()).containsExactly(FromRef.literal(published.transforms().getLast().id()));
        assertThat(TableRename.apply(wizard.root().table(), branch.rename())).isEqualTo("customer_archive");
        assertThat(branch.pipeline().serve()).isNull();
    }

    @Test
    void selectedBranchesEnforceTerminalCardinalityBeforeExpandingRepeatedEdges() {
        var source = new PipelineDraft.Node("s", "source", "mysql", "orders", Map.of(), Map.of());
        var view = new PipelineDraft.Node("v", "view", null, null, Map.of(), Map.of("viewId", "published"));
        var target = new PipelineDraft.Node("t", "target", "mongo", "archive", Map.of(), Map.of());
        var edges = List.of(new PipelineDraft.Edge("read", "s", "v"), new PipelineDraft.Edge("write", "v", "t"));
        var viewport = new PipelineDraft.Viewport(0, 0, 1);
        var valid = dagDraft(new PipelineDraft.Graph(List.of(source, view, target), edges, viewport));
        assertThat(compiler.compileGraphModelBranch(valid, "t").outputs()).containsExactly(FromRef.literal("mysql.orders"));
        assertThat(PipelineDraftCompiler.matchesViewNode(valid, "v", "published")).isTrue();
        assertThat(PipelineDraftCompiler.matchesViewNode(valid, "s", "published")).isFalse();
        assertThat(PipelineDraftCompiler.matchesViewNode(valid, "unknown", "published")).isFalse();
        assertThat(PipelineDraftCompiler.matchesViewNode(valid, "v", "v")).isFalse();
        for (String type : List.of("view", "target")) {
            var repeated = new PipelineDraft.Node("v", type, null, null, Map.of(), Map.of());
            var doubled = new java.util.ArrayList<>(edges);
            doubled.add(new PipelineDraft.Edge("duplicate", "s", "v"));
            var invalid = dagDraft(new PipelineDraft.Graph(List.of(source, repeated, target), doubled, viewport));
            assertThatThrownBy(() -> compiler.compileGraphModelBranch(invalid, "t"))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(type);
            assertThat(compiler.compileGraphModelBranch(invalid, "s").outputs()).containsExactly(FromRef.literal("mysql.orders"));
        }
    }

    @Test
    void cachedTargetsCannotBeExpandedAgainThroughASiblingInput() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("first", "target", null, null, Map.of(), Map.of()),
                new PipelineDraft.Node("second", "target", null, null, Map.of(), Map.of()),
                new PipelineDraft.Node("end", "union", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("1", "s", "first"), new PipelineDraft.Edge("2", "first", "end"),
                        new PipelineDraft.Edge("3", "first", "second"), new PipelineDraft.Edge("4", "first", "second"),
                        new PipelineDraft.Edge("5", "second", "end")), new PipelineDraft.Viewport(0, 0, 1));
        assertThatThrownBy(() -> compiler.compileGraphModelBranch(dagDraft(graph), "end"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("more than one target");
    }

    @Test
    void wizardModelLimitsApplyToTheChosenPathOnly() {
        var template = wizardDraft();
        var wizard = template.wizard();
        var longChain = java.util.stream.IntStream.range(0, 129).mapToObj(i ->
                new PipelineDraft.Transform("step" + i, "filter", Map.of("expr", "true"))).toList();
        var root = new PipelineDraft.Root("orders", "crm", "orders", List.of("id"), longChain);
        var draft = withWizard(template, root, wizard.related(), List.of(), wizard.output());
        assertThatThrownBy(() -> compiler.compileWizardRelationModel(draft, "orders")).hasMessageContaining("depth");
        assertThatThrownBy(() -> compiler.compileWizardTargetModel(draft)).hasMessageContaining("depth");
        assertThat(compiler.compileWizardRelationModel(draft, "claim").outputs()).isNotEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"db.orders", "hist.orders"})
    void rejectsDottedStepsThatCanResolveToRawSourceTables(String stepId) {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s", "source", "db", "orders", Map.of(), Map.of("sourceAlias", "hist")),
                new PipelineDraft.Node("filtered", "filter", null, null,
                        Map.of("expr", "id > 0"), Map.of("stepId", stepId)),
                new PipelineDraft.Node("combined", "union", null, null,
                        Map.of("from", List.of(stepId)), Map.of())),
                List.of(new PipelineDraft.Edge("link", "s", "filtered")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = dagDraft(graph);
        assertThatThrownBy(() -> compiler.compile(draft)).hasMessageContaining("conflicts").hasMessageContaining(stepId);
        assertThatThrownBy(() -> compiler.compileGraphModelBranch(draft, "combined"))
                .hasMessageContaining("conflicts").hasMessageContaining(stepId);
        assertThat(compiler.compileGraphModelBranch(draft, "s").outputs()).containsExactly(FromRef.literal("hist.orders"));
    }

    @Test
    void connectedTableWinsOverUnrelatedPhysicalSourceAlias() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("a", "source", "db", "orders", Map.of(), Map.of("sourceAlias", "hist")),
                new PipelineDraft.Node("b", "source", "crm", "db", Map.of(), Map.of()),
                new PipelineDraft.Node("combined", "union", null, null,
                        Map.of("from", List.of("db")), Map.of())),
                List.of(new PipelineDraft.Edge("link", "b", "combined")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = dagDraft(graph);
        var selected = compiler.compileGraphModelBranch(draft, "combined").pipeline();
        for (var pipeline : List.of(compiler.compile(draft), selected)) {
            assertThat(pipeline.transforms().getFirst().from()).isEqualTo(FromClause.list(FromRef.literal("crm.db")));
        }
        assertThat(selected.sourceBindings()).containsExactly("crm");
    }

    @Test
    void modelBranchKeepsExplicitSourcesOutsideTheCanvasWalk() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("h", "source", "archive_db", "archive", Map.of(), Map.of("sourceAlias", "history")),
                new PipelineDraft.Node("unused", "source", "other", "people", Map.of(), Map.of()),
                new PipelineDraft.Node("combined", "union", null, null,
                        Map.of("from", List.of("crm.orders", "history.archive")), Map.of())),
                List.of(new PipelineDraft.Edge("link", "s", "combined")), new PipelineDraft.Viewport(0, 0, 1));
        var branch = compiler.compileGraphModelBranch(dagDraft(graph), "combined");
        assertThat(branch.pipeline().sourceBindings()).containsExactly("crm", "history");
        assertThat(branch.pipeline().sourceIds()).containsExactly("crm", "archive_db");
    }

    @Test
    void modelBranchKeepsTheTargetTableMappingWithoutCompilingAnUnfinishedSibling() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("orders", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("archive", "target", null, "orders_archive", Map.of(), Map.of()),
                new PipelineDraft.Node("unready", "source", "other", null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("copy", "orders", "archive"),
                        new PipelineDraft.Edge("unfinished", "gone", "unready")),
                new PipelineDraft.Viewport(0, 0, 1));
        var draft = dagDraft(graph);
        var selected = compiler.compileGraphModelBranch(draft, "archive");
        assertThat(selected.outputs()).containsExactly(FromRef.literal("mysql.orders"));
        assertThat(selected.pipeline().sourceBindings()).containsExactly("mysql");
        assertThat(TableRename.apply("orders", selected.rename())).isEqualTo("orders_archive");
        assertThat(selected.pipeline().serve()).isNull();
        assertThatThrownBy(() -> compiler.compile(draft)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void compilesWizardTreeWithStableAliasesAndRecursiveShapes() {
        PipelineDraft draft = wizardDraft();

        PipelineResource compiled = compiler.compile(draft);
        Step.Inline nest = (Step.Inline) compiled.transforms().stream()
                .filter(Step.Inline.class::isInstance)
                .map(Step.Inline.class::cast)
                .filter(step -> step.body() instanceof TransformBody.Nest)
                .findFirst()
                .orElseThrow();
        TransformBody.Nest body = (TransformBody.Nest) nest.body();

        assertThat(nest.id()).isEqualTo("customer-orders__nest");
        assertThat(body.root().from()).isEqualTo("orders");
        assertThat(body.root().embed()).extracting(Embed::from).containsExactly("policy");
        Embed policy = body.root().embed().getFirst();
        assertThat(policy.as()).isEqualTo(EmbedAs.OBJECT);
        assertThat(policy.path()).isEqualTo("policy");
        assertThat(policy.embed()).extracting(Embed::from).containsExactly("claim");
        assertThat(policy.embed().getFirst().as()).isEqualTo(EmbedAs.ARRAY);
        assertThat(policy.embed().getFirst().path()).isEqualTo("claims");
        assertThat(((FromClause.Aliases) nest.from()).aliases())
                .containsEntry("policy", FromRef.literal("policy__pre"))
                .containsEntry("claim", FromRef.literal("crm.claims"));
        assertThat(compiled.serve()).isEqualTo(new ServeBlock.Inline(
                "atlas", io.tapstate.core.model.FromRef.literal("only-active"),
                List.of(new io.tapstate.core.model.SyncElement(
                        "atlas_customer_orders", "atlas", io.tapstate.core.model.WriteMode.UPSERT,
                        new RenameSpec(Map.of("orders", "customer_orders"), null, null, null), null)), null, null));
    }

    @Test
    void compilesAnExplicitWizardSnapshotOnlySelectionWithoutChangingTheDefault() {
        var template = wizardDraft();
        assertThat(compiler.compile(template).settings()).isNull();

        var wizard = template.wizard();
        var snapshot = new PipelineDraft(template.pipelineId(), template.schemaVersion(),
                template.revision(), template.mode(), template.name(), template.description(), null,
                new PipelineDraft.Wizard(wizard.root(), wizard.related(), wizard.transforms(), wizard.output(),
                        wizard.sourceNodeConfigs(), ReadMode.SNAPSHOT_ONLY),
                template.baseArtifactHash(), template.publishedDraftRevision(), template.publishedArtifactHash(),
                template.createdAt(), template.updatedAt(), template.updatedBy());

        assertThat(compiler.compile(snapshot).settings().readMode()).isEqualTo(ReadMode.SNAPSHOT_ONLY);
    }

    @Test
    void compilesTopLevelSettingsAndPerSourceStartFromAcrossDagAndWizardDrafts() {
        var template = wizardDraft();
        var wizard = template.wizard();
        var erpPolicy = new PipelineDraft.Related(
                "policy", "orders", "erp", "policies",
                wizard.related().getFirst().relation(), wizard.related().getFirst().preTransforms());
        var wizardSettings = new PipelineDraft.Settings(
                ReadMode.CDC_ONLY,
                "2026-12-14T08:00:00Z",
                Map.of("crm", "latest", "erp", "2026-12-14T10:00:00+08:00"));
        var wizardConfigured = new PipelineDraft(template.pipelineId(), template.schemaVersion(),
                template.revision(), template.mode(), template.name(), template.description(), null,
                new PipelineDraft.Wizard(wizard.root(), List.of(erpPolicy), wizard.transforms(), wizard.output()),
                template.baseArtifactHash(), template.publishedDraftRevision(), template.publishedArtifactHash(),
                template.createdAt(), template.updatedAt(), template.updatedBy(), wizardSettings);

        PipelineResource compiledWizard = compiler.compile(wizardConfigured);
        assertThat(compiledWizard.settings().readMode()).isEqualTo(ReadMode.CDC_ONLY);
        assertThat(compiledWizard.settings().startFrom()).isEqualTo("2026-12-14T08:00:00Z");
        assertThat(compiledWizard.sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple("crm", "latest"),
                        org.assertj.core.groups.Tuple.tuple("erp", "2026-12-14T10:00:00+08:00"));

        var dagGraph = new PipelineDraft.Graph(
                List.of(
                        new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of("sourceAlias", "crm_live")),
                        new PipelineDraft.Node("n2", "source", "crm", "policies", Map.of(), Map.of("sourceAlias", "crm_hist")),
                        new PipelineDraft.Node("t1", "target", "atlas", null, Map.of(), Map.of())),
                List.of(
                        new PipelineDraft.Edge("e1", "n1", "t1"),
                        new PipelineDraft.Edge("e2", "n2", "t1")),
                new PipelineDraft.Viewport(0, 0, 1));
        var dagSettings = new PipelineDraft.Settings(
                ReadMode.CDC_ONLY,
                "2026-12-14T08:00:00Z",
                Map.of("crm_live", "latest", "crm_hist", "2026-12-14T10:00:00+08:00"));
        var dagDraft = new PipelineDraft("dag-sync", 1, 1, PipelineDraft.Mode.DAG, "dag-sync", "", dagGraph, null,
                null, null, null,
                java.time.Instant.parse("2026-09-21T00:00:00Z"),
                java.time.Instant.parse("2026-09-21T00:00:00Z"), "test", dagSettings);

        PipelineResource compiledDag = compiler.compile(dagDraft);
        assertThat(compiledDag.settings().readMode()).isEqualTo(ReadMode.CDC_ONLY);
        assertThat(compiledDag.settings().startFrom()).isEqualTo("2026-12-14T08:00:00Z");
        assertThat(compiledDag.sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple("crm_live", "latest"),
                        org.assertj.core.groups.Tuple.tuple("crm_hist", "2026-12-14T10:00:00+08:00"));

        var snapshotDag = new PipelineDraft("dag-snap", 1, 1, PipelineDraft.Mode.DAG, "dag-snap", "", dagGraph, null,
                null, null, null,
                java.time.Instant.parse("2026-09-21T00:00:00Z"),
                java.time.Instant.parse("2026-09-21T00:00:00Z"), "test",
                new PipelineDraft.Settings(ReadMode.SNAPSHOT_ONLY, "earliest", Map.of("crm_live", "latest")));
        PipelineResource compiledSnapshot = compiler.compile(snapshotDag);
        assertThat(compiledSnapshot.settings().readMode()).isEqualTo(ReadMode.SNAPSHOT_ONLY);
        assertThat(compiledSnapshot.settings().startFrom()).isNull();
        assertThat(compiledSnapshot.sources()).allSatisfy(ref -> assertThat(ref.startFrom()).isNull());
    }

    @Test
    void compilesIndependentOverridesForWizardTablesOfTheSameSource() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft configured = new PipelineDraft(template.pipelineId(), template.schemaVersion(),
                template.revision(), template.mode(), template.name(), template.description(), null,
                new PipelineDraft.Wizard(wizard.root(), wizard.related(), wizard.transforms(), wizard.output(),
                        Map.of("orders", Map.of("preImage", true), "policy", Map.of("preImage", false))),
                template.baseArtifactHash(), template.publishedDraftRevision(), template.publishedArtifactHash(),
                template.createdAt(), template.updatedAt(), template.updatedBy());

        PipelineResource compiled = compiler.compile(configured);

        String expectedOrders = expectedAlias("crm_orders", "orders");
        String expectedPolicy = expectedAlias("crm_policies", "policy");
        assertThat(compiled.sourceIds()).containsExactly("crm", "crm", "crm");
        assertThat(compiled.sourceBindings()).containsExactly(expectedOrders, expectedPolicy, "crm");
        var root = compiled.sources().get(0);
        var policy = compiled.sources().get(1);
        assertThat(root.alias()).isEqualTo(expectedOrders);
        assertThat(policy.alias()).isEqualTo(expectedPolicy);
        assertThat(compiled.sources().get(2).alias()).isNull();
        assertThat(root.nodeConfig()).containsExactlyEntriesOf(Map.of("preImage", true));
        assertThat(policy.nodeConfig()).containsExactlyEntriesOf(Map.of("preImage", false));
        assertThat(compiled.sources().get(2).nodeConfig()).isEmpty();
        var nest = compiled.transforms().stream().filter(step -> step.id().endsWith("__nest")).findFirst().orElseThrow();
        assertThat(((FromClause.Aliases) nest.from()).aliases())
                .containsEntry("orders", FromRef.literal(root.binding() + ".orders"));
        var policyStep = compiled.transforms().stream().filter(step -> step.id().equals("policy__pre")).findFirst().orElseThrow();
        assertThat(policyStep.from()).isEqualTo(FromClause.list(FromRef.literal(policy.binding() + ".policies")));
    }

    @Test
    void reportsAnUnselectedRelatedSourceAtValidationAndPublication() {
        var template = wizardDraft();
        var wizard = template.wizard();
        var relation = wizard.related().getFirst();
        var missingSource = new PipelineDraft.Related(relation.id(), relation.parentId(), null,
                relation.table(), relation.relation(), relation.preTransforms());
        var incomplete = new PipelineDraft(template.pipelineId(), template.schemaVersion(),
                template.revision(), template.mode(), template.name(), template.description(), null,
                new PipelineDraft.Wizard(wizard.root(), List.of(missingSource), wizard.transforms(), wizard.output()),
                template.baseArtifactHash(), template.publishedDraftRevision(), template.publishedArtifactHash(),
                template.createdAt(), template.updatedAt(), template.updatedBy());

        assertThatThrownBy(() -> compiler.compileCandidate(incomplete))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("wizard field must be non-blank: related source");
        assertThatThrownBy(() -> compiler.compile(incomplete))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("wizard field must be non-blank: related source");
    }

    @Test
    void compileIsAStableCanonicalFixedPoint() {
        PipelineDraft draft = wizardDraft();
        CanonicalWriter writer = new CanonicalWriter();

        String first = writer.write(compiler.compile(draft));
        String second = writer.write(compiler.compile(draft));

        assertThat(first).isEqualTo(second);
        assertThat(CanonicalHash.ofText(first)).hasSize(64).isEqualTo(CanonicalHash.ofText(second));
    }

    @Test
    void compilesFlatRelationsAsPathlessNestEmbedsAndRoundTripsDsl() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft.Related flatProfile = new PipelineDraft.Related(
                "profile", "orders", "crm", "profiles",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("customer_id", "customer_id")),
                        PipelineDraft.Shape.FLAT, null, List.of("id"), List.of()),
                List.of(new PipelineDraft.Transform("normalize-profile", "map", Map.of("name", "$full_name"))));
        PipelineDraft flatDraft = new PipelineDraft(
                template.pipelineId(), template.schemaVersion(), template.revision(), template.mode(),
                template.name(), template.description(), template.graph(),
                new PipelineDraft.Wizard(wizard.root(), List.of(flatProfile), List.of(), wizard.output()),
                template.baseArtifactHash(), template.publishedDraftRevision(), template.publishedArtifactHash(),
                template.createdAt(), template.updatedAt(), template.updatedBy());

        PipelineResource compiled = compiler.compile(flatDraft);
        Step.Inline nest = compiled.transforms().stream()
                .filter(Step.Inline.class::isInstance)
                .map(Step.Inline.class::cast)
                .filter(step -> step.body() instanceof TransformBody.Nest)
                .findFirst()
                .orElseThrow();
        Embed embed = ((TransformBody.Nest) nest.body()).root().embed().getFirst();
        String canonical = new CanonicalWriter().write(compiled);

        assertThat(embed.as()).isEqualTo(EmbedAs.FLAT);
        assertThat(embed.path()).isNull();
        assertThat(embed.arrayKey()).isNull();
        assertThat(embed.key()).containsExactly("id");
        assertThat(((FromClause.Aliases) nest.from()).aliases())
                .containsEntry("profile", FromRef.literal("profile__pre"));
        assertThat(new CanonicalWriter().write(new DslParser().parse(canonical))).isEqualTo(canonical);
    }

    @Test
    void compilesARollupOnlyRelationIntoAPathlessRollupEmbed() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        Map<String, Object> rollup = new java.util.LinkedHashMap<>();
        rollup.put("item_count", Map.of("count", true));
        rollup.put("total", Map.of("sum", "$amount", "default", 0));
        PipelineDraft.Related items = new PipelineDraft.Related("items", "orders", "crm", "items",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("order_id", "id")),
                        PipelineDraft.Shape.ROLLUP, null, List.of(), List.of("id"), rollup), List.of());
        PipelineDraft draft = withWizard(template, wizard.root(), List.of(items), List.of(), wizard.output());

        PipelineResource compiled = compiler.compile(draft);
        Embed embed = nestRoot(compiled).embed().getFirst();
        String canonical = new CanonicalWriter().write(compiled);

        assertThat(embed.as()).isEqualTo(EmbedAs.ROLLUP);
        assertThat(embed.path()).isNull();
        assertThat(embed.arrayKey()).containsExactly("id");
        assertThat(embed.rollup()).containsOnlyKeys("item_count", "total");
        assertThat(embed.rollup().get("item_count").count()).isEqualTo(true);
        assertThat(embed.rollup().get("total").sum()).isEqualTo("$amount");
        assertThat(new CanonicalWriter().write(new DslParser().parse(canonical))).isEqualTo(canonical);
    }

    @Test
    void compilesRollupFieldsBesideAnArrayRelation() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft.Related items = new PipelineDraft.Related("items", "orders", "crm", "items",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("order_id", "id")),
                        PipelineDraft.Shape.ARRAY, "items", List.of(), List.of("id"),
                        Map.of("latest", Map.of("last", Map.of("value", "$sku", "by", "$created_at")))),
                List.of());
        PipelineDraft draft = withWizard(template, wizard.root(), List.of(items), List.of(), wizard.output());

        Embed embed = nestRoot(compiler.compile(draft)).embed().getFirst();

        assertThat(embed.as()).isEqualTo(EmbedAs.ARRAY);
        assertThat(embed.path()).isEqualTo("items");
        assertThat(embed.rollup()).containsOnlyKeys("latest");
        assertThat(embed.rollup().get("latest").last().value()).isEqualTo("$sku");
    }

    @Test
    void tracksKeyChangesOnRelationsThatKeepRowsUnlessTurnedOff() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        List<PipelineDraft.FieldPair> on = List.of(new PipelineDraft.FieldPair("order_id", "id"));
        Map<String, Object> rollup = Map.of("n", Map.of("count", true));
        List<PipelineDraft.Related> related = List.of(
                new PipelineDraft.Related("rolled", "orders", "crm", "items",
                        new PipelineDraft.Relation(on, PipelineDraft.Shape.ROLLUP, null, List.of(), List.of("id"),
                                rollup), List.of()),
                new PipelineDraft.Related("listed", "orders", "crm", "lines",
                        new PipelineDraft.Relation(on, PipelineDraft.Shape.ARRAY, "lines", List.of(), List.of("id"),
                                null, false), List.of()),
                new PipelineDraft.Related("profile", "orders", "crm", "profiles",
                        new PipelineDraft.Relation(on, PipelineDraft.Shape.OBJECT, "profile", List.of(), List.of()),
                        List.of()));
        PipelineDraft draft = withWizard(template, wizard.root(), related, List.of(), wizard.output());

        List<Embed> embeds = nestRoot(compiler.compile(draft)).embed();

        assertThat(embeds).extracting(Embed::from).containsExactly("rolled", "listed", "profile");
        assertThat(embeds.get(0).trackKeyChanges()).isTrue();
        assertThat(embeds.get(1).trackKeyChanges()).isFalse();
        assertThat(embeds.get(2).trackKeyChanges()).isNull();
    }

    @Test
    void rejectsARollupOnlyRelationWithoutFields() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft.Related items = new PipelineDraft.Related("items", "orders", "crm", "items",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("order_id", "id")),
                        PipelineDraft.Shape.ROLLUP, null, List.of(), List.of("id"), null), List.of());
        PipelineDraft draft = withWizard(template, wizard.root(), List.of(items), List.of(), wizard.output());

        assertThatThrownBy(() -> compiler.compile(draft)).hasMessageContaining("rollup");
    }

    @Test
    void rejectsAMalformedRollupFieldWhenCompiling() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft.Related items = new PipelineDraft.Related("items", "orders", "crm", "items",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("order_id", "id")),
                        PipelineDraft.Shape.ROLLUP, null, List.of(), List.of("id"),
                        Map.of("bad", Map.of("median", "amount"))), List.of());
        PipelineDraft draft = withWizard(template, wizard.root(), List.of(items), List.of(), wizard.output());

        assertThatThrownBy(() -> compiler.compile(draft)).isInstanceOf(RuntimeException.class);
    }

    private static io.tapstate.core.model.NestRoot nestRoot(PipelineResource compiled) {
        Step.Inline nest = compiled.transforms().stream()
                .filter(Step.Inline.class::isInstance)
                .map(Step.Inline.class::cast)
                .filter(step -> step.body() instanceof TransformBody.Nest)
                .findFirst()
                .orElseThrow();
        return ((TransformBody.Nest) nest.body()).root();
    }

    @Test
    void rejectsDuplicateChildFieldsInOneAssociation() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft.Related duplicate = new PipelineDraft.Related("duplicate", "orders", "crm", "items",
                new PipelineDraft.Relation(List.of(
                        new PipelineDraft.FieldPair("order_id", "id"),
                        new PipelineDraft.FieldPair("order_id", "tenant_id")),
                        PipelineDraft.Shape.ARRAY, "items", List.of(), List.of("id")), List.of());
        PipelineDraft draft = withWizard(template, wizard.root(), List.of(duplicate), List.of(), wizard.output());

        assertCompileFails(draft, "related association contains duplicate child field: order_id");
    }

    @Test
    void compilesSourceTransformsWithoutInventingAnEmptyNest() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft sourceOnly = new PipelineDraft(
                template.pipelineId(), template.schemaVersion(), template.revision(), template.mode(),
                template.name(), template.description(), template.graph(),
                new PipelineDraft.Wizard(wizard.root(), List.of(),
                        List.of(new PipelineDraft.Transform("active-orders", "filter", Map.of("expr", "active == true"))),
                        new PipelineDraft.Output("atlas", Map.of("sourceId", "atlas", "table", "orders_archive"))),
                template.baseArtifactHash(), template.publishedDraftRevision(), template.publishedArtifactHash(),
                template.createdAt(), template.updatedAt(), template.updatedBy());

        PipelineResource compiled = compiler.compile(sourceOnly);

        assertThat(compiled.transforms()).extracting(Step::id).containsExactly("active-orders");
        assertThat(compiled.sourceIds()).containsExactly("crm");
        Step.Inline filter = (Step.Inline) compiled.transforms().getFirst();
        assertThat(((io.tapstate.core.model.FromClause.Flow) filter.from()).refs())
                .containsExactly(io.tapstate.core.model.FromRef.literal("crm.orders"));
        assertThat(compiled.serve()).isInstanceOf(ServeBlock.Inline.class);
        assertThat(((io.tapstate.core.model.FromClause.Flow) ((ServeBlock.Inline) compiled.serve()).from()).refs())
                .containsExactly(io.tapstate.core.model.FromRef.literal("active-orders"));
        assertThat(((ServeBlock.Inline) compiled.serve()).sync().getFirst().rename())
                .isEqualTo(new RenameSpec(Map.of("orders", "orders_archive"), null, null, null));
    }

    @Test
    void compilesWizardJavaScriptAndUnwindAcrossBranchAndPipelineSteps() {
        PipelineDraft template = wizardDraft();
        String script = "function process(record, ctx) { return record; }";
        PipelineDraft.Root root = new PipelineDraft.Root("orders", "crm", "orders", List.of("id"),
                List.of(new PipelineDraft.Transform("normalize", "js", Map.of("script", script))));
        PipelineDraft draft = withWizard(template, root, List.of(),
                List.of(new PipelineDraft.Transform("expand-items", "unwind", Map.of(
                        "path", "items", "include_array_index", "item_index",
                        "preserve_null_and_empty_arrays", true, "element_key", "item_id"))),
                template.wizard().output());

        PipelineResource compiled = compiler.compile(draft);

        assertThat(compiled.transforms()).extracting(Step::id).containsExactly("orders__pre", "expand-items");
        assertThat(((Step.Inline) compiled.transforms().get(0)).body()).isEqualTo(new TransformBody.Js(script));
        assertThat(((Step.Inline) compiled.transforms().get(1)).body()).isEqualTo(
                new TransformBody.Unwind("items", "item_index", true, "item_id", null));
        assertThat(new CanonicalWriter().write(new DslParser().parse(new CanonicalWriter().write(compiled))))
                .isEqualTo(new CanonicalWriter().write(compiled));
    }

    @Test
    void rejectsIncompleteWizardJavaScriptAndUnwindBeforePublication() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Root root = template.wizard().root();

        assertCompileFails(withWizard(template, root, List.of(),
                List.of(new PipelineDraft.Transform("script", "js", Map.of("script", " "))),
                template.wizard().output()), "script");
        assertCompileFails(withWizard(template, root, List.of(),
                List.of(new PipelineDraft.Transform("expand", "unwind", Map.of("path", " "))),
                template.wizard().output()), "path");
    }

    @Test
    void compilesComputedMapValuesAsDslExpressionsInsteadOfLiterals() {
        PipelineDraft template = wizardDraft();
        PipelineDraft draft = withWizard(template, template.wizard().root(), List.of(),
                List.of(new PipelineDraft.Transform("project-fields", "map", Map.of(
                        "display_name", "=1 + 1",
                        "source_name", "$name",
                        "removed", false,
                        "region", "north"))),
                template.wizard().output());

        PipelineResource compiled = compiler.compile(draft);
        Step.Inline map = (Step.Inline) compiled.transforms().getFirst();
        Map<String, FieldRule> fields = ((TransformBody.MapProjection) map.body()).fields();
        String canonical = new CanonicalWriter().write(compiled);

        assertThat(fields)
                .containsEntry("display_name", FieldRule.computed("1 + 1"))
                .containsEntry("source_name", FieldRule.rename("name"))
                .containsEntry("removed", FieldRule.drop())
                .containsEntry("region", FieldRule.literal("north"));
        assertThat(canonical).contains("display_name: \"=1 + 1\"");
        assertThat(new CanonicalWriter().write(new DslParser().parse(canonical))).isEqualTo(canonical);
        assertThatThrownBy(() -> compiler.compile(withWizard(template, template.wizard().root(), List.of(),
                List.of(new PipelineDraft.Transform("empty-expression", "map", Map.of("display_name", "="))),
                template.wizard().output())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("computed map expression must be non-blank: display_name");
    }

    @Test
    void compilesWizardSoftDeleteWithAndWithoutFieldRules() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Root input = template.wizard().root();
        var root = new PipelineDraft.Root(input.id(), input.sourceId(), input.table(), input.key(), List.of(
                new PipelineDraft.Transform("normalise", "map", Map.of("name", "$customer_name"), "root_deleted")));
        PipelineDraft draft = withWizard(template, root, List.of(), List.of(
                new PipelineDraft.Transform("empty-map", "map", Map.of()),
                new PipelineDraft.Transform("mark-deleted", "map", Map.of(), "is_deleted")),
                template.wizard().output());

        PipelineResource compiled = compiler.compile(draft);
        assertThat(compiled.transforms()).extracting(Step::id).containsExactly("orders__pre", "mark-deleted");
        assertThat(((Step.Inline) compiled.transforms().getFirst()).body())
                .isEqualTo(new TransformBody.MapProjection(Map.of("name", FieldRule.rename("customer_name")),
                        "root_deleted"));
        assertThat(((Step.Inline) compiled.transforms().getLast()).body())
                .isEqualTo(new TransformBody.MapProjection(Map.of(), "is_deleted"));
        String canonical = new CanonicalWriter().write(compiled);
        assertThat(canonical).contains("soft_delete: is_deleted", "soft_delete: root_deleted");
        assertThat(new CanonicalWriter().write(compiler.compileCandidate(draft))).isEqualTo(canonical);
    }

    @Test
    void compilesWizardAggregateAndUsesTheAggregateStepOutputNameForTargetRename() {
        PipelineDraft template = wizardDraft();
        Map<String, Object> aggregateFields = new LinkedHashMap<>();
        aggregateFields.put("key", List.of("id"));
        aggregateFields.put("where", "=after.status != 'cancelled'");
        aggregateFields.put("groupBy", Map.of("region", "$region"));
        aggregateFields.put("fields", Map.of(
                "order_count", Map.of("count", true),
                "revenue", Map.of("sum", "$amount", "default", 0)));
        PipelineDraft.Output output = new PipelineDraft.Output("source", Map.of(
                "sourceId", "warehouse",
                "table", "sales_by_region",
                "writeMode", "upsert",
                "onFullLoad", "clear"));
        PipelineDraft draft = withWizard(template, template.wizard().root(), List.of(),
                List.of(new PipelineDraft.Transform("sales_by_region_agg", "aggregate", aggregateFields)),
                output);

        PipelineResource compiled = compiler.compile(draft);
        Step.Inline step = (Step.Inline) compiled.transforms().getFirst();
        ServeBlock.Inline serve = (ServeBlock.Inline) compiled.serve();

        assertThat(step.id()).isEqualTo("sales_by_region_agg");
        assertThat(step.body()).isInstanceOf(TransformBody.Aggregate.class);
        TransformBody.Aggregate body = (TransformBody.Aggregate) step.body();
        assertThat(body.key()).containsExactly("id");
        assertThat(body.where()).isEqualTo("=after.status != 'cancelled'");
        assertThat(body.groupBy()).containsEntry("region", "$region");
        assertThat(body.fields()).containsKeys("order_count", "revenue");
        assertThat(serve.from()).isEqualTo(FromClause.list(FromRef.literal("sales_by_region_agg")));
        assertThat(serve.sync().getFirst().onFullLoad()).isEqualTo(io.tapstate.core.model.OnFullLoad.CLEAR);
        assertThat(TableRename.apply("sales_by_region_agg", serve.sync().getFirst().rename()))
                .isEqualTo("sales_by_region");
        io.tapstate.core.dsl.AggregateStepRules.validate(List.of(compiled));
        String canonical = new CanonicalWriter().write(compiled);
        assertThat(new CanonicalWriter().write(new DslParser().parse(canonical))).isEqualTo(canonical);
    }

    @Test
    void wizardAggregateWithoutClearFullLoadIsRefusedByAggregateRules() {
        PipelineDraft template = wizardDraft();
        PipelineDraft draft = withWizard(template, template.wizard().root(), List.of(),
                List.of(new PipelineDraft.Transform("totals", "aggregate", Map.of(
                        "fields", Map.of("order_count", Map.of("count", true))))),
                template.wizard().output());

        PipelineResource compiled = compiler.compile(draft);

        assertThatThrownBy(() -> io.tapstate.core.dsl.AggregateStepRules.validate(List.of(compiled)))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .hasMessageContaining("TS0500012");
    }

    @Test
    void wizardRootAggregatePreTransformWithRelationsRenamesTheAssembledRootPreStepName() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Root originalRoot = template.wizard().root();
        PipelineDraft.Transform rootAggregate = new PipelineDraft.Transform("agg_root", "aggregate", Map.of(
                "key", List.of("id"),
                "groupBy", Map.of("region", "$region"),
                "fields", Map.of("order_count", Map.of("count", true))));
        PipelineDraft.Root aggregatedRoot = new PipelineDraft.Root(
                originalRoot.id(), originalRoot.sourceId(), originalRoot.table(),
                List.of("region"), List.of(rootAggregate));
        PipelineDraft.Related regionLookup = related(
                "regions", originalRoot.id(), PipelineDraft.Shape.OBJECT, "region_info",
                List.of("code"), List.of(new PipelineDraft.FieldPair("code", "region")));
        PipelineDraft.Output output = new PipelineDraft.Output("source", Map.of(
                "sourceId", "warehouse",
                "table", "regional_sales_enriched",
                "writeMode", "upsert",
                "onFullLoad", "clear"));

        PipelineResource compiled = compiler.compile(withWizard(
                template, aggregatedRoot, List.of(regionLookup), List.of(), output));
        ServeBlock.Inline serve = (ServeBlock.Inline) compiled.serve();
        String rootPreStepId = originalRoot.id() + "__pre";

        assertThat(TableRename.apply(rootPreStepId, serve.sync().getFirst().rename()))
                .isEqualTo("regional_sales_enriched");
        io.tapstate.core.dsl.AggregateStepRules.validate(List.of(compiled));
    }

    @Test
    void rejectsWizardSoftDeleteWhenTheMarkerIsAlsoDeclaredUnderFields() {
        PipelineDraft template = wizardDraft();
        assertCompileFails(withWizard(template, template.wizard().root(), List.of(),
                List.of(new PipelineDraft.Transform("map", "map", Map.of("is_deleted", "$status"), "is_deleted")),
                template.wizard().output()), "soft_delete names a column also declared under fields");
    }

    @Test
    void compilesOnPremWizardOutputToTheExistingGenericServeSyncShape() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft draft = new PipelineDraft(
                template.pipelineId(), template.schemaVersion(), template.revision(), template.mode(),
                template.name(), template.description(), template.graph(),
                new PipelineDraft.Wizard(wizard.root(), List.of(),
                        List.of(new PipelineDraft.Transform("keep-active", "filter", Map.of("expr", "active == true"))),
                        new PipelineDraft.Output("source", Map.of(
                                "sourceId", "warehouse", "table", "orders_archive", "writeMode", "append"))),
                template.baseArtifactHash(), template.publishedDraftRevision(), template.publishedArtifactHash(),
                template.createdAt(), template.updatedAt(), template.updatedBy());

        PipelineResource compiled = compiler.compile(draft);

        assertThat(compiled.serve()).isInstanceOf(ServeBlock.Inline.class);
        ServeBlock.Inline serve = (ServeBlock.Inline) compiled.serve();
        assertThat(serve.id()).isEqualTo("target");
        assertThat(serve.sync().getFirst().source()).isEqualTo("warehouse");
        assertThat(serve.sync().getFirst().writeMode().yaml()).isEqualTo("append");
        assertThat(serve.sync().getFirst().rename())
                .isEqualTo(new RenameSpec(Map.of("orders", "orders_archive"), null, null, null));
        assertThat(compiled.transforms()).extracting(Step::id).containsExactly("keep-active");
    }

    @Test
    void compilesTheK2WizardShapeWithTheTargetModelsUnqualifiedRenameKey() {
        PipelineDraft template = wizardDraft();
        PipelineDraft draft = new PipelineDraft("k2", template.schemaVersion(), template.revision(),
                PipelineDraft.Mode.WIZARD, "k2", "", null,
                new PipelineDraft.Wizard(
                        new PipelineDraft.Root("root", "mysql", "AA_0716", List.of("ID"), List.of()),
                        List.of(), List.of(),
                        new PipelineDraft.Output("source", Map.of(
                                "sourceId", "mongo", "table", "k2", "writeMode", "upsert"))),
                null, null, null, template.createdAt(), template.updatedAt(), template.updatedBy());

        PipelineResource compiled = compiler.compile(draft);
        ServeBlock.Inline serve = (ServeBlock.Inline) compiled.serve();

        assertThat(((FromClause.Flow) serve.from()).refs())
                .containsExactly(FromRef.literal("mysql.AA_0716"));
        assertThat(serve.sync().getFirst().rename())
                .isEqualTo(new RenameSpec(Map.of("AA_0716", "k2"), null, null, null));
        assertThat(TableRename.apply("AA_0716", serve.sync().getFirst().rename())).isEqualTo("k2");
        PipelineResource roundTripped = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiled));
        assertThat(((ServeBlock.Inline) roundTripped.serve()).sync().getFirst().rename())
                .isEqualTo(serve.sync().getFirst().rename());
    }

    @Test
    void refusesWizardCompilationWithoutAnOutput() {
        PipelineDraft complete = wizardDraft();
        PipelineDraft.Wizard wizard = complete.wizard();
        PipelineDraft incomplete = new PipelineDraft(
                complete.pipelineId(), complete.schemaVersion(), complete.revision(), complete.mode(),
                complete.name(), complete.description(), complete.graph(),
                new PipelineDraft.Wizard(wizard.root(), wizard.related(), wizard.transforms(), null),
                complete.baseArtifactHash(), complete.publishedDraftRevision(), complete.publishedArtifactHash(),
                complete.createdAt(), complete.updatedAt(), complete.updatedBy());

        assertThatThrownBy(() -> compiler.compile(incomplete))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("wizard output is required for publication");
    }

    @Test
    void refusesUnsupportedWizardOutputKinds() {
        PipelineDraft complete = wizardDraft();
        PipelineDraft.Wizard wizard = complete.wizard();
        PipelineDraft incomplete = new PipelineDraft(
                complete.pipelineId(), complete.schemaVersion(), complete.revision(), complete.mode(),
                complete.name(), complete.description(), complete.graph(),
                new PipelineDraft.Wizard(wizard.root(), wizard.related(), wizard.transforms(),
                        new PipelineDraft.Output("kafka", Map.of("sourceId", "kafka", "table", "orders"))),
                complete.baseArtifactHash(), complete.publishedDraftRevision(), complete.publishedArtifactHash(),
                complete.createdAt(), complete.updatedAt(), complete.updatedBy());

        assertThatThrownBy(() -> compiler.compile(incomplete))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("unsupported wizard output: kafka");
    }

    @Test
    void scopesGraphSelectorsToSeparatelyConfiguredSameSourceNodes() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("input-orders", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("input-items", "source", "crm", "/items_.*/", Map.of(), Map.of()),
                new PipelineDraft.Node("combined", "union", null, null,
                        Map.of("from", List.of("orders", "/items_.*/")), Map.of())),
                List.of(new PipelineDraft.Edge("root-edge", "input-orders", "combined"),
                        new PipelineDraft.Edge("items-edge", "input-items", "combined")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("input-orders", Map.of("preImage", true), "input-items", Map.of("preImage", false)));

        var pipeline = compiler.compile(dagDraft(graph));
        var orders = pipeline.sources().get(0);
        var items = pipeline.sources().get(1);
        assertThat(orders.binding()).isEqualTo(expectedAlias("crm_orders", "input-orders"));
        assertThat(items.binding()).isEqualTo(expectedAlias("crm_items", "input-items"));
        assertThat(orders.nodeConfig()).containsEntry("preImage", true);
        assertThat(items.nodeConfig()).containsEntry("preImage", false);
        assertThat(((FromClause.Flow) pipeline.transforms().getFirst().from()).refs())
                .containsExactly(FromRef.literal(orders.binding() + ".orders"),
                        FromRef.regex(java.util.regex.Pattern.quote(items.binding()) + "\\.items_.*"));
    }

    @Test
    void compilesCanvasGraphIntoViewAndTargetPublication() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source-orders", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("active-orders", "filter", null, null,
                        Map.of("expr", "active == true"), Map.of()),
                new PipelineDraft.Node("orders-view", "view", null, null, Map.of(), Map.of("viewId", "orders_view")),
                new PipelineDraft.Node("warehouse-orders", "target", "warehouse", "orders_archive",
                        Map.of("writeMode", "append"), Map.of())),
                List.of(
                        new PipelineDraft.Edge("source-to-filter", "source-orders", "active-orders"),
                        new PipelineDraft.Edge("filter-to-view", "active-orders", "orders-view"),
                        new PipelineDraft.Edge("filter-to-target", "active-orders", "warehouse-orders")),
                new PipelineDraft.Viewport(0, 0, 1), Map.of("source-orders", Map.of("preImage", false)));
        PipelineDraft draft = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.DAG,
                "Orders", "", graph, null, null, null, null,
                java.time.Instant.parse("2026-09-21T00:00:00Z"),
                java.time.Instant.parse("2026-09-21T00:00:00Z"), "test");

        PipelineResource compiled = compiler.compile(draft);

        assertThat(compiled.sources()).extracting(source -> source.id()).containsExactly("crm");
        assertThat(compiled.sources().getFirst().nodeConfig()).containsExactlyEntriesOf(Map.of("preImage", false));
        assertThat(compiled.transforms()).extracting(Step::id).containsExactly("active-orders");
        assertThat(compiled.view()).isEqualTo(new ViewBlock.Inline(
                "orders_view", io.tapstate.core.model.FromRef.literal("active-orders"), null, null));
        assertThat(compiled.serve()).isInstanceOf(ServeBlock.Inline.class);
        ServeBlock.Inline serve = (ServeBlock.Inline) compiled.serve();
        assertThat(serve.id()).isNotEqualTo(serve.sync().getFirst().id());
        assertThat(serve.sync().getFirst().id()).isEqualTo("warehouse-orders");
        assertThat(serve.sync()).extracting(sync -> sync.source()).containsExactly("warehouse");
        assertThat(serve.sync().getFirst().writeMode().yaml()).isEqualTo("append");
        assertThat(serve.sync().getFirst().rename())
                .isEqualTo(new RenameSpec(Map.of("orders", "orders_archive"), null, null, null));
    }

    @Test
    void aTargetOrViewNodesFullLoadPolicyIsPublishedWithIt() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source-orders", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("orders-view", "view", null, null,
                        Map.of("primaryKey", "id", "writeMode", "append", "onFullLoad", "clear"),
                        Map.of("viewId", "orders_view")),
                new PipelineDraft.Node("warehouse-orders", "target", "warehouse", "orders",
                        Map.of("onFullLoad", "fail"), Map.of())),
                List.of(
                        new PipelineDraft.Edge("source-to-view", "source-orders", "orders-view"),
                        new PipelineDraft.Edge("source-to-target", "source-orders", "warehouse-orders")),
                new PipelineDraft.Viewport(0, 0, 1));

        PipelineResource compiled = compiler.compile(dagDraft(graph));

        ViewBlock.Inline view = (ViewBlock.Inline) compiled.view();
        assertThat(view.writeMode()).isEqualTo(io.tapstate.core.model.WriteMode.APPEND);
        assertThat(view.onFullLoad()).isEqualTo(io.tapstate.core.model.OnFullLoad.CLEAR);
        assertThat(((ServeBlock.Inline) compiled.serve()).sync().getFirst().onFullLoad())
                .isEqualTo(io.tapstate.core.model.OnFullLoad.FAIL);
        String canonical = new CanonicalWriter().write(compiled);
        assertThat(canonical).contains("on_full_load: clear").contains("on_full_load: fail");
        assertThat(new CanonicalWriter().write(new DslParser().parse(canonical))).isEqualTo(canonical);
    }

    @Test
    void aWizardOutputsFullLoadPolicyIsPublishedWithIt() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft draft = new PipelineDraft(
                template.pipelineId(), template.schemaVersion(), template.revision(), template.mode(),
                template.name(), template.description(), template.graph(),
                new PipelineDraft.Wizard(wizard.root(), List.of(), List.of(),
                        new PipelineDraft.Output("source", Map.of(
                                "sourceId", "warehouse", "table", "orders", "onFullLoad", "clear"))),
                template.baseArtifactHash(), template.publishedDraftRevision(), template.publishedArtifactHash(),
                template.createdAt(), template.updatedAt(), template.updatedBy());

        assertThat(((ServeBlock.Inline) compiler.compile(draft).serve()).sync().getFirst().onFullLoad())
                .isEqualTo(io.tapstate.core.model.OnFullLoad.CLEAR);
    }

    @Test
    void aNodeThatSaysNothingAboutTheFullLoadPublishesWhatItAlwaysDid() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source-orders", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("orders-view", "view", null, null, Map.of("primaryKey", "id"),
                        Map.of("viewId", "orders_view"))),
                List.of(new PipelineDraft.Edge("source-to-view", "source-orders", "orders-view")),
                new PipelineDraft.Viewport(0, 0, 1));

        ViewBlock.Inline view = (ViewBlock.Inline) compiler.compile(dagDraft(graph)).view();

        assertThat(view).isEqualTo(new ViewBlock.Inline("orders_view", FromRef.literal("crm.orders"), "id", null));
    }

    @Test
    void anUnknownFullLoadPolicyIsRefusedRatherThanPublishedAsKeepingRows() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source-orders", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("warehouse-orders", "target", "warehouse", "orders",
                        Map.of("onFullLoad", "truncate"), Map.of())),
                List.of(new PipelineDraft.Edge("source-to-target", "source-orders", "warehouse-orders")),
                new PipelineDraft.Viewport(0, 0, 1));

        assertThatThrownBy(() -> compiler.compile(dagDraft(graph)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("unsupported full-load policy: warehouse-orders");
    }

    @Test
    void compilesDirectDagSourceToTargetWithDistinctIdsAndTargetTableRename() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("draft:source:1", "source", "mysql", "ai_fulfillment_orders", Map.of(), Map.of()),
                new PipelineDraft.Node("draft:target:1", "target", "mongo", "p1_view_1", Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("source-to-target", "draft:source:1", "draft:target:1")),
                new PipelineDraft.Viewport(0, 0, 1));
        PipelineResource compiled = compiler.compile(dagDraft(graph));
        ServeBlock.Inline serve = (ServeBlock.Inline) compiled.serve();

        assertThat(serve.id()).isEqualTo("draft:target:1__serve");
        assertThat(serve.sync().getFirst().id()).isEqualTo("draft:target:1");
        assertThat(TableRename.apply("ai_fulfillment_orders", serve.sync().getFirst().rename()))
                .isEqualTo("p1_view_1");
        String canonical = new CanonicalWriter().write(compiled);
        assertThat(new CanonicalWriter().write(new DslParser().parse(canonical))).isEqualTo(canonical);
    }

    @Test
    void compilesDagTransformEditorsIntoTypedDslAndUsesConfiguredStepIds() {
        Map<String, Object> nestBody = Map.of("root", Map.of(
                "from", "orders",
                "key", List.of("id"),
                "embed", List.of(Map.of(
                        "from", "items",
                        "on", Map.of("order_id", "id"),
                        "as", "array",
                        "path", "items"))));
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("orders-source", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("archive-source", "source", "mysql", "archive_orders", Map.of(), Map.of()),
                new PipelineDraft.Node("customers-source", "source", "mysql", "customers", Map.of(), Map.of()),
                new PipelineDraft.Node("items-source", "source", "mysql", "order_items", Map.of(), Map.of()),
                new PipelineDraft.Node("draft:transform:map", "map", null, null,
                        Map.of("fields", Map.of("customer_id", Map.of("sourceField", "customerId"),
                                "obsolete", false)), Map.of("stepId", "normalize_orders")),
                new PipelineDraft.Node("draft:transform:filter", "filter", null, null,
                        Map.of("expr", "after.active == true"), Map.of("stepId", "active_orders")),
                new PipelineDraft.Node("draft:transform:js", "js", null, null,
                        Map.of("script", "function process(record) { return record; }"),
                        Map.of("stepId", "scripted_orders")),
                new PipelineDraft.Node("draft:transform:union", "union", null, null,
                        Map.of("from", List.of("mysql.orders", "mysql.archive_orders")),
                        Map.of("stepId", "all_orders")),
                new PipelineDraft.Node("draft:transform:join", "join", null, null,
                        Map.of("from", Map.of("o", "mysql.orders", "c", "mysql.customers"),
                                "engine", "builtin", "sql", "SELECT o.id AS id FROM o LEFT JOIN c ON o.customer_id = c.id"),
                        Map.of("stepId", "joined_orders")),
                new PipelineDraft.Node("draft:transform:nest", "nest", null, null,
                        Map.of("from", Map.of("orders", "mysql.orders", "items", "mysql.order_items"),
                                "root", nestBody.get("root")), Map.of("stepId", "customer_document")),
                new PipelineDraft.Node("draft:transform:unwind", "unwind", null, null,
                        Map.of("path", "items", "includeArrayIndex", "item_index",
                                "preserveNullAndEmptyArrays", true), Map.of("stepId", "expanded_orders"))),
                List.of(
                        new PipelineDraft.Edge("orders-to-map", "orders-source", "draft:transform:map"),
                        new PipelineDraft.Edge("map-to-filter", "draft:transform:map", "draft:transform:filter"),
                        new PipelineDraft.Edge("filter-to-js", "draft:transform:filter", "draft:transform:js"),
                        new PipelineDraft.Edge("orders-to-union", "orders-source", "draft:transform:union"),
                        new PipelineDraft.Edge("archive-to-union", "archive-source", "draft:transform:union"),
                        new PipelineDraft.Edge("orders-to-join", "orders-source", "draft:transform:join"),
                        new PipelineDraft.Edge("customers-to-join", "customers-source", "draft:transform:join"),
                        new PipelineDraft.Edge("orders-to-nest", "orders-source", "draft:transform:nest"),
                        new PipelineDraft.Edge("items-to-nest", "items-source", "draft:transform:nest"),
                        new PipelineDraft.Edge("orders-to-unwind", "orders-source", "draft:transform:unwind")),
                new PipelineDraft.Viewport(0, 0, 1));

        PipelineResource compiled = compiler.compile(dagDraft(graph));

        assertThat(compiled.transforms()).extracting(Step::id).containsExactly(
                "normalize_orders", "active_orders", "scripted_orders", "all_orders", "joined_orders",
                "customer_document", "expanded_orders");
        Step.Inline map = (Step.Inline) compiled.transforms().getFirst();
        assertThat(((TransformBody.MapProjection) map.body()).fields())
                .containsEntry("customer_id", FieldRule.rename("customerId"))
                .containsEntry("obsolete", FieldRule.drop());
        assertThat(((TransformBody.Filter) ((Step.Inline) compiled.transforms().get(1)).body()).expr())
                .isEqualTo("after.active == true");
        assertThat(((TransformBody.Js) ((Step.Inline) compiled.transforms().get(2)).body()).script())
                .isEqualTo("function process(record) { return record; }");
        Step.Inline union = (Step.Inline) compiled.transforms().get(3);
        assertThat(union.body()).isInstanceOf(TransformBody.Union.class);
        assertThat(((FromClause.Flow) union.from()).refs()).containsExactly(
                FromRef.literal("mysql.orders"), FromRef.literal("mysql.archive_orders"));
        Step.Inline join = (Step.Inline) compiled.transforms().get(4);
        assertThat(join.body()).isEqualTo(new TransformBody.Join(
                io.tapstate.core.model.JoinEngine.BUILTIN,
                "SELECT o.id AS id FROM o LEFT JOIN c ON o.customer_id = c.id"));
        assertThat(((FromClause.Aliases) join.from()).aliases())
                .containsEntry("o", FromRef.literal("mysql.orders"))
                .containsEntry("c", FromRef.literal("mysql.customers"));
        Step.Inline nest = (Step.Inline) compiled.transforms().get(5);
        assertThat(((TransformBody.Nest) nest.body()).root().from()).isEqualTo("orders");
        assertThat(((FromClause.Aliases) nest.from()).aliases())
                .containsEntry("orders", FromRef.literal("mysql.orders"))
                .containsEntry("items", FromRef.literal("mysql.order_items"));
        TransformBody.Unwind unwind = (TransformBody.Unwind) ((Step.Inline) compiled.transforms().get(6)).body();
        assertThat(unwind.path()).isEqualTo("items");
        assertThat(unwind.includeArrayIndex()).isEqualTo("item_index");
        assertThat(unwind.preserveNullAndEmptyArrays()).isTrue();

        String canonical = new CanonicalWriter().write(compiled);
        assertThat(new CanonicalWriter().write(new DslParser().parse(canonical))).isEqualTo(canonical);
    }

    @Test
    void compilesRegexAndMultipleSelectedTablesFromOneSourceNode() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders_.*",
                        Map.of("tables", List.of(
                                Map.of("table", "orders_.*", "tableKind", "regex"),
                                Map.of("table", "archive_orders"))), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("source-to-target", "source", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        ServeBlock.Inline serve = (ServeBlock.Inline) compiler.compile(dagDraft(graph)).serve();

        assertThat(((FromClause.Flow) serve.from()).refs()).containsExactly(
                FromRef.regex("\\Qmysql\\E\\.orders_.*"), FromRef.literal("mysql.archive_orders"));
        String canonical = new CanonicalWriter().write(compiler.compile(dagDraft(graph)));
        assertThat(new CanonicalWriter().write(new DslParser().parse(canonical))).isEqualTo(canonical);
    }

    @Test
    void removesWholeTableRegexAnchorsBeforeAddingTheSourcePrefix() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "^orders_\\d+$",
                        Map.of("tables", List.of(Map.of("table", "^orders_\\d+$", "tableKind", "regex"))),
                        Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("source-to-target", "source", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        ServeBlock.Inline serve = (ServeBlock.Inline) compiler.compile(dagDraft(graph)).serve();

        assertThat(((FromClause.Flow) serve.from()).refs())
                .containsExactly(FromRef.regex("\\Qmysql\\E\\.orders_\\d+"));
    }

    @Test
    void scopesEveryRegexAlternativeToTheSelectedSource() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "crm", "orders|users",
                        Map.of("tableKind", "regex", "tables", List.of(
                                Map.of("table", "orders|users", "tableKind", "regex"),
                                Map.of("table", "^orders$|^users$", "tableKind", "regex"))), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("source-to-target", "source", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        ServeBlock.Inline serve = (ServeBlock.Inline) compiler.compile(dagDraft(graph)).serve();
        List<FromRef> refs = ((FromClause.Flow) serve.from()).refs();
        assertThat(refs).hasSize(2);
        for (FromRef ref : refs) {
            String regex = ((FromRef.Regex) ref).pattern();
            assertThat(java.util.regex.Pattern.compile(regex).matcher("crm.orders").matches()).isTrue();
            assertThat(java.util.regex.Pattern.compile(regex).matcher("crm.users").matches()).isTrue();
            assertThat(java.util.regex.Pattern.compile(regex).matcher("users").matches()).isFalse();
            assertThat(java.util.regex.Pattern.compile(regex).matcher("other.users").matches()).isFalse();
        }
    }

    @Test
    void rejectsExplicitNullMapLiteralAsMalformedDraft() {
        Map<String, Object> literal = new java.util.LinkedHashMap<>();
        literal.put("value", null);
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("map", "map", null, null,
                        Map.of("fields", Map.of("deleted_at", literal)), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("source-map", "source", "map"),
                        new PipelineDraft.Edge("map-target", "map", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        assertThatThrownBy(() -> compiler.compile(dagDraft(graph)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("deleted_at");
    }

    @Test
    void targetRenameAfterATransformUsesTheUnderlyingSourceTableName() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("map-node", "map", null, null,
                        Map.of("fields", Map.of("id", "$order_id"),
                                "experimental", Map.of("field-mode", "permissive")),
                        Map.of("stepId", "normalized")),
                new PipelineDraft.Node("target", "target", "mongo", "orders_archive", Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("source-map", "source", "map-node"),
                        new PipelineDraft.Edge("map-target", "map-node", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        PipelineResource compiled = compiler.compile(dagDraft(graph));
        ServeBlock.Inline serve = (ServeBlock.Inline) compiled.serve();
        Step.Inline map = (Step.Inline) compiled.transforms().getFirst();

        assertThat(serve.sync().getFirst().rename())
                .isEqualTo(new RenameSpec(Map.of("orders", "orders_archive"), null, null, null));
        assertThat(map.experimental()).containsEntry("field-mode", "permissive");
    }

    @Test
    void targetRenameAfterAnAggregateUsesTheStepOutputName() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("aggregate-node", "aggregate", null, null,
                        Map.of("key", List.of("id"), "groupBy", Map.of("region", "$region"),
                                "fields", Map.of("order_count", Map.of("count", true))),
                        Map.of("editorKind", "transform", "stepId", "orders_by_region")),
                new PipelineDraft.Node("target", "target", "mongo", "orders_summary", Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("source-aggregate", "source", "aggregate-node"),
                        new PipelineDraft.Edge("aggregate-target", "aggregate-node", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        var serve = (ServeBlock.Inline) compiler.compile(dagDraft(graph)).serve();

        assertThat(serve.from()).isEqualTo(FromClause.list(FromRef.literal("orders_by_region")));
        assertThat(TableRename.apply("orders_by_region", serve.sync().getFirst().rename()))
                .isEqualTo("orders_summary");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void targetRenameAfterANestUsesTheConfiguredRootTable(boolean reopened) {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("orders", "source", "mysql", "orders", Map.of(), Map.of("sourceAlias", "input_orders")),
                new PipelineDraft.Node("items", "source", "mysql", "order_items", Map.of(), Map.of()),
                new PipelineDraft.Node("nest", "nest", null, null, Map.of(
                        "from", Map.of("orders", reopened ? "input_orders.orders" : "mysql.orders", "items", "mysql.order_items"),
                        "root", Map.of("from", "orders", "key", List.of("id"), "embed", List.of())),
                        Map.of("stepId", "assembled")),
                new PipelineDraft.Node("target", "target", "mongo", "orders_archive", Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("orders-nest", "orders", "nest"),
                        new PipelineDraft.Edge("items-nest", "items", "nest"),
                        new PipelineDraft.Edge("nest-target", "nest", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        ServeBlock.Inline serve = (ServeBlock.Inline) compiler.compile(dagDraft(graph)).serve();

        assertThat(serve.sync().getFirst().rename())
                .isEqualTo(new RenameSpec(Map.of("orders", "orders_archive"), null, null, null));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void targetRenameAfterAJoinUsesTheSqlFactTable(boolean reopened) {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("orders", "source", "mysql", "orders", Map.of(), Map.of("sourceAlias", "input_orders")),
                new PipelineDraft.Node("customers", "source", "mysql", "customers", Map.of(), Map.of()),
                new PipelineDraft.Node("join", "join", null, null, Map.of(
                        "from", Map.of("o", reopened ? "input_orders.orders" : "mysql.orders", "c", "mysql.customers"),
                        "engine", "builtin",
                        "sql", "SELECT o.id FROM o LEFT JOIN c ON o.customer_id = c.id"),
                        Map.of("stepId", "joined-orders")),
                new PipelineDraft.Node("target", "target", "mongo", "orders_archive", Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("orders-join", "orders", "join"),
                        new PipelineDraft.Edge("customers-join", "customers", "join"),
                        new PipelineDraft.Edge("join-target", "join", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        ServeBlock.Inline serve = (ServeBlock.Inline) compiler.compile(dagDraft(graph)).serve();

        assertThat(serve.sync().getFirst().rename())
                .isEqualTo(new RenameSpec(Map.of("orders", "orders_archive"), null, null, null));
    }

    @Test
    void mapsWizardBranchStepsAndRelatedInputsWithoutGuessingSharedSources() {
        var template = wizardDraft();
        var wizard = template.wizard();
        var policy = wizard.related().getFirst();
        var related = new PipelineDraft.Related(policy.id(), policy.parentId(), "insurance", policy.table(),
                policy.relation(), List.of(new PipelineDraft.Transform("noop", "map", Map.of()),
                        new PipelineDraft.Transform("expand", "unwind", Map.of("path", "lines",
                                "include_array_index", "ordinal"))));
        var draft = withWizard(template, wizard.root(), List.of(related), List.of(), wizard.output());
        var step = compiler.compile(draft).transforms().getFirst().id();
        assertThat(PipelineDraftCompiler.authoringNode(draft, null,
                new ValidationDiagnostic("TS0010025", Map.of("step", step)))).isEqualTo("expand");
        assertThat(PipelineDraftCompiler.authoringNode(draft, null,
                new ValidationDiagnostic("TS0350019", Map.of("node", "insurance")))).isEqualTo("policy");
        assertThat(PipelineDraftCompiler.authoringNode(template, null,
                new ValidationDiagnostic("TS0350019", Map.of("node", "crm")))).isNull();
    }

    @Test
    void sharedSourceDiagnosticDoesNotGuessWhichTableNodeNeedsAttention() {
        var customers = new PipelineDraft.Node("customer-input", "source", "shop", "customers", Map.of(), Map.of());
        var orders = new PipelineDraft.Node("order-input", "source", "shop", "orders", Map.of(), Map.of());
        var viewport = new PipelineDraft.Viewport(0, 0, 1);
        var diagnostic = new ValidationDiagnostic("TS0350019",
                Map.of("source", "shop", "node", "shop", "operator", "aggregate"));
        var shared = dagDraft(new PipelineDraft.Graph(List.of(customers, orders), List.of(), viewport));
        assertThat(PipelineDraftCompiler.graphSourceBindings(shared, shared.graph(), null))
                .containsOnlyKeys("customer-input", "order-input")
                .allSatisfy((id, source) -> assertThat(source.binding()).isEqualTo("shop"));
        assertThat(PipelineDraftCompiler.authoringNode(shared, null, diagnostic)).isNull();

        var single = dagDraft(new PipelineDraft.Graph(List.of(orders), List.of(), viewport));
        assertThat(PipelineDraftCompiler.authoringNode(single, null, diagnostic)).isEqualTo("order-input");
    }

    @Test
    void preservesExplicitReadModesForEachGraphSourceBinding() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("direct", "source", "crm", "orders", Map.of(),
                        Map.of("sourceAlias", "orders_input", "sourceSrs", false)),
                new PipelineDraft.Node("shared", "source", "crm", "customers", Map.of(),
                        Map.of("sourceAlias", "customers_input", "sourceSrs", true)),
                new PipelineDraft.Node("default", "source", "audit", "events", Map.of(), Map.of()),
                new PipelineDraft.Node("union", "union", null, null, Map.of(), Map.of()),
                new PipelineDraft.Node("target", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                List.of(new PipelineDraft.Edge("direct-union", "direct", "union"),
                        new PipelineDraft.Edge("shared-union", "shared", "union"),
                        new PipelineDraft.Edge("default-union", "default", "union"),
                        new PipelineDraft.Edge("union-target", "union", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        assertThat(compiler.compile(dagDraft(graph)).sources()).containsExactly(
                SourceRef.of("crm", false, Map.of(), "orders_input"),
                SourceRef.of("crm", true, Map.of(), "customers_input"),
                SourceRef.bare("audit"));
    }

    @Test
    void readModeOnlyNodesRetainTheirStoredAliasesAndSourcePositionsWhenEdited() {
        var left = new PipelineDraft.Node("left", "source", "crm", "orders", Map.of(), Map.of("sourceSrs", false));
        var right = new PipelineDraft.Node("right", "source", "crm", "customers", Map.of(), Map.of("sourceSrs", true));
        var union = new PipelineDraft.Node("combine", "union", null, null, Map.of(), Map.of());
        var graph = new PipelineDraft.Graph(List.of(left, right, union),
                List.of(new PipelineDraft.Edge("l", "left", "combine"), new PipelineDraft.Edge("r", "right", "combine")),
                new PipelineDraft.Viewport(0, 0, 1));
        String legacy = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("left");
        String readable = expectedAlias("crm_customers", "right");
        var existing = new PipelineResource("p1", null, List.of(
                SourceRef.of("crm", true, Map.of(), legacy),
                SourceRef.of("crm", true, Map.of(), readable)), List.of(), null, null, null, Map.of());
        var draft = new PipelineDraft("p1", 1, 1, PipelineDraft.Mode.DAG, "p1", "", graph, null,
                "base", 1L, "base", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test",
                new PipelineDraft.Settings(ReadMode.CDC_ONLY, "latest", Map.of(readable, "earliest")));
        assertThat(compiler.compile(draft, existing).sources()).containsExactly(
                SourceRef.of("crm", false, Map.of(), legacy),
                SourceRef.of("crm", true, Map.of(), readable, "earliest"));
        var updated = PipelineDraftEdits.carry(draft, existing,
                List.of(new StartAction.Change(legacy, "srs", "false", "true")), "base", "next",
                java.time.Instant.EPOCH, "test");
        assertThat(updated.revision()).isEqualTo(2);
        assertThat(compiler.compile(updated, existing).sources()).containsExactly(
                SourceRef.of("crm", true, Map.of(), legacy),
                SourceRef.of("crm", true, Map.of(), readable, "earliest"));
    }

    @Test
    void acceptsAnExplicitBindingEqualToThePhysicalSourceIdAfterAReplacement() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "input_orders", "orders", Map.of(),
                        Map.of("sourceAlias", "input_orders")),
                new PipelineDraft.Node("view", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                List.of(new PipelineDraft.Edge("input-view", "source", "view")),
                new PipelineDraft.Viewport(0, 0, 1));

        var compiled = compiler.compile(dagDraft(graph));

        assertThat(compiled.sources())
                .containsExactly(SourceRef.of("input_orders", null, Map.of(), "input_orders"));
        assertThat(((ViewBlock.Inline) compiled.view()).from()).isEqualTo(FromRef.literal("input_orders.orders"));
    }

    @Test
    void graphRulesSurvivePreviewAndPublicationWithoutPinningTheFirstTable() {
        var rules = Map.of("prefix", "ODS_", "suffix", "_V1", "case", "camel",
                "replace", Map.of("from", "old_", "to", ""));
        var draft = renameDraft(Map.of("rename", rules, "tableMappings", List.of(
                Map.of("sourceTable", "old_items", "targetTable", "Keep_AS_IS"))));
        var preview = compiler.compileGraphModelBranch(draft, "target").rename();
        var published = compiler.compile(draft);
        var canonical = new CanonicalWriter().write(published);
        var stored = (PipelineResource) new DslParser().parse(canonical);
        var rename = ((ServeBlock.Inline) stored.serve()).sync().getFirst().rename();

        assertThat(rename).isEqualTo(preview);
        assertThat(rename.map()).containsExactlyEntriesOf(Map.of("old_items", "Keep_AS_IS"));
        assertThat(TableRename.apply("old_orders", rename)).isEqualTo("ODS_orders_V1");
        assertThat(TableRename.apply("old_items", rename)).isEqualTo("Keep_AS_IS");
        assertThat(TableRename.apply("old_line_items", rename)).isEqualTo("ODS_lineItems_V1");
        var plain = compiler.compile(renameDraft(Map.of("rename", Map.of("case", "upper"))));
        var bulk = ((ServeBlock.Inline) plain.serve()).sync().getFirst().rename();
        assertThat(bulk.map()).isNull();
        assertThat(TableRename.apply("old_orders", bulk)).isEqualTo("OLD_ORDERS");
        var cleared = compiler.compile(renameDraft(Map.of("rename", Map.of())));
        assertThat(((ServeBlock.Inline) cleared.serve()).sync().getFirst().rename()).isNull();
    }

    @Test
    void rejectsMalformedGraphRenameRulesInsteadOfSilentlyDroppingThem() {
        for (var rules : List.of(Map.of("case", "private-case-value"), Map.of("private-key", "x"),
                java.util.Collections.singletonMap("replace", null),
                Map.of("map", Map.of("old_orders", "x")),
                Map.of("replace", Map.of("from", "", "to", "x")), Map.of("replace", Map.of("from", "x")),
                Map.of("replace", Map.of("from", "x", "to", 5)), Map.of("prefix", 1))) {
            var invalid = renameDraft(Map.of("rename", rules));
            assertThatThrownBy(() -> compiler.compile(invalid))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("rename")
                    .hasMessageNotContaining("private-")
                    .cause().isInstanceOfSatisfying(TapstateException.class, cause -> {
                        assertThat(cause.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                        assertThat(cause.args().get("reason").toString()).startsWith("rename").doesNotContain("private-");
                    });
        }
    }

    @Test
    void graphRulesKeepKeysAndDottedExceptionsForTablesCoveredByAPattern() {
        var fields = Map.of("live_orders", List.of("order_id"), "special", List.of("external_id"),
                "removed", List.of("removed_id"));
        var dotted = Map.of("sourceTable", "old_region.orders", "targetTable", "special");
        var inactive = Map.of("sourceTable", "archive.orders", "targetTable", "removed");
        var target = new PipelineDraft.Node("target", "target", "mongo", "live_orders",
                Map.of("rename", Map.of("replace", Map.of("from", "old_", "to", "live_")),
                        "tableMappings", List.of(dotted, inactive), "matchFieldsByTable", fields),
                Map.of("retainedLiteralTables", List.of("old_region.orders", "archive.orders"),
                        "retainedTableNames", List.of(dotted, inactive,
                                Map.of("sourceTable", "old_orders", "targetTable", "live_orders"))));
        for (String pattern : List.of("/^old_.*$/", "/^archive[.].*$/")) {
            var source = new PipelineDraft.Node("source", "source", "mysql", pattern,
                    Map.of("tables", List.of(Map.of("table", pattern, "tableKind", "regex"))), Map.of());
            var draft = dagDraft(new PipelineDraft.Graph(List.of(source, target),
                    List.of(new PipelineDraft.Edge("to-target", "source", "target")),
                    new PipelineDraft.Viewport(0, 0, 1)));
            var published = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(draft)));
            var sync = ((ServeBlock.Inline) published.serve()).sync().getFirst();
            assertThat(sync.rename()).isEqualTo(compiler.compileGraphModelBranch(draft, "target").rename());
            if (pattern.contains("old_")) {
                assertThat(sync.matchFieldsByTable()).containsExactlyInAnyOrderEntriesOf(Map.of(
                        "live_orders", List.of("order_id"), "special", List.of("external_id")));
                assertThat(sync.rename().map()).containsExactlyEntriesOf(Map.of("old_region.orders", "special"));
            } else {
                assertThat(sync.matchFieldsByTable()).containsExactlyEntriesOf(Map.of("removed", List.of("removed_id")));
                assertThat(sync.rename().map()).containsExactlyEntriesOf(Map.of("archive.orders", "removed"));
            }
            assertThat(target.config().get("matchFieldsByTable")).isEqualTo(fields);
        }
    }

    @Test
    void graphRulesOmitOnlyDetachedKeysAndLiteralExceptionsFromTheActiveSync() {
        var fields = Map.of("live_old_orders", List.of("order_id"), "removed", List.of("archived_id"),
                "unrecognized", List.of("unknown_id"));
        Map<String, Object> config = Map.of("rename", Map.of("prefix", "live_"), "matchFieldsByTable", fields,
                "tableMappings", List.of(Map.of("sourceTable", "mysql.old_orders", "targetTable", "removed"),
                        Map.of("sourceTable", "old_items", "targetTable", "custom")));
        var draft = renameDraft(config, Map.of(
                "retainedLiteralTables", List.of("mysql.old_orders", "old_items"),
                "retainedTableNames", List.of(
                        Map.of("sourceTable", "mysql.old_orders", "targetTable", "removed"),
                        Map.of("sourceTable", "old_orders", "targetTable", "live_old_orders"))));
        var branch = compiler.compileGraphModelBranch(draft, "target");
        var sync = ((ServeBlock.Inline) compiler.compile(draft).serve()).sync().getFirst();
        assertThat(sync.rename()).isEqualTo(branch.rename());
        assertThat(sync.rename().map()).containsExactlyEntriesOf(Map.of("old_items", "custom"));
        assertThat(sync.matchFieldsByTable()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "live_old_orders", List.of("order_id"), "unrecognized", List.of("unknown_id")));
        assertThat(draft.graph().nodes().getLast().config()).isEqualTo(config);
        var restored = ((ServeBlock.Inline) compiler.compile(renameDraft(config)).serve()).sync().getFirst();
        assertThat(restored.matchFieldsByTable()).isEqualTo(fields);
        assertThat(restored.rename().map()).containsEntry("mysql.old_orders", "removed");
    }

    @Test
    void qualifiedJoinRetainsTheMatchKeyForItsPublishedFactName() {
        var fields = Map.of("summary", List.of("tenant_id", "id"));
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("left-node", "source", "left", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("right-node", "source", "right", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("joined", "join", null, null, Map.of("from",
                        Map.of("o", "right.orders", "c", "left.orders"), "engine", "builtin",
                        "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "summary", Map.of(
                        "rename", Map.of("replace", Map.of("from", "right.orders", "to", "summary")),
                        "matchFieldsByTable", fields), Map.of("retainedTableNames", List.of(
                                Map.of("sourceTable", "right.orders", "targetTable", "summary"))))),
                List.of(new PipelineDraft.Edge("l-j", "left-node", "joined"),
                        new PipelineDraft.Edge("r-j", "right-node", "joined"),
                        new PipelineDraft.Edge("j-t", "joined", "target")), new PipelineDraft.Viewport(0, 0, 1));
        var published = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(dagDraft(graph))));
        assertThat(((ServeBlock.Inline) published.serve()).sync().getFirst().matchFieldsByTable()).isEqualTo(fields);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void explicitJoinInputsKeepRetainedKeysWithoutCanvasSourceEdges(boolean connected) {
        var graphNodes = List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("dimension", "source", "crm", "customers", Map.of(), Map.of()),
                new PipelineDraft.Node("joined", "join", null, null, Map.of("from",
                        Map.of("o", "mysql.orders", "c", "crm.customers"), "engine", "builtin",
                        "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_orders", Map.of(
                        "rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of("live_orders", List.of("id"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders")))));
        var edges = new java.util.ArrayList<>(List.of(new PipelineDraft.Edge("j-t", "joined", "target")));
        if (connected) {
            edges.add(new PipelineDraft.Edge("s-j", "source", "joined"));
            edges.add(new PipelineDraft.Edge("d-j", "dimension", "joined"));
        }
        var draft = dagDraft(new PipelineDraft.Graph(graphNodes, edges, new PipelineDraft.Viewport(0, 0, 1)));
        assertThat(compiler.compileGraphModelBranch(draft, "target").outputs()).containsExactly(FromRef.literal("joined"));
        var pipeline = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(draft)));
        assertThat(((ServeBlock.Inline) pipeline.serve()).sync().getFirst().matchFieldsByTable())
                .containsExactlyEntriesOf(Map.of("live_orders", List.of("id")));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"nest,false", "nest,true", "join,false", "join,true"})
    void uniqueBareAssemblyInputsMatchQualifiedInputs(String kind, boolean qualified) {
        String orders = qualified ? "mysql.orders" : "orders";
        String customers = qualified ? "mysql.customers" : "customers";
        var body = kind.equals("nest") ? Map.<String, Object>of("from", Map.of("o", orders),
                "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of()))
                : Map.<String, Object>of("from", Map.of("o", orders, "c", customers), "engine", "builtin",
                        "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id");
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("assembled", kind, null, null, body, Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_orders",
                        Map.of("rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of("live_orders", List.of("id"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"))))),
                List.of(new PipelineDraft.Edge("s-a", "source", "assembled"), new PipelineDraft.Edge("a-t", "assembled", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        var draft = dagDraft(graph);
        assertThat(compiler.compileGraphModelBranch(draft, "target").outputs()).containsExactly(FromRef.literal("assembled"));
        var stored = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(draft)));
        assertThat(((ServeBlock.Inline) stored.serve()).sync().getFirst().matchFieldsByTable())
                .containsExactlyEntriesOf(Map.of("live_orders", List.of("id")));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"nest", "join"})
    void ambiguousBareAssemblyInputsRemainRefusedOnFreshTargets(String kind) {
        var body = kind.equals("nest") ? Map.<String, Object>of("from", Map.of("o", "orders"),
                "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of()))
                : Map.<String, Object>of("from", Map.of("o", "orders", "c", "mysql.customers"),
                        "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id");
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("first", "source", "mysql", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("second", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("assembled", kind, null, null, body, Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_orders", Map.of("rename", Map.of("prefix", "live_")), Map.of())),
                List.of(new PipelineDraft.Edge("a-t", "assembled", "target")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = dagDraft(graph);
        for (Runnable operation : List.<Runnable>of(() -> compiler.compile(draft), () -> compiler.compileGraphModelBranch(draft, "target"))) {
            assertThatThrownBy(operation::run).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        }
    }

    @Test
    void separateRegexViewsPreserveQualifiedJoinNames() {
        var fields = Map.of("summary", List.of("id"));
        var draft = qualificationDraft("orders", "/left[.]orders/", fields);
        assertThat(compiler.compileGraphModelBranch(draft, "target").qualifiedTables()).contains("orders");
        var sync = ((ServeBlock.Inline) compiler.compile(draft).serve()).sync().getFirst();
        assertThat(sync.matchFieldsByTable()).isEqualTo(fields);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"orders", "summary", "both"})
    void possiblePatternQualificationKeepsEachApplicableRetainedKey(String choice) {
        Map<String, List<String>> fields = choice.equals("both")
                ? Map.of("orders", List.of("raw_id"), "summary", List.of("qualified_id"))
                : Map.of(choice, List.of("id"));
        var draft = qualificationDraft("/ord.*/", "/left[.]ord.*/", fields);
        var branch = compiler.compileGraphModelBranch(draft, "target");
        assertThat(branch.qualifiedTables()).isEmpty();
        assertThat(branch.qualificationSources().get("orders")).extracting(
                source -> source.source().binding() + ":" + source.confirmed()).containsExactly("left:false", "right:true");
        var stored = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(draft)));
        assertThat(((ServeBlock.Inline) stored.serve()).sync().getFirst().matchFieldsByTable()).isEqualTo(fields);
    }

    @Test
    void unselectedPatternDeclarationsDoNotQualifyJoinFacts() {
        var fields = Map.of("orders", List.of("id"));
        var draft = qualificationDraft("/ord.*/", "/right[.]ord.*/", fields);
        var branch = compiler.compileGraphModelBranch(draft, "target");
        assertThat(branch.qualifiedTables()).isEmpty();
        assertThat(branch.qualificationSources().get("orders")).extracting(
                source -> source.source().binding() + ":" + source.confirmed()).containsExactly("right:true");
        assertThat(((ServeBlock.Inline) compiler.compile(draft).serve()).sync().getFirst().matchFieldsByTable())
                .isEqualTo(fields);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"orders", "legacy_summary"})
    void legacySingleJoinTargetDoesNotCountPossibleNamesAsMultipleOutputs(String targetName) {
        var template = qualificationDraft("/ord.*/", "/left[.]ord.*/", Map.of());
        var nodes = template.graph().nodes().stream().map(node -> node.id().equals("target")
                ? new PipelineDraft.Node("target", "target", "mongo", targetName, Map.of(), Map.of()) : node).toList();
        var draft = dagDraft(new PipelineDraft.Graph(nodes, template.graph().edges(), template.graph().viewport()));
        var branch = compiler.compileGraphModelBranch(draft, "target");
        assertThat(branch.rename().map()).containsExactlyInAnyOrderEntriesOf(Map.of("orders", targetName, "right.orders", targetName));
        var sync = ((ServeBlock.Inline) compiler.compile(draft).serve()).sync().getFirst();
        assertThat(sync.rename()).isEqualTo(branch.rename());
        var parser = new DslParser();
        var resources = new java.util.ArrayList<io.tapstate.core.model.Resource>();
        for (String id : List.of("left", "right", "mongo")) {
            resources.add(parser.parse("version: tapstate/v1\nkind: source\nid: " + id
                    + "\nconnector: mysql\nmode: cdc\ntables: "
                    + (id.equals("left") ? "['/ord.*/']" : id.equals("right") ? "[orders, customers]" : "[legacy_summary]") + "\n"));
        }
        resources.add(parser.parse(new CanonicalWriter().write(compiler.compile(draft))));
        io.tapstate.core.dsl.Workspace.of(resources);
    }

    private static PipelineDraft qualificationDraft(String leftTable, Object from, Map<String, List<String>> fields) {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("left-node", "source", "left", leftTable, Map.of(), Map.of()),
                new PipelineDraft.Node("right-node", "source", "right", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("separate-step", "filter", null, null, Map.of("from", from, "expr", "after.id > 0"), Map.of()),
                new PipelineDraft.Node("joined", "join", null, null, Map.of("from", Map.of("o", "right.orders", "c", "right.customers"),
                        "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "summary",
                        Map.of("rename", Map.of("replace", Map.of("from", "right.orders", "to", "summary")), "matchFieldsByTable", fields),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "orders"),
                                Map.of("sourceTable", "right.orders", "targetTable", "summary")))),
                new PipelineDraft.Node("separate", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                List.of(new PipelineDraft.Edge("l-f", "left-node", "separate-step"),
                        new PipelineDraft.Edge("f-v", "separate-step", "separate"), new PipelineDraft.Edge("r-j", "right-node", "joined"),
                        new PipelineDraft.Edge("j-t", "joined", "target")), new PipelineDraft.Viewport(0, 0, 1));
        return dagDraft(graph);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"filter,true", "filter,false", "map,true", "map,false"})
    void aBroadSourcePatternDoesNotReplaceTheNestProducer(String kind, boolean sourceFirst) {
        var source = new PipelineDraft.Node("source", "source", "mysql", "/.*/", Map.of(), Map.of());
        var producer = new PipelineDraft.Node("kept", kind, null, null, kind.equals("filter")
                ? Map.of("from", "mysql.orders", "expr", "after.id > 0")
                : Map.of("from", "mysql.orders", "fields", Map.of("id", "$id")), Map.of());
        var nodes = new java.util.ArrayList<>(sourceFirst ? List.of(source, producer) : List.of(producer, source));
        nodes.add(new PipelineDraft.Node("assembled", "nest", null, null, Map.of("from", Map.of("o", "kept"),
                "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of())), Map.of()));
        nodes.add(new PipelineDraft.Node("target", "target", "mongo", "live_orders",
                Map.of("rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of("live_orders", List.of("id"))),
                Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders")))));
        var draft = dagDraft(new PipelineDraft.Graph(nodes, List.of(new PipelineDraft.Edge("s-f", "source", "kept"),
                new PipelineDraft.Edge("f-a", "kept", "assembled"), new PipelineDraft.Edge("a-t", "assembled", "target")),
                new PipelineDraft.Viewport(0, 0, 1)));
        assertThat(compiler.compileGraphModelBranch(draft, "target").outputs()).containsExactly(FromRef.literal("assembled"));
        var sync = ((ServeBlock.Inline) compiler.compile(draft).serve()).sync().getFirst();
        assertThat(sync.matchFieldsByTable()).containsExactlyEntriesOf(Map.of("live_orders", List.of("id")));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"nest,orders", "nest,mysql.orders", "join,orders", "join,mysql.orders"})
    void malformedSourceSelectorsKeepTheirTypedCauseForEveryAssemblySpelling(String kind, String fact) {
        var body = kind.equals("nest") ? Map.<String, Object>of("from", Map.of("o", fact),
                "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of()))
                : Map.<String, Object>of("from", Map.of("o", fact, "c", "crm.customers"), "engine", "builtin",
                        "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id");
        var draft = dagDraft(new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "/[private-/", Map.of(), Map.of()),
                new PipelineDraft.Node("dimension", "source", "crm", "customers", Map.of(), Map.of()),
                new PipelineDraft.Node("assembled", kind, null, null, body, Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "out", Map.of("rename", Map.of("prefix", "live_")), Map.of())),
                List.of(new PipelineDraft.Edge("a-t", "assembled", "target")), new PipelineDraft.Viewport(0, 0, 1)));
        for (Runnable operation : List.<Runnable>of(() -> compiler.compileGraphModelBranch(draft, "target"), () -> compiler.compile(draft))) {
            assertThatThrownBy(operation::run).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                assertThat(error.args()).containsEntry("reason", "source.tables contains an invalid regex");
                assertThat(error.getCause()).isInstanceOf(java.util.regex.PatternSyntaxException.class);
                assertThat(error.getMessage()).doesNotContain("private-", "Unclosed");
            });
        }
    }

    @Test
    void aSeparateViewSelectsTheDuplicateNameWhenTheTargetAppearsFirst() {
        var fields = Map.of("summary", List.of("id"));
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("left-node", "source", "left", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("right-node", "source", "right", "orders",
                        Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("joined", "join", null, null, Map.of("from",
                        Map.of("o", "right.orders", "c", "right.customers"), "engine", "builtin",
                        "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "summary", Map.of(
                        "rename", Map.of("replace", Map.of("from", "right.orders", "to", "summary")),
                        "matchFieldsByTable", fields), Map.of("retainedTableNames", List.of(
                                Map.of("sourceTable", "right.orders", "targetTable", "summary")))),
                new PipelineDraft.Node("separate", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                List.of(new PipelineDraft.Edge("l-v", "left-node", "separate"),
                        new PipelineDraft.Edge("r-j", "right-node", "joined"),
                        new PipelineDraft.Edge("j-t", "joined", "target")), new PipelineDraft.Viewport(0, 0, 1));
        var published = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(dagDraft(graph))));
        assertThat(((ServeBlock.Inline) published.serve()).sync().getFirst().matchFieldsByTable()).isEqualTo(fields);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,true", "true,true", "true,false"})
    void explicitBindingsAndProducerPatternsKeepActiveRetainedKeys(boolean producerPattern, boolean connected) {
        var nodes = new java.util.ArrayList<PipelineDraft.Node>();
        nodes.add(new PipelineDraft.Node("source", "source", "mysql", "/old_.*/",
                Map.of("tables", List.of(Map.of("table", "old_.*", "tableKind", "regex"))), Map.of()));
        nodes.add(new PipelineDraft.Node("producer", "filter", null, null,
                Map.of("from", "mysql.old_orders", "expr", "after.id > 0"), Map.of("stepId", "chosen_orders")));
        nodes.add(new PipelineDraft.Node("selected", "filter", null, null,
                Map.of("from", producerPattern ? "/chosen_.*/" : "mysql", "expr", "after.id > 0"), Map.of()));
        nodes.add(new PipelineDraft.Node("target", "target", "mongo", "ignored", Map.of(
                "rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of(
                        "live_old_orders", List.of("order_id"), "live_old_items", List.of("item_id"))),
                Map.of("retainedTableNames", List.of(
                        Map.of("sourceTable", "old_orders", "targetTable", "live_old_orders"),
                        Map.of("sourceTable", "old_items", "targetTable", "live_old_items")))));
        var edges = new java.util.ArrayList<>(List.of(
                new PipelineDraft.Edge("s-p", "source", "producer"),
                new PipelineDraft.Edge("f-t", "selected", "target")));
        if (connected) edges.add(new PipelineDraft.Edge("p-f", "producer", "selected"));
        var graph = new PipelineDraft.Graph(nodes, edges, new PipelineDraft.Viewport(0, 0, 1));
        var draft = dagDraft(graph);
        var branch = compiler.compileGraphModelBranch(draft, "target");
        assertThat(branch.rename().prefix()).isEqualTo("live_");
        if (producerPattern) assertThat(branch.pipeline().transforms()).extracting(Step::id).contains("chosen_orders");
        var published = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(draft)));
        var sync = ((ServeBlock.Inline) published.serve()).sync().getFirst();
        var expected = producerPattern ? Map.of("live_old_orders", List.of("order_id"))
                : Map.of("live_old_orders", List.of("order_id"), "live_old_items", List.of("item_id"));
        assertThat(sync.matchFieldsByTable()).as("producer pattern %s", producerPattern).isEqualTo(expected);
        assertThat(((Step.Inline) published.transforms().getLast()).from())
                .isEqualTo(FromClause.list(producerPattern ? FromRef.regex("chosen_.*") : FromRef.literal("mysql")));
    }

    @Test
    void detachedKeysRespectUnselectedDottedPhysicalDeclarations() {
        var fields = Map.of("live_orders", List.of("order_id"), "archive", List.of("other_id"));
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of("tables",
                        List.of(Map.of("table", "orders"), Map.of("table", "mysql.orders"))), Map.of()),
                new PipelineDraft.Node("selected", "filter", null, null,
                        Map.of("from", "mysql.orders", "expr", "after.id > 0"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "ignored", Map.of(
                        "rename", Map.of("prefix", "live_"),
                        "tableMappings", List.of(Map.of("sourceTable", "mysql.orders", "targetTable", "archive")),
                        "matchFieldsByTable", fields), Map.of("retainedTableNames", List.of(
                                Map.of("sourceTable", "orders", "targetTable", "live_orders"),
                                Map.of("sourceTable", "mysql.orders", "targetTable", "archive"))))),
                List.of(new PipelineDraft.Edge("s-f", "source", "selected"),
                        new PipelineDraft.Edge("f-t", "selected", "target")), new PipelineDraft.Viewport(0, 0, 1));
        var published = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(dagDraft(graph))));
        var sync = ((ServeBlock.Inline) published.serve()).sync().getFirst();
        assertThat(sync.rename().map()).containsEntry("mysql.orders", "archive");
        assertThat(sync.rename().literalTables()).isNullOrEmpty();
        assertThat(sync.matchFieldsByTable()).containsExactlyEntriesOf(Map.of("live_orders", List.of("order_id")));
        assertThat(TableRename.destination("orders", "mysql", sync.rename(), java.util.Set.of("orders", "mysql.orders")))
                .isEqualTo("live_orders");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"nest", "join"})
    void assemblyLiteralsResolveAgainstSourcePatternsWithRetainedKeys(String type) {
        var nodes = new java.util.ArrayList<PipelineDraft.Node>();
        nodes.add(new PipelineDraft.Node("source", "source", "mysql", "/old_.*/",
                Map.of("tables", List.of(Map.of("table", "old_.*", "tableKind", "regex"))), Map.of()));
        nodes.add(new PipelineDraft.Node("dimension", "source", "crm", "customers", Map.of(), Map.of()));
        Map<String, Object> body = type.equals("nest")
                ? Map.of("from", Map.of("root", "mysql.old_orders"),
                        "root", Map.of("from", "root", "key", List.of("id"), "embed", List.of()))
                : Map.of("from", Map.of("root", "mysql.old_orders", "child", "crm.customers"),
                        "engine", "builtin", "sql", "SELECT root.id FROM root LEFT JOIN child ON root.id = child.id");
        nodes.add(new PipelineDraft.Node("assembled", type, null, null, body, Map.of()));
        nodes.add(new PipelineDraft.Node("target", "target", "mongo", "ignored",
                Map.of("rename", Map.of("prefix", "live_"),
                        "matchFieldsByTable", Map.of("live_old_orders", List.of("id"))),
                Map.of("retainedTableNames", List.of(Map.of("sourceTable", "old_orders", "targetTable", "live_old_orders")))));
        var edges = new java.util.ArrayList<>(List.of(new PipelineDraft.Edge("s-a", "source", "assembled"),
                new PipelineDraft.Edge("a-t", "assembled", "target")));
        if (type.equals("join")) edges.add(new PipelineDraft.Edge("d-a", "dimension", "assembled"));
        var draft = dagDraft(new PipelineDraft.Graph(nodes, edges, new PipelineDraft.Viewport(0, 0, 1)));
        var branch = compiler.compileGraphModelBranch(draft, "target");
        assertThat(branch.outputs()).containsExactly(FromRef.literal("assembled"));
        assertThat(branch.rename().prefix()).isEqualTo("live_");
        var published = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(draft)));
        assertThat(((ServeBlock.Inline) published.serve()).sync().getFirst().matchFieldsByTable())
                .containsExactlyEntriesOf(Map.of("live_old_orders", List.of("id")));
        assertThat(((Step.Inline) published.transforms().getLast()).from())
                .isInstanceOf(FromClause.Aliases.class);
        Map<String, Object> excluded = type.equals("nest")
                ? Map.of("from", Map.of("root", "mysql.unselected"),
                        "root", Map.of("from", "root", "key", List.of("id"), "embed", List.of()))
                : Map.of("from", Map.of("root", "mysql.unselected", "child", "crm.customers"),
                        "engine", "builtin", "sql", "SELECT root.id FROM root LEFT JOIN child ON root.id = child.id");
        nodes.set(2, new PipelineDraft.Node("assembled", type, null, null, excluded, Map.of()));
        var invalid = dagDraft(new PipelineDraft.Graph(nodes, edges, new PipelineDraft.Viewport(0, 0, 1)));
        for (Runnable operation : List.<Runnable>of(() -> compiler.compileGraphModelBranch(invalid, "target"),
                () -> compiler.compile(invalid))) {
            assertThatThrownBy(operation::run).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                assertThat(error.args()).containsEntry("reason", "transforms.from does not resolve to a declared assembly input");
                assertThat(error.getMessage()).doesNotContain("unselected", "Literal");
            });
        }
    }

    @Test
    void narrowedFilterOmitsDetachedMatchKeysFromUnselectedSiblingTables() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("src", "source", "mysql", "orders", Map.of("tables",
                        List.of(Map.of("table", "orders"), Map.of("table", "items"))), Map.of()),
                new PipelineDraft.Node("kept", "filter", null, null,
                        Map.of("from", "mysql.orders", "expr", "after.id > 0"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_orders", Map.of(
                        "rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of(
                                "live_orders", List.of("id"), "live_items", List.of("item_id"))),
                        Map.of("retainedTableNames", List.of(
                                Map.of("sourceTable", "orders", "targetTable", "live_orders"),
                                Map.of("sourceTable", "items", "targetTable", "live_items"))))),
                List.of(new PipelineDraft.Edge("s-f", "src", "kept"),
                        new PipelineDraft.Edge("f-t", "kept", "target")), new PipelineDraft.Viewport(0, 0, 1));
        var published = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(dagDraft(graph))));
        assertThat(((ServeBlock.Inline) published.serve()).sync().getFirst().matchFieldsByTable())
                .containsExactlyEntriesOf(Map.of("live_orders", List.of("id")));
    }

    @Test
    void anExplicitFilterInputCannotSelectAnotherBindingsRegex() {
        var tables = Map.<String, Object>of("tables", List.of(Map.of("table", ".*", "tableKind", "regex")));
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("src", "source", "mysql", "/.*/", tables, Map.of()),
                new PipelineDraft.Node("other", "source", "other", "/.*/", tables, Map.of()),
                new PipelineDraft.Node("kept", "filter", null, null,
                        Map.of("from", "mysql.orders", "expr", "after.id > 0"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_orders", Map.of(
                        "rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of(
                                "live_orders", List.of("id"), "live_mysql.orders", List.of("other_id"))),
                        Map.of("retainedTableNames", List.of(
                                Map.of("sourceTable", "orders", "targetTable", "live_orders"),
                                Map.of("sourceTable", "mysql.orders", "targetTable", "live_mysql.orders"))))),
                List.of(new PipelineDraft.Edge("s-f", "src", "kept"), new PipelineDraft.Edge("o-f", "other", "kept"),
                        new PipelineDraft.Edge("f-t", "kept", "target")), new PipelineDraft.Viewport(0, 0, 1));
        var sync = ((ServeBlock.Inline) compiler.compile(dagDraft(graph)).serve()).sync().getFirst();
        assertThat(sync.matchFieldsByTable()).containsExactlyEntriesOf(Map.of("live_orders", List.of("id")));
    }

    @Test
    void explicitRegexInputsIntersectSourceSelectorsForRetainedNames() {
        for (String from : List.of("/old_orders/", "/old_(orders|region[.]orders)/")) {
            var draft = selectorDraft(List.of("/old_.*/"), from);
            var published = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(draft)));
            var sync = ((ServeBlock.Inline) published.serve()).sync().getFirst();
            var expected = new java.util.HashMap<String, List<String>>();
            expected.put("live_old_orders", List.of("id"));
            if (from.contains("region")) expected.put("special", List.of("external_id"));
            assertThat(sync.matchFieldsByTable()).isEqualTo(expected);
            if (from.contains("region")) assertThat(sync.rename().map()).containsEntry("old_region.orders", "special");
            else assertThat(sync.rename().map()).isNullOrEmpty();
        }
    }

    @Test
    void qualifiedLiteralInputsPrecedeBareDottedPhysicalNames() {
        for (String from : List.of("mysql.orders", "mysql.mysql.orders")) {
            var sync = ((ServeBlock.Inline) compiler.compile(selectorDraft(List.of("orders", "mysql.orders"), from)).serve())
                    .sync().getFirst();
            String expected = from.equals("mysql.orders") ? "live_orders" : "live_mysql.orders";
            assertThat(sync.matchFieldsByTable()).containsExactlyEntriesOf(Map.of(expected, List.of("id")));
        }
    }

    @Test
    void nestRootsStopAtScriptsAndFollowOnlySingleInputMapsAndFilters() {
        for (String kind : List.of("js", "map", "filter")) {
            Map<String, Object> config = switch (kind) {
                case "js" -> Map.of("script", "function process(record) { return record; }");
                case "map" -> Map.of("fields", Map.of("id", "$id"));
                default -> Map.of("expr", "after.id > 0");
            };
            var graph = new PipelineDraft.Graph(List.of(
                    new PipelineDraft.Node("src", "source", "mysql", "orders", Map.of(), Map.of()),
                    new PipelineDraft.Node("js_1", kind, null, null, config, Map.of()),
                    new PipelineDraft.Node("assembled", "nest", null, null, Map.of("from", Map.of("root", "js_1"),
                            "root", Map.of("from", "root", "key", List.of("id"), "embed", List.of())), Map.of()),
                    new PipelineDraft.Node("target", "target", "mongo", "ignored", Map.of("rename", Map.of("prefix", "live_"),
                            "matchFieldsByTable", Map.of("live_orders", List.of("id"), "live_js_1", List.of("id"))),
                            Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"),
                                    Map.of("sourceTable", "js_1", "targetTable", "live_js_1"))))),
                    List.of(new PipelineDraft.Edge("s-j", "src", "js_1"),
                            new PipelineDraft.Edge("j-n", "js_1", "assembled"),
                            new PipelineDraft.Edge("n-t", "assembled", "target")), new PipelineDraft.Viewport(0, 0, 1));
            var sync = ((ServeBlock.Inline) compiler.compile(dagDraft(graph)).serve()).sync().getFirst();
            assertThat(sync.matchFieldsByTable()).containsExactlyEntriesOf(Map.of(
                    kind.equals("js") ? "live_js_1" : "live_orders", List.of("id")));
        }
    }

    @Test
    void aMapAboveAScriptKeepsTheOriginalNestRootStepName() {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("src", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("js_1", "js", null, null,
                        Map.of("script", "function process(record) { return record; }"), Map.of()),
                new PipelineDraft.Node("mapped", "map", null, null, Map.of("fields", Map.of("id", "$id")), Map.of()),
                new PipelineDraft.Node("assembled", "nest", null, null, Map.of("from", Map.of("root", "mapped"),
                        "root", Map.of("from", "root", "key", List.of("id"), "embed", List.of())), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "ignored", Map.of("rename", Map.of("prefix", "live_"),
                        "matchFieldsByTable", Map.of("live_orders", List.of("id"), "live_js_1", List.of("id"),
                                "live_mapped", List.of("id"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"),
                                Map.of("sourceTable", "js_1", "targetTable", "live_js_1"),
                                Map.of("sourceTable", "mapped", "targetTable", "live_mapped"))))),
                List.of(new PipelineDraft.Edge("s-j", "src", "js_1"), new PipelineDraft.Edge("j-m", "js_1", "mapped"),
                        new PipelineDraft.Edge("m-n", "mapped", "assembled"),
                        new PipelineDraft.Edge("n-t", "assembled", "target")), new PipelineDraft.Viewport(0, 0, 1));
        var sync = ((ServeBlock.Inline) compiler.compile(dagDraft(graph)).serve()).sync().getFirst();
        assertThat(sync.matchFieldsByTable()).containsExactlyEntriesOf(Map.of("live_mapped", List.of("id")));
    }

    @Test
    void malformedExplicitSelectorsKeepATypedCauseAndSafeFieldContext() {
        for (Object from : List.of("/[private-value/", List.of("mysql.orders", "/[private-value/"))) {
            var draft = selectorDraft(List.of("orders"), from);
            for (Runnable operation : List.<Runnable>of(() -> compiler.compile(draft),
                    () -> compiler.compileGraphModelBranch(draft, "target"))) {
                assertThatThrownBy(operation::run).isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ControlError.MALFORMED_REQUEST);
                    assertThat(error.args()).containsEntry("reason", "transforms.from contains an invalid regex");
                    assertThat(error.getCause()).isInstanceOf(java.util.regex.PatternSyntaxException.class);
                });
            }
        }
    }

    private static PipelineDraft selectorDraft(List<String> names, Object from) {
        var fields = Map.of("live_old_orders", List.of("id"), "live_old_items", List.of("item_id"),
                "special", List.of("external_id"), "live_orders", List.of("id"), "live_mysql.orders", List.of("id"));
        var retained = List.of(Map.of("sourceTable", "old_orders", "targetTable", "live_old_orders"),
                Map.of("sourceTable", "old_items", "targetTable", "live_old_items"),
                Map.of("sourceTable", "old_region.orders", "targetTable", "special"),
                Map.of("sourceTable", "orders", "targetTable", "live_orders"),
                Map.of("sourceTable", "mysql.orders", "targetTable", "live_mysql.orders"));
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", names.getFirst(), Map.of("tables",
                        names.stream().map(name -> Map.of("table", name)).toList()), Map.of()),
                new PipelineDraft.Node("kept", "filter", null, null, Map.of("from", from, "expr", "after.id > 0"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "ignored", Map.of("rename", Map.of("prefix", "live_"),
                        "tableMappings", List.of(Map.of("sourceTable", "old_region.orders", "targetTable", "special")),
                        "matchFieldsByTable", fields), Map.of("retainedLiteralTables", List.of("old_region.orders"),
                                "retainedTableNames", retained))),
                List.of(new PipelineDraft.Edge("s-f", "source", "kept"), new PipelineDraft.Edge("f-t", "kept", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        return dagDraft(graph);
    }

    @Test
    void qualifiedExceptionReclaimsItsRetainedPhysicalKey() {
        var fields = Map.of("archive", List.of("id"));
        var draft = renameDraft(Map.of("rename", Map.of(), "tableMappings", List.of(
                Map.of("sourceTable", "mysql.old_orders", "targetTable", "archive")), "matchFieldsByTable", fields),
                Map.of("retainedTableNames", List.of(Map.of("sourceTable", "old_orders", "targetTable", "archive"))));
        var stored = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(draft)));
        var sync = ((ServeBlock.Inline) stored.serve()).sync().getFirst();
        assertThat(sync.matchFieldsByTable()).isEqualTo(fields);
    }

    @Test
    void reselectingBothFormerOwnersDoesNotPublishAnUnusedPhysicalMatchKey() {
        var fields = Map.of("old_orders", List.of("id"));
        Map<String, Object> metadata = Map.of("retainedTableNames", List.of(
                Map.of("sourceTable", "old_orders", "targetTable", "old_orders"),
                Map.of("sourceTable", "old_items", "targetTable", "old_orders")));
        for (var prefix : List.of("live_", "")) {
            var draft = renameDraft(Map.of("rename", prefix.isEmpty() ? Map.of() : Map.of("prefix", prefix),
                    "matchFieldsByTable", fields), metadata);
            var stored = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(compiler.compile(draft)));
            var sync = ((ServeBlock.Inline) stored.serve()).sync().getFirst();
            if (prefix.isEmpty()) assertThat(sync.matchFieldsByTable()).isEqualTo(fields);
            else assertThat(sync.matchFieldsByTable()).isNullOrEmpty();
            assertThat(draft.graph().nodes().getLast().config().get("matchFieldsByTable")).isEqualTo(fields);
        }
    }

    private static PipelineDraft renameDraft(Map<String, Object> config) {
        return renameDraft(config, Map.of());
    }

    private static PipelineDraft renameDraft(Map<String, Object> config, Map<String, Object> metadata) {
        return dagDraft(new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "old_orders",
                        Map.of("tables", List.of(Map.of("table", "old_orders"), Map.of("table", "old_items"))),
                        Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "display_only", config, metadata)),
                List.of(new PipelineDraft.Edge("source-to-target", "source", "target")),
                new PipelineDraft.Viewport(0, 0, 1)));
    }

    @Test
    void compilesMultipleDagSourceTablesAndExplicitTargetMappings() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders",
                        Map.of("tables", List.of(Map.of("table", "orders"),
                                Map.of("table", "archive_orders"))), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "orders_out",
                        Map.of("tableMappings", List.of(
                                Map.of("sourceTable", "orders", "targetTable", "orders_out"),
                                Map.of("sourceTable", "archive_orders", "targetTable", "archive_out")),
                                "matchFields", List.of("tenant", "order_no"),
                                "matchFieldsByTable", Map.of("archive_out", List.of("ref", "tenant"))), Map.of())),
                List.of(new PipelineDraft.Edge("source-to-target", "source", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        ServeBlock.Inline serve = (ServeBlock.Inline) compiler.compile(dagDraft(graph)).serve();

        assertThat(((FromClause.Flow) serve.from()).refs()).containsExactly(
                FromRef.literal("mysql.orders"), FromRef.literal("mysql.archive_orders"));
        assertThat(serve.sync().getFirst().rename().map())
                .containsExactlyInAnyOrderEntriesOf(Map.of("orders", "orders_out", "archive_orders", "archive_out"));
        var canonical = new CanonicalWriter().write(compiler.compile(dagDraft(graph)));
        var stored = (PipelineResource) new DslParser().parse(canonical);
        var sync = ((ServeBlock.Inline) stored.serve()).sync().getFirst();
        assertThat(sync.matchFieldsForTable("orders_out")).contains(List.of("tenant", "order_no"));
        assertThat(sync.matchFieldsForTable("archive_out")).contains(List.of("ref", "tenant"));
        assertThat(sync.createsMatchIndex()).isFalse();
    }

    @Test
    void wizardCandidateAndPublicationKeepTheSameOrderedTargetFieldsAndCreateMatchIndex() {
        var template = wizardDraft();
        var output = new PipelineDraft.Output("atlas", Map.of("sourceId", "atlas", "table", "archive",
                "match_fields", List.of("tenant", "ref"), "create_match_index", true));
        var wizard = withWizard(template, template.wizard().root(), List.of(), List.of(), output);
        var candidate = compiler.compileCandidate(wizard);
        var published = compiler.compile(wizard);
        assertThat(((ServeBlock.Inline) candidate.serve()).sync()).isEqualTo(((ServeBlock.Inline) published.serve()).sync());
        var sync = ((ServeBlock.Inline) published.serve()).sync().getFirst();
        assertThat(sync.matchFields()).containsExactly("tenant", "ref");
        assertThat(sync.createsMatchIndex()).isTrue();

        // CamelCase createMatchIndex takes precedence over stale snake_case alias and omits when false.
        var camelOverrides = withWizard(template, template.wizard().root(), List.of(), List.of(),
                new PipelineDraft.Output("atlas", Map.of("sourceId", "atlas", "table", "archive",
                        "createMatchIndex", false, "create_match_index", true)));
        assertThat(((ServeBlock.Inline) compiler.compile(camelOverrides).serve()).sync().getFirst().createsMatchIndex())
                .isFalse();

        // createMatchIndex: true is rejected in append mode.
        var appendWithIndex = withWizard(template, template.wizard().root(), List.of(), List.of(),
                new PipelineDraft.Output("atlas", Map.of("sourceId", "atlas", "table", "archive",
                        "writeMode", "append", "createMatchIndex", true)));
        assertThatThrownBy(() -> compiler.compile(appendWithIndex))
                .isInstanceOf(io.tapstate.core.dsl.DslException.class);
    }

    @Test
    void malformedTargetSelectionsCannotDisappearDuringCompilation() {
        var template = wizardDraft();
        for (var invalid : List.<Map<String, Object>>of(
                Map.of("matchFields", "ref"),
                Map.of("matchFields", List.of(7)),
                Map.of("matchFieldsByTable", List.of("ref")),
                Map.of("matchFieldsByTable", Map.of("archive", 7)),
                Map.of("matchFields", List.of("ref"), "match_fields", List.of("tenant")),
                java.util.Collections.singletonMap("matchFields", null))) {
            var config = new java.util.LinkedHashMap<>(invalid);
            config.put("sourceId", "atlas");
            config.put("table", "archive");
            var draft = withWizard(template, template.wizard().root(), List.of(), List.of(),
                    new PipelineDraft.Output("atlas", config));
            assertThatThrownBy(() -> compiler.compile(draft)).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("matchFields");
        }
    }

    @Test
    void usesGraphViewNodeIdWhenViewMetadataOmitsViewId() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source-orders", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("orders-view", "view", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("source-to-view", "source-orders", "orders-view")),
                new PipelineDraft.Viewport(0, 0, 1));

        assertThat(((ViewBlock.Inline) compiler.compile(dagDraft(graph)).view()).id()).isEqualTo("orders-view");
    }

    @Test
    void avoidsGeneratedServeIdCollisionsWithOtherGraphNodes() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("target__serve", "filter", null, null,
                        Map.of("expr", "active == true"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "orders", Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("source-to-filter", "source", "target__serve"),
                        new PipelineDraft.Edge("filter-to-target", "target__serve", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        ServeBlock.Inline serve = (ServeBlock.Inline) compiler.compile(dagDraft(graph)).serve();
        assertThat(serve.id()).isEqualTo("target__serve_");
        assertThat(serve.sync().getFirst().rename()).isNull();
    }

    @Test
    void refusesAmbiguousDagTargetTableForMultipleSourceTables() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("orders", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("customers", "source", "mysql", "customers", Map.of(), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "report", Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("orders-to-target", "orders", "target"),
                        new PipelineDraft.Edge("customers-to-target", "customers", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        assertThatThrownBy(() -> compiler.compile(dagDraft(graph)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("target table requires exactly one upstream source table: target");
    }

    @Test
    void rejectsMalformedWizardRootsRelationsAndParentGraphs() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard base = template.wizard();
        assertThatThrownBy(() -> compiler.compile(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("draft");
        assertCompileFails(withWizard(template, new PipelineDraft.Root("root", " ", "orders", List.of(), List.of()),
                List.of(), List.of(), base.output()), "wizard field must be non-blank: wizard root source");
        assertCompileFails(withWizard(template, new PipelineDraft.Root("root", "crm", " ", List.of(), List.of()),
                List.of(), List.of(), base.output()), "wizard field must be non-blank: wizard root table");

        PipelineDraft.Related missingParent = related("child", "absent", PipelineDraft.Shape.OBJECT,
                "child", List.of("id"), List.of(new PipelineDraft.FieldPair("parent_id", "id")));
        assertCompileFails(withWizard(template, base.root(), List.of(missingParent), List.of(), base.output()),
                "related table parent does not exist: absent");

        PipelineDraft.Related selfParent = related("child", "child", PipelineDraft.Shape.OBJECT,
                "child", List.of("id"), List.of(new PipelineDraft.FieldPair("parent_id", "id")));
        assertCompileFails(withWizard(template, base.root(), List.of(selfParent), List.of(), base.output()),
                "wizard relation cannot point to itself: child");

        PipelineDraft.Related first = related("first", "second", PipelineDraft.Shape.OBJECT,
                "first", List.of("id"), List.of(new PipelineDraft.FieldPair("id", "id")));
        PipelineDraft.Related second = related("second", "first", PipelineDraft.Shape.OBJECT,
                "second", List.of("id"), List.of(new PipelineDraft.FieldPair("id", "id")));
        assertCompileFails(withWizard(template, base.root(), List.of(first, second), List.of(), base.output()),
                "wizard related table cycle at: first");

        PipelineDraft.Related duplicate = related("orders", "root", PipelineDraft.Shape.OBJECT,
                "orders", List.of("id"), List.of(new PipelineDraft.FieldPair("id", "id")));
        assertCompileFails(withWizard(template, base.root(), List.of(duplicate), List.of(), base.output()),
                "duplicate wizard id: orders");
    }

    @Test
    void rejectsIncompleteRelationShapesAndAssociationFields() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Root root = template.wizard().root();
        PipelineDraft.Related arrayWithoutKey = new PipelineDraft.Related("child", "orders", "crm", "child_table",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("parent_id", "id")),
                        PipelineDraft.Shape.ARRAY, "child", List.of(), List.of()), List.of());
        assertCompileFails(withWizard(template, root, List.of(arrayWithoutKey), List.of(), template.wizard().output()),
                "array relation requires an array key");

        PipelineDraft.Related flatWithoutPath = related("child", "orders", PipelineDraft.Shape.FLAT,
                "", List.of("id"), List.of(new PipelineDraft.FieldPair("parent_id", "id")));
        PipelineResource flatCompiled = compiler.compile(withWizard(template, root, List.of(flatWithoutPath),
                List.of(), template.wizard().output()));
        TransformBody.Nest flatNest = (TransformBody.Nest) ((Step.Inline) flatCompiled.transforms().getFirst()).body();
        assertThat(flatNest.root().embed().getFirst().path()).isNull();

        PipelineDraft.Related missingPath = related("child", "orders", PipelineDraft.Shape.OBJECT,
                null, List.of("id"), List.of(new PipelineDraft.FieldPair("parent_id", "id")));
        assertCompileFails(withWizard(template, root, List.of(missingPath), List.of(), template.wizard().output()),
                "object and array relations require a target path");

        PipelineDraft.Related noConditions = related("child", "orders", PipelineDraft.Shape.OBJECT,
                "child", List.of("id"), List.of());
        assertCompileFails(withWizard(template, root, List.of(noConditions), List.of(), template.wizard().output()),
                "relation requires at least one association condition");

        PipelineDraft.Related blankField = related("child", "orders", PipelineDraft.Shape.OBJECT,
                "child", List.of("id"), List.of(new PipelineDraft.FieldPair(" ", "id")));
        assertCompileFails(withWizard(template, root, List.of(blankField), List.of(), template.wizard().output()),
                "wizard field must be non-blank: related child field");
    }

    @Test
    void compilesWizardOutputAliasesAndRejectsUnsupportedModes() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Output aliasedOutput = new PipelineDraft.Output("source", Map.of(
                "source", "warehouse", "destinationTable", "archive", "write_mode", "append", "syncId", "sink"));
        ServeBlock.Inline serve = (ServeBlock.Inline) compiler.compile(withWizard(template,
                template.wizard().root(), List.of(), List.of(), aliasedOutput)).serve();
        assertThat(serve.sync().getFirst().id()).isEqualTo("sink");
        assertThat(serve.sync().getFirst().source()).isEqualTo("warehouse");
        assertThat(serve.sync().getFirst().writeMode().yaml()).isEqualTo("append");
        assertThat(serve.sync().getFirst().rename()).isNotNull();

        PipelineDraft.Output invalidMode = new PipelineDraft.Output("atlas",
                Map.of("sourceId", "atlas", "table", "archive", "writeMode", "merge"));
        assertCompileFails(withWizard(template, template.wizard().root(), List.of(), List.of(), invalidMode),
                "unsupported wizard output write mode: merge");
        assertCompileFails(withWizard(template, template.wizard().root(), List.of(), List.of(),
                new PipelineDraft.Output("source", Map.of("sourceId", "warehouse"))),
                "wizard output requires sourceId and table");
    }

    @Test
    void emptyOrDuplicateMatchFieldsCannotBecomeInferredKeys() {
        var template = wizardDraft();
        for (var selection : List.<Map<String, Object>>of(Map.of("matchFields", List.of()),
                Map.of("matchFieldsByTable", Map.of()), Map.of("matchFields", List.of("ref", "ref")),
                Map.of("matchFieldsByTable", Map.of("archive", List.of())))) {
            var config = new java.util.LinkedHashMap<>(selection);
            config.put("sourceId", "atlas");
            config.put("table", "archive");
            var draft = withWizard(template, template.wizard().root(), List.of(), List.of(),
                    new PipelineDraft.Output("atlas", config));
            assertThatThrownBy(() -> compiler.compile(draft)).isInstanceOf(io.tapstate.core.dsl.DslException.class);
        }
    }

    @Test
    void rejectsUnsupportedTransformsAndMalformedGraphNodes() {
        PipelineDraft template = wizardDraft();
        assertCompileFails(withWizard(template, template.wizard().root(), List.of(),
                List.of(new PipelineDraft.Transform("step", "union", Map.of())), template.wizard().output()),
                "wizard union requires at least one additional input");
        assertCompileFails(withWizard(template, template.wizard().root(), List.of(),
                List.of(new PipelineDraft.Transform("step", "filter", Map.of())), template.wizard().output()),
                "transform field must be non-blank: expr");

        PipelineDraft.Graph unsupported = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("unknown", "custom", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("edge", "source", "unknown")), new PipelineDraft.Viewport(0, 0, 1));
        assertCompileFails(dagDraft(unsupported), "unsupported graph node: custom");

        PipelineDraft.Graph unknownEdge = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("edge", "source", "missing")), new PipelineDraft.Viewport(0, 0, 1));
        assertCompileFails(dagDraft(unknownEdge), "graph edge references an unknown node: edge");

        PipelineDraft.Graph noInput = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("filter", "filter", null, null, Map.of("expr", "active"), Map.of())),
                List.of(), new PipelineDraft.Viewport(0, 0, 1));
        assertCompileFails(dagDraft(noInput), "graph node requires an input: filter");
    }

    @Test
    void compilesWizardUnionWithCurrentOutputAndAdditionalQualifiedInputs() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Transform union = new PipelineDraft.Transform("merge-orders", "union",
                Map.of("from", List.of("warehouse.archive_orders", "crm.priority_orders")));

        PipelineResource compiled = compiler.compile(withWizard(template, template.wizard().root(),
                template.wizard().related(), List.of(union), template.wizard().output()));

        Step.Inline compiledUnion = (Step.Inline) compiled.transforms().getLast();
        assertThat(compiledUnion.body()).isEqualTo(new TransformBody.Union());
        assertThat(((FromClause.Flow) compiledUnion.from()).refs()).containsExactly(
                FromRef.literal("customer-orders__nest"),
                FromRef.literal("warehouse.archive_orders"),
                FromRef.literal("crm.priority_orders"));
        assertThat(compiled.sources()).extracting(source -> source.id()).containsExactly("crm", "warehouse");
        assertThat(((ServeBlock.Inline) compiled.serve()).from()).isEqualTo(
                FromClause.list(FromRef.literal("merge-orders")));
    }

    @Test
    void rejectsRootPreTransformUnionInputAlreadyReadByRelatedBranch() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft.Transform union = new PipelineDraft.Transform("dup", "union",
                Map.of("from", List.of("crm.policies")));
        List<PipelineDraft.Related> related = List.of(wizard.related().getFirst());
        String duplicateMessage = "wizard union input duplicates an existing pipeline input";

        assertCompileFails(withWizard(template, wizard.root(), related, List.of(union), wizard.output()),
                duplicateMessage);

        PipelineDraft.Root root = wizard.root();
        PipelineDraft.Root rootWithUnion = new PipelineDraft.Root(root.id(), root.sourceId(), root.table(),
                root.key(), List.of(union));
        assertCompileFails(withWizard(template, rootWithUnion, related, List.of(), wizard.output()),
                duplicateMessage);
    }

    @Test
    void rejectsRelatedUnionInputsReadByRootOrAnotherRelatedBranchInEitherOrder() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft.Related policy = wizard.related().getFirst();
        for (String input : List.of("crm.orders", "crm.claims")) {
            PipelineDraft.Related policyWithUnion = withPreTransforms(policy, List.of(
                    new PipelineDraft.Transform("dup", "union", Map.of("from", List.of(input)))));
            List<PipelineDraft.Related> related = List.of(policyWithUnion, wizard.related().getLast());
            for (List<PipelineDraft.Related> order : List.of(related, related.reversed())) {
                assertCompileFails(withWizard(template, wizard.root(), order, List.of(), wizard.output()),
                        "wizard union input duplicates an existing pipeline input");
                PipelineDraft incomplete = withWizard(template, wizard.root(), order, List.of(), null);
                assertThatThrownBy(() -> compiler.compileCandidate(incomplete))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("wizard union input duplicates an existing pipeline input");
            }
        }
    }

    @Test
    void rejectsWizardUnionInputWithWhitespacePaddedSource() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Transform union = new PipelineDraft.Transform("merge", "union",
                Map.of("from", List.of(" crm.extra")));
        PipelineDraft draft = withWizard(template, template.wizard().root(), List.of(),
                List.of(union), template.wizard().output());

        assertCompileFails(draft, "wizard union input must be a source-qualified table reference");
    }

    @Test
    void rejectsWhitespacePaddedUnionInputsAcrossWizardBranchesAndIncompleteCandidates() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Root root = template.wizard().root();
        PipelineDraft.Related related = template.wizard().related().getFirst();
        for (String input : List.of("crm.extra ", "\tcrm.extra", "crm.extra\t")) {
            PipelineDraft.Transform union = new PipelineDraft.Transform("merge", "union",
                    Map.of("from", List.of(input)));
            PipelineDraft.Root rootWithUnion = new PipelineDraft.Root(root.id(), root.sourceId(),
                    root.table(), root.key(), List.of(union));
            PipelineDraft.Related relatedWithUnion = new PipelineDraft.Related(related.id(), related.parentId(),
                    related.sourceId(), related.table(), related.relation(), List.of(union));
            for (PipelineDraft draft : List.of(
                    withWizard(template, rootWithUnion, List.of(), List.of(), null),
                    withWizard(template, root, List.of(relatedWithUnion), List.of(), null),
                    withWizard(template, root, List.of(), List.of(union), null))) {
                assertCompileFails(draft, "wizard union input must be a source-qualified table reference");
                assertThatThrownBy(() -> compiler.compileCandidate(draft))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("wizard union input must be a source-qualified table reference");
            }
        }
    }

    @Test
    void rejectsAdditionalUnionInputsRepeatedAcrossBranchesAndLaterTransforms() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft.Transform union = new PipelineDraft.Transform("merge", "union",
                Map.of("from", List.of("warehouse.archive_orders")));
        PipelineDraft.Root root = wizard.root();
        PipelineDraft.Root rootWithUnion = new PipelineDraft.Root(root.id(), root.sourceId(), root.table(),
                root.key(), List.of(union));
        PipelineDraft.Related policyWithUnion = withPreTransforms(wizard.related().getFirst(), List.of(union));
        PipelineDraft.Related claimWithUnion = withPreTransforms(wizard.related().getLast(), List.of(union));
        List<PipelineDraft.Related> bothRelated = List.of(policyWithUnion, claimWithUnion);

        for (List<PipelineDraft.Related> order : List.of(bothRelated, bothRelated.reversed())) {
            assertCompileFails(withWizard(template, root, order, List.of(), wizard.output()),
                    "wizard union input duplicates an existing pipeline input");
        }
        assertCompileFails(withWizard(template, rootWithUnion, List.of(policyWithUnion), List.of(), wizard.output()),
                "wizard union input duplicates an existing pipeline input");
        assertCompileFails(withWizard(template, rootWithUnion, wizard.related(), List.of(union), wizard.output()),
                "wizard union input duplicates an existing pipeline input");
        PipelineDraft.Root repeatedRoot = new PipelineDraft.Root(root.id(), root.sourceId(), root.table(),
                root.key(), List.of(union, new PipelineDraft.Transform("merge-again", "union", union.fields())));
        assertCompileFails(withWizard(template, repeatedRoot, wizard.related(), List.of(), wizard.output()),
                "wizard union input duplicates an existing pipeline input");
    }

    @Test
    void preservesDistinctUnionInputsAliasesAndOrderAcrossRepeatedCompilations() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft.Root root = wizard.root();
        PipelineDraft.Root rootWithUnion = new PipelineDraft.Root(root.id(), root.sourceId(), root.table(),
                root.key(), List.of(new PipelineDraft.Transform("merge-orders", "union",
                        Map.of("from", List.of("warehouse.orders")))));
        PipelineDraft.Related policy = withPreTransforms(wizard.related().getFirst(), List.of(
                new PipelineDraft.Transform("merge-policies", "union",
                        Map.of("from", List.of("warehouse.policies")))));
        PipelineDraft draft = withWizard(template, rootWithUnion, List.of(policy), List.of(
                new PipelineDraft.Transform("merge-archive", "union",
                        Map.of("from", List.of("warehouse.archive_orders")))), wizard.output());

        PipelineResource compiled = compiler.compile(draft);

        assertThat(compiled.sources()).extracting(source -> source.id()).containsExactly("crm", "warehouse");
        assertThat(compiled.transforms()).extracting(Step::id)
                .containsExactly("orders__pre", "policy__pre", "customer-orders__nest", "merge-archive");
        assertThat(((FromClause.Flow) ((Step.Inline) compiled.transforms().get(0)).from()).refs())
                .containsExactly(FromRef.literal("crm.orders"), FromRef.literal("warehouse.orders"));
        assertThat(((FromClause.Flow) ((Step.Inline) compiled.transforms().get(1)).from()).refs())
                .containsExactly(FromRef.literal("crm.policies"), FromRef.literal("warehouse.policies"));
        assertThat(((FromClause.Aliases) ((Step.Inline) compiled.transforms().get(2)).from()).aliases())
                .containsOnlyKeys("orders", "policy")
                .containsEntry("orders", FromRef.literal("orders__pre"))
                .containsEntry("policy", FromRef.literal("policy__pre"));
        assertThat(((FromClause.Flow) ((Step.Inline) compiled.transforms().get(3)).from()).refs())
                .containsExactly(FromRef.literal("customer-orders__nest"), FromRef.literal("warehouse.archive_orders"));
        CanonicalWriter writer = new CanonicalWriter();
        assertThat(writer.write(compiler.compile(draft))).isEqualTo(writer.write(compiled));
        assertThat(writer.write(compiler.compileCandidate(draft))).isEqualTo(writer.write(compiled));
    }

    @Test
    void stillAllowsRelatedBranchesToReadTheSameBaseTableWithoutAUnion() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Wizard wizard = template.wizard();
        PipelineDraft.Related policy = wizard.related().getFirst();
        PipelineDraft.Related otherPolicy = new PipelineDraft.Related("other-policy", "orders",
                policy.sourceId(), policy.table(), new PipelineDraft.Relation(policy.relation().on(),
                        PipelineDraft.Shape.OBJECT, "other_policy", List.of()), List.of());

        PipelineResource compiled = compiler.compile(withWizard(template, wizard.root(),
                List.of(policy, otherPolicy), List.of(), wizard.output()));

        Step.Inline nest = (Step.Inline) compiled.transforms().getLast();
        assertThat(((FromClause.Aliases) nest.from()).aliases())
                .containsEntry("policy", FromRef.literal("policy__pre"))
                .containsEntry("other-policy", FromRef.literal("crm.policies"));
    }

    @Test
    void rejectsMalformedOrDuplicateWizardUnionInputs() {
        PipelineDraft template = wizardDraft();
        assertCompileFails(withWizard(template, template.wizard().root(), template.wizard().related(),
                List.of(new PipelineDraft.Transform("merge", "union", Map.of("from", List.of("archive")))),
                template.wizard().output()), "wizard union input must be a source-qualified table reference");
        assertCompileFails(withWizard(template, template.wizard().root(), template.wizard().related(),
                List.of(new PipelineDraft.Transform("merge", "union",
                        Map.of("from", List.of("warehouse.archive", "warehouse.archive")))),
                template.wizard().output()), "wizard union inputs must be unique");
        assertCompileFails(withWizard(template, template.wizard().root(), template.wizard().related(),
                List.of(new PipelineDraft.Transform("merge", "union",
                        Map.of("from", List.of("crm.orders")))),
                template.wizard().output()), "wizard union input duplicates an existing pipeline input");
    }

    @Test
    void rejectsGraphCyclesAndMultipleTerminalNodes() {
        PipelineDraft.Graph cycle = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("filter-a", "filter", null, null, Map.of("expr", "a"), Map.of()),
                new PipelineDraft.Node("filter-b", "filter", null, null, Map.of("expr", "b"), Map.of())),
                List.of(new PipelineDraft.Edge("a-b", "filter-a", "filter-b"),
                        new PipelineDraft.Edge("b-a", "filter-b", "filter-a")),
                new PipelineDraft.Viewport(0, 0, 1));
        assertCompileFails(dagDraft(cycle), "graph contains a cycle at: filter-a");

        PipelineDraft.Graph duplicateViews = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("view-a", "view", null, null, Map.of(), Map.of()),
                new PipelineDraft.Node("view-b", "view", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("source-a", "source", "view-a"),
                        new PipelineDraft.Edge("source-b", "source", "view-b")),
                new PipelineDraft.Viewport(0, 0, 1));
        assertCompileFails(dagDraft(duplicateViews), "graph has more than one view node");

        PipelineDraft.Graph duplicateTargets = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("target-a", "target", "mongo", null, Map.of(), Map.of()),
                new PipelineDraft.Node("target-b", "target", "mongo", null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("source-a", "source", "target-a"),
                        new PipelineDraft.Edge("source-b", "source", "target-b")),
                new PipelineDraft.Viewport(0, 0, 1));
        assertCompileFails(dagDraft(duplicateTargets), "graph has more than one target node");
    }

    @Test
    void wizardKeepsArrayKeyAbsentOnObjectFlatAndKeyedArrayWhilePreservingExplicitArrayKey() {
        assertThatThrownBy(() -> new PipelineDraft.Relation(
                List.of(new PipelineDraft.FieldPair("order_id", "id")),
                PipelineDraft.Shape.FLAT, "", List.of("id"), List.of("stale_key")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("arrayKey");

        PipelineDraft template = wizardDraft();
        PipelineDraft.Root root = template.wizard().root();
        PipelineDraft.Related objectRel = new PipelineDraft.Related("obj", "orders", "crm", "profiles",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("order_id", "id")),
                        PipelineDraft.Shape.OBJECT, "profile", List.of("id"), List.of()), List.of());
        PipelineDraft.Related flatRel = new PipelineDraft.Related("flat", "orders", "crm", "flags",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("order_id", "id")),
                        PipelineDraft.Shape.FLAT, "", List.of("id"), List.of()), List.of());
        PipelineDraft.Related keyedArray = new PipelineDraft.Related("arr-key", "orders", "crm", "lines",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("order_id", "id")),
                        PipelineDraft.Shape.ARRAY, "lines", List.of("line_no"), List.of()), List.of());
        PipelineDraft.Related legacyArray = new PipelineDraft.Related("arr-legacy", "orders", "crm", "items",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("order_id", "id")),
                        PipelineDraft.Shape.ARRAY, "items", List.of("item_no"), List.of("item_no")), List.of());

        PipelineResource compiled = compiler.compile(withWizard(template, root,
                List.of(objectRel, flatRel, keyedArray, legacyArray), List.of(), template.wizard().output()));
        TransformBody.Nest nest = (TransformBody.Nest) ((Step.Inline) compiled.transforms().getFirst()).body();
        assertThat(nest.root().embed()).hasSize(4);
        assertThat(nest.root().embed().get(0).arrayKey()).isNull();
        assertThat(nest.root().embed().get(1).arrayKey()).isNull();
        assertThat(nest.root().embed().get(2).arrayKey()).isNull();
        assertThat(nest.root().embed().get(2).key()).containsExactly("line_no");
        assertThat(nest.root().embed().get(3).arrayKey()).containsExactly("item_no");

        String yaml = new io.tapstate.core.model.canonical.CanonicalWriter().write(compiled);
        PipelineResource reparsed = (PipelineResource) new io.tapstate.core.dsl.DslParser().parse(yaml);
        TransformBody.Nest reparsedNest = (TransformBody.Nest) ((Step.Inline) reparsed.transforms().getFirst()).body();
        assertThat(reparsedNest.root().embed().get(0).arrayKey()).isNull();
        assertThat(reparsedNest.root().embed().get(1).arrayKey()).isNull();
        assertThat(reparsedNest.root().embed().get(2).arrayKey()).isNull();
        assertThat(reparsedNest.root().embed().get(3).arrayKey()).containsExactly("item_no");
        assertThat(new io.tapstate.core.model.canonical.CanonicalWriter().write(reparsed)).isEqualTo(yaml);
    }

    @Test
    void connectedAliasedSourceReferenceTakesPrecedenceOverUnrelatedSameNamedStep() {
        PipelineDraft.Graph graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("src_orders", "source", "crm", "orders", Map.of(), Map.of("sourceAlias", "input_orders")),
                new PipelineDraft.Node("src_other", "source", "crm", "customers", Map.of(), Map.of("sourceAlias", "input_customers")),
                new PipelineDraft.Node("other_transform", "filter", null, null,
                        Map.of("expr", "true"), Map.of("stepId", "orders")),
                new PipelineDraft.Node("order_filter", "filter", null, null,
                        Map.of("from", "orders", "expr", "id > 0"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", null, Map.of(), Map.of())),
                List.of(
                        new PipelineDraft.Edge("e1", "src_other", "other_transform"),
                        new PipelineDraft.Edge("e2", "src_orders", "order_filter"),
                        new PipelineDraft.Edge("e3", "order_filter", "target")),
                new PipelineDraft.Viewport(0, 0, 1));

        PipelineResource compiled = compiler.compile(dagDraft(graph));
        Step.Inline filterStep = compiled.transforms().stream()
                .filter(Step.Inline.class::isInstance)
                .map(Step.Inline.class::cast)
                .filter(step -> "order_filter".equals(step.id()))
                .findFirst()
                .orElseThrow();
        assertThat(filterStep.from()).isEqualTo(FromClause.list(FromRef.literal("input_orders.orders")));
    }

    @Test
    void multiRelationNestedAndSiblingWizardsCompileAndFailuresCarrySafeDiagnostics() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Root userRoot = new PipelineDraft.Root("root", "mysql", "user",
                List.of("Host", "User"),
                List.of(new PipelineDraft.Transform("f1", "filter", Map.of("expr", "after.Host != ''"))));
        PipelineDraft.Related dbRel = new PipelineDraft.Related("rel-db", "root", "mysql", "db",
                new PipelineDraft.Relation(
                        List.of(new PipelineDraft.FieldPair("Host", "Host"), new PipelineDraft.FieldPair("User", "User")),
                        PipelineDraft.Shape.ARRAY, "databases", List.of("Host", "Db", "User"), List.of()),
                List.of());
        PipelineDraft.Related nestedTablesPriv = new PipelineDraft.Related("rel-tp", "rel-db", "mysql", "tables_priv",
                new PipelineDraft.Relation(
                        List.of(new PipelineDraft.FieldPair("Host", "Host"),
                                new PipelineDraft.FieldPair("User", "User"),
                                new PipelineDraft.FieldPair("Db", "Db")),
                        PipelineDraft.Shape.ARRAY, "tables_priv",
                        List.of("Host", "User", "Db", "Table_name"), List.of()),
                List.of());
        PipelineDraft.Related siblingPasswordHistory = new PipelineDraft.Related("rel-ph", "root", "mysql", "password_history",
                new PipelineDraft.Relation(
                        List.of(new PipelineDraft.FieldPair("Host", "Host"), new PipelineDraft.FieldPair("User", "User")),
                        PipelineDraft.Shape.ARRAY, "password_history",
                        List.of("Host", "User", "Password_timestamp"), List.of()),
                List.of());
        PipelineDraft.Transform syncTimeJs = new PipelineDraft.Transform("js1", "js", Map.of("script",
                "function process(record, ctx) { if (record.op !== 'd' && record.op !== 'ddl' && record.after) { record.after.sync_time = new Date().toISOString(); } return record; }"));
        PipelineDraft.Output output = new PipelineDraft.Output("atlas",
                Map.of("sourceId", "atlas-store", "table", "user_permissions", "writeMode", "upsert"));

        PipelineResource nestedCompiled = compiler.compile(withWizard(
                template, userRoot, List.of(dbRel, nestedTablesPriv), List.of(syncTimeJs), output));
        assertThat(nestedCompiled.transforms()).hasSize(3);

        PipelineResource siblingCompiled = compiler.compile(withWizard(
                template, userRoot, List.of(dbRel, siblingPasswordHistory), List.of(syncTimeJs), output));
        assertThat(siblingCompiled.transforms()).hasSize(3);

        PipelineDraft.Related missingTargetPath = new PipelineDraft.Related("rel-tp", "rel-db", "mysql", "tables_priv",
                new PipelineDraft.Relation(
                        List.of(new PipelineDraft.FieldPair("Host", "Host")),
                        PipelineDraft.Shape.ARRAY, "", List.of("Host", "User", "Db", "Table_name"), List.of()),
                List.of());
        assertThatThrownBy(() -> compiler.compile(withWizard(
                template, userRoot, List.of(dbRel, missingTargetPath), List.of(), output)))
                .isInstanceOfSatisfying(PipelineDraftCompiler.WizardFailure.class, failure -> {
                    assertThat(failure.path()).isEqualTo("relations[0].children[0].targetField");
                    assertThat(failure.reasonId()).isEqualTo("missing-target-field");
                    assertThat(failure.safeReason()).contains("targetField");
                });

        PipelineDraft.Related emptyPrimaryKey = new PipelineDraft.Related("rel-ph", "root", "mysql", "password_history",
                new PipelineDraft.Relation(
                        List.of(new PipelineDraft.FieldPair("Host", "Host")),
                        PipelineDraft.Shape.ARRAY, "password_history", List.of(), List.of()),
                List.of());
        assertThatThrownBy(() -> compiler.compile(withWizard(
                template, userRoot, List.of(dbRel, emptyPrimaryKey), List.of(), output)))
                .isInstanceOfSatisfying(PipelineDraftCompiler.WizardFailure.class, failure -> {
                    assertThat(failure.path()).isEqualTo("relations[1].primaryKey");
                    assertThat(failure.reasonId()).isEqualTo("missing-array-key");
                    assertThat(failure.safeReason()).contains("primaryKey");
                });

        PipelineDraft.Related duplicateId = new PipelineDraft.Related("rel-db", "root", "mysql", "password_history",
                siblingPasswordHistory.relation(), List.of());
        assertThatThrownBy(() -> compiler.compile(withWizard(
                template, userRoot, List.of(dbRel, duplicateId), List.of(), output)))
                .isInstanceOfSatisfying(PipelineDraftCompiler.WizardFailure.class, failure -> {
                    assertThat(failure.reasonId()).isEqualTo("duplicate-relation-id");
                    assertThat(failure.safeReason()).doesNotContain("rel-db");
                });

        PipelineDraft.Output badMode = new PipelineDraft.Output("atlas",
                Map.of("sourceId", "atlas-store", "table", "user_permissions", "writeMode", "secret-mode"));
        assertThatThrownBy(() -> compiler.compile(withWizard(template, userRoot, List.of(), List.of(), badMode)))
                .isInstanceOfSatisfying(PipelineDraftCompiler.WizardFailure.class, failure -> {
                    assertThat(failure.path()).isEqualTo("destinationWriteMode");
                    assertThat(failure.reasonId()).isEqualTo("unsupported-write-mode");
                    assertThat(failure.safeReason()).doesNotContain("secret-mode");
                });
    }

    @Test
    void nestedRelationAndUnionDiagnosticsPreserveExactIndexedBuilderPaths() {
        PipelineDraft template = wizardDraft();
        PipelineDraft.Root userRoot = new PipelineDraft.Root("root", "mysql", "user",
                List.of("Host", "User"), List.of());
        PipelineDraft.Related dbRel = new PipelineDraft.Related("rel-db", "root", "mysql", "db",
                new PipelineDraft.Relation(
                        List.of(new PipelineDraft.FieldPair("Host", "Host")),
                        PipelineDraft.Shape.ARRAY, "databases", List.of("Host", "Db"), List.of()),
                List.of());
        PipelineDraft.Relation childRelation = new PipelineDraft.Relation(
                List.of(new PipelineDraft.FieldPair("Host", "Host")),
                PipelineDraft.Shape.ARRAY, "tables_priv", List.of("Host", "Table_name"), List.of());
        PipelineDraft.Output output = new PipelineDraft.Output("atlas",
                Map.of("sourceId", "atlas-store", "table", "user_permissions", "writeMode", "upsert"));

        PipelineDraft.Transform validFilter = new PipelineDraft.Transform("f0", "filter", Map.of("expr", "after.Host != ''"));
        PipelineDraft.Transform blankFilter = new PipelineDraft.Transform("f1", "filter", Map.of("expr", "   "));
        PipelineDraft.Related childWithBlankFilter = new PipelineDraft.Related(
                "rel-tp", "rel-db", "mysql", "tables_priv", childRelation, List.of(validFilter, blankFilter));
        assertThatThrownBy(() -> compiler.compile(withWizard(
                template, userRoot, List.of(dbRel, childWithBlankFilter), List.of(), output)))
                .isInstanceOfSatisfying(PipelineDraftCompiler.WizardFailure.class, failure -> {
                    assertThat(failure.path()).isEqualTo("relations[0].children[0].transforms[1].config.filter.expr");
                    assertThat(failure.reasonId()).isEqualTo("missing-filter-expr");
                });

        PipelineDraft.Related childMissingSource = new PipelineDraft.Related(
                "rel-tp", "rel-db", "", "tables_priv", childRelation, List.of());
        assertThatThrownBy(() -> compiler.compile(withWizard(
                template, userRoot, List.of(dbRel, childMissingSource), List.of(), output)))
                .isInstanceOfSatisfying(PipelineDraftCompiler.WizardFailure.class, failure -> {
                    assertThat(failure.path()).isEqualTo("relations[0].children[0].source");
                    assertThat(failure.reasonId()).isEqualTo("missing-relation-source");
                });

        PipelineDraft.Related childMissingTable = new PipelineDraft.Related(
                "rel-tp", "rel-db", "mysql", "", childRelation, List.of());
        assertThatThrownBy(() -> compiler.compile(withWizard(
                template, userRoot, List.of(dbRel, childMissingTable), List.of(), output)))
                .isInstanceOfSatisfying(PipelineDraftCompiler.WizardFailure.class, failure -> {
                    assertThat(failure.path()).isEqualTo("relations[0].children[0].table");
                    assertThat(failure.reasonId()).isEqualTo("missing-relation-table");
                });

        PipelineDraft.Transform duplicateUnion = new PipelineDraft.Transform(
                "u1", "union", Map.of("from", List.of("mysql.extra", "mysql.extra")));
        assertThatThrownBy(() -> compiler.compile(withWizard(
                template, userRoot, List.of(), List.of(validFilter, duplicateUnion), output)))
                .isInstanceOfSatisfying(PipelineDraftCompiler.WizardFailure.class, failure -> {
                    assertThat(failure.path()).isEqualTo("transforms[1].config.union.from");
                    assertThat(failure.reasonId()).isEqualTo("union-duplicate-input");
                });

        PipelineDraft.Root rootWithUnion = new PipelineDraft.Root(
                "root", "mysql", "user", List.of("Host", "User"), List.of(validFilter, duplicateUnion));
        assertThatThrownBy(() -> compiler.compile(withWizard(
                template, rootWithUnion, List.of(), List.of(), output)))
                .isInstanceOfSatisfying(PipelineDraftCompiler.WizardFailure.class, failure -> {
                    assertThat(failure.path()).isEqualTo("root.transforms[1].config.union.from");
                    assertThat(failure.reasonId()).isEqualTo("union-duplicate-input");
                });

        PipelineDraft.Related childWithUnion = new PipelineDraft.Related(
                "rel-tp", "rel-db", "mysql", "tables_priv", childRelation, List.of(validFilter, duplicateUnion));
        assertThatThrownBy(() -> compiler.compile(withWizard(
                template, userRoot, List.of(dbRel, childWithUnion), List.of(), output)))
                .isInstanceOfSatisfying(PipelineDraftCompiler.WizardFailure.class, failure -> {
                    assertThat(failure.path()).isEqualTo("relations[0].children[0].transforms[1].config.union.from");
                    assertThat(failure.reasonId()).isEqualTo("union-duplicate-input");
                });
    }

    @Test
    void wizardGeneratesReadableSourceAliasesThatRoundTripThroughDslAndWorkspace() {
        var template = wizardDraft();
        var root = new PipelineDraft.Root("root", "HPI", "cpi_case", List.of("case_id"), List.of());
        var discharge = new PipelineDraft.Related("rel-discharge", "root", "HPI", "discharge_information",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("case_id", "case_id")),
                        PipelineDraft.Shape.ARRAY, "discharges", List.of("discharge_id")),
                List.of());
        var wizard = new PipelineDraft.Wizard(root, List.of(discharge), List.of(), template.wizard().output(),
                Map.of("root", Map.of("fetchSize", 500), "rel-discharge", Map.of("fetchSize", 100)));
        var draft = new PipelineDraft("clinical-case", 1, 1, PipelineDraft.Mode.WIZARD, "Clinical case", "",
                null, wizard, null, null, null, template.createdAt(), template.updatedAt(), template.updatedBy());

        PipelineResource compiled = compiler.compile(draft);

        String expectedRoot = expectedAlias("hpi_cpi_case", "root");
        String expectedDischarge = expectedAlias("hpi_discharge_information", "rel-discharge");
        assertThat(compiled.sourceBindings()).containsExactly(expectedRoot, expectedDischarge);
        String yaml = new CanonicalWriter().write(compiled);
        PipelineResource reparsed = (PipelineResource) new DslParser().parse(yaml);
        assertThat(reparsed.sourceBindings()).containsExactly(expectedRoot, expectedDischarge);
        var hpiSource = new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: HPI
                connector: postgres
                mode: cdc
                tables: [cpi_case, discharge_information]
                """);
        var targetSource = new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: atlas
                connector: mongodb
                mode: cdc
                """);
        assertThat(io.tapstate.core.dsl.Workspace.of(List.of(hpiSource, targetSource, reparsed)).resources())
                .hasSize(3);
    }

    @Test
    void readableAliasesDeduplicateSameTablePhysicalSourcesExistingAliasesAndStepIds() {
        var template = wizardDraft();
        var root = new PipelineDraft.Root("r0", "HPI", "cpi_case", List.of("id"), List.of());
        var dup1 = new PipelineDraft.Related("r1", "r0", "HPI", "cpi_case",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("parent_id", "id")),
                        PipelineDraft.Shape.ARRAY, "first_copy", List.of("id")),
                List.of());
        var dup2 = new PipelineDraft.Related("r2", "r0", "HPI", "cpi_case",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("parent_id", "id")),
                        PipelineDraft.Shape.ARRAY, "second_copy", List.of("id")),
                List.of());
        String r0Base = expectedAlias("hpi_cpi_case", "r0");
        String r1Base = expectedAlias("hpi_cpi_case", "r1");
        String r2Base = expectedAlias("hpi_cpi_case", "r2");
        var shadowStep = new PipelineDraft.Transform(r1Base, "filter", Map.of("expr", "id > 0"));
        var wizard = new PipelineDraft.Wizard(root, List.of(dup1, dup2), List.of(shadowStep),
                template.wizard().output(),
                Map.of("r0", Map.of("preImage", true), "r1", Map.of("preImage", false), "r2", Map.of("batch", 10)));
        var draft = new PipelineDraft("self-join", 1, 1, PipelineDraft.Mode.WIZARD, "Self join", "",
                null, wizard, null, null, null, template.createdAt(), template.updatedAt(), template.updatedBy());

        PipelineResource compiled = compiler.compile(draft);
        assertThat(compiled.sourceBindings()).containsExactly(r0Base, r1Base + "_2", r2Base);

        // Relation model compilation must agree with full Wizard compilation for every input.
        assertThat(compiler.compileWizardRelationModel(draft, "r0").pipeline().sourceBindings())
                .containsExactly(r0Base);
        assertThat(compiler.compileWizardRelationModel(draft, "r1").pipeline().sourceBindings())
                .containsExactly(r1Base + "_2");
        assertThat(compiler.compileWizardRelationModel(draft, "r2").pipeline().sourceBindings())
                .containsExactly(r2Base);

        // Graph mode avoids physical Source IDs, existing explicit aliases, and transform/view step IDs.
        String s1Base = expectedAlias("crm_orders", "s1");
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s1", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("s2", "source", "crm", "orders", Map.of(), Map.of("sourceAlias", s1Base + "_2")),
                new PipelineDraft.Node("s3", "source", s1Base, "audit", Map.of(), Map.of()),
                new PipelineDraft.Node("f1", "filter", null, null,
                        Map.of("expr", "id > 0"), Map.of("stepId", s1Base + "_3")),
                new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of()),
                new PipelineDraft.Node("v1", "view", null, null, Map.of("primaryKey", "id"),
                        Map.of("viewId", s1Base + "_4"))),
                List.of(
                        new PipelineDraft.Edge("e1", "s1", "f1"),
                        new PipelineDraft.Edge("e2", "f1", "u1"),
                        new PipelineDraft.Edge("e3", "s2", "u1"),
                        new PipelineDraft.Edge("e4", "s3", "u1"),
                        new PipelineDraft.Edge("e5", "u1", "v1")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("s1", Map.of("preImage", true), "s2", Map.of("preImage", false)));

        PipelineResource graphCompiled = compiler.compile(dagDraft(graph));
        assertThat(graphCompiled.sourceBindings()).containsExactly(s1Base + "_5", s1Base + "_2", s1Base);
    }

    @Test
    void readableAliasesSanitizeFallbackAndRespectLengthLimitWhilePreservingExistingAliases() {
        String legacyHashedAlias = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("legacy-node");
        String longSource = "a".repeat(45) + "_src";
        String longTable = "table_" + "b".repeat(55);
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("legacy", "source", "123-db", "orders", Map.of(),
                        Map.of("sourceAlias", legacyHashedAlias)),
                new PipelineDraft.Node("dotted", "source", "123-db", "public.order-items", Map.of(), Map.of()),
                new PipelineDraft.Node("multi-table", "source", "123-db", "orders",
                        Map.of("tables", List.of(Map.of("table", "orders"), Map.of("table", "items"))), Map.of()),
                new PipelineDraft.Node("single-list", "source", "123-db", null,
                        Map.of("tables", List.of("shipments")), Map.of()),
                new PipelineDraft.Node("single-map", "source", "123-db", null,
                        Map.of("tables", List.of(Map.of("table", "invoices"))), Map.of()),
                new PipelineDraft.Node("non-ascii-src", "source", "\u00e9\u00e0", "events", Map.of(), Map.of()),
                new PipelineDraft.Node("non-ascii-src-2", "source", "\u00e9\u00e0", "\u00fc\u00f6", Map.of(), Map.of()),
                new PipelineDraft.Node("!!!", "source", "\u00e9\u00e0", "\u00fc\u00f6", Map.of(), Map.of()),
                new PipelineDraft.Node("long-1", "source", longSource, longTable, Map.of(), Map.of()),
                new PipelineDraft.Node("long-2", "source", longSource, longTable, Map.of(), Map.of()),
                new PipelineDraft.Node("combined", "union", null, null, Map.of(), Map.of())),
                List.of(
                        new PipelineDraft.Edge("e1", "legacy", "combined"),
                        new PipelineDraft.Edge("e2", "dotted", "combined"),
                        new PipelineDraft.Edge("e3", "multi-table", "combined"),
                        new PipelineDraft.Edge("e4", "single-list", "combined"),
                        new PipelineDraft.Edge("e5", "single-map", "combined"),
                        new PipelineDraft.Edge("e6", "non-ascii-src", "combined"),
                        new PipelineDraft.Edge("e7", "non-ascii-src-2", "combined"),
                        new PipelineDraft.Edge("e8", "!!!", "combined"),
                        new PipelineDraft.Edge("e9", "long-1", "combined"),
                        new PipelineDraft.Edge("e10", "long-2", "combined")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of(
                        "legacy", Map.of("preImage", true),
                        "dotted", Map.of("preImage", false),
                        "multi-table", Map.of("batch", 1),
                        "single-list", Map.of("batch", 2),
                        "single-map", Map.of("batch", 3),
                        "non-ascii-src", Map.of("batch", 4),
                        "non-ascii-src-2", Map.of("batch", 5),
                        "!!!", Map.of("batch", 6),
                        "long-1", Map.of("batch", 7),
                        "long-2", Map.of("batch", 8)));

        PipelineResource compiled = compiler.compile(dagDraft(graph));

        assertThat(compiled.sources().get(0).alias()).isEqualTo(legacyHashedAlias);
        assertThat(compiled.sources().get(1).alias()).isEqualTo(expectedAlias("input_123_db_public_order_item", "dotted"));
        assertThat(compiled.sources().get(2).alias()).isEqualTo(expectedAlias("input_123_db", "multi-table"));
        assertThat(compiled.sources().get(3).alias()).isEqualTo(expectedAlias("input_123_db_shipments", "single-list"));
        assertThat(compiled.sources().get(4).alias()).isEqualTo(expectedAlias("input_123_db_invoices", "single-map"));
        assertThat(compiled.sources().get(5).alias()).isEqualTo(expectedAlias("input_events", "non-ascii-src"));
        assertThat(compiled.sources().get(6).alias()).isEqualTo(expectedAlias("input", "non-ascii-src-2"));
        assertThat(compiled.sources().get(7).alias()).isEqualTo(expectedAlias("input", "!!!"));

        String longFirst = compiled.sources().get(8).alias();
        String longSecond = compiled.sources().get(9).alias();
        assertThat(longFirst).hasSizeLessThanOrEqualTo(63).contains("_table_")
                .endsWith("_" + shortHashOf("long-1")).doesNotContain("__");
        assertThat(longSecond).hasSizeLessThanOrEqualTo(63).contains("_table_")
                .endsWith("_" + shortHashOf("long-2")).doesNotContain("__").isNotEqualTo(longFirst);
        for (int i = 1; i < compiled.sources().size(); i++) {
            assertThat(compiled.sources().get(i).alias()).matches("^[a-z][a-z0-9_]*$");
        }

        // Collision on an already-63-char alias keeps the full fingerprint and suffix within 63 chars.
        var collidingLong = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("long-1", "source", longSource, longTable, Map.of(), Map.of()),
                new PipelineDraft.Node("blocker", "source", longSource, "other", Map.of(),
                        Map.of("sourceAlias", longFirst)),
                new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("e1", "long-1", "u1"), new PipelineDraft.Edge("e2", "blocker", "u1")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("long-1", Map.of("batch", 7)));
        PipelineResource suffixedCompiled = compiler.compile(dagDraft(collidingLong));
        String suffixedLong = suffixedCompiled.sources().getFirst().alias();
        assertThat(suffixedLong).hasSizeLessThanOrEqualTo(63)
                .endsWith("_" + shortHashOf("long-1") + "_2")
                .doesNotContain("__").isNotEqualTo(longFirst);
        var unblockedLong = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("long-1", "source", longSource, longTable, Map.of(), Map.of()),
                new PipelineDraft.Node("other", "source", longSource, "other", Map.of(), Map.of()),
                new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("e1", "long-1", "u1"), new PipelineDraft.Edge("e2", "other", "u1")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("long-1", Map.of("batch", 7)));
        assertThat(compiler.compile(dagDraft(unblockedLong), suffixedCompiled).sources().getFirst().alias())
                .isEqualTo(suffixedLong);
    }

    @Test
    void emptyNodeConfigAndSingleUseSourceDoNotGenerateAliases() {
        var template = wizardDraft();
        var wizard = template.wizard();
        var emptyConfigs = new PipelineDraft.Wizard(wizard.root(), wizard.related(), wizard.transforms(),
                wizard.output(), Map.of("orders", Map.of(), "policy", Map.of()));
        var emptyDraft = new PipelineDraft(template.pipelineId(), template.schemaVersion(), template.revision(),
                template.mode(), template.name(), template.description(), null, emptyConfigs,
                template.baseArtifactHash(), template.publishedDraftRevision(), template.publishedArtifactHash(),
                template.createdAt(), template.updatedAt(), template.updatedBy());

        PipelineResource compiledEmpty = compiler.compile(emptyDraft);
        assertThat(compiledEmpty.sources()).containsExactly(SourceRef.bare("crm"));

        // Single-use source with a non-empty nodeConfig needs no alias either.
        var singleUseWizard = new PipelineDraft.Wizard(wizard.root(), List.of(), List.of(),
                wizard.output(), Map.of("orders", Map.of("preImage", true)));
        var singleUseDraft = new PipelineDraft(template.pipelineId(), template.schemaVersion(), template.revision(),
                template.mode(), template.name(), template.description(), null, singleUseWizard,
                template.baseArtifactHash(), template.publishedDraftRevision(), template.publishedArtifactHash(),
                template.createdAt(), template.updatedAt(), template.updatedBy());
        PipelineResource compiledSingle = compiler.compile(singleUseDraft);
        assertThat(compiledSingle.sources()).hasSize(1);
        assertThat(compiledSingle.sources().getFirst().alias()).isNull();
        assertThat(compiledSingle.sources().getFirst().nodeConfig()).containsExactlyEntriesOf(Map.of("preImage", true));

        // Relation model tolerates a sibling relation whose table is blank while editing.
        var unfinishedSibling = new PipelineDraft.Related("policy", "orders", "crm", "",
                wizard.related().getFirst().relation(), List.of());
        var editingWizard = new PipelineDraft.Wizard(wizard.root(), List.of(unfinishedSibling), List.of(),
                wizard.output(), Map.of("orders", Map.of("preImage", true)));
        var editingDraft = new PipelineDraft(template.pipelineId(), template.schemaVersion(), template.revision(),
                template.mode(), template.name(), template.description(), null, editingWizard,
                template.baseArtifactHash(), template.publishedDraftRevision(), template.publishedArtifactHash(),
                template.createdAt(), template.updatedAt(), template.updatedBy());
        assertThat(compiler.compileWizardRelationModel(editingDraft, "orders").pipeline().sourceBindings())
                .containsExactly(expectedAlias("crm_orders", "orders"));
    }

    @Test
    void preservesLegacyHashedAliasesForExistingWizardAndDagPipelines() {
        var template = wizardDraft();
        var wizard = template.wizard();
        String legacyOrders = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("orders");
        String legacyPolicy = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("policy") + "_";
        var existingWizard = new PipelineResource(template.pipelineId(), null, List.of(
                SourceRef.of("crm", true, Map.of("preImage", true), legacyOrders),
                SourceRef.of("crm", false, Map.of("preImage", false), legacyPolicy),
                SourceRef.bare("crm")),
                List.of(), null, null, null, Map.of());
        var settings = new PipelineDraft.Settings(ReadMode.CDC_ONLY, "earliest",
                Map.of(legacyOrders, "latest", legacyPolicy, "2026-12-14T10:00:00Z"));
        var configured = new PipelineDraft(template.pipelineId(), template.schemaVersion(), template.revision(),
                template.mode(), template.name(), template.description(), null,
                new PipelineDraft.Wizard(wizard.root(), wizard.related(), wizard.transforms(), wizard.output(),
                        Map.of("orders", Map.of("preImage", true), "policy", Map.of("preImage", false))),
                "base-hash", 1L, "base-hash", template.createdAt(), template.updatedAt(), template.updatedBy(), settings);

        PipelineResource compiled = compiler.compile(configured, existingWizard);
        assertThat(compiled.sourceBindings()).containsExactly(legacyOrders, legacyPolicy, "crm");
        assertThat(compiled.sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(legacyOrders, "latest"),
                        org.assertj.core.groups.Tuple.tuple(legacyPolicy, "2026-12-14T10:00:00Z"),
                        org.assertj.core.groups.Tuple.tuple("crm", null));
        assertThat(compiler.compileCandidate(configured, existingWizard).sourceBindings())
                .containsExactly(legacyOrders, legacyPolicy, "crm");
        assertThat(compiler.compileWizardTargetModel(configured, existingWizard).pipeline().sourceBindings())
                .containsExactly(legacyOrders, legacyPolicy, "crm");
        assertThat(compiler.compileWizardRelationModel(configured, "orders", existingWizard).pipeline().sourceBindings())
                .containsExactly(legacyOrders);
        assertThat(compiler.compileWizardRelationModel(configured, "policy", existingWizard).pipeline().sourceBindings())
                .containsExactly(legacyPolicy);

        // Clearing policy's override drops its legacy alias, while adding a new override on claim gets a readable alias.
        var edited = new PipelineDraft(template.pipelineId(), template.schemaVersion(), template.revision(),
                template.mode(), template.name(), template.description(), null,
                new PipelineDraft.Wizard(wizard.root(), wizard.related(), wizard.transforms(), wizard.output(),
                        Map.of("orders", Map.of("preImage", true), "claim", Map.of("preImage", false))),
                "base-hash", 1L, "base-hash", template.createdAt(), template.updatedAt(), template.updatedBy());
        assertThat(compiler.compile(edited, existingWizard).sourceBindings())
                .containsExactly(legacyOrders, "crm", expectedAlias("crm_claims", "claim"));

        // Changing a node's physical Source ID does not reuse another source's legacy alias.
        var movedRoot = new PipelineDraft.Root("orders", "erp", "orders", List.of("id"), List.of());
        var erpSibling = new PipelineDraft.Related("erp-extra", "orders", "erp", "invoices",
                wizard.related().getFirst().relation(), List.of());
        var movedDraft = new PipelineDraft(template.pipelineId(), template.schemaVersion(), template.revision(),
                template.mode(), template.name(), template.description(), null,
                new PipelineDraft.Wizard(movedRoot, List.of(erpSibling), List.of(), wizard.output(),
                        Map.of("orders", Map.of("preImage", true))),
                "base-hash", 1L, "base-hash", template.createdAt(), template.updatedAt(), template.updatedBy());
        assertThat(compiler.compile(movedDraft, existingWizard).sourceBindings())
                .containsExactly(expectedAlias("erp_orders", "orders"), "erp");

        // Pre-upgrade DAG drafts without metadata.sourceAlias retain their legacy alias even when referenced in from:.
        String legacyGraphNode = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("n1");
        var existingDag = new PipelineResource("p1", null, List.of(
                SourceRef.of("crm", true, Map.of("preImage", true), legacyGraphNode),
                SourceRef.bare("crm")),
                List.of(), null, null, null, Map.of());
        var dagGraph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("n2", "source", "crm", "items", Map.of(), Map.of()),
                new PipelineDraft.Node("f1", "filter", null, null,
                        Map.of("from", legacyGraphNode + ".orders", "expr", "id > 0"), Map.of()),
                new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of())),
                List.of(
                        new PipelineDraft.Edge("e1", "n1", "f1"),
                        new PipelineDraft.Edge("e2", "f1", "u1"),
                        new PipelineDraft.Edge("e3", "n2", "u1")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("n1", Map.of("preImage", true)));
        var dagCompiled = compiler.compile(dagDraft(dagGraph), existingDag);
        assertThat(dagCompiled.sourceBindings()).containsExactly(legacyGraphNode, "crm");
        assertThat(compiler.compileGraphModelBranch(dagDraft(dagGraph), "f1", existingDag).pipeline().sourceBindings())
                .containsExactly(legacyGraphNode);

        var clearedDagGraph = new PipelineDraft.Graph(dagGraph.nodes(), dagGraph.edges(), dagGraph.viewport(), Map.of());
        assertThat(compiler.compile(dagDraft(clearedDagGraph), existingDag).sourceBindings()).containsExactly("crm");
    }

    @Test
    void generatedAliasesAvoidTableNamesDottedTablePrefixesAndExplicitFromSelectors() {
        String n1Base = expectedAlias("crm_orders", "n1");
        String n2Base = expectedAlias("crm_items", "n2");

        // Dotted table selector: crm.orders must not claim n1Base when another input selects n1Base.orders.
        var dottedGraph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("n2", "source", "crm", n1Base + ".orders", Map.of(), Map.of()),
                new PipelineDraft.Node("f1", "filter", null, null,
                        Map.of("from", n1Base + ".orders", "expr", "id > 0"), Map.of())),
                List.of(
                        new PipelineDraft.Edge("e1", "n1", "f1"),
                        new PipelineDraft.Edge("e2", "n2", "f1")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("n1", Map.of("preImage", true), "n2", Map.of("preImage", false)));

        PipelineResource dottedCompiled = compiler.compile(dagDraft(dottedGraph));
        var first = dottedCompiled.sources().get(0);
        var second = dottedCompiled.sources().get(1);
        assertThat(first.binding()).isEqualTo(n1Base + "_2");
        assertThat(second.binding()).endsWith("_" + shortHashOf("n2"));
        assertThat(dottedCompiled.transforms().getFirst().from())
                .isEqualTo(FromClause.list(FromRef.literal(second.binding() + "." + n1Base + ".orders")));

        // Cross-source bare table selector and non-matching explicit from prefixes still block colliding aliases.
        var bareGraph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("n2", "source", "crm", "items", Map.of(), Map.of()),
                new PipelineDraft.Node("n3", "source", "dw", n1Base, Map.of(), Map.of()),
                new PipelineDraft.Node("f1", "filter", null, null,
                        Map.of("from", n1Base, "expr", "id > 0"), Map.of()),
                new PipelineDraft.Node("u1", "union", null, null,
                        Map.of("from", List.of(n2Base + ".raw", n1Base)), Map.of()),
                new PipelineDraft.Node("n4", "source", "crm", null,
                        Map.of("tables", List.of("events", Map.of("table", "crm_logs.raw"))), Map.of()),
                new PipelineDraft.Node("j1", "join", null, null,
                        Map.of("from", Map.of("a", n2Base + ".other", "b", n1Base),
                                "engine", "builtin", "sql", "SELECT a.id FROM a JOIN b ON a.id = b.id"), Map.of())),
                List.of(
                        new PipelineDraft.Edge("e1", "n1", "f1"),
                        new PipelineDraft.Edge("e2", "n2", "u1"),
                        new PipelineDraft.Edge("e3", "n3", "f1"),
                        new PipelineDraft.Edge("e4", "n4", "j1")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("n1", Map.of("preImage", true), "n2", Map.of("preImage", false)));

        PipelineResource bareCompiled = compiler.compile(dagDraft(bareGraph));
        assertThat(bareCompiled.sourceBindings()).containsExactly(n1Base + "_2", n2Base + "_2", "dw", "crm");

        // Wizard table names and dotted prefixes are also reserved; explicit sourceAlias in Graph stays preserved.
        var template = wizardDraft();
        String r1Base = expectedAlias("crm_orders", "r1");
        String r3Base = expectedAlias("crm_extra", "r3");
        var dottedRoot = new PipelineDraft.Root("r1", "crm", "orders", List.of("id"), List.of());
        var dottedRel = new PipelineDraft.Related("r2", "r1", "crm", r1Base + ".orders",
                template.wizard().related().getFirst().relation(), List.of());
        var unionTransform = new PipelineDraft.Transform("u1", "union", Map.of("from", List.of("ext." + r3Base + ".rows")));
        var extraRel = new PipelineDraft.Related("r3", "r1", "crm", "extra",
                template.wizard().related().getFirst().relation(), List.of());
        var wizardWithDotted = new PipelineDraft(template.pipelineId(), template.schemaVersion(), template.revision(),
                template.mode(), template.name(), template.description(), null,
                new PipelineDraft.Wizard(dottedRoot, List.of(dottedRel, extraRel), List.of(unionTransform),
                        template.wizard().output(),
                        Map.of("r1", Map.of("preImage", true), "r3", Map.of("preImage", false))),
                null, null, null, template.createdAt(), template.updatedAt(), template.updatedBy());
        assertThat(compiler.compile(wizardWithDotted).sourceBindings())
                .containsExactly(r1Base + "_2", "crm", r3Base + "_2", "ext");

        var explicitGraph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of("sourceAlias", "crm_orders")),
                new PipelineDraft.Node("n2", "source", "dw", "crm_orders", Map.of(), Map.of()),
                new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of())),
                List.of(
                        new PipelineDraft.Edge("e1", "n1", "u1"),
                        new PipelineDraft.Edge("e2", "n2", "u1")),
                new PipelineDraft.Viewport(0, 0, 1));
        assertThat(compiler.compile(dagDraft(explicitGraph)).sourceBindings()).containsExactly("crm_orders", "dw");
    }

    @Test
    void nodeReorderingAndEarlyInsertionKeepSourceAliasesAndStartFromStable() {
        String n1Alias = expectedAlias("crm_orders", "n1");
        String n2Alias = expectedAlias("crm_orders", "n2");
        String n0Alias = expectedAlias("crm_orders", "n0");

        var node1 = new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of());
        var node2 = new PipelineDraft.Node("n2", "source", "crm", "orders", Map.of(), Map.of());
        var node0 = new PipelineDraft.Node("n0", "source", "crm", "orders", Map.of(), Map.of());
        var union = new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of());
        var settings = new PipelineDraft.Settings(ReadMode.CDC_ONLY, "earliest",
                Map.of(n1Alias, "latest", n2Alias, "2026-12-14T10:00:00Z"));
        Map<String, Map<String, Object>> twoConfigs = Map.of(
                "n1", Map.of("preImage", true), "n2", Map.of("preImage", false));

        var original = new PipelineDraft("reordered", 1, 1, PipelineDraft.Mode.DAG, "reordered", "",
                new PipelineDraft.Graph(List.of(node1, node2, union),
                        List.of(new PipelineDraft.Edge("e1", "n1", "u1"), new PipelineDraft.Edge("e2", "n2", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1), twoConfigs),
                null, null, null, null, java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", settings);
        PipelineResource firstCompiled = compiler.compile(original);
        assertThat(firstCompiled.sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(n1Alias, "latest"),
                        org.assertj.core.groups.Tuple.tuple(n2Alias, "2026-12-14T10:00:00Z"));

        // Reordering [n2, n1] preserves exact node->alias and node->startFrom ownership.
        var swapped = new PipelineDraft("reordered", 1, 2, PipelineDraft.Mode.DAG, "reordered", "",
                new PipelineDraft.Graph(List.of(node2, node1, union),
                        List.of(new PipelineDraft.Edge("e1", "n2", "u1"), new PipelineDraft.Edge("e2", "n1", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1), twoConfigs),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", settings);
        PipelineResource swappedCompiled = compiler.compile(swapped, firstCompiled);
        assertThat(swappedCompiled.sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(n2Alias, "2026-12-14T10:00:00Z"),
                        org.assertj.core.groups.Tuple.tuple(n1Alias, "latest"));

        // Inserting a third same-table node at index 0 leaves n1 and n2 aliases and startFrom untouched.
        var inserted = new PipelineDraft("reordered", 1, 3, PipelineDraft.Mode.DAG, "reordered", "",
                new PipelineDraft.Graph(List.of(node0, node2, node1, union),
                        List.of(new PipelineDraft.Edge("e0", "n0", "u1"),
                                new PipelineDraft.Edge("e1", "n2", "u1"),
                                new PipelineDraft.Edge("e2", "n1", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1),
                        Map.of("n0", Map.of("batch", 10), "n1", Map.of("preImage", true), "n2", Map.of("preImage", false))),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", settings);
        assertThat(compiler.compile(inserted, firstCompiled).sources())
                .extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(n0Alias, null),
                        org.assertj.core.groups.Tuple.tuple(n2Alias, "2026-12-14T10:00:00Z"),
                        org.assertj.core.groups.Tuple.tuple(n1Alias, "latest"));

        // A previously published suffixed readable alias stays sticky across recompiles until nodeConfig is cleared.
        var storedSuffixed = new PipelineResource("reordered", null, List.of(
                SourceRef.of("crm", true, Map.of("preImage", true), n1Alias + "_2"),
                SourceRef.of("crm", false, Map.of("preImage", false), n2Alias)),
                List.of(), null, null, null, Map.of());
        assertThat(compiler.compile(swapped, storedSuffixed).sourceBindings())
                .containsExactly(n2Alias, n1Alias + "_2");
        var clearedN1 = new PipelineDraft("reordered", 1, 4, PipelineDraft.Mode.DAG, "reordered", "",
                new PipelineDraft.Graph(List.of(node2, node1, union),
                        List.of(new PipelineDraft.Edge("e1", "n2", "u1"), new PipelineDraft.Edge("e2", "n1", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1), Map.of("n2", Map.of("preImage", false))),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test");
        assertThat(compiler.compile(clearedN1, storedSuffixed).sourceBindings())
                .containsExactly(n2Alias, "crm");
    }

    @Test
    void selfReferencingTransformFromKeepsOwnGeneratedAliasStableAcrossRecompileAndReorder() {
        String n1Alias = expectedAlias("crm_orders", "n1");
        var n1 = new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of());
        var n2 = new PipelineDraft.Node("n2", "source", "crm", "items", Map.of(), Map.of());
        var filter = new PipelineDraft.Node("f1", "filter", null, null,
                Map.of("from", n1Alias + ".orders", "expr", "id > 0"), Map.of());
        var union = new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of());
        var edges = List.of(
                new PipelineDraft.Edge("e1", "n1", "f1"),
                new PipelineDraft.Edge("e2", "f1", "u1"),
                new PipelineDraft.Edge("e3", "n2", "u1"));
        Map<String, Map<String, Object>> configs = Map.of("n1", Map.of("preImage", true));

        // Without existing published artifact.
        var draft = dagDraft(new PipelineDraft.Graph(List.of(n1, n2, filter, union), edges,
                new PipelineDraft.Viewport(0, 0, 1), configs));
        PipelineResource first = compiler.compile(draft);
        assertThat(first.sourceBindings()).containsExactly(n1Alias, "crm");
        assertThat(first.transforms().getFirst().from())
                .isEqualTo(FromClause.list(FromRef.literal(n1Alias + ".orders")));

        // With existing published artifact supplied.
        PipelineResource second = compiler.compile(draft, first);
        assertThat(second.sourceBindings()).containsExactly(n1Alias, "crm");
        assertThat(second.transforms().getFirst().from())
                .isEqualTo(FromClause.list(FromRef.literal(n1Alias + ".orders")));

        // With graph.nodes reordered so filter and sibling precede n1.
        var reordered = dagDraft(new PipelineDraft.Graph(List.of(n2, filter, n1, union), edges,
                new PipelineDraft.Viewport(0, 0, 1), configs));
        PipelineResource third = compiler.compile(reordered, first);
        assertThat(third.sourceBindings()).containsExactly("crm", n1Alias);
        assertThat(third.transforms().getFirst().from())
                .isEqualTo(FromClause.list(FromRef.literal(n1Alias + ".orders")));

        // Multi-table configured input referenced by its own alias also stays stable.
        String multiAlias = expectedAlias("crm", "m1");
        var multi = new PipelineDraft.Node("m1", "source", "crm", null,
                Map.of("tables", List.of("orders", "items")), Map.of());
        var multiFilter = new PipelineDraft.Node("mf", "filter", null, null,
                Map.of("from", multiAlias + ".orders", "expr", "id > 0"), Map.of());
        var multiDraft = dagDraft(new PipelineDraft.Graph(List.of(multi, n2, multiFilter, union),
                List.of(new PipelineDraft.Edge("e1", "m1", "mf"),
                        new PipelineDraft.Edge("e2", "mf", "u1"),
                        new PipelineDraft.Edge("e3", "n2", "u1")),
                new PipelineDraft.Viewport(0, 0, 1), Map.of("m1", Map.of("preImage", true))));
        assertThat(compiler.compile(multiDraft).sourceBindings()).containsExactly(multiAlias, "crm");
    }

    @Test
    void sharedShortHashPrefixInsertionPreservesNodeOwnershipAndStartFrom() {
        // node075259 and node095677 share the same 8-hex SHA-256 prefix (2f836953) and node075259 sorts earlier.
        assertThat(io.tapstate.core.model.canonical.CanonicalHash.ofText("node075259").substring(0, 8))
                .isEqualTo(io.tapstate.core.model.canonical.CanonicalHash.ofText("node095677").substring(0, 8));

        String originalAlias = expectedAlias("crm_orders", "node095677");
        String insertedAlias = expectedAlias("crm_orders", "node075259");
        assertThat(insertedAlias).isNotEqualTo(originalAlias);

        var originalNode = new PipelineDraft.Node("node095677", "source", "crm", "orders", Map.of(), Map.of());
        var insertedNode = new PipelineDraft.Node("node075259", "source", "crm", "orders", Map.of(), Map.of());
        var siblingNode = new PipelineDraft.Node("sibling", "source", "crm", "items", Map.of(), Map.of());
        var union = new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of());
        var settings = new PipelineDraft.Settings(ReadMode.CDC_ONLY, "earliest", Map.of(originalAlias, "latest"));

        var initialDraft = new PipelineDraft("collision-safe", 1, 1, PipelineDraft.Mode.DAG, "collision-safe", "",
                new PipelineDraft.Graph(List.of(originalNode, siblingNode, union),
                        List.of(new PipelineDraft.Edge("e1", "node095677", "u1"),
                                new PipelineDraft.Edge("e2", "sibling", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1),
                        Map.of("node095677", Map.of("preImage", true))),
                null, null, null, null, java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", settings);
        PipelineResource published = compiler.compile(initialDraft);
        assertThat(published.sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(originalAlias, "latest"),
                        org.assertj.core.groups.Tuple.tuple("crm", null));

        // Inserting earlier-sorting node075259 with the same source, table, and nodeConfig must not steal ownership.
        var insertedDraft = new PipelineDraft("collision-safe", 1, 2, PipelineDraft.Mode.DAG, "collision-safe", "",
                new PipelineDraft.Graph(List.of(insertedNode, originalNode, siblingNode, union),
                        List.of(new PipelineDraft.Edge("e0", "node075259", "u1"),
                                new PipelineDraft.Edge("e1", "node095677", "u1"),
                                new PipelineDraft.Edge("e2", "sibling", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1),
                        Map.of("node075259", Map.of("preImage", true), "node095677", Map.of("preImage", true))),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", settings);
        assertThat(compiler.compile(insertedDraft, published).sources())
                .extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(insertedAlias, null),
                        org.assertj.core.groups.Tuple.tuple(originalAlias, "latest"),
                        org.assertj.core.groups.Tuple.tuple("crm", null));

        // Editing the original node's nodeConfig while inserting node075259 still keeps node095677's stored alias.
        var editedConfigDraft = new PipelineDraft("collision-safe", 1, 3, PipelineDraft.Mode.DAG, "collision-safe", "",
                new PipelineDraft.Graph(List.of(insertedNode, originalNode, siblingNode, union),
                        List.of(new PipelineDraft.Edge("e0", "node075259", "u1"),
                                new PipelineDraft.Edge("e1", "node095677", "u1"),
                                new PipelineDraft.Edge("e2", "sibling", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1),
                        Map.of("node075259", Map.of("preImage", true), "node095677", Map.of("preImage", false))),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", settings);
        assertThat(compiler.compile(editedConfigDraft, published).sources())
                .extracting(SourceRef::binding, SourceRef::nodeConfig, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(insertedAlias, Map.of("preImage", true), null),
                        org.assertj.core.groups.Tuple.tuple(originalAlias, Map.of("preImage", false), "latest"),
                        org.assertj.core.groups.Tuple.tuple("crm", Map.of(), null));

        // Conflicting edits that would shadow an active stored binding are rejected instead of silently renaming it.
        var shadowedStep = new PipelineDraft.Node("f1", "filter", null, null,
                Map.of("expr", "id > 0"), Map.of("stepId", originalAlias));
        var shadowedDraft = new PipelineDraft("collision-safe", 1, 4, PipelineDraft.Mode.DAG, "collision-safe", "",
                new PipelineDraft.Graph(List.of(originalNode, siblingNode, shadowedStep, union),
                        List.of(new PipelineDraft.Edge("e1", "node095677", "f1"),
                                new PipelineDraft.Edge("e2", "f1", "u1"),
                                new PipelineDraft.Edge("e3", "sibling", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1),
                        Map.of("node095677", Map.of("preImage", true))),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", settings);
        assertThatThrownBy(() -> compiler.compile(shadowedDraft, published))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stored source binding conflicts with draft identifier: " + originalAlias);

        var dottedConflict = new PipelineDraft.Node("dotted", "source", "crm", originalAlias + ".orders",
                Map.of(), Map.of());
        var dottedConflictDraft = new PipelineDraft("collision-safe", 1, 5, PipelineDraft.Mode.DAG, "collision-safe", "",
                new PipelineDraft.Graph(List.of(originalNode, dottedConflict, union),
                        List.of(new PipelineDraft.Edge("e1", "node095677", "u1"),
                                new PipelineDraft.Edge("e2", "dotted", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1),
                        Map.of("node095677", Map.of("preImage", true))),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", settings);
        assertThatThrownBy(() -> compiler.compile(dottedConflictDraft, published))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stored source binding conflicts with draft identifier: " + originalAlias);

        var explicitFromConflict = new PipelineDraft.Node("f2", "filter", null, null,
                Map.of("from", originalAlias + ".other", "expr", "id > 0"), Map.of());
        var explicitFromConflictDraft = new PipelineDraft("collision-safe", 1, 6, PipelineDraft.Mode.DAG,
                "collision-safe", "",
                new PipelineDraft.Graph(List.of(originalNode, siblingNode, explicitFromConflict, union),
                        List.of(new PipelineDraft.Edge("e1", "node095677", "u1"),
                                new PipelineDraft.Edge("e2", "sibling", "u1"),
                                new PipelineDraft.Edge("e3", "f2", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1),
                        Map.of("node095677", Map.of("preImage", true))),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", settings);
        assertThatThrownBy(() -> compiler.compile(explicitFromConflictDraft, published))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stored source binding conflicts with draft identifier: " + originalAlias);

        var explicitAliasHijack = new PipelineDraft.Node("other", "source", "crm", "items",
                Map.of(), Map.of("sourceAlias", originalAlias));
        var hijackDraft = new PipelineDraft("collision-safe", 1, 7, PipelineDraft.Mode.DAG, "collision-safe", "",
                new PipelineDraft.Graph(List.of(originalNode, explicitAliasHijack, union),
                        List.of(new PipelineDraft.Edge("e1", "node095677", "u1"),
                                new PipelineDraft.Edge("e2", "other", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1),
                        Map.of("node095677", Map.of("preImage", true))),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", settings);
        assertThatThrownBy(() -> compiler.compile(hijackDraft, published))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stored source binding conflicts with draft identifier: " + originalAlias);

        // Once nodeConfig is cleared and isolation is no longer needed, the stored alias is released cleanly.
        var clearedConflictDraft = new PipelineDraft("collision-safe", 1, 8, PipelineDraft.Mode.DAG,
                "collision-safe", "",
                new PipelineDraft.Graph(List.of(originalNode, dottedConflict, union),
                        List.of(new PipelineDraft.Edge("e1", "node095677", "u1"),
                                new PipelineDraft.Edge("e2", "dotted", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1),
                        Map.of()),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test");
        assertThat(compiler.compile(clearedConflictDraft, published).sourceBindings()).containsExactly("crm");
    }

    @Test
    void tableSelectionChangeRetainsStoredBindingAndStartFromInWizardAndDag() {
        var template = wizardDraft();
        var wizard = template.wizard();
        String originalRootAlias = expectedAlias("crm_orders", "orders");
        var wizardSettings = new PipelineDraft.Settings(ReadMode.CDC_ONLY, "earliest",
                Map.of(originalRootAlias, "latest"));
        var initialWizard = new PipelineDraft(template.pipelineId(), template.schemaVersion(), 1,
                PipelineDraft.Mode.WIZARD, template.name(), template.description(), null,
                new PipelineDraft.Wizard(wizard.root(), wizard.related(), wizard.transforms(), wizard.output(),
                        Map.of("orders", Map.of("preImage", true))),
                null, null, null, template.createdAt(), template.updatedAt(), template.updatedBy(), wizardSettings);
        PipelineResource publishedWizard = compiler.compile(initialWizard);
        assertThat(publishedWizard.sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(originalRootAlias, "latest"),
                        org.assertj.core.groups.Tuple.tuple("crm", null));

        // Changing Wizard root table from crm.orders to crm.invoices preserves the stored binding and startFrom.
        var renamedRoot = new PipelineDraft.Root("orders", "crm", "invoices", List.of("id"), List.of());
        var updatedWizard = new PipelineDraft(template.pipelineId(), template.schemaVersion(), 2,
                PipelineDraft.Mode.WIZARD, template.name(), template.description(), null,
                new PipelineDraft.Wizard(renamedRoot, wizard.related(), wizard.transforms(), wizard.output(),
                        Map.of("orders", Map.of("preImage", true))),
                "h1", 1L, "h1", template.createdAt(), template.updatedAt(), template.updatedBy(), wizardSettings);
        PipelineResource recompiledWizard = compiler.compile(updatedWizard, publishedWizard);
        assertThat(recompiledWizard.sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(originalRootAlias, "latest"),
                        org.assertj.core.groups.Tuple.tuple("crm", null));
        assertThat(compiler.compileWizardRelationModel(updatedWizard, "orders", publishedWizard).pipeline()
                .sourceBindings()).containsExactly(originalRootAlias);

        // Adding a second table to an isolated DAG source keeps its stored single-table binding and startFrom.
        String dagAlias = expectedAlias("crm_orders", "n1");
        var dagSettings = new PipelineDraft.Settings(ReadMode.CDC_ONLY, "earliest", Map.of(dagAlias, "latest"));
        var singleTableNode = new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of());
        var multiTableNode = new PipelineDraft.Node("n1", "source", "crm", null,
                Map.of("tables", List.of("orders", "invoices")), Map.of());
        var sibling = new PipelineDraft.Node("n2", "source", "crm", "items", Map.of(), Map.of());
        var union = new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of());
        var edges = List.of(new PipelineDraft.Edge("e1", "n1", "u1"), new PipelineDraft.Edge("e2", "n2", "u1"));
        var initialDag = new PipelineDraft("table-edit", 1, 1, PipelineDraft.Mode.DAG, "table-edit", "",
                new PipelineDraft.Graph(List.of(singleTableNode, sibling, union), edges,
                        new PipelineDraft.Viewport(0, 0, 1), Map.of("n1", Map.of("preImage", true))),
                null, null, null, null, java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", dagSettings);
        PipelineResource publishedDag = compiler.compile(initialDag);

        var multiTableDag = new PipelineDraft("table-edit", 1, 2, PipelineDraft.Mode.DAG, "table-edit", "",
                new PipelineDraft.Graph(List.of(multiTableNode, sibling, union), edges,
                        new PipelineDraft.Viewport(0, 0, 1), Map.of("n1", Map.of("preImage", true))),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", dagSettings);
        assertThat(compiler.compile(multiTableDag, publishedDag).sources())
                .extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(dagAlias, "latest"),
                        org.assertj.core.groups.Tuple.tuple("crm", null));
    }

    @Test
    void recompilePreservesSuffixedAliasWhenAnotherNodeOwnsExplicitBaseAlias() {
        String n2Base = expectedAlias("crm_orders", "n2");
        var explicitOwner = new PipelineDraft.Node("n1", "source", "crm", "orders",
                Map.of(), Map.of("sourceAlias", n2Base));
        var autoNode = new PipelineDraft.Node("n2", "source", "crm", "orders", Map.of(), Map.of());
        var union = new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of());
        var edges = List.of(new PipelineDraft.Edge("e1", "n1", "u1"), new PipelineDraft.Edge("e2", "n2", "u1"));
        Map<String, Map<String, Object>> sameConfig = Map.of(
                "n1", Map.of("preImage", true), "n2", Map.of("preImage", true));

        var draft = new PipelineDraft("explicit-collision", 1, 1, PipelineDraft.Mode.DAG,
                "explicit-collision", "",
                new PipelineDraft.Graph(List.of(explicitOwner, autoNode, union), edges,
                        new PipelineDraft.Viewport(0, 0, 1), sameConfig),
                null, null, null, null, java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test",
                new PipelineDraft.Settings(ReadMode.CDC_ONLY, "earliest", Map.of(n2Base + "_2", "latest")));
        PipelineResource first = compiler.compile(draft);
        assertThat(first.sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(n2Base, null),
                        org.assertj.core.groups.Tuple.tuple(n2Base + "_2", "latest"));

        // Recompiling the unchanged draft must keep [X, X_2] and preserve sourceStartFrom[X_2] = latest.
        assertThat(compiler.compile(draft, first).sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(n2Base, null),
                        org.assertj.core.groups.Tuple.tuple(n2Base + "_2", "latest"));

        // Editing n2's nodeConfig while n1 keeps explicit X also preserves n2's free X_2 binding.
        var editedConfig = dagDraft(new PipelineDraft.Graph(List.of(explicitOwner, autoNode, union), edges,
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("n1", Map.of("preImage", true), "n2", Map.of("preImage", false))));
        assertThat(compiler.compile(editedConfig, first).sourceBindings()).containsExactly(n2Base, n2Base + "_2");

        // Changing n1's explicit alias from X to Y leaves both X and X_2 indistinguishable for n2 -> reject ambiguity.
        var renamedExplicitOwner = new PipelineDraft.Node("n1", "source", "crm", "orders",
                Map.of(), Map.of("sourceAlias", "custom_explicit_alias"));
        var ambiguousRename = new PipelineDraft("explicit-collision", 1, 2, PipelineDraft.Mode.DAG,
                "explicit-collision", "",
                new PipelineDraft.Graph(List.of(renamedExplicitOwner, autoNode, union), edges,
                        new PipelineDraft.Viewport(0, 0, 1), sameConfig),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test",
                new PipelineDraft.Settings(ReadMode.CDC_ONLY, "earliest", Map.of(n2Base + "_2", "latest")));
        assertThatThrownBy(() -> compiler.compile(ambiguousRename, first))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ambiguous stored source binding for node n2:");

        // Edited config cannot prove ownership when renaming n1 frees X alongside n2's legacy binding L.
        String legacyN2 = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("n2");
        var legacyAndReadableArtifact = new PipelineResource("explicit-collision", null, List.of(
                SourceRef.of("crm", true, Map.of("preImage", true), n2Base),
                SourceRef.of("crm", true, Map.of("preImage", false), legacyN2, "latest")),
                List.of(), null, null, null, Map.of());
        var legacySettings = new PipelineDraft.Settings(ReadMode.CDC_ONLY, "earliest", Map.of(legacyN2, "latest"));
        // Keeping n1 on explicit X preserves n2's legacy L even if n2 edits its config to match n1.
        var keptExplicitWithEditedConfig = new PipelineDraft("explicit-collision", 1, 2, PipelineDraft.Mode.DAG,
                "explicit-collision", "",
                new PipelineDraft.Graph(List.of(explicitOwner, autoNode, union), edges,
                        new PipelineDraft.Viewport(0, 0, 1), sameConfig),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", legacySettings);
        assertThat(compiler.compile(keptExplicitWithEditedConfig, legacyAndReadableArtifact).sources())
                .extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(n2Base, null),
                        org.assertj.core.groups.Tuple.tuple(legacyN2, "latest"));
        // Renaming n1 to Y while changing n2's config to match n1's old config must reject as ambiguous.
        var renamedWithEditedConfig = new PipelineDraft("explicit-collision", 1, 2, PipelineDraft.Mode.DAG,
                "explicit-collision", "",
                new PipelineDraft.Graph(List.of(renamedExplicitOwner, autoNode, union), edges,
                        new PipelineDraft.Viewport(0, 0, 1), sameConfig),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", legacySettings);
        assertThatThrownBy(() -> compiler.compile(renamedWithEditedConfig, legacyAndReadableArtifact))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ambiguous stored source binding for node n2:");

        // Cross-format ambiguity: n1 explicitly owns legacy L while n2 owns readable R.
        var explicitLegacyOwner = new PipelineDraft.Node("n1", "source", "crm", "orders",
                Map.of(), Map.of("sourceAlias", legacyN2));
        var readableSettings = new PipelineDraft.Settings(ReadMode.CDC_ONLY, "earliest", Map.of(n2Base, "latest"));
        var crossFormatDraft = new PipelineDraft("explicit-collision", 1, 1, PipelineDraft.Mode.DAG,
                "explicit-collision", "",
                new PipelineDraft.Graph(List.of(explicitLegacyOwner, autoNode, union), edges,
                        new PipelineDraft.Viewport(0, 0, 1), sameConfig),
                null, null, null, null, java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", readableSettings);
        PipelineResource crossFormatPublished = compiler.compile(crossFormatDraft);
        assertThat(crossFormatPublished.sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(legacyN2, null),
                        org.assertj.core.groups.Tuple.tuple(n2Base, "latest"));
        // Keeping n1 on L preserves R for n2.
        assertThat(compiler.compile(crossFormatDraft, crossFormatPublished).sources())
                .extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(legacyN2, null),
                        org.assertj.core.groups.Tuple.tuple(n2Base, "latest"));
        // Renaming n1 from L to Y frees L alongside R -> reject cross-format ambiguity instead of switching n2 to L.
        var crossFormatRenamed = new PipelineDraft("explicit-collision", 1, 2, PipelineDraft.Mode.DAG,
                "explicit-collision", "",
                new PipelineDraft.Graph(List.of(renamedExplicitOwner, autoNode, union), edges,
                        new PipelineDraft.Viewport(0, 0, 1), sameConfig),
                null, "h1", 1L, "h1", java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", readableSettings);
        assertThatThrownBy(() -> compiler.compile(crossFormatRenamed, crossFormatPublished))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ambiguous stored source binding for node n2:");

        // If a new step shadows n2's only free stored binding X_2, the edit is still rejected.
        var shadowSecond = new PipelineDraft.Node("f1", "filter", null, null,
                Map.of("expr", "id > 0"), Map.of("stepId", n2Base + "_2"));
        var blocked = dagDraft(new PipelineDraft.Graph(List.of(explicitOwner, autoNode, shadowSecond, union),
                List.of(new PipelineDraft.Edge("e1", "n1", "u1"),
                        new PipelineDraft.Edge("e2", "n2", "f1"),
                        new PipelineDraft.Edge("e3", "f1", "u1")),
                new PipelineDraft.Viewport(0, 0, 1), sameConfig));
        assertThatThrownBy(() -> compiler.compile(blocked, first))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stored source binding conflicts with draft identifier:");
    }

    @Test
    void firstPublicationPreservesLegacySourceStartFromBindingsWithoutDroppingOverrides() {
        String legacyN1 = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("n1");
        String readableN2 = expectedAlias("crm_items", "n2");
        var n1 = new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of());
        var n2 = new PipelineDraft.Node("n2", "source", "crm", "items", Map.of(), Map.of());
        var union = new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of());
        var settings = new PipelineDraft.Settings(ReadMode.CDC_ONLY, "earliest", Map.of(legacyN1, "latest"));
        var unpublishedDag = new PipelineDraft("legacy-first-pub", 1, 1, PipelineDraft.Mode.DAG,
                "legacy-first-pub", "",
                new PipelineDraft.Graph(List.of(n1, n2, union),
                        List.of(new PipelineDraft.Edge("e1", "n1", "u1"), new PipelineDraft.Edge("e2", "n2", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1),
                        Map.of("n1", Map.of("preImage", true), "n2", Map.of("preImage", false))),
                null, null, null, null, java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", settings);

        PipelineResource compiled = compiler.compile(unpublishedDag);
        assertThat(compiled.sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(legacyN1, "latest"),
                        org.assertj.core.groups.Tuple.tuple(readableN2, null));

        // Conflicting step ID with a legacy sourceStartFrom binding is rejected instead of silently dropping it.
        var conflictingStep = new PipelineDraft.Node("f1", "filter", null, null,
                Map.of("expr", "id > 0"), Map.of("stepId", legacyN1));
        var conflictingDraft = new PipelineDraft("legacy-first-pub", 1, 1, PipelineDraft.Mode.DAG,
                "legacy-first-pub", "",
                new PipelineDraft.Graph(List.of(n1, n2, conflictingStep, union),
                        List.of(new PipelineDraft.Edge("e1", "n1", "f1"),
                                new PipelineDraft.Edge("e2", "f1", "u1"),
                                new PipelineDraft.Edge("e3", "n2", "u1")),
                        new PipelineDraft.Viewport(0, 0, 1),
                        Map.of("n1", Map.of("preImage", true), "n2", Map.of("preImage", false))),
                null, null, null, null, java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test", settings);
        assertThatThrownBy(() -> compiler.compile(conflictingDraft))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stored source binding conflicts with draft identifier: " + legacyN1);

        // In SNAPSHOT_ONLY mode, inactive sourceStartFrom keys are ignored and do not reserve or conflict.
        var snapshotOnlySettings = new PipelineDraft.Settings(ReadMode.SNAPSHOT_ONLY, "earliest",
                Map.of(legacyN1, "latest"));
        var snapshotOnlyDraft = new PipelineDraft("legacy-first-pub", 1, 1, PipelineDraft.Mode.DAG,
                "legacy-first-pub", "", conflictingDraft.graph(),
                null, null, null, null, java.time.Instant.EPOCH, java.time.Instant.EPOCH, "test",
                snapshotOnlySettings);
        assertThat(compiler.compile(snapshotOnlyDraft).sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(expectedAlias("crm_orders", "n1"), null),
                        org.assertj.core.groups.Tuple.tuple(readableN2, null));

        // Wizard first publication and relation-model compilation agree on legacy sourceStartFrom bindings.
        var template = wizardDraft();
        var wizard = template.wizard();
        String legacyOrders = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("orders");
        var wizardSettings = new PipelineDraft.Settings(ReadMode.CDC_ONLY, "earliest",
                Map.of(legacyOrders, "2026-12-14T10:00:00Z"));
        var unpublishedWizard = new PipelineDraft(template.pipelineId(), template.schemaVersion(), 1,
                PipelineDraft.Mode.WIZARD, template.name(), template.description(), null,
                new PipelineDraft.Wizard(wizard.root(), wizard.related(), wizard.transforms(), wizard.output(),
                        Map.of("orders", Map.of("preImage", true), "policy", Map.of("preImage", false))),
                null, null, null, template.createdAt(), template.updatedAt(), template.updatedBy(), wizardSettings);
        assertThat(compiler.compile(unpublishedWizard).sources()).extracting(SourceRef::binding, SourceRef::startFrom)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(legacyOrders, "2026-12-14T10:00:00Z"),
                        org.assertj.core.groups.Tuple.tuple(expectedAlias("crm_policies", "policy"), null),
                        org.assertj.core.groups.Tuple.tuple("crm", null));
        assertThat(compiler.compileWizardRelationModel(unpublishedWizard, "orders").pipeline().sourceBindings())
                .containsExactly(legacyOrders);
    }

    @Test
    void regexTableSelectionsDoNotReservePatternTextWhileLiteralSelectorsStillDo() {
        String n1Alias = expectedAlias("crm_orders", "n1");
        var n1 = new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of());
        var sibling = new PipelineDraft.Node("n2", "source", "crm", "items", Map.of(), Map.of());
        var union = new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of());
        PipelineResource published = compiler.compile(dagDraft(new PipelineDraft.Graph(
                List.of(n1, sibling, union),
                List.of(new PipelineDraft.Edge("e1", "n1", "u1"), new PipelineDraft.Edge("e2", "n2", "u1")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("n1", Map.of("preImage", true)))));

        // Entry-level tableKind=regex (even with stale node.table) and node-level tableKind=regex do not reserve n1Alias.
        var entryRegex = new PipelineDraft.Node("r1", "source", "crm", n1Alias + ".orders",
                Map.of("tables", List.of(Map.of("table", n1Alias + ".orders", "tableKind", "regex"))), Map.of());
        var nodeRegex = new PipelineDraft.Node("r2", "source", "crm", n1Alias + ".events",
                Map.of("tableKind", "regex"), Map.of());
        var slashRegex = new PipelineDraft.Node("r3", "source", "crm", null,
                Map.of("tables", List.of("/" + n1Alias + ".audit/")), Map.of());
        var regexDraft = dagDraft(new PipelineDraft.Graph(
                List.of(n1, entryRegex, nodeRegex, slashRegex, union),
                List.of(new PipelineDraft.Edge("e1", "n1", "u1"),
                        new PipelineDraft.Edge("e2", "r1", "u1"),
                        new PipelineDraft.Edge("e3", "r2", "u1"),
                        new PipelineDraft.Edge("e4", "r3", "u1")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("n1", Map.of("preImage", true))));
        assertThat(compiler.compile(regexDraft, published).sourceBindings()).containsExactly(n1Alias, "crm");

        // Literal table object without tableKind=regex still reserves n1Alias and rejects against active stored binding.
        var literalEntry = new PipelineDraft.Node("l1", "source", "crm", null,
                Map.of("tables", List.of(Map.of("table", n1Alias + ".orders"))), Map.of());
        var literalDraft = dagDraft(new PipelineDraft.Graph(
                List.of(n1, literalEntry, union),
                List.of(new PipelineDraft.Edge("e1", "n1", "u1"), new PipelineDraft.Edge("e2", "l1", "u1")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("n1", Map.of("preImage", true))));
        assertThatThrownBy(() -> compiler.compile(literalDraft, published))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stored source binding conflicts with draft identifier: " + n1Alias);
        // Without an existing artifact, a brand-new allocation still suffixes around the literal selector.
        assertThat(compiler.compile(literalDraft).sourceBindings()).containsExactly(n1Alias + "_2", "crm");
    }

    @Test
    void regexInputAllowsQualifiedExplicitFromMatchingItsOwnPattern() {
        String legacyN1 = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("n1");
        var existingLegacy = new PipelineResource("p1", null, List.of(
                SourceRef.of("crm", true, Map.of("preImage", true), legacyN1),
                SourceRef.bare("crm")), List.of(), null, null, null, Map.of());

        var slashRegexSource = new PipelineDraft.Node("n1", "source", "crm", "/orders/", Map.of(), Map.of());
        var sibling = new PipelineDraft.Node("n2", "source", "crm", "items", Map.of(), Map.of());
        var matchingFilter = new PipelineDraft.Node("f1", "filter", null, null,
                Map.of("from", legacyN1 + ".orders", "expr", "id > 0"), Map.of());
        var union = new PipelineDraft.Node("u1", "union", null, null, Map.of(), Map.of());
        var edges = List.of(
                new PipelineDraft.Edge("e1", "n1", "f1"),
                new PipelineDraft.Edge("e2", "f1", "u1"),
                new PipelineDraft.Edge("e3", "n2", "u1"));
        Map<String, Map<String, Object>> configs = Map.of("n1", Map.of("preImage", true));

        var slashDraft = dagDraft(new PipelineDraft.Graph(List.of(slashRegexSource, sibling, matchingFilter, union),
                edges, new PipelineDraft.Viewport(0, 0, 1), configs));
        assertThat(compiler.compile(slashDraft, existingLegacy).sourceBindings()).containsExactly(legacyN1, "crm");

        // Entry-level and node-level tableKind=regex also allow qualified from: matching their own pattern.
        var entryRegexSource = new PipelineDraft.Node("n1", "source", "crm", null,
                Map.of("tables", List.of(Map.of("table", "^orders_.*$", "tableKind", "regex"))), Map.of());
        var entryFilter = new PipelineDraft.Node("f1", "filter", null, null,
                Map.of("from", legacyN1 + ".orders_2026", "expr", "id > 0"), Map.of());
        var entryDraft = dagDraft(new PipelineDraft.Graph(List.of(entryRegexSource, sibling, entryFilter, union),
                edges, new PipelineDraft.Viewport(0, 0, 1), configs));
        assertThat(compiler.compile(entryDraft, existingLegacy).sourceBindings()).containsExactly(legacyN1, "crm");

        var nodeRegexSource = new PipelineDraft.Node("n1", "source", "crm", "orders|invoices",
                Map.of("tableKind", "regex"), Map.of());
        var nodeFilter = new PipelineDraft.Node("f1", "filter", null, null,
                Map.of("from", legacyN1 + ".invoices", "expr", "id > 0"), Map.of());
        var nodeDraft = dagDraft(new PipelineDraft.Graph(List.of(nodeRegexSource, sibling, nodeFilter, union),
                edges, new PipelineDraft.Viewport(0, 0, 1), configs));
        assertThat(compiler.compile(nodeDraft, existingLegacy).sourceBindings()).containsExactly(legacyN1, "crm");

        // Qualified from: for a table NOT matched by the regex still conflicts and is rejected.
        var unmatchedFilter = new PipelineDraft.Node("f1", "filter", null, null,
                Map.of("from", legacyN1 + ".customers", "expr", "id > 0"), Map.of());
        var unmatchedDraft = dagDraft(new PipelineDraft.Graph(
                List.of(slashRegexSource, sibling, unmatchedFilter, union), edges,
                new PipelineDraft.Viewport(0, 0, 1), configs));
        assertThatThrownBy(() -> compiler.compile(unmatchedDraft, existingLegacy))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stored source binding conflicts with draft identifier: " + legacyN1);

        // Another input's literal dotted selector still blocks and rejects the stored binding.
        var conflictingSibling = new PipelineDraft.Node("n2", "source", "crm", legacyN1 + ".orders",
                Map.of(), Map.of());
        var literalConflictDraft = dagDraft(new PipelineDraft.Graph(
                List.of(slashRegexSource, conflictingSibling, matchingFilter, union), edges,
                new PipelineDraft.Viewport(0, 0, 1), configs));
        assertThatThrownBy(() -> compiler.compile(literalConflictDraft, existingLegacy))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stored source binding conflicts with draft identifier: " + legacyN1);
    }

    private static String expectedAlias(String stem, String nodeId) {
        return stem + "_" + shortHashOf(nodeId);
    }

    private static String shortHashOf(String nodeId) {
        return io.tapstate.core.model.canonical.CanonicalHash.ofText(nodeId).substring(0, 32);
    }

    private static PipelineDraft.Related withPreTransforms(PipelineDraft.Related related,
            List<PipelineDraft.Transform> transforms) {
        return new PipelineDraft.Related(related.id(), related.parentId(), related.sourceId(), related.table(),
                related.relation(), transforms);
    }

    private void assertCompileFails(PipelineDraft draft, String message) {
        assertThatThrownBy(() -> compiler.compile(draft))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(message);
    }

    private static PipelineDraft withWizard(PipelineDraft template, PipelineDraft.Root root,
            List<PipelineDraft.Related> related, List<PipelineDraft.Transform> transforms,
            PipelineDraft.Output output) {
        return new PipelineDraft(template.pipelineId(), template.schemaVersion(), template.revision(),
                PipelineDraft.Mode.WIZARD, template.name(), template.description(), null,
                new PipelineDraft.Wizard(root, related, transforms, output),
                template.baseArtifactHash(), template.publishedDraftRevision(), template.publishedArtifactHash(),
                template.createdAt(), template.updatedAt(), template.updatedBy());
    }

    private static PipelineDraft.Related related(String id, String parentId, PipelineDraft.Shape shape,
            String path, List<String> keys, List<PipelineDraft.FieldPair> conditions) {
        return new PipelineDraft.Related(id, parentId, "crm", "child_table",
                new PipelineDraft.Relation(conditions, shape, path, keys,
                        shape == PipelineDraft.Shape.ARRAY ? List.of("id") : List.of()), List.of());
    }

    private static PipelineDraft dagDraft(PipelineDraft.Graph graph) {
        return new PipelineDraft("p1", 1, 1, PipelineDraft.Mode.DAG, "p1", "", graph, null,
                null, null, null, java.time.Instant.parse("2026-09-21T00:00:00Z"),
                java.time.Instant.parse("2026-09-21T00:00:00Z"), "test");
    }

    private static PipelineDraft wizardDraft() {
        PipelineDraft.Transform branchMap = new PipelineDraft.Transform(
                "rename-policy", "map", Map.of("policy_id", "$id"));
        PipelineDraft.Transform postFilter = new PipelineDraft.Transform(
                "only-active", "filter", Map.of("expr", "active == true"));
        PipelineDraft.Related policy = new PipelineDraft.Related(
                "policy", "orders", "crm", "policies",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("order_id", "id")),
                        PipelineDraft.Shape.OBJECT, "policy", List.of()), List.of(branchMap));
        PipelineDraft.Related claim = new PipelineDraft.Related(
                "claim", "policy", "crm", "claims",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("policy_id", "id")),
                        PipelineDraft.Shape.ARRAY, "claims", List.of("claim_id")), List.of());
        PipelineDraft.Wizard wizard = new PipelineDraft.Wizard(
                new PipelineDraft.Root("orders", "crm", "orders", List.of("id"), List.of()),
                List.of(policy, claim), List.of(postFilter),
                new PipelineDraft.Output("atlas", Map.of("sourceId", "atlas", "table", "customer_orders")));
        return new PipelineDraft("customer-orders", 1, 1, PipelineDraft.Mode.WIZARD,
                "Customer orders", "", null, wizard, null, null, null,
                java.time.Instant.parse("2026-09-21T00:00:00Z"),
                java.time.Instant.parse("2026-09-21T00:00:00Z"), "test");
    }
}
