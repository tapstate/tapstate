package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.StorePort;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DraftModelPlannerTest {

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"filter,join,true", "filter,join,false", "source,join,true", "source,join,false",
            "filter,nest,true", "filter,nest,false", "source,nest,true", "source,nest,false",
            "structure,join,true", "structure,join,false", "structure,nest,true", "structure,nest,false",
            "structure,nest-filter,true", "structure,nest-filter,false"})
    void malformedUnrelatedFilterDoesNotBlockSavedOrCandidateJoinModels(String failureKind, String assemblyKind, boolean qualified) {
        var store = new InMemoryStorePort();
        seed(store, "mysql", "orders", "customers");
        seed(store, "scratch", "events");
        String fact = qualified ? "mysql.orders" : "orders";
        String dimension = qualified ? "mysql.customers" : "customers";
        var body = assemblyKind.equals("join") ? Map.<String, Object>of("from", Map.of("o", fact, "c", dimension),
                "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id")
                : Map.<String, Object>of("from", Map.of("o", assemblyKind.equals("nest-filter") ? "kept" : fact), "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of()));
        var nodes = new java.util.ArrayList<>(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("scratch", "source", "scratch", failureKind.equals("source") ? "/[private-/" : failureKind.equals("structure") ? "orders" : "events",
                        failureKind.equals("structure") ? Map.of("tables", List.of(Map.of())) : Map.of(), Map.of()),
                new PipelineDraft.Node("joined", assemblyKind.equals("nest-filter") ? "nest" : assemblyKind, null, null, body, Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_orders", Map.of("rename", Map.of("prefix", "live_")), Map.of()),
                failureKind.equals("filter")
                        ? new PipelineDraft.Node("broken", "filter", null, null, Map.of("from", "/[private-/", "expr", "after.id > 0"), Map.of())
                        : new PipelineDraft.Node("broken", "target", "mongo", "bad_events", Map.of("rename", Map.of("prefix", "bad_")), Map.of())));
        var edges = new java.util.ArrayList<>(List.of(new PipelineDraft.Edge("s-j", "source", "joined"),
                new PipelineDraft.Edge("j-t", "joined", "target"), new PipelineDraft.Edge("s-b", "scratch", "broken")));
        if (assemblyKind.equals("nest-filter")) {
            nodes.add(new PipelineDraft.Node("kept", "filter", null, null, Map.of("from", fact, "expr", "after.id > 0"), Map.of()));
            edges.add(new PipelineDraft.Edge("s-k", "source", "kept"));
            edges.add(new PipelineDraft.Edge("k-j", "kept", "joined"));
        }
        var graph = new PipelineDraft.Graph(nodes, edges, new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("isolated_join", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null,
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        var planner = new DraftModelPlanner(store);
        var models = new MemoryDraftModelStore();
        var service = new io.tapstate.control.core.DraftNodeModels(() -> models, planner::plan);
        new io.tapstate.control.core.DraftModelRefresh(models, current -> planner.plan(current, null), java.time.Clock.systemUTC()).refresh(draft);
        for (boolean candidate : List.of(false, true)) {
            var answer = candidate ? service.candidate(draft, Set.of("target", "broken"), "candidate", null)
                    : service.saved(draft, Set.of("target", "broken"), null, null);
            assertThat(answer.outputs()).filteredOn(item -> item.nodeId().equals("target")).singleElement().satisfies(item -> {
                assertThat(item.phase()).isEqualTo(io.tapstate.spi.store.DraftModelStore.Phase.READY);
                assertThat(item.diagnostic()).isNull();
                assertThat(item.table()).isEqualTo("live_orders");
                assertThat(item.model()).isNotNull();
                assertThat(item.model().toString()).contains("id");
            });
            assertThat(answer.outputs()).filteredOn(item -> item.nodeId().equals("broken")).singleElement().satisfies(item -> {
                assertThat(item.phase()).isEqualTo(io.tapstate.spi.store.DraftModelStore.Phase.BLOCKED);
                assertThat(item.diagnostic()).isEqualTo(failureKind.equals("structure") ? "incomplete-draft-node"
                        : io.tapstate.control.core.ControlError.MALFORMED_REQUEST.code());
                assertThat(item.model()).isNull();
                assertThat(item.toString()).doesNotContain("private-", "Unclosed");
            });
        }
        if (failureKind.equals("structure")) {
            assertThatThrownBy(() -> new io.tapstate.control.core.PipelineDraftCompiler().compileGraphModelBranch(draft, "broken"))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("source tables require a non-blank table")
                    .hasMessageNotContaining("private-");
            return;
        }
        assertThatThrownBy(() -> new io.tapstate.control.core.PipelineDraftCompiler().compileGraphModelBranch(draft, "broken"))
                .isInstanceOfSatisfying(TapstateException.class, refusal -> {
                    assertThat(refusal.code()).isEqualTo(io.tapstate.control.core.ControlError.MALFORMED_REQUEST);
                    assertThat(refusal.args()).containsEntry("reason", (failureKind.equals("filter") ? "transforms.from" : "source.tables") + " contains an invalid regex");
                    assertThat(refusal.getCause()).isInstanceOf(java.util.regex.PatternSyntaxException.class);
                    assertThat(refusal.getMessage()).doesNotContain("private-", "Unclosed");
                });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void physicalOverrideShadowsOnlyItsOwnQualifiedReservation(boolean shadowed) {
        var store = new InMemoryStorePort(); seed(store, "src", "orders");
        store.artifacts().save(new SourceResource("other", null, "mysql", Map.of("host", "test"), SourceMode.CDC, List.of(TableRef.regex(".*")), null, null));
        var mappings = new java.util.ArrayList<Map<String,String>>();
        mappings.add(Map.of("sourceTable", "src.orders", "targetTable", "archive"));
        if (shadowed) mappings.add(Map.of("sourceTable", "orders", "targetTable", "custom_lines"));
        var graph = new PipelineDraft.Graph(List.of(new PipelineDraft.Node("s", "source", "src", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("o", "source", "other", "/.*orders/", Map.of(), Map.of()),
                new PipelineDraft.Node("v", "view", null, null, Map.of("primaryKey", "id"), Map.of()),
                new PipelineDraft.Node("t", "target", "mongo", "custom_lines", Map.of("rename", Map.of("prefix", "live_"), "tableMappings", mappings), Map.of())),
                List.of(new PipelineDraft.Edge("o-v", "o", "v"), new PipelineDraft.Edge("s-t", "s", "t")), new PipelineDraft.Viewport(0, 0, 1));
        for (long revision : List.of(1L, 2L)) {
            var draft = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
            assertThat(new DraftModelPlanner(store).plan(draft, Set.of("t"))).singleElement().satisfies(plan -> {
                if (shadowed) { assertThat(plan.diagnostic()).isNull(); assertThat(plan.output().table()).isEqualTo("custom_lines"); }
                else { assertThat(plan.diagnostic()).isEqualTo(ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED.code()); assertThat(plan.deriveJson()).isNull(); }
            });
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"order_history", "orders"})
    void legacyJoinTargetKeepsOneModelForEitherDiscovery(String discovered) {
        var store = new InMemoryStorePort();
        seed(store, "left", discovered);
        seed(store, "right", "orders", "customers");
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("left-node", "source", "left", "/ord.*/", Map.of(), Map.of()),
                new PipelineDraft.Node("right-node", "source", "right", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("joined", "join", null, null, Map.of("from", Map.of("o", "right.orders", "c", "right.customers"),
                        "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "legacy_summary", Map.of(), Map.of()),
                new PipelineDraft.Node("separate", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                List.of(new PipelineDraft.Edge("l-v", "left-node", "separate"), new PipelineDraft.Edge("r-j", "right-node", "joined"),
                        new PipelineDraft.Edge("j-t", "joined", "target")), new PipelineDraft.Viewport(0, 0, 1));
        for (long revision : List.of(1L, 2L)) {
            var draft = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    Instant.EPOCH, Instant.EPOCH, "author");
            var compiled = new io.tapstate.control.core.PipelineDraftCompiler().compile(draft);
            var serve = (io.tapstate.core.model.ServeBlock.Inline) compiled.serve();
            var writer = new io.tapstate.core.model.PipelineResource(compiled.id(), compiled.metadata(), compiled.sources(),
                    compiled.transforms(), null, serve, null, null);
            assertThat(new StoreBackedDagSource(store).writeTargets(writer))
                    .extracting(io.tapstate.control.core.PipelineWriteTargets.WriteTarget::table).containsExactly("legacy_summary");
            assertThat(new DraftModelPlanner(store).plan(draft, Set.of("target"))).singleElement().satisfies(plan -> {
                assertThat(plan.diagnostic()).isNull();
                assertThat(plan.output().table()).isEqualTo("legacy_summary");
                assertThat(plan.deriveJson().get()).contains("\"id\"");
            });
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"joined", "target"})
    void invalidJoinSqlKeepsItsRegisteredDiagnosticAndParserCause(String node) {
        var store = new InMemoryStorePort();
        seed(store, "mysql", "orders", "customers");
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("joined", "join", null, null, Map.of("from", Map.of("o", "mysql.orders", "c", "mysql.customers"),
                        "engine", "builtin", "sql", "SELECT private_value FROM"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "out", Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("s-j", "source", "joined"), new PipelineDraft.Edge("j-t", "joined", "target")), new PipelineDraft.Viewport(0, 0, 1));
        for (long revision : List.of(1L, 2L)) {
            var draft = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    Instant.EPOCH, Instant.EPOCH, "author");
            assertThat(new DraftModelPlanner(store).plan(draft, Set.of(node))).singleElement().satisfies(plan -> {
                assertThat(plan.diagnostic()).isEqualTo(ActuationError.JOIN_SQL_INVALID.code());
                assertThat(plan.deriveJson()).isNull();
            });
            var branch = new io.tapstate.control.core.PipelineDraftCompiler().compileGraphModelBranch(draft, node);
            var pipeline = branch.pipeline();
            var writer = new io.tapstate.core.model.PipelineResource(pipeline.id(), pipeline.metadata(), pipeline.sources(),
                    pipeline.transforms(), null, new io.tapstate.core.model.ServeBlock.Inline(null,
                            io.tapstate.core.model.FromClause.list(io.tapstate.core.model.FromRef.literal("joined")),
                            List.of(new io.tapstate.core.model.SyncElement("sink", "mongo", null, null, null)), null, null), null, null);
            assertThatThrownBy(() -> new StoreBackedDagSource(store).writeTargets(writer))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(ActuationError.JOIN_SQL_INVALID);
                assertThat(failure.getCause()).isInstanceOf(io.tapstate.core.sql.SqlFrontEndException.class);
                assertThat(failure.args()).containsEntry("step", "joined");
            });
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"orders", "mysql.orders"})
    void retainedFilterModelsIgnoreAnUnfinishedDisconnectedSource(String from) {
        var store = new InMemoryStorePort();
        seed(store, "mysql", "orders");
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("unfinished", "source", "pending", null, Map.of(), Map.of()),
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("kept", "filter", null, null, Map.of("from", from, "expr", "after.id > 0"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_orders",
                        Map.of("rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of("live_orders", List.of("id"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"))))),
                List.of(new PipelineDraft.Edge("s-f", "source", "kept"), new PipelineDraft.Edge("f-t", "kept", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        for (long revision : List.of(1L, 2L)) {
            var draft = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    Instant.EPOCH, Instant.EPOCH, "author");
            assertThat(new DraftModelPlanner(store).plan(draft, Set.of("target"))).singleElement().satisfies(plan -> {
                assertThat(plan.diagnostic()).isNull();
                assertThat(plan.output().table()).isEqualTo("live_orders");
                assertThat(plan.deriveJson().get()).contains("\"id\"");
            });
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"direct", "filter", "map", "aliased"})
    void selectedJoinModelsKeepQualificationFromAnUnexecutedSeparateView(String route) {
        var store = new InMemoryStorePort();
        seed(store, "left", "orders");
        seed(store, "right", "orders", "customers");
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("left-node", "source", "left", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("right-node", "source", "right", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("joined", "join", null, null, Map.of("from", Map.of("o", "right.orders", "c", "right.customers"),
                        "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "summary", Map.of(
                        "rename", Map.of("replace", Map.of("from", "right.orders", "to", "summary")),
                        "matchFieldsByTable", Map.of("summary", List.of("id"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "right.orders", "targetTable", "summary")))),
                new PipelineDraft.Node("separate", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                List.of(new PipelineDraft.Edge("l-v", "left-node", "separate"), new PipelineDraft.Edge("r-j", "right-node", "joined"),
                        new PipelineDraft.Edge("j-t", "joined", "target")), new PipelineDraft.Viewport(0, 0, 1));
        if (!route.equals("direct")) {
            var nodes = new java.util.ArrayList<>(graph.nodes());
            if (route.equals("aliased")) {
                seed(store, "crm", "orders", "customers");
                nodes.set(0, new PipelineDraft.Node("left-node", "source", "crm", "orders", Map.of(), Map.of("sourceAlias", "left")));
                nodes.set(1, new PipelineDraft.Node("right-node", "source", "crm", "orders",
                        Map.of("tables", List.of("orders", "customers")), Map.of("sourceAlias", "right")));
            }
            nodes.add(new PipelineDraft.Node("separate-step", route.equals("aliased") ? "filter" : route, null, null,
                    route.equals("filter") ? Map.of("expr", "after.id > 0")
                            : route.equals("aliased") ? Map.of("from", "crm.orders", "expr", "after.id > 0")
                                    : Map.of("fields", Map.of("id", "$id")), Map.of()));
            graph = new PipelineDraft.Graph(nodes, List.of(new PipelineDraft.Edge("l-f", "left-node", "separate-step"),
                    new PipelineDraft.Edge("f-v", "separate-step", "separate"),
                    new PipelineDraft.Edge("r-j", "right-node", "joined"), new PipelineDraft.Edge("j-t", "joined", "target")),
                    new PipelineDraft.Viewport(0, 0, 1));
        }
        var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                Instant.EPOCH, Instant.EPOCH, "author");
        var compiled = new io.tapstate.control.core.PipelineDraftCompiler().compile(draft);
        var sync = ((io.tapstate.core.model.ServeBlock.Inline) compiled.serve()).sync().getFirst();
        var writer = new io.tapstate.core.model.PipelineResource(compiled.id(), compiled.metadata(), compiled.sources(),
                compiled.transforms(), compiled.view(), new io.tapstate.core.model.ServeBlock.Inline(null,
                        io.tapstate.core.model.FromRef.literal("joined"), List.of(new io.tapstate.core.model.SyncElement(
                                sync.id(), sync.source(), null, sync.rename(), null)), null, null), null, null);
        assertThat(new StoreBackedDagSource(store).writeTargets(writer)).filteredOn(target ->
                target.kind() == io.tapstate.control.core.PipelineWriteTargets.WriteTarget.Kind.SYNC)
                .extracting(io.tapstate.control.core.PipelineWriteTargets.WriteTarget::table).containsExactly("summary");
        var schemas = Mockito.mock(SchemaStore.class);
        Mockito.when(schemas.get(Mockito.anyString())).thenAnswer(call -> {
            String source = call.getArgument(0);
            if (source.equals("left")) throw new AssertionError("unrelated view source was read");
            return store.schemas().get(source);
        });
        var scoped = Mockito.mock(StorePort.class);
        Mockito.when(scoped.artifacts()).thenReturn(store.artifacts());
        Mockito.when(scoped.schemas()).thenReturn(schemas);
        for (long revision : List.of(1L, 2L)) {
            var input = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    Instant.EPOCH, Instant.EPOCH, "author");
            assertThat(new io.tapstate.control.core.PipelineDraftCompiler().compileGraphModelBranch(input, "target")
                    .pipeline().sourceBindings()).containsExactly("right");
            var plans = new DraftModelPlanner(scoped).plan(input, Set.of("target"));
            assertThat(plans).singleElement().satisfies(plan -> {
                assertThat(plan.output().table()).isEqualTo("summary");
                assertThat(plan.diagnostic()).isNull();
                assertThat(plan.deriveJson()).isNotNull();
                assertThat(plan.deriveJson().get()).contains("\"id\"");
            });
        }
        Mockito.verify(schemas, Mockito.never()).get("left");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"nest,false", "nest,true", "join,false", "join,true"})
    void unmatchedExplicitAssemblyInputsRemainTypedModelFailures(String kind, boolean retained) {
        var store = new InMemoryStorePort();
        seed(store, "mysql", "old_orders", "private_orders");
        seed(store, "crm", "customers");
        var body = kind.equals("nest") ? Map.<String, Object>of("from", Map.of("o", "mysql.private_orders"),
                "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of()))
                : Map.<String, Object>of("from", Map.of("o", "mysql.private_orders", "c", "crm.customers"),
                        "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id");
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "/old_.*/", Map.of(), Map.of()),
                new PipelineDraft.Node("dimension", "source", "crm", "customers", Map.of(), Map.of()),
                new PipelineDraft.Node("assembled", kind, null, null, body, Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_private_orders",
                        Map.of("rename", Map.of("prefix", "live_")),
                        retained ? Map.of("retainedTableNames", List.of(Map.of("sourceTable", "private_orders", "targetTable", "live_private_orders"))) : Map.of())),
                List.of(new PipelineDraft.Edge("s-a", "source", "assembled"), new PipelineDraft.Edge("d-a", "dimension", "assembled"),
                        new PipelineDraft.Edge("a-t", "assembled", "target")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                Instant.EPOCH, Instant.EPOCH, "author");
        assertThat(new DraftModelPlanner(store).plan(draft, Set.of("target"))).singleElement().satisfies(plan -> {
            assertThat(plan.diagnostic()).isEqualTo(io.tapstate.control.core.ControlError.MALFORMED_REQUEST.code());
            assertThat(plan.deriveJson()).isNull();
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"nest,orders", "nest,mysql.orders", "join,orders", "join,mysql.orders"})
    void anUnfinishedSourceDoesNotBlockAnIndependentAssemblyModel(String kind, String fact) {
        var store = new InMemoryStorePort();
        seed(store, "mysql", "orders", "customers");
        var body = kind.equals("nest") ? Map.<String, Object>of("from", Map.of("o", fact),
                "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of()))
                : Map.<String, Object>of("from", Map.of("o", fact, "c", "mysql.customers"), "engine", "builtin",
                        "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id");
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("unready", "source", "unfinished", null, Map.of(), Map.of()),
                new PipelineDraft.Node("source", "source", "mysql", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("assembled", kind, null, null, body, Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_orders",
                        Map.of("rename", Map.of("prefix", "live_")), Map.of())),
                List.of(new PipelineDraft.Edge("s-a", "source", "assembled"), new PipelineDraft.Edge("a-t", "assembled", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null,
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        assertThat(new DraftModelPlanner(store).plan(draft, Set.of("target"))).singleElement().satisfies(plan -> {
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.output().table()).isEqualTo("live_orders");
            assertThat(plan.deriveJson().get()).contains("\"id\"");
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"orders", "mysql.orders"})
    void malformedSourcePatternsRemainCodedInAssemblyModels(String fact) {
        var store = new InMemoryStorePort();
        seed(store, "mysql", "orders");
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "mysql", "/[private-/", Map.of(), Map.of()),
                new PipelineDraft.Node("assembled", "nest", null, null, Map.of("from", Map.of("o", fact),
                        "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of())), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "out", Map.of("rename", Map.of()), Map.of())),
                List.of(new PipelineDraft.Edge("a-t", "assembled", "target")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null,
                null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        assertThat(new DraftModelPlanner(store).plan(draft, Set.of("target"))).singleElement().satisfies(plan -> {
            assertThat(plan.diagnostic()).isEqualTo(io.tapstate.control.core.ControlError.MALFORMED_REQUEST.code());
            assertThat(plan.deriveJson()).isNull();
        });
    }

    @Test
    void branchLevelTapstateExceptionAndNestAliasConflictDoNotBlockHealthyBranches() {
        var store = new InMemoryStorePort();
        seed(store, "salesdb", "orders", "returns");
        seed(store, "people", "contacts");
        seed(store, "corruptdb", "broken");

        var schemas = Mockito.mock(SchemaStore.class);
        Mockito.when(schemas.get(Mockito.anyString())).thenAnswer(invocation -> {
            String source = invocation.getArgument(0);
            if ("corruptdb".equals(source)) {
                throw new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", source, "field", "model"), null);
            }
            return store.schemas().get(source);
        });
        var mixedStore = Mockito.mock(StorePort.class);
        Mockito.when(mixedStore.artifacts()).thenReturn(store.artifacts());
        Mockito.when(mixedStore.schemas()).thenReturn(schemas);

        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("healthySource", "source", "people", "contacts", Map.of(), Map.of()),
                new PipelineDraft.Node("healthyTarget", "target", null, "archive_contacts", Map.of(), Map.of()),
                new PipelineDraft.Node("corruptSource", "source", "corruptdb", "broken", Map.of(), Map.of()),
                new PipelineDraft.Node("corruptTarget", "target", null, "archive_broken", Map.of(), Map.of()),
                new PipelineDraft.Node("ordersSource", "source", "salesdb", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("returnsSource", "source", "salesdb", "returns", Map.of(), Map.of()),
                new PipelineDraft.Node("nestOne", "nest", null, null, Map.of(
                        "from", Map.of("o", "salesdb.orders"),
                        "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of())), Map.of()),
                new PipelineDraft.Node("nestTwo", "nest", null, null, Map.of(
                        "from", Map.of("o", "salesdb.returns", "prev", "nestOne"),
                        "root", Map.of("from", "prev", "key", List.of("id"), "embed", List.of())), Map.of()),
                new PipelineDraft.Node("clashingNestTarget", "target", null, "archive_nest", Map.of(), Map.of())),
                List.of(
                        new PipelineDraft.Edge("e1", "healthySource", "healthyTarget"),
                        new PipelineDraft.Edge("e2", "corruptSource", "corruptTarget"),
                        new PipelineDraft.Edge("e4", "ordersSource", "nestOne"),
                        new PipelineDraft.Edge("e5", "returnsSource", "nestTwo"),
                        new PipelineDraft.Edge("e6", "nestOne", "nestTwo"),
                        new PipelineDraft.Edge("e7", "nestTwo", "clashingNestTarget")),
                new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("sync", 1, 1, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "author");

        var planned = new DraftModelPlanner(mixedStore)
                .plan(draft, Set.of("healthyTarget", "corruptTarget", "clashingNestTarget"));

        assertThat(planned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("healthyTarget");
            assertThat(plan.output().table()).isEqualTo("archive_contacts");
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.deriveJson()).isNotNull();
            assertThat(plan.deriveJson().get()).contains("\"id\"");
        });
        assertThat(planned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("corruptTarget");
            assertThat(plan.diagnostic()).isEqualTo(IoError.DOCUMENT_UNREADABLE.code());
            assertThat(plan.deriveJson()).isNull();
        });
        assertThat(planned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("clashingNestTarget");
            assertThat(plan.diagnostic()).isEqualTo("conflicting-nest-alias");
            assertThat(plan.deriveJson()).isNull();
        });

        // A transient store failure must still propagate so background refresh retries.
        for (IoError transientError : List.of(
                IoError.STORE_UNAVAILABLE,
                IoError.STORE_UNAUTHORIZED,
                IoError.STORE_QUOTA_EXCEEDED,
                IoError.SCHEMA_READ_CONTENTION,
                IoError.CACHE_AUTH_FENCED,
                IoError.CACHE_BUSINESS_FENCED)) {
            var failingSchemas = Mockito.mock(SchemaStore.class);
            Mockito.when(failingSchemas.get("people")).thenThrow(
                    new TapstateException(transientError, Map.of("detail", "transient"), null));
            var unavailableStore = Mockito.mock(StorePort.class);
            Mockito.when(unavailableStore.artifacts()).thenReturn(store.artifacts());
            Mockito.when(unavailableStore.schemas()).thenReturn(failingSchemas);
            assertThatThrownBy(() -> new DraftModelPlanner(unavailableStore).plan(draft, Set.of("healthyTarget")))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(transientError));
        }
    }

    @Test
    void missingTableOnSameSourceNodeDoesNotFailDiscoveredSiblingModel() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("crm", null, "mysql", Map.of("host", "test"), SourceMode.CDC,
                List.of(TableRef.literal("orders"), TableRef.literal("missing")), null, null));
        store.schemas().save(new DiscoveredSourceModel("crm", "mysql", 1, new SourceModel(List.of(
                new SourceTable("orders", List.of(new SourceField("id", "bigint", TapstateType.INT64)), List.of("id"), List.of())))));

        // Both direct source->target and source->filter->target must isolate crm.missing from crm.orders.
        var directGraph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("src", "source", "crm", null, Map.of("tables", List.of("orders", "missing")), Map.of()),
                new PipelineDraft.Node("tgt", "target", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("e1", "src", "tgt")),
                new PipelineDraft.Viewport(0, 0, 1));
        var directDraft = new PipelineDraft("sync_direct", 1, 1, PipelineDraft.Mode.DAG, "sync_direct", null, directGraph,
                null, null, null, null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "author");
        var directPlanned = new DraftModelPlanner(store).plan(directDraft, Set.of("tgt"));

        assertThat(directPlanned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("tgt");
            assertThat(plan.output().table()).isEqualTo("orders");
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.deriveJson()).isNotNull();
            assertThat(plan.deriveJson().get()).contains("\"id\"");
        });
        assertThat(directPlanned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("tgt");
            assertThat(plan.output().table()).isNull();
            assertThat(plan.diagnostic()).isEqualTo(ActuationError.SOURCE_TABLE_NOT_DISCOVERED.code());
        });

        var filteredGraph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("src", "source", "crm", null, Map.of("tables", List.of("orders", "missing")), Map.of()),
                new PipelineDraft.Node("flt", "filter", null, null, Map.of("expr", "id > 0"), Map.of()),
                new PipelineDraft.Node("tgt", "target", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("e1", "src", "flt"), new PipelineDraft.Edge("e2", "flt", "tgt")),
                new PipelineDraft.Viewport(0, 0, 1));
        var filteredDraft = new PipelineDraft("sync_filtered", 1, 1, PipelineDraft.Mode.DAG, "sync_filtered", null, filteredGraph,
                null, null, null, null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "author");
        var filteredPlanned = new DraftModelPlanner(store).plan(filteredDraft, Set.of("tgt"));

        assertThat(filteredPlanned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("tgt");
            assertThat(plan.output().table()).isEqualTo("orders");
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.deriveJson()).isNotNull();
            assertThat(plan.deriveJson().get()).contains("\"id\"");
        });
        assertThat(filteredPlanned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("tgt");
            assertThat(plan.output().table()).isNull();
            assertThat(plan.diagnostic()).isEqualTo(ActuationError.SOURCE_TABLE_NOT_DISCOVERED.code());
        });
    }

    @Test
    void capturedSourcesPreservesDistinctBindingAndArtifactIdForAliasedSources() {
        var store = new InMemoryStorePort();
        seed(store, "pg_main", "orders");
        store.artifacts().save(new SourceResource("dest", null, "mongodb", Map.of("uri", "mongodb://test"),
                SourceMode.CDC, List.of(), null, null));
        String yaml = """
                version: tapstate/v1
                kind: pipeline
                id: aliased_regex
                source:
                  - { id: pg_main, as: crm }
                transforms:
                  - { id: by_binding, from: /crm\\..*/, type: filter, expr: "true" }
                  - { id: by_source, from: /pg_main\\..*/, type: filter, expr: "true" }
                serve:
                  from: [ by_binding, by_source ]
                  sync:
                    - { id: out, source: dest }
                """;
        store.artifacts().save(new DslParser().parse(yaml));
        store.derivedSchemas().record("aliased_regex", SourceSchemaCopy.nodeId("crm", "orders"),
                Map.of("id", "INT64 NOT NULL"), "source", "pg_main", "test");

        var dag = new StoreBackedDagSource(store, NestSettings.defaults());
        dag.refreshStepSchemas(dag.copySourceSchemas("aliased_regex"));

        assertThat(store.derivedSchemas().latest("aliased_regex", "by_binding")).isPresent()
                .get().satisfies(schema -> assertThat(schema.schema()).containsKey("id"));
        assertThat(store.derivedSchemas().latest("aliased_regex", "by_source")).isPresent()
                .get().satisfies(schema -> assertThat(schema.schema()).containsKey("id"));
    }

    @Test
    void wizardAndDagModelPlanningPreservesLegacyAliasesAndPropagatesTransientReadFailures() {
        var store = new InMemoryStorePort();
        seed(store, "crm", "orders", "policies");
        store.artifacts().save(new SourceResource("atlas", null, "mongodb", Map.of("uri", "mongodb://test"),
                SourceMode.CDC, List.of(), null, null));

        String legacyOrders = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("orders");
        String legacyPolicy = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("policy");
        var storedWizard = new io.tapstate.core.model.PipelineResource("wiz_legacy", null, List.of(
                io.tapstate.core.model.SourceRef.of("crm", true, Map.of("preImage", true), legacyOrders),
                io.tapstate.core.model.SourceRef.of("crm", false, Map.of("preImage", false), legacyPolicy)),
                List.of(), null, null, null, Map.of());
        store.artifacts().save(storedWizard);
        String wizardBaseHash = io.tapstate.core.model.canonical.CanonicalHash.of(storedWizard);

        var root = new PipelineDraft.Root("orders", "crm", "orders", List.of("id"), List.of());
        var policy = new PipelineDraft.Related("policy", "orders", "crm", "policies",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("id", "id")),
                        PipelineDraft.Shape.OBJECT, "policy", List.of()), List.of());
        var output = new PipelineDraft.Output("atlas", Map.of("sourceId", "atlas", "table", "customer_orders"));
        var wizardDraft = new PipelineDraft("wiz_legacy", 1, 2, PipelineDraft.Mode.WIZARD, "wiz_legacy", null,
                null, new PipelineDraft.Wizard(root, List.of(policy), List.of(), output,
                        Map.of("orders", Map.of("preImage", true), "policy", Map.of("preImage", false))),
                wizardBaseHash, 1L, wizardBaseHash, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "author");

        var wizardPlanned = new DraftModelPlanner(store).plan(wizardDraft, Set.of("orders", "policy", "atlas_customer_orders"));
        assertThat(wizardPlanned).hasSize(3).allSatisfy(plan -> {
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.deriveJson()).isNotNull();
        });

        // Pre-upgrade DAG draft without metadata.sourceAlias whose filter explicitly references the legacy alias.
        String legacyDagNode = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("n1");
        var storedDag = new io.tapstate.core.model.PipelineResource("dag_legacy", null, List.of(
                io.tapstate.core.model.SourceRef.of("crm", true, Map.of("preImage", true), legacyDagNode),
                io.tapstate.core.model.SourceRef.bare("crm")),
                List.of(), null, null, null, Map.of());
        store.artifacts().save(storedDag);
        String dagBaseHash = io.tapstate.core.model.canonical.CanonicalHash.of(storedDag);
        var dagGraph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("n2", "source", "crm", "policies", Map.of(), Map.of()),
                new PipelineDraft.Node("flt", "filter", null, null,
                        Map.of("from", legacyDagNode + ".orders", "expr", "id > 0"), Map.of())),
                List.of(new PipelineDraft.Edge("e1", "n1", "flt")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("n1", Map.of("preImage", true)));
        var dagDraft = new PipelineDraft("dag_legacy", 1, 2, PipelineDraft.Mode.DAG, "dag_legacy", null,
                dagGraph, null, dagBaseHash, 1L, dagBaseHash, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "author");
        var dagPlanned = new DraftModelPlanner(store).plan(dagDraft, Set.of("flt"));
        assertThat(dagPlanned).singleElement().satisfies(plan -> {
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.deriveJson()).isNotNull();
            assertThat(plan.deriveJson().get()).contains("\"id\"");
        });

        // Transient artifact read failure must propagate; non-transient unreadable artifact degrades gracefully.
        var failingArtifacts = Mockito.mock(io.tapstate.spi.store.ArtifactStore.class);
        Mockito.when(failingArtifacts.get("wiz_legacy")).thenThrow(
                new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "transient"), null));
        var failingStore = Mockito.mock(StorePort.class);
        Mockito.when(failingStore.artifacts()).thenReturn(failingArtifacts);
        Mockito.when(failingStore.schemas()).thenReturn(store.schemas());
        assertThatThrownBy(() -> new DraftModelPlanner(failingStore).plan(wizardDraft, Set.of("orders")))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.STORE_UNAVAILABLE));

        var unreadableArtifacts = Mockito.mock(io.tapstate.spi.store.ArtifactStore.class);
        Mockito.when(unreadableArtifacts.get("wiz_legacy")).thenThrow(
                new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "wiz_legacy", "field", "body"), null));
        Mockito.when(unreadableArtifacts.getAll(Mockito.anySet())).thenAnswer(
                invocation -> store.artifacts().getAll(invocation.getArgument(0)));
        Mockito.when(unreadableArtifacts.managedDefaultSourceId()).thenReturn(java.util.Optional.empty());
        var degradedStore = Mockito.mock(StorePort.class);
        Mockito.when(degradedStore.artifacts()).thenReturn(unreadableArtifacts);
        Mockito.when(degradedStore.schemas()).thenReturn(store.schemas());
        assertThat(new DraftModelPlanner(degradedStore).plan(wizardDraft, Set.of("orders")))
                .singleElement().satisfies(plan -> assertThat(plan.diagnostic()).isNull());
    }

    @Test
    void plannerReportsArtifactDriftInsteadOfInvalidDraftGraphWhenStoredArtifactChanged() {
        var store = new InMemoryStorePort();
        seed(store, "crm", "orders", "policies");
        String storedAlias = "crm_orders_" + io.tapstate.core.model.canonical.CanonicalHash.ofText("n1").substring(0, 32)
                + "_2";
        var artifactA = new io.tapstate.core.model.PipelineResource("dag_drift", null, List.of(
                io.tapstate.core.model.SourceRef.bare("crm")), List.of(), null, null, null, Map.of());
        var artifactB = new io.tapstate.core.model.PipelineResource("dag_drift", null, List.of(
                io.tapstate.core.model.SourceRef.of("crm", true, Map.of("preImage", true), storedAlias),
                io.tapstate.core.model.SourceRef.bare("crm")), List.of(), null, null, null, Map.of());
        String hashA = io.tapstate.core.model.canonical.CanonicalHash.of(artifactA);
        store.artifacts().save(artifactB);

        var driftedGraph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("n2", "source", "crm", "policies", Map.of(), Map.of()),
                new PipelineDraft.Node("flt", "filter", null, null,
                        Map.of("expr", "id > 0"), Map.of("stepId", storedAlias))),
                List.of(new PipelineDraft.Edge("e1", "n1", "flt")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("n1", Map.of("preImage", true)));
        var driftedDraft = new PipelineDraft("dag_drift", 1, 2, PipelineDraft.Mode.DAG, "dag_drift", null,
                driftedGraph, null, hashA, 1L, hashA, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "author");

        var planned = new DraftModelPlanner(store).plan(driftedDraft, Set.of("flt", "missing"));
        assertThat(planned).extracting(plan -> plan.output().node(), plan -> plan.diagnostic())
                .containsExactlyInAnyOrder(
                        org.assertj.core.groups.Tuple.tuple("flt", "artifact-drift"),
                        org.assertj.core.groups.Tuple.tuple("missing", "unknown-draft-node"));
    }

    @Test
    void plannerKeepsUnrelatedBranchModelsReadyWhenStoredBindingConflicts() {
        var store = new InMemoryStorePort();
        seed(store, "crm", "orders", "policies");
        seed(store, "warehouse", "events");
        String storedAlias = "crm_orders_"
                + io.tapstate.core.model.canonical.CanonicalHash.ofText("n1").substring(0, 32);
        var published = new io.tapstate.core.model.PipelineResource("dag_partial_conflict", null, List.of(
                io.tapstate.core.model.SourceRef.of("crm", true, Map.of("preImage", true), storedAlias),
                io.tapstate.core.model.SourceRef.bare("crm"),
                io.tapstate.core.model.SourceRef.bare("warehouse")), List.of(), null, null, null, Map.of());
        String baseHash = io.tapstate.core.model.canonical.CanonicalHash.of(published);
        store.artifacts().save(published);

        // Step flt shadows n1's stored binding X, while warehouse.events (wh -> whFilter) is independent.
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("n2", "source", "crm", "policies", Map.of(), Map.of()),
                new PipelineDraft.Node("flt", "filter", null, null,
                        Map.of("expr", "id > 0"), Map.of("stepId", storedAlias)),
                new PipelineDraft.Node("wh", "source", "warehouse", "events", Map.of(), Map.of()),
                new PipelineDraft.Node("whFilter", "filter", null, null, Map.of("expr", "id > 0"), Map.of())),
                List.of(new PipelineDraft.Edge("e1", "n1", "flt"),
                        new PipelineDraft.Edge("e2", "wh", "whFilter")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("n1", Map.of("preImage", true)));
        var draft = new PipelineDraft("dag_partial_conflict", 1, 2, PipelineDraft.Mode.DAG, "dag_partial_conflict",
                null, graph, null, baseHash, 1L, baseHash, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "author");

        var planner = new DraftModelPlanner(store);
        // Requesting the independent warehouse source alone succeeds without being blocked by crm's conflict.
        assertThat(planner.plan(draft, Set.of("wh"))).singleElement().satisfies(plan -> {
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.deriveJson()).isNotNull();
            assertThat(plan.deriveJson().get()).contains("\"id\"");
        });
        assertThat(planner.plan(draft, Set.of("whFilter"))).singleElement().satisfies(plan -> {
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.deriveJson()).isNotNull();
            assertThat(plan.deriveJson().get()).contains("\"id\"");
        });
        // Branches depending on the conflicting binding still report invalid-draft-graph, and compile remains fatal.
        assertThat(planner.plan(draft, Set.of("n1", "flt", "wh")))
                .extracting(plan -> plan.output().node(), plan -> plan.diagnostic())
                .containsExactlyInAnyOrder(
                        org.assertj.core.groups.Tuple.tuple("n1", "invalid-draft-graph"),
                        org.assertj.core.groups.Tuple.tuple("flt", "invalid-draft-graph"),
                        org.assertj.core.groups.Tuple.tuple("wh", null));
        assertThatThrownBy(() -> new io.tapstate.control.core.PipelineDraftCompiler().compile(draft, published))
                .isInstanceOf(io.tapstate.control.core.PipelineDraftCompiler.StoredBindingConflictException.class)
                .hasMessageContaining("stored source binding conflicts with draft identifier: " + storedAlias);
    }

    @Test
    void workerRefreshesSavedArtifactDriftModelsWhenBaseArtifactIsRestoredAtSameRevision() throws Exception {
        var backing = new InMemoryStorePort();
        seed(backing, "crm", "orders", "policies");
        String storedAlias = "crm_orders_"
                + io.tapstate.core.model.canonical.CanonicalHash.ofText("n1").substring(0, 32) + "_2";
        var artifactA = new io.tapstate.core.model.PipelineResource("dag_drift", null, List.of(
                io.tapstate.core.model.SourceRef.bare("crm")), List.of(), null, null, null, Map.of());
        var artifactB = new io.tapstate.core.model.PipelineResource("dag_drift", null, List.of(
                io.tapstate.core.model.SourceRef.of("crm", true, Map.of("preImage", true), storedAlias),
                io.tapstate.core.model.SourceRef.bare("crm")), List.of(), null, null, null, Map.of());
        String hashA = io.tapstate.core.model.canonical.CanonicalHash.of(artifactA);
        backing.artifacts().save(artifactB);

        var driftedGraph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("n1", "source", "crm", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("n2", "source", "crm", "policies", Map.of(), Map.of()),
                new PipelineDraft.Node("flt", "filter", null, null,
                        Map.of("expr", "id > 0"), Map.of("stepId", storedAlias))),
                List.of(new PipelineDraft.Edge("e1", "n1", "flt")),
                new PipelineDraft.Viewport(0, 0, 1),
                Map.of("n1", Map.of("preImage", true)));
        var draft = new PipelineDraft("dag_drift", 1, 2, PipelineDraft.Mode.DAG, "dag_drift", null,
                driftedGraph, null, hashA, 1L, hashA, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "author");

        var revisionQueue = new java.util.concurrent.LinkedBlockingQueue<io.tapstate.spi.store.PipelineDraftStore.RevisionFeed.Notice>();
        var pipelineQueue = new java.util.concurrent.LinkedBlockingQueue<String>();
        var models = new MemoryDraftModelStore();

        var drafts = Mockito.mock(io.tapstate.spi.store.PipelineDraftStore.class);
        Mockito.when(drafts.get("dag_drift")).thenReturn(java.util.Optional.of(draft));
        Mockito.when(drafts.watchRevisions()).thenReturn(new io.tapstate.spi.store.PipelineDraftStore.RevisionFeed() {
            @Override public List<Notice> poll() {
                try {
                    var next = revisionQueue.poll(50, java.util.concurrent.TimeUnit.MILLISECONDS);
                    return next == null ? List.of() : List.of(next);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return List.of();
                }
            }
            @Override public void close() {}
        });
        Mockito.when(drafts.watchSourceDefinitions()).thenThrow(UnsupportedOperationException.class);
        Mockito.when(drafts.watchPipelineDefinitions()).thenReturn(new io.tapstate.spi.store.SchemaStore.PublicationFeed() {
            @Override public List<String> poll() {
                try {
                    var next = pipelineQueue.poll(50, java.util.concurrent.TimeUnit.MILLISECONDS);
                    return next == null ? List.of() : List.of(next);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return List.of();
                }
            }
            @Override public void close() {}
        });

        var schemas = Mockito.mock(io.tapstate.spi.store.SchemaStore.class);
        Mockito.when(schemas.get(Mockito.anyString())).thenAnswer(inv -> backing.schemas().get(inv.getArgument(0)));
        Mockito.when(schemas.getAll(Mockito.anySet())).thenAnswer(inv -> backing.schemas().getAll(inv.getArgument(0)));
        Mockito.when(schemas.watchPublications()).thenThrow(UnsupportedOperationException.class);

        var store = Mockito.mock(StorePort.class);
        Mockito.when(store.artifacts()).thenReturn(backing.artifacts());
        Mockito.when(store.schemas()).thenReturn(schemas);
        Mockito.when(store.drafts()).thenReturn(drafts);
        Mockito.when(store.draftModels()).thenReturn(models);

        var planner = new DraftModelPlanner(store);
        var savedModels = new io.tapstate.control.core.DraftNodeModels(() -> models, planner::plan);

        try (var worker = new DraftModelWorker(store, current -> planner.plan(current, null), java.time.Clock.systemUTC())) {
            worker.start();
            revisionQueue.add(new io.tapstate.spi.store.PipelineDraftStore.RevisionFeed.Notice("dag_drift", 2L, false));

            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(5)).untilAsserted(() -> {
                var answer = savedModels.saved(draft, Set.of("flt"), null, null);
                assertThat(answer.outputs()).singleElement().satisfies(item -> {
                    assertThat(item.phase()).isEqualTo(io.tapstate.spi.store.DraftModelStore.Phase.BLOCKED);
                    assertThat(item.diagnostic()).isEqualTo("artifact-drift");
                });
            });

            // Restore the base artifact without changing draft revision 2 and notify pipeline definitions.
            backing.artifacts().save(artifactA);
            pipelineQueue.add("dag_drift");

            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(5)).untilAsserted(() -> {
                var answer = savedModels.saved(draft, Set.of("flt"), null, null);
                assertThat(answer.outputs()).singleElement().satisfies(item -> {
                    assertThat(item.phase()).isEqualTo(io.tapstate.spi.store.DraftModelStore.Phase.READY);
                    assertThat(item.diagnostic()).isNull();
                    assertThat(item.model()).isNotNull();
                });
            });
        }
    }

    private static final class MemoryDraftModelStore implements io.tapstate.spi.store.DraftModelStore {
        private final Map<String, Refresh> refreshes = new java.util.concurrent.ConcurrentHashMap<>();
        private final Map<String, Boolean> sealed = new java.util.concurrent.ConcurrentHashMap<>();
        private final Map<String, Map<Output, Progress>> progressByGen = new java.util.concurrent.ConcurrentHashMap<>();
        private final Map<String, Snapshot> snapshots = new java.util.concurrent.ConcurrentHashMap<>();

        @Override public synchronized java.util.Optional<Refresh> current(String pipelineId) {
            return java.util.Optional.ofNullable(refreshes.get(pipelineId));
        }

        @Override public synchronized boolean begin(String pipelineId, Refresh previous, Refresh next) {
            if (!java.util.Objects.equals(refreshes.get(pipelineId), previous)) return false;
            refreshes.put(pipelineId, next);
            sealed.put(pipelineId, false);
            progressByGen.put(pipelineId, new java.util.LinkedHashMap<>());
            return true;
        }

        @Override public synchronized boolean retire(String pipelineId, long deletedRevision) { return true; }
        @Override public boolean pruneProgress(String pipelineId) { return false; }

        @Override public synchronized boolean sealManifest(String pipelineId, Refresh generation) {
            if (!generation.equals(refreshes.get(pipelineId))) return false;
            sealed.put(pipelineId, true);
            return true;
        }

        @Override public synchronized boolean recordProgress(String pipelineId, Refresh generation,
                java.util.UUID previousVersion, Progress next) {
            if (!generation.equals(refreshes.get(pipelineId))) return false;
            var rows = progressByGen.computeIfAbsent(pipelineId, ignored -> new java.util.LinkedHashMap<>());
            var prior = rows.get(next.output());
            if (!java.util.Objects.equals(prior == null ? null : prior.version(), previousVersion)) return false;
            rows.put(next.output(), next);
            return true;
        }

        @Override public synchronized List<Progress> progress(String pipelineId, Refresh generation, Set<Output> outputs) {
            if (!generation.equals(refreshes.get(pipelineId))) return List.of();
            return List.copyOf(progressByGen.getOrDefault(pipelineId, Map.of()).values());
        }

        @Override public synchronized java.util.Optional<ReadView> readNodes(String pipelineId, long revision,
                Set<String> nodes, String table) {
            var refresh = refreshes.get(pipelineId);
            if (refresh == null || refresh.revision() != revision) return java.util.Optional.empty();
            var rows = progressByGen.getOrDefault(pipelineId, Map.of()).values().stream()
                    .filter(row -> nodes.contains(row.output().node()))
                    .toList();
            var found = new java.util.LinkedHashMap<String, Snapshot>();
            for (var row : rows) {
                if (row.modelId() != null && snapshots.containsKey(row.modelId())) {
                    found.put(row.modelId(), snapshots.get(row.modelId()));
                }
            }
            return java.util.Optional.of(new ReadView(refresh, Boolean.TRUE.equals(sealed.get(pipelineId)), rows, found));
        }

        @Override public SweepCursor sweepExpired(SweepCursor after) { throw new UnsupportedOperationException(); }
        @Override public Claim claim(String pipelineId, long revision, String modelId, java.util.UUID attempt,
                java.time.Duration lease) {
            return snapshots.containsKey(modelId) ? Claim.READY : Claim.ACQUIRED;
        }
        @Override public boolean renew(String pipelineId, String modelId, java.util.UUID attempt, java.time.Duration lease) { return true; }
        @Override public boolean complete(String pipelineId, Snapshot snapshot, java.util.UUID attempt) {
            snapshots.put(snapshot.modelId(), snapshot);
            return true;
        }
        @Override public boolean complete(String pipelineId, Snapshot snapshot, java.util.UUID attempt, String stateJson) {
            snapshots.put(snapshot.modelId(), snapshot);
            return true;
        }
        @Override public Map<String, SavedStage> stages(String pipelineId, Set<String> modelIds) { return Map.of(); }
        @Override public boolean release(String pipelineId, String modelId, java.util.UUID attempt) { return true; }
        @Override public void put(String pipelineId, Snapshot snapshot) { snapshots.put(snapshot.modelId(), snapshot); }
        @Override public Set<String> existing(String pipelineId, Set<String> modelIds) {
            var present = new java.util.HashSet<String>();
            for (String id : modelIds) if (snapshots.containsKey(id)) present.add(id);
            return present;
        }
        @Override public Map<String, Snapshot> get(String pipelineId, Set<String> modelIds) {
            var result = new java.util.LinkedHashMap<String, Snapshot>();
            for (String id : modelIds) if (snapshots.containsKey(id)) result.put(id, snapshots.get(id));
            return result;
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"orders,false", "order_history,false", "orders,true", "order_history,true"})
    void joinModelsUseDiscoveredSiblingsInsteadOfPossiblePatternMatches(String sibling, boolean restrictSource) {
        var store = new InMemoryStorePort();
        seed(store, "left", restrictSource ? new String[] {"order_history", "orders"} : new String[] {sibling});
        store.artifacts().save(new SourceResource("left", null, "mysql", Map.of("host", "test"), SourceMode.CDC,
                List.of(restrictSource ? TableRef.literal(sibling) : TableRef.regex("ord.*")), null, null));
        seed(store, "right", "orders", "customers");
        var expected = sibling.equals("orders") ? "summary" : "orders";
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("left-node", "source", "left", "/ord.*/", Map.of(), Map.of()),
                new PipelineDraft.Node("right-node", "source", "right", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("joined", "join", null, null, Map.of("from", Map.of("o", "right.orders", "c", "right.customers"),
                        "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", expected, Map.of(
                        "rename", Map.of("replace", Map.of("from", "right.orders", "to", "summary")),
                        "matchFieldsByTable", Map.of(expected, List.of("id"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", expected)))),
                new PipelineDraft.Node("separate", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                List.of(new PipelineDraft.Edge("l-v", "left-node", "separate"), new PipelineDraft.Edge("r-j", "right-node", "joined"),
                        new PipelineDraft.Edge("j-t", "joined", "target")), new PipelineDraft.Viewport(0, 0, 1));
        for (long revision : List.of(1L, 2L)) {
            var draft = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    Instant.EPOCH, Instant.EPOCH, "author");
            var compiled = new io.tapstate.control.core.PipelineDraftCompiler().compile(draft);
            var sync = ((io.tapstate.core.model.ServeBlock.Inline) compiled.serve()).sync().getFirst();
            assertThat(new DraftModelPlanner(store).plan(draft, Set.of("target"))).singleElement().satisfies(plan -> {
                assertThat(plan.output().table()).isEqualTo(expected);
                assertThat(plan.diagnostic()).isNull();
                assertThat(plan.deriveJson().get()).contains("\"id\"");
            });
            assertThat(sync.matchFieldsByTable()).containsEntry(expected, List.of("id"));
            assertThat(new StoreBackedDagSource(store).writeTargets(compiled)).filteredOn(target ->
                    target.kind() == io.tapstate.control.core.PipelineWriteTargets.WriteTarget.Kind.SYNC)
                    .extracting(io.tapstate.control.core.PipelineWriteTargets.WriteTarget::table).containsExactly(expected);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"orders", "order_history"})
    void explicitSiblingFilterQualifiesTheModelOnlyForDiscoveredOrders(String sibling) {
        var store = new InMemoryStorePort();
        seed(store, "left", new String[] {sibling});
        store.artifacts().save(new SourceResource("left", null, "mysql", Map.of("host", "test"), SourceMode.CDC,
                List.of(TableRef.regex("ord.*")), null, null));
        seed(store, "right", "orders", "customers");
        var expected = sibling.equals("orders") ? "summary" : "orders";
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("left-node", "source", "left", "/order_history/", Map.of(), Map.of()),
                new PipelineDraft.Node("right-node", "source", "right", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("joined", "join", null, null, Map.of("from", Map.of("o", "right.orders", "c", "right.customers"),
                        "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", expected, Map.of(
                        "rename", Map.of("replace", Map.of("from", "right.orders", "to", "summary")),
                        "matchFieldsByTable", Map.of(expected, List.of("id"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", expected)))),
                new PipelineDraft.Node("left-filter", "filter", null, null, Map.of("from", "left", "expr", "after.id > 0"), Map.of()),
                new PipelineDraft.Node("separate", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                List.of(new PipelineDraft.Edge("l-f", "left-node", "left-filter"), new PipelineDraft.Edge("f-v", "left-filter", "separate"), new PipelineDraft.Edge("r-j", "right-node", "joined"),
                        new PipelineDraft.Edge("j-t", "joined", "target")), new PipelineDraft.Viewport(0, 0, 1));
        for (long revision : List.of(1L, 2L)) {
            var draft = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    Instant.EPOCH, Instant.EPOCH, "author");
            var compiled = new io.tapstate.control.core.PipelineDraftCompiler().compile(draft);
            var sync = ((io.tapstate.core.model.ServeBlock.Inline) compiled.serve()).sync().getFirst();
            assertThat(new DraftModelPlanner(store).plan(draft, Set.of("target"))).singleElement().satisfies(plan -> {
                assertThat(plan.output().table()).isEqualTo(expected);
                assertThat(plan.diagnostic()).isNull();
                assertThat(plan.deriveJson().get()).contains("\"id\"");
            });
            assertThat(sync.matchFieldsByTable()).containsEntry(expected, List.of("id"));
            assertThat(new StoreBackedDagSource(store).writeTargets(compiled)).filteredOn(target ->
                    target.kind() == io.tapstate.control.core.PipelineWriteTargets.WriteTarget.Kind.SYNC)
                    .extracting(io.tapstate.control.core.PipelineWriteTargets.WriteTarget::table).containsExactly(expected);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"src.orders", "other_table"})
    void scopedTargetsHonorDottedNamesReservedByASeparateView(String sibling) {
        var store = new InMemoryStorePort();
        seed(store, "src", "orders");
        seed(store, "other", sibling);
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s", "source", "src", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("o", "source", "other", sibling, Map.of(), Map.of()),
                new PipelineDraft.Node("v", "view", null, null, Map.of("primaryKey", "id"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_orders", Map.of(
                        "rename", Map.of("prefix", "live_"), "tableMappings", List.of(
                                Map.of("sourceTable", "src.orders", "targetTable", "archive"))), Map.of())),
                List.of(new PipelineDraft.Edge("o-v", "o", "v"), new PipelineDraft.Edge("s-t", "s", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        for (long revision : List.of(1L, 2L)) {
            var draft = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    Instant.EPOCH, Instant.EPOCH, "author");
            var expected = sibling.equals("src.orders") ? "live_orders" : "archive";
            assertThat(new DraftModelPlanner(store).plan(draft, Set.of("target"))).singleElement().satisfies(plan -> {
                assertThat(plan.diagnostic()).isNull();
                assertThat(plan.output().table()).isEqualTo(expected);
            });
            var pipeline = new io.tapstate.control.core.PipelineDraftCompiler().compile(draft);
            assertThat(new StoreBackedDagSource(store).writeTargets(pipeline)).anySatisfy(output ->
                    assertThat(output.table()).isEqualTo(expected));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"missing,false", "orders,false", "order_history,false"})
    void scopedJoinModelsDistinguishUnavailableSiblingDiscovery(String sibling, boolean restrictSource) {
        var store = new InMemoryStorePort();
        if (!sibling.equals("missing")) seed(store, "left", restrictSource ? new String[] {"order_history", "orders"} : new String[] {sibling});
        store.artifacts().save(new SourceResource("left", null, "mysql", Map.of("host", "test"), SourceMode.CDC,
                List.of(restrictSource ? TableRef.literal(sibling) : TableRef.regex("ord.*")), null, null));
        seed(store, "right", "orders", "customers");
        var expected = sibling.equals("orders") ? "summary" : "orders";
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("left-node", "source", "left", "/ord.*/", Map.of(), Map.of()),
                new PipelineDraft.Node("right-node", "source", "right", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("joined", "join", null, null, Map.of("from", Map.of("o", "right.orders", "c", "right.customers"),
                        "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", expected, Map.of(
                        "rename", Map.of("replace", Map.of("from", "right.orders", "to", "summary")),
                        "matchFieldsByTable", Map.of(expected, List.of("id"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", expected)))),
                new PipelineDraft.Node("separate", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                List.of(new PipelineDraft.Edge("l-v", "left-node", "separate"), new PipelineDraft.Edge("r-j", "right-node", "joined"),
                        new PipelineDraft.Edge("j-t", "joined", "target")), new PipelineDraft.Viewport(0, 0, 1));
        for (long revision : List.of(1L, 2L)) {
            var draft = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    Instant.EPOCH, Instant.EPOCH, "author");
            if (sibling.equals("missing")) {
                assertThat(new DraftModelPlanner(store).plan(draft, Set.of("target"))).singleElement().satisfies(plan -> {
                    assertThat(plan.diagnostic()).isEqualTo(ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED.code());
                    assertThat(plan.deriveJson()).isNull();
                });
                var branch = new io.tapstate.control.core.PipelineDraftCompiler().compileGraphModelBranch(draft, "target");
                var inputs = new DraftModelInputs(store.artifacts(), store.schemas());
                assertThatThrownBy(() -> new StoreBackedDagSource(store).forDraftModels(inputs)
                        .draftModelOutputs("target", branch, inputs, null)).isInstanceOfSatisfying(TapstateException.class,
                                failure -> {
                                    assertThat(failure.code()).isEqualTo(ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED);
                                    assertThat(failure.args()).containsEntry("source", "left");
                                });
                continue;
            }
            var compiled = new io.tapstate.control.core.PipelineDraftCompiler().compile(draft);
            var sync = ((io.tapstate.core.model.ServeBlock.Inline) compiled.serve()).sync().getFirst();
            assertThat(new DraftModelPlanner(store).plan(draft, Set.of("target"))).singleElement().satisfies(plan -> {
                assertThat(plan.output().table()).isEqualTo(expected);
                assertThat(plan.diagnostic()).isNull();
                assertThat(plan.deriveJson().get()).contains("\"id\"");
            });
            assertThat(sync.matchFieldsByTable()).containsEntry(expected, List.of("id"));
            assertThat(new StoreBackedDagSource(store).writeTargets(compiled)).filteredOn(target ->
                    target.kind() == io.tapstate.control.core.PipelineWriteTargets.WriteTarget.Kind.SYNC)
                    .extracting(io.tapstate.control.core.PipelineWriteTargets.WriteTarget::table).containsExactly(expected);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"absent", "wrongKind", "missing", "src.orders", "other_table"})
    void scopedDottedReservationsDistinguishUnavailableSiblingDiscovery(String sibling) {
        var store = new InMemoryStorePort();
        seed(store, "src", "orders");
        boolean unavailable = sibling.equals("absent") || sibling.equals("wrongKind");
        if (sibling.equals("wrongKind")) store.artifacts().save(new io.tapstate.core.dsl.DslParser().parse(
                "version: tapstate/v1\nkind: pipeline\nid: other\nsource: src\nserve: {from: src.orders, sync: [{source: dst}]}\n"));
        if (!unavailable) {
            if (!sibling.equals("missing")) seed(store, "other", sibling);
            store.artifacts().save(new SourceResource("other", null, "mysql", Map.of("host", "test"), SourceMode.CDC,
                    List.of(TableRef.regex("src[.]orders|other_table")), null, null));
        }
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s", "source", "src", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("o", "source", "other", "/src[.]orders|other_table/", Map.of(), Map.of()),
                new PipelineDraft.Node("v", "view", null, null, Map.of("primaryKey", "id"), Map.of()),
                new PipelineDraft.Node("target", "target", "mongo", "live_orders", Map.of(
                        "rename", Map.of("prefix", "live_"), "tableMappings", List.of(
                                Map.of("sourceTable", "src.orders", "targetTable", "archive"))), Map.of())),
                List.of(new PipelineDraft.Edge("o-v", "o", "v"), new PipelineDraft.Edge("s-t", "s", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        for (long revision : List.of(1L, 2L)) {
            var draft = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    Instant.EPOCH, Instant.EPOCH, "author");
            if (unavailable || sibling.equals("missing")) {
                var error = unavailable ? io.tapstate.core.dsl.DslError.MISSING_REFERENCE : ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED;
                assertThat(new DraftModelPlanner(store).plan(draft, Set.of("target"))).singleElement().satisfies(plan -> {
                    assertThat(plan.diagnostic()).isEqualTo(error.code());
                    assertThat(plan.deriveJson()).isNull();
                });
                var branch = new io.tapstate.control.core.PipelineDraftCompiler().compileGraphModelBranch(draft, "target");
                var inputs = new DraftModelInputs(store.artifacts(), store.schemas());
                assertThatThrownBy(() -> new StoreBackedDagSource(store).forDraftModels(inputs)
                        .draftModelOutputs("target", branch, inputs, null)).isInstanceOfSatisfying(TapstateException.class,
                                failure -> {
                                    assertThat(failure.code()).isEqualTo(error);
                                    assertThat(failure.args()).containsEntry(unavailable ? "ref" : "source", "other");
                                });
                continue;
            }
            var expected = sibling.equals("src.orders") ? "live_orders" : "archive";
            assertThat(new DraftModelPlanner(store).plan(draft, Set.of("target"))).singleElement().satisfies(plan -> {
                assertThat(plan.diagnostic()).isNull();
                assertThat(plan.output().table()).isEqualTo(expected);
            });
            var pipeline = new io.tapstate.control.core.PipelineDraftCompiler().compile(draft);
            assertThat(new StoreBackedDagSource(store).writeTargets(pipeline)).anySatisfy(output ->
                    assertThat(output.table()).isEqualTo(expected));
        }
    }

    private static void seed(InMemoryStorePort store, String source, String... tables) {
        store.artifacts().save(new SourceResource(source, null, "mysql", Map.of("host", "test"), SourceMode.CDC,
                java.util.Arrays.stream(tables).<TableRef>map(TableRef::literal).toList(), null, null));
        var models = java.util.Arrays.stream(tables).map(name -> new SourceTable(name,
                List.of(new SourceField("id", "bigint", TapstateType.INT64)), List.of("id"), List.of())).toList();
        store.schemas().save(new DiscoveredSourceModel(source, "mysql", 1, new SourceModel(models)));
    }
}
