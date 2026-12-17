package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConnection;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.MongoStorePort;
import io.tapstate.control.core.DraftModelRefresh.PlannedOutput;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.NodeColumns;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.runtime.probe.PipelinePreviewRequest.DraftModelSelection;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresCloudReleaseInputs;
import io.tapstate.testsupport.RequiresDocker;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Observe real derivation calls after ordinary saves; there is no Builder or node-model query driving the worker. */
@RequiresDocker
@RequiresCloudReleaseInputs
class DraftModelSaveRefreshIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"", "maxPoolSize=3&waitQueueTimeoutMS=4000", "maxPoolSize=2&waitQueueTimeoutMS=4000", "maxPoolSize=1&timeoutMS=5000"})
    void sameShapeSourceSwapRefreshesOnlyTheAffectedBranchWithoutAQuery(String options) throws Exception {
        String database = "draft_models_" + java.util.UUID.randomUUID().toString().replace("-", "");
        String uri = MONGO.getReplicaSetUrl(database);
        if (!options.isEmpty()) uri += (uri.contains("?") ? "&" : "?") + options;
        try (var connection = new MongoConnection(new MongoConnectionSettings(uri,
                null, Duration.ofSeconds(5), "draft-model-refresh-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, database + "_state");
            seed(store, "salesdb", List.of("orders", "returns"));
            seed(store, "people", List.of("contacts"));
            var planner = new DraftModelPlanner(store);
            var calls = new ConcurrentHashMap<String, AtomicInteger>();
            try (var worker = new DraftModelWorker(store, draft -> planner.plan(draft, null).stream()
                    .map(plan -> observed(plan, calls)).toList(), Clock.systemUTC())) {
                worker.start();
                assertThat(store.drafts().create(draft(1, "orders"))).isEqualTo(PipelineDraftMutation.CREATED);
                var first = awaitReady(store.draftModels(), 1);
                assertThat(calls.get("salesFilter").get()).isOne();
                assertThat(calls.get("peopleFilter").get()).isOne();
                calls.clear();
                assertThat(store.drafts().replace("sync", 1, draft(2, "returns"))).isEqualTo(PipelineDraftMutation.REPLACED);
                var second = awaitReady(store.draftModels(), 2);
                assertThat(calls.get("salesFilter").get()).isOne();
                assertThat(calls).doesNotContainKey("peopleFilter");
                var people = new DraftModelStore.Output("contactsTarget", "archive_people", "contacts");
                assertThat(second.get(people)).isEqualTo(first.get(people));
                var oldSales = new DraftModelStore.Output("salesTarget", "archive_sales", "orders");
                var newSales = new DraftModelStore.Output("salesTarget", "archive_sales", "returns");
                assertThat(second).doesNotContainKey(oldSales);
                assertThat(second.get(newSales)).isNotNull().isNotEqualTo(first.get(oldSales));
                var snapshot = store.draftModels().get("sync", Set.of(second.get(newSales))).get(second.get(newSales));
                assertThat(snapshot.modelJson()).contains("salesdb.returns", "id");
                System.out.println("Saved source swap actual NodeColumns.of counts: salesFilter="
                        + calls.get("salesFilter").get() + ", peopleFilter=0");
            }
        }
    }

    @Test void changingOneTableInAMultiTableSourceReusesTheSiblingThroughTheSameFilter() throws Exception {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("draft_shared_source"),
                null, Duration.ofSeconds(5), "draft-shared-source-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, "draft_shared_source_state");
            seed(store, "salesdb", List.of("orders", "contacts", "returns"));
            var planner = new DraftModelPlanner(store);
            var calls = new ConcurrentHashMap<String, ConcurrentHashMap<String, AtomicInteger>>();
            try (var worker = new DraftModelWorker(store, draft -> planner.plan(draft, null).stream()
                    .map(plan -> observed(plan, calls.computeIfAbsent(String.valueOf(plan.output().stream()),
                            stream -> new ConcurrentHashMap<>()))).toList(), Clock.systemUTC())) {
                worker.start();
                assertThat(store.drafts().create(sharedSource(1, "orders", "true"))).isEqualTo(PipelineDraftMutation.CREATED);
                var first = awaitReady(store.draftModels(), 1, 6);
                assertThat(calls.get("contacts").get("filter").get()).isOne();
                assertThat(calls.get("orders").get("filter").get()).isOne();
                calls.clear();
                assertThat(store.drafts().replace("sync", 1, sharedSource(2, "returns", "true"))).isEqualTo(PipelineDraftMutation.REPLACED);
                var next = awaitReady(store.draftModels(), 2, 6);
                System.out.println("After replacing one shared Filter input, actual NodeColumns.of by stream: " + calls);
                var contacts = new DraftModelStore.Output("target", "contacts", "contacts");
                assertThat(next).containsEntry(contacts, first.get(contacts));
                assertThat(next).doesNotContainKey(new DraftModelStore.Output("target", "orders", "orders"));
                assertThat(next).containsKey(new DraftModelStore.Output("target", "returns", "returns"));
                assertThat(calls.get("contacts")).doesNotContainKey("filter");
                assertThat(calls.get("returns").get("filter").get()).isOne();
                for (var node : List.of("source", "filter")) {
                    var output = new DraftModelStore.Output(node, "contacts", "contacts");
                    assertThat(next).containsEntry(output, first.get(output));
                }
                calls.clear();
                assertThat(store.drafts().replace("sync", 2, sharedSource(3, "returns", "false"))).isEqualTo(PipelineDraftMutation.REPLACED);
                var both = awaitReady(store.draftModels(), 3, 6);
                for (String table : List.of("contacts", "returns")) {
                    var output = new DraftModelStore.Output("target", table, table);
                    assertThat(both.get(output)).isNotEqualTo(next.get(output));
                    assertThat(calls.get(table).get("filter").get()).isOne();
                }
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void removingTheRawStreamPreservesItsSeparateAggregateOutput(boolean throughFilter) throws Exception {
        String database = throughFilter ? "draft_mixed_filter" : "draft_mixed_target";
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl(database),
                null, Duration.ofSeconds(5), "draft-aggregate-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, database + "_state");
            seed(store, "salesdb", List.of("orders"));
            var planner = new DraftModelPlanner(store);
            var calls = new ConcurrentHashMap<String, AtomicInteger>();
            try (var worker = new DraftModelWorker(store, draft -> planner.plan(draft, null).stream()
                    .map(plan -> observed(plan, calls)).toList(), Clock.systemUTC())) {
                worker.start();
                assertThat(store.drafts().create(aggregateWithRawBranch(1, throughFilter))).isEqualTo(PipelineDraftMutation.CREATED);
                var first = awaitReady(store.draftModels(), 1, throughFilter ? 6 : 5);
                var raw = new DraftModelStore.Output("target", "orders", "orders");
                var grouped = new DraftModelStore.Output("target", "grouped", "grouped");
                assertThat(first).containsKeys(raw, grouped);
                calls.clear();
                assertThat(store.drafts().replace("sync", 1, aggregateWithRawBranch(2, throughFilter)))
                        .isEqualTo(PipelineDraftMutation.REPLACED);
                var second = awaitReady(store.draftModels(), 2, 4);
                assertThat(second).doesNotContainKey(raw).containsEntry(grouped, first.get(grouped));
                assertThat(calls).isEmpty();

                assertThat(store.drafts().replace("sync", 2, aggregateWithRawBranch(3, throughFilter)))
                        .isEqualTo(PipelineDraftMutation.REPLACED);
                var changed = awaitReady(store.draftModels(), 3, 4);
                assertThat(changed.get(grouped)).isNotEqualTo(second.get(grouped));
                assertThat(calls.get("filter").get()).isPositive();
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"filter", "map", "js", "aggregate", "filter-before-aggregate", "map-before-aggregate", "js-before-aggregate"})
    void savingAChainRunsEachRowTransformOnceAcrossItsNodeAndTargetModels(String kind) throws Exception {
        String database = "draft_" + kind + "_chain";
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl(database),
                null, Duration.ofSeconds(5), "draft-chain-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, database + "_state");
            seed(store, "salesdb", List.of("orders"));
            var planner = new DraftModelPlanner(store);
            var calls = new ConcurrentHashMap<String, AtomicInteger>();
            java.util.function.Function<PipelineDraft, List<PlannedOutput>> observed = draft -> planner.plan(draft, null).stream()
                    .map(plan -> observed(plan, calls))
                    .map(plan -> kind.startsWith("js") ? observeFirstScript(plan, calls) : plan).toList();
            assertThat(store.drafts().create(chain(1, kind))).isEqualTo(PipelineDraftMutation.CREATED);
            Map<DraftModelStore.Output, String> first;
            try (var worker = new DraftModelWorker(store, observed, Clock.systemUTC())) {
                worker.start();
                first = awaitReady(store.draftModels(), 1, 4);
                assertThat(calls.get("first").get()).isOne();
                assertThat(calls.get("second").get()).isOne();
            }
            calls.clear();
            assertThat(store.drafts().replace("sync", 1, chain(2, kind))).isEqualTo(PipelineDraftMutation.REPLACED);
            try (var worker = new DraftModelWorker(store, observed, Clock.systemUTC())) {
                worker.start();
                var next = awaitReady(store.draftModels(), 2, 4);
                for (var entry : first.entrySet()) {
                    if (Set.of("source", "first").contains(entry.getKey().node())) {
                        assertThat(next).containsEntry(entry.getKey(), entry.getValue());
                    } else {
                        assertThat(next.get(entry.getKey())).isNotEqualTo(entry.getValue());
                    }
                }
                assertThat(calls).doesNotContainKey("first");
                assertThat(calls.get("second").get()).isOne();
                var target = next.keySet().stream().filter(output -> output.node().equals("target")).findFirst().orElseThrow();
                String expected = planner.plan(chain(2, kind), Set.of("target")).getFirst().deriveJson().get();
                String stored = store.draftModels().get("sync", Set.of(next.get(target))).get(next.get(target)).modelJson();
                assertThat(stored).isEqualTo(expected);
                if ("map".equals(kind)) assertThat(stored).contains("order_no");
                if (kind.startsWith("js")) {
                    var cases = new com.fasterxml.jackson.databind.ObjectMapper().readTree(stored).at("/scriptExits/first");
                    var names = new java.util.ArrayList<String>();
                    cases.fieldNames().forEachRemaining(names::add);
                    assertThat(names).containsExactlyElementsOf(java.util.Arrays.stream(io.tapstate.core.dsl.JsNodeModel.Case.values())
                            .map(Enum::name).toList());
                    if ("js".equals(kind)) assertThat(stored).contains("status", "vip_code");
                }
                if ("aggregate".equals(kind)) assertThat(stored).contains("group_id", "counted");
                if (kind.endsWith("-before-aggregate")) assertThat(stored).contains("group_id", "recounted").doesNotContain("\"counted\"");
            }
        }
    }

    @Test void planningNestLandingTablesNeverDerivesTheRowModelsBehindItsAliases() {
        String database = "draft_nest_alias_names";
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl(database),
                null, Duration.ofSeconds(5), "draft-nest-names-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, database + "_state");
            seed(store, "salesdb", List.of("orders", "items"));
            var nodes = List.of(
                    new PipelineDraft.Node("orders", "source", "salesdb", "orders", Map.of(), Map.of()),
                    new PipelineDraft.Node("items", "source", "salesdb", "items", Map.of(), Map.of()),
                    new PipelineDraft.Node("order_rows", "filter", null, null, Map.of("expr", "true"), Map.of()),
                    new PipelineDraft.Node("item_rows", "filter", null, null, Map.of("expr", "true"), Map.of()),
                    new PipelineDraft.Node("nested", "nest", null, null, Map.of("from", Map.of("o", "order_rows", "i", "item_rows"),
                            "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of(Map.of("from", "i", "as", "array",
                                    "path", "items", "on", Map.of("id", "id"), "key", List.of("id"))))), Map.of("editorKind", "transform")),
                    new PipelineDraft.Node("target", "target", null, null, Map.of(), Map.of()));
            var graph = new PipelineDraft.Graph(nodes, List.of(
                    new PipelineDraft.Edge("o", "orders", "order_rows"), new PipelineDraft.Edge("i", "items", "item_rows"),
                    new PipelineDraft.Edge("ro", "order_rows", "nested"), new PipelineDraft.Edge("ri", "item_rows", "nested"),
                    new PipelineDraft.Edge("out", "nested", "target")), new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("sync", 1, 1, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                    null, Instant.EPOCH, Instant.EPOCH, "author");
            var calls = new ConcurrentHashMap<String, AtomicInteger>();
            try (var recording = countRules(calls)) {
                var plans = new DraftModelPlanner(store).plan(draft, Set.of("target"));
                assertThat(plans).singleElement().satisfies(plan -> {
                    assertThat(plan.diagnostic()).isNull();
                    assertThat(plan.output().table()).isEqualTo("orders");
                });
                assertThat(calls).isEmpty();
            }
        }
    }

    private static PipelineDraft chain(int revision, String kind) {
        String first = kind.replace("-before-aggregate", "");
        String group = first.equals("map") ? "order_no" : "id";
        var second = kind.endsWith("-before-aggregate")
                ? new PipelineDraft.Node("second", "aggregate", null, null, Map.of("key", List.of(group),
                        "groupBy", Map.of("group_id", "$" + group),
                        "fields", Map.of(revision == 1 ? "counted" : "recounted", Map.of("count", true))), Map.of("editorKind", "transform"))
                : new PipelineDraft.Node("second", "filter", null, null, Map.of("expr", revision == 1 ? "true" : "false"), Map.of());
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "salesdb", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("first", first, null, null, switch (first) {
                    case "map" -> Map.of("fields", Map.of("order_no", Map.of("sourceField", "id")));
                    case "aggregate" -> Map.of("key", List.of("id"), "groupBy", Map.of("group_id", "$id"),
                            "fields", Map.of("counted", Map.of("count", true)));
                    case "js" -> Map.of("script", """
                            function process(r, c) {
                                if (!r.after) return r;
                                r.after.status = 'new';
                                if (r.after.id) { c.emit(r); r.after.vip_code = null; }
                                return r;
                            }
                            """);
                    default -> Map.of("expr", "true");
                }, Map.of("editorKind", "transform")),
                second,
                new PipelineDraft.Node("target", "target", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("1", "source", "first"), new PipelineDraft.Edge("2", "first", "second"),
                        new PipelineDraft.Edge("3", "second", "target")), new PipelineDraft.Viewport(0, 0, 1));
        return new PipelineDraft("sync", 1, revision, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                null, Instant.EPOCH, Instant.EPOCH.plusSeconds(revision), "author");
    }

    private static PlannedOutput observeFirstScript(PlannedOutput plan, ConcurrentHashMap<String, AtomicInteger> calls) {
        if (plan.deriveJson() == null) return plan;
        return new PlannedOutput(plan.output(), plan.inputFingerprint(), null, () -> {
            try (var recording = Mockito.mockStatic(io.tapstate.core.dsl.JsNodeModel.class, invocation -> {
                if ("derive".equals(invocation.getMethod().getName())) calls.computeIfAbsent("first", ignored -> new AtomicInteger()).incrementAndGet();
                return invocation.callRealMethod();
            })) {
                return plan.deriveJson().get();
            }
        }, plan.members(), plan.rule(), plan.checkpoint());
    }

    private static PipelineDraft aggregateWithRawBranch(int revision, boolean throughFilter) {
        var nodes = List.of(
                new PipelineDraft.Node("source", "source", "salesdb", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("aggregate", "aggregate", null, null, Map.of("key", List.of("id"),
                        "groupBy", Map.of("group_id", "$id"), "fields", Map.of(revision == 3 ? "total" : "counted", Map.of("count", true))),
                        Map.of("editorKind", "transform", "stepId", "grouped")),
                new PipelineDraft.Node("filter", "filter", null, null, Map.of("expr", "true"), Map.of()),
                new PipelineDraft.Node("target", "target", null, null, Map.of(), Map.of()));
        var edges = new java.util.ArrayList<>(List.of(new PipelineDraft.Edge("source-agg", "source", "aggregate"),
                new PipelineDraft.Edge("agg-filter", "aggregate", "filter"),
                new PipelineDraft.Edge("filter-target", "filter", "target")));
        if (revision == 1) edges.add(new PipelineDraft.Edge("raw", "source", throughFilter ? "filter" : "target"));
        var graph = new PipelineDraft.Graph(nodes, edges, new PipelineDraft.Viewport(0, 0, 1));
        return new PipelineDraft("sync", 1, revision, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                null, Instant.EPOCH, Instant.EPOCH.plusSeconds(revision), "author");
    }

    private static PipelineDraft sharedSource(int revision, String changingTable, String filter) {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "salesdb", null,
                        Map.of("tables", List.of(changingTable, "contacts")), Map.of()),
                new PipelineDraft.Node("filter", "filter", null, null, Map.of("expr", filter), Map.of()),
                new PipelineDraft.Node("target", "target", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("source-filter", "source", "filter"),
                        new PipelineDraft.Edge("filter-target", "filter", "target")), new PipelineDraft.Viewport(0, 0, 1));
        return new PipelineDraft("sync", 1, revision, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                null, Instant.EPOCH, Instant.EPOCH.plusSeconds(revision), "author");
    }

    @Test void aSecondForwardedNestContributesFieldsAndIdentityToTheSameArrivingStream() {
        var store = new InMemoryStorePort();
        seed(store, "salesdb", List.of("orders"));
        var fields = List.of(new SourceField("id", "bigint", TapstateType.INT64),
                new SourceField("tag", "bigint", TapstateType.INT64));
        store.schemas().save(new DiscoveredSourceModel("salesdb", "mysql", 1,
                new SourceModel(List.of(new SourceTable("orders", fields, List.of("id"), List.of())))));
        var planner = new DraftModelPlanner(store);
        var ids = new java.util.HashSet<String>();
        for (boolean addTag : List.of(false, true)) {
            var nodes = new java.util.ArrayList<PipelineDraft.Node>();
            var edges = new java.util.ArrayList<PipelineDraft.Edge>();
            nodes.add(new PipelineDraft.Node("source", "source", "salesdb", "orders", Map.of(), Map.of()));
            nodes.add(new PipelineDraft.Node("target", "target", null, null, Map.of(), Map.of()));
            for (String route : List.of("left", "right")) {
                nodes.add(new PipelineDraft.Node(route, "nest", null, null, Map.of("from", Map.of("o", "salesdb.orders"),
                        "root", Map.of("from", "o", "key", List.of("id"))), Map.of("editorKind", "transform")));
                var projection = new java.util.LinkedHashMap<String, Object>();
                projection.put("id", Map.of("sourceField", "id"));
                if (addTag && route.equals("right")) projection.put("extra_tag", Map.of("sourceField", "tag"));
                nodes.add(new PipelineDraft.Node(route + "Map", "map", null, null, Map.of("fields", projection), Map.of()));
                edges.add(new PipelineDraft.Edge(route + "In", "source", route));
                edges.add(new PipelineDraft.Edge(route + "Project", route, route + "Map"));
                edges.add(new PipelineDraft.Edge(route + "Out", route + "Map", "target"));
            }
            var graph = new PipelineDraft.Graph(nodes, edges, new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("sync", 1, 1, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                    null, Instant.EPOCH, Instant.EPOCH, "author");
            var plans = planner.plan(draft, Set.of("target"));
            assertThat(plans).hasSize(1);
            var plan = plans.getFirst();
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.output().stream()).isEqualTo("orders");
            assertThat(plan.deriveJson().get().contains("\"extra_tag\"")).isEqualTo(addTag);
            assertThat(ids.add(plan.modelId())).isTrue();
        }
    }

    @Test void forwardedNestKeepsItsArrivingStreamAndDownstreamProjection() {
        var store = new InMemoryStorePort();
        seed(store, "salesdb", List.of("orders"));
        var planner = new DraftModelPlanner(store);
        var ids = new java.util.HashSet<String>();
        for (var name : List.of("external_id", "changed_id")) {
            var nodes = List.of(
                    new PipelineDraft.Node("source", "source", "salesdb", "orders", Map.of(), Map.of()),
                    new PipelineDraft.Node("forwarded", "nest", null, null, Map.of("from", Map.of("o", "salesdb.orders"),
                            "root", Map.of("from", "o", "key", List.of("id"))), Map.of("editorKind", "transform")),
                    new PipelineDraft.Node("project", "map", null, null,
                            Map.of("fields", Map.of(name, Map.of("sourceField", "id"))), Map.of()),
                    new PipelineDraft.Node("target", "target", null, null, Map.of(), Map.of()));
            var graph = new PipelineDraft.Graph(nodes, List.of(new PipelineDraft.Edge("in", "source", "forwarded"),
                    new PipelineDraft.Edge("out", "forwarded", "project"), new PipelineDraft.Edge("write", "project", "target")),
                    new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("sync", 1, 1, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                    null, Instant.EPOCH, Instant.EPOCH, "author");
            var plan = planner.plan(draft, Set.of("target")).getFirst();
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.output().stream()).isEqualTo("orders");
            assertThat(plan.deriveJson().get()).contains(name);
            assertThat(ids.add(plan.modelId())).isTrue();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"hist.orders", "db.orders", "orders", "/ord.*/", "hist", "db"})
    void explicitInputsWithoutCanvasEdgesReachTheSavedProducerAndTarget(String from) throws Exception {
        String database = "draft_explicit_" + java.util.UUID.randomUUID().toString().replace("-", "");
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl(database),
                null, Duration.ofSeconds(5), "draft-explicit-input-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, database + "_state");
            seed(store, "db", List.of("orders"));
            seed(store, "other", List.of("contacts"));
            var graph = new PipelineDraft.Graph(List.of(
                    new PipelineDraft.Node("s", "source", "db", "orders", Map.of(), Map.of("sourceAlias", "hist")),
                    new PipelineDraft.Node("unused", "source", "other", "contacts", Map.of(), Map.of()),
                    new PipelineDraft.Node("u", "union", null, null, Map.of("from", List.of(from)), Map.of()),
                    new PipelineDraft.Node("target", "target", "out", null, Map.of(), Map.of())),
                    List.of(new PipelineDraft.Edge("deliver", "u", "target")), new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("sync", 1, 1, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                    null, Instant.EPOCH, Instant.EPOCH, "author");
            new io.tapstate.control.core.PipelineDraftCompiler().compile(draft);
            var planner = new DraftModelPlanner(store);
            assertThat(store.drafts().create(draft)).isEqualTo(PipelineDraftMutation.CREATED);
            var refresh = new io.tapstate.control.core.DraftModelRefresh(store.draftModels(),
                    candidate -> planner.plan(candidate, null), Clock.systemUTC());
            refresh.refresh(draft);
            var saved = awaitReady(store.draftModels(), 1, 4);
            var plans = planner.plan(draft, Set.of("u", "target"));
            assertThat(plans).extracting(plan -> plan.output().node()).containsExactlyInAnyOrder("u", "target");
            for (var plan : plans) {
                assertThat(plan.diagnostic()).as("%s through %s", from, plan.output()).isNull();
                assertThat(plan.output().stream()).isEqualTo("orders");
                assertThat(saved).containsEntry(plan.output(), plan.modelId());
                var snapshot = store.draftModels().get("sync", Set.of(plan.modelId())).get(plan.modelId());
                assertThat(snapshot.modelJson()).contains("db.orders").doesNotContain("other.contacts");
            }
        }
    }

    @Test void dottedStepReferenceKeepsTheProjectedFieldInTheTargetModel() {
        var store = new InMemoryStorePort();
        seed(store, "db", List.of("orders"));
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s", "source", "db", "orders", Map.of(), Map.of("sourceAlias", "hist")),
                new PipelineDraft.Node("project", "map", null, null,
                        Map.of("fields", Map.of("projected_id", Map.of("sourceField", "id"))), Map.of("stepId", "projected.orders")),
                new PipelineDraft.Node("u", "union", null, null, Map.of("from", List.of("projected.orders")), Map.of()),
                new PipelineDraft.Node("target", "target", "out", null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("in", "s", "project"), new PipelineDraft.Edge("out", "u", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("sync", 1, 1, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                null, Instant.EPOCH, Instant.EPOCH, "author");
        var plan = new DraftModelPlanner(store).plan(draft, Set.of("target")).getFirst();
        assertThat(plan.diagnostic()).isNull();
        assertThat(plan.deriveJson().get()).contains("projected_id");
    }

    @Test void unionOnlySourceNotificationsReachWizardBranchesAndTargets() {
        var store = new InMemoryStorePort();
        var deps = new DraftSourceDependencies();
        seed(store, "salesdb", List.of("orders"));
        seed(store, "history", List.of("previous"));
        var root = new PipelineDraft.Root("root", "salesdb", "orders", List.of("id"), List.of(
                new PipelineDraft.Transform("combine", "union", Map.of("from", List.of("history.previous")))));
        var child = new PipelineDraft.Related("child", "root", "childdb", "rows",
                new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("id", "id")),
                        PipelineDraft.Shape.ARRAY, "children", List.of("id")), List.of(
                        new PipelineDraft.Transform("older", "union", Map.of("from", List.of("legacy.rows")))));
        var step = new PipelineDraft.Transform("final", "union", Map.of("from", List.of("archive.other")));
        for (boolean named : List.of(false, true)) {
            var output = new PipelineDraft.Output("atlas", named ? Map.of("syncId", "root", "table", "out") : Map.of("syncId", "root"));
            var wizard = new PipelineDraft.Wizard(root, List.of(child), List.of(step), output);
            var draft = new PipelineDraft("sync", 1, 1, PipelineDraft.Mode.WIZARD, "sync", null, null, wizard, null, null,
                    null, Instant.EPOCH, Instant.EPOCH, "author");
            deps.update("sync", draft);
            for (String source : List.of("history", "legacy", "archive")) {
                assertThat(deps.consumers(List.of(source))).containsExactly("sync");
            }
            var plans = new DraftModelPlanner(store).plan(draft, Set.of("root"));
            if (named) assertThat(plans.getFirst().diagnostic()).isEqualTo("duplicate-wizard-output-identity");
            else assertThat(plans).extracting(plan -> plan.output().stream()).containsExactlyInAnyOrder("orders", "previous");
        }
        deps.update("sync", null);
        assertThat(deps.consumers(List.of("history", "legacy", "archive"))).isEmpty();
    }

    @Test void stableFeedResetsOnlyItsOwnReconnectDelay() {
        var saves = new DraftModelWorker.FeedRetry();
        var sources = new DraftModelWorker.FeedRetry();
        for (long delay : List.of(1000L, 2000L, 4000L, 8000L, 16000L, 30000L, 30000L)) {
            assertThat(saves.afterFailure(0)).isEqualTo(delay);
            assertThat(sources.afterFailure(0)).isEqualTo(delay);
        }
        saves.connected(0);
        assertThat(saves.afterFailure(Duration.ofSeconds(29).toNanos())).isEqualTo(30000);
        saves.connected(Duration.ofSeconds(60).toNanos());
        assertThat(saves.afterFailure(Duration.ofSeconds(90).toNanos())).isEqualTo(1000);
        assertThat(saves.afterFailure(Duration.ofSeconds(150).toNanos())).isEqualTo(2000);
        assertThat(sources.afterFailure(Duration.ofSeconds(150).toNanos())).isEqualTo(30000);
    }

    @Test void delayedRetriesDoNotFillTheSaveInbox() throws Exception {
        var store = Mockito.mock(StorePort.class);
        var drafts = Mockito.mock(PipelineDraftStore.class);
        var feed = Mockito.mock(PipelineDraftStore.RevisionFeed.class);
        var models = Mockito.mock(DraftModelStore.class);
        Mockito.when(store.drafts()).thenReturn(drafts);
        Mockito.when(store.draftModels()).thenReturn(models);
        Mockito.when(store.schemas()).thenReturn(Mockito.mock(SchemaStore.class));
        Mockito.when(store.schemas().watchPublications()).thenThrow(UnsupportedOperationException.class);
        Mockito.when(drafts.watchSourceDefinitions()).thenThrow(UnsupportedOperationException.class);
        Mockito.when(drafts.watchPipelineDefinitions()).thenThrow(UnsupportedOperationException.class);
        Mockito.when(drafts.watchRevisions()).thenReturn(feed);
        var backlog = java.util.stream.IntStream.range(0, 129)
                .mapToObj(i -> new PipelineDraftStore.RevisionFeed.Notice("failed" + i, 1L, false)).toList();
        var healthy = new PipelineDraftStore.RevisionFeed.Notice("healthy", 1L, false);
        Mockito.when(feed.poll()).thenReturn(backlog).thenReturn(List.of(healthy)).thenThrow(UnsupportedOperationException.class);
        var reached = new java.util.concurrent.CountDownLatch(1);
        Mockito.when(drafts.get(Mockito.anyString())).thenAnswer(call -> {
            if (!"healthy".equals(call.getArgument(0))) throw new IllegalStateException("unavailable definition");
            reached.countDown();
            return java.util.Optional.empty();
        });
        try (var worker = new DraftModelWorker(store, ignored -> List.of(), Clock.fixed(Instant.EPOCH, java.time.ZoneOffset.UTC))) {
            worker.start();
            assertThat(reached.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test void removingAndRestoringASourceRefreshesItsConsumersWithoutEditingTheDraft() throws Exception {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("definition_changes"),
                null, Duration.ofSeconds(5), "definition-changes"))) {
            connection.verify();
            var store = new MongoStorePort(connection, "definition_changes_state");
            seed(store, "salesdb", List.of("orders"));
            seed(store, "people", List.of("contacts"));
            var sales = store.artifacts().get("salesdb").orElseThrow();
            var planner = new DraftModelPlanner(store);
            var calls = new ConcurrentHashMap<String, AtomicInteger>();
            try (var worker = new DraftModelWorker(store, draft -> planner.plan(draft, null).stream()
                    .map(plan -> observed(plan, calls)).toList(), Clock.systemUTC())) {
                worker.start();
                assertThat(store.drafts().create(draft(1, "orders"))).isEqualTo(PipelineDraftMutation.CREATED);
                var first = awaitReady(store.draftModels(), 1);
                calls.clear();
                assertThat(store.artifacts().delete("salesdb", io.tapstate.core.model.canonical.CanonicalHash.of(sales)))
                        .isEqualTo(ArtifactMutation.DELETED);
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).until(() -> {
                    var view = store.draftModels().readNodes("sync", 1, Set.of("salesTarget"), null).orElseThrow();
                    return view.progress().stream().anyMatch(row -> row.phase() == DraftModelStore.Phase.BLOCKED);
                });
                assertThat(store.artifacts().create(sales)).isEqualTo(ArtifactMutation.CREATED);
                assertThat(awaitReady(store.draftModels(), 1)).isEqualTo(first);
                assertThat(calls).doesNotContainKey("peopleFilter");
            }
        }
    }

    @Test void restoringBasePipelineArtifactUnblocksSavedArtifactDriftWithoutEditingTheDraft() throws Exception {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("pipeline_drift"),
                null, Duration.ofSeconds(5), "pipeline-drift"))) {
            connection.verify();
            var store = new MongoStorePort(connection, "pipeline_drift_state");
            seed(store, "salesdb", List.of("orders"));
            seed(store, "people", List.of("contacts"));
            var parser = new io.tapstate.core.dsl.DslParser();
            var artifactA = parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: sync
                    source: [salesdb, people]
                    view:
                      id: orders_view
                      from: salesdb.orders
                      primary_key: id
                    """);
            var artifactB = parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: sync
                    source:
                      - { id: salesdb, as: alt_sales, nodeConfig: { preImage: true } }
                      - people
                    view:
                      id: orders_view
                      from: alt_sales.orders
                      primary_key: id
                    """);
            String hashA = io.tapstate.core.model.canonical.CanonicalHash.of(artifactA);
            assertThat(store.artifacts().create(artifactA)).isEqualTo(ArtifactMutation.CREATED);

            var template = draft(1, "orders");
            var basedDraft = new PipelineDraft(template.pipelineId(), template.schemaVersion(), template.revision(),
                    template.mode(), template.name(), template.description(), template.graph(), template.wizard(),
                    hashA, 1L, hashA, template.createdAt(), template.updatedAt(), template.updatedBy());
            var planner = new DraftModelPlanner(store);
            try (var worker = new DraftModelWorker(store, draft -> planner.plan(draft, null), Clock.systemUTC())) {
                worker.start();
                assertThat(store.drafts().create(basedDraft)).isEqualTo(PipelineDraftMutation.CREATED);
                var first = awaitReady(store.draftModels(), 1);

                assertThat(store.artifacts().replace("sync", hashA, artifactB)).isEqualTo(ArtifactMutation.REPLACED);
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).until(() -> {
                    var view = store.draftModels().readNodes("sync", 1, Set.of("salesTarget"), null).orElseThrow();
                    return view.progress().stream().anyMatch(row -> row.phase() == DraftModelStore.Phase.BLOCKED
                            && "artifact-drift".equals(row.diagnostic()));
                });

                String hashB = io.tapstate.core.model.canonical.CanonicalHash.of(artifactB);
                assertThat(store.artifacts().replace("sync", hashB, artifactA)).isEqualTo(ArtifactMutation.REPLACED);
                assertThat(awaitReady(store.draftModels(), 1)).isEqualTo(first);
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"nodes", "edges", "duplicate"})
    void invalidGraphFinishesWithoutRetryAndTheNextSaveCanRecover(String fault) throws Exception {
        String database = "draft_invalid_" + fault;
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl(database),
                null, Duration.ofSeconds(5), "draft-invalid-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, database + "_state");
            var baseline = draft(1, "orders");
            var nodes = new java.util.ArrayList<>(baseline.graph().nodes());
            var edges = new java.util.ArrayList<>(baseline.graph().edges());
            switch (fault) {
                case "nodes" -> {
                    while (nodes.size() < 513) nodes.add(new PipelineDraft.Node("n" + nodes.size(), "filter", null,
                            null, Map.of("expr", "true"), Map.of()));
                }
                case "edges" -> {
                    while (edges.size() < 2049) edges.add(new PipelineDraft.Edge("e" + edges.size(), "salesSource", "salesFilter"));
                }
                default -> nodes.add(nodes.getFirst());
            }
            var graph = new PipelineDraft.Graph(nodes, edges, baseline.graph().viewport());
            var invalid = new PipelineDraft("sync", 1, 1, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                    null, baseline.createdAt(), baseline.updatedAt(), "author");
            assertThat(store.drafts().create(invalid)).isEqualTo(PipelineDraftMutation.CREATED);
            var planner = new DraftModelPlanner(store);
            var refresh = new io.tapstate.control.core.DraftModelRefresh(store.draftModels(),
                    draft -> planner.plan(draft, null), Clock.systemUTC());
            var models = new io.tapstate.control.core.DraftNodeModels(store::draftModels, planner::plan);
            var saved = store.drafts().get("sync").orElseThrow();
            assertThat(refresh.refresh(saved)).isNull();
            var generation = store.draftModels().current("sync").orElseThrow();
            var selected = Set.of("salesTarget", "missing");
            var view = store.draftModels().readNodes("sync", 1, selected, null).orElseThrow();
            assertThat(view.manifestComplete()).isTrue();
            if (!fault.equals("duplicate")) assertThat(view.progress()).isEmpty();
            for (var answer : List.of(models.saved(saved, selected, "saved", "archive_sales"),
                    models.candidate(saved, selected, "candidate", "archive_sales"))) {
                assertThat(answer.outputs()).hasSize(2).allSatisfy(item -> {
                    assertThat(item.phase()).isEqualTo(DraftModelStore.Phase.BLOCKED);
                    assertThat(item.diagnostic()).isEqualTo(item.nodeId().equals("missing") ? "unknown-draft-node"
                            : fault.equals("duplicate") ? "invalid-draft-graph" : "draft-graph-too-large");
                });
            }
            assertThat(refresh.refresh(saved)).isNull();
            assertThat(store.draftModels().current("sync")).contains(generation);
            seed(store, "salesdb", List.of("orders"));
            seed(store, "people", List.of("contacts"));
            var repaired = draft(2, "orders");
            assertThat(store.drafts().replace("sync", 1, repaired)).isEqualTo(PipelineDraftMutation.REPLACED);
            assertThat(refresh.refresh(repaired)).isNull();
            assertThat(awaitReady(store.draftModels(), 2)).hasSize(6);
        }
    }

    @Test void addingAnIndependentConfiguredInputOnTheSameConnectionReusesTheExistingBranch() throws Exception {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("additional_input"),
                null, Duration.ofSeconds(5), "additional-input"))) {
            connection.verify();
            var store = new MongoStorePort(connection, "additional_input_state");
            seed(store, "salesdb", List.of("orders", "returns"));
            var planner = new DraftModelPlanner(store);
            var calls = new ConcurrentHashMap<String, AtomicInteger>();
            var refresh = new io.tapstate.control.core.DraftModelRefresh(store.draftModels(), draft -> planner.plan(draft, null)
                    .stream().map(plan -> observed(plan, calls)).toList(), Clock.systemUTC());
            var graph = draft(1, "orders").graph();
            var nodes = new java.util.ArrayList<>(graph.nodes().subList(0, 3));
            var configs = Map.of("salesSource", Map.<String, Object>of("preImage", false));
            for (int revision = 1; revision <= 2; revision++) {
                if (revision == 2) nodes.add(new PipelineDraft.Node("extra", "source", "salesdb", "returns", Map.of(), Map.of()));
                var edited = new PipelineDraft.Graph(nodes, graph.edges().subList(0, 2), graph.viewport(), configs);
                var draft = new PipelineDraft("sync", 1, revision, PipelineDraft.Mode.DAG, "sync", null, edited,
                        null, null, null, null, Instant.EPOCH, Instant.EPOCH.plusSeconds(revision), "author");
                calls.clear();
                assertThat(refresh.refresh(draft)).isNull();
                awaitReady(store.draftModels(), revision, nodes.size());
                if (revision == 1) assertThat(calls.get("salesFilter").get()).isOne();
                else assertThat(calls).doesNotContainKey("salesFilter");
            }
        }
    }

    @Test void deletingAndRecreatingADraftFencesTheRemovedRevisionWithoutABuilderQuery() throws Exception {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("draft_deletion"),
                null, Duration.ofSeconds(5), "draft-delete-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, "draft_deletion_state");
            seed(store, "salesdb", List.of("orders", "returns"));
            seed(store, "people", List.of("contacts"));
            var planner = new DraftModelPlanner(store);
            try (var worker = new DraftModelWorker(store, draft -> planner.plan(draft, null), Clock.systemUTC())) {
                worker.start();
                assertThat(store.drafts().create(draft(1, "orders"))).isEqualTo(PipelineDraftMutation.CREATED);
                var removed = Set.copyOf(awaitReady(store.draftModels(), 1).values());
                assertThat(store.drafts().delete("sync", 1)).isEqualTo(PipelineDraftMutation.DELETED);
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).until(() ->
                        store.draftModels().current("sync").filter(DraftModelStore.Refresh::retired).isPresent());
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).until(() ->
                        store.draftModels().existing("sync", removed).isEmpty());
                assertThat(store.drafts().create(draft(1, "returns"))).isEqualTo(PipelineDraftMutation.CREATED);
                var models = awaitReady(store.draftModels(), 2);
                assertThat(models).containsKey(new DraftModelStore.Output("salesTarget", "archive_sales", "returns"));
                assertThat(store.drafts().deletedRevision("sync")).isEmpty();
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void restartedWorkerPublishesLatestSaveBeforeOldAttemptReturns(boolean oldAttemptFails) throws Exception {
        String database = oldAttemptFails ? "late_failure" : "late_success";
        try (var left = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl(database),
                     null, Duration.ofSeconds(5), "original-worker"));
             var right = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl(database),
                     null, Duration.ofSeconds(5), "restarted-worker"));
             var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            left.verify();
            right.verify();
            var original = new MongoStorePort(left, database + "_state");
            var resumed = new MongoStorePort(right, database + "_state");
            seed(original, "salesdb", List.of("orders", "returns", "invoices"));
            seed(original, "people", List.of("contacts"));
            var oldDraft = draft(1, "orders");
            assertThat(original.drafts().create(oldDraft)).isEqualTo(PipelineDraftMutation.CREATED);
            var plan = new DraftModelPlanner(original).plan(oldDraft, Set.of("salesTarget")).getFirst();
            var entered = new java.util.concurrent.CountDownLatch(1);
            var release = new java.util.concurrent.CountDownLatch(1);
            var delayed = new PlannedOutput(plan.output(), plan.inputFingerprint(), null, () -> {
                entered.countDown();
                try {
                    if (!release.await(30, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("missing release");
                } catch (InterruptedException stopped) { throw new AssertionError(stopped); }
                if (oldAttemptFails) throw new IllegalStateException("old derivation failed");
                return plan.deriveJson().get();
            });
            var old = executor.submit(() -> new io.tapstate.control.core.DraftModelRefresh(original.draftModels(),
                    ignored -> List.of(delayed), Clock.systemUTC()).refresh(oldDraft));
            var planner = new DraftModelPlanner(resumed);
            try (var worker = new DraftModelWorker(resumed, draft -> planner.plan(draft, null), Clock.systemUTC())) {
                try {
                    assertThat(entered.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                    assertThat(original.drafts().replace("sync", 1, draft(2, "returns"))).isEqualTo(PipelineDraftMutation.REPLACED);
                    assertThat(original.drafts().replace("sync", 2, draft(3, "invoices"))).isEqualTo(PipelineDraftMutation.REPLACED);
                    worker.start();
                    var ids = awaitReady(resumed.draftModels(), 3);
                    var current = new DraftModelStore.Output("salesTarget", "archive_sales", "invoices");
                    assertThat(ids).containsKey(current);
                    release.countDown();
                    assertThat(old.get(10, java.util.concurrent.TimeUnit.SECONDS)).isNotNull();
                    var reader = new io.tapstate.control.core.DraftNodeModels(original::draftModels, planner::plan);
                    var saved = original.drafts().get("sync").orElseThrow();
                    var answer = reader.saved(saved, Set.of("salesTarget"), "saved", "archive_sales");
                    assertThat(answer.revision()).isEqualTo(3);
                    assertThat(answer.outputs()).singleElement().satisfies(item -> {
                        assertThat(item.phase()).isEqualTo(DraftModelStore.Phase.READY);
                        assertThat(item.stream()).isEqualTo("invoices");
                        assertThat(item.modelId()).isEqualTo(ids.get(current));
                        assertThat(item.diagnostic()).isNull();
                    });
                } finally { release.countDown(); }
            }
        }
    }

    @Test void twoQueriesAndASavedRefreshShareOneActualColdCalculation() throws Exception {
        try (var left = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("shared_draft"),
                     null, Duration.ofSeconds(5), "draft-calculation-one"));
             var right = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("shared_draft"),
                     null, Duration.ofSeconds(5), "draft-calculation-two"));
             var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            left.verify();
            right.verify();
            var store1 = new MongoStorePort(left, "shared_draft_state").draftModels();
            var store2 = new MongoStorePort(right, "shared_draft_state").draftModels();
            var started = new java.util.concurrent.CountDownLatch(1);
            var allowFinish = new java.util.concurrent.CountDownLatch(1);
            var calls = new AtomicInteger();
            var plan = new PlannedOutput(new DraftModelStore.Output("target", "archive", "orders"), "e".repeat(64), null, () -> {
                calls.incrementAndGet();
                started.countDown();
                try {
                    if (!allowFinish.await(15, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("missing release");
                } catch (InterruptedException interrupted) { throw new AssertionError(interrupted); }
                return io.tapstate.core.common.JsonWriter.write(Map.of("fields", List.of()));
            });
            var plans = List.of(plan);
            var first = executor.submit(() -> io.tapstate.control.core.DraftNodeModels.materialize(store1, "sync", 1, plans));
            try {
                assertThat(started.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                var second = io.tapstate.control.core.DraftNodeModels.materialize(store2, "sync", 1, plans);
                assertThat(second.getFirst().phase()).isEqualTo(DraftModelStore.Phase.DERIVING);
                var saved = new io.tapstate.control.core.DraftModelRefresh(store2, ignored -> plans, Clock.systemUTC());
                assertThat(saved.refresh(draft(1, "orders"))).isNotNull();
                assertThat(calls).hasValue(1);
            } finally { allowFinish.countDown(); }
            var modelId = first.get(10, java.util.concurrent.TimeUnit.SECONDS).getFirst().modelId();
            assertThat(modelId).isEqualTo(plan.modelId());
            var retry = new io.tapstate.control.core.DraftModelRefresh(store2, ignored -> plans,
                    Clock.offset(Clock.systemUTC(), Duration.ofSeconds(2)));
            assertThat(retry.refresh(draft(1, "orders"))).isNull();
            assertThat(store2.readNodes("sync", 1, Set.of("target")).orElseThrow().models()).containsOnlyKeys(modelId);
            assertThat(calls).hasValue(1);
        }
    }

    @Test void normalStartDerivesAndPinsCurrentFieldsWithAndWithoutAnEditSnapshot() {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("draft_start"),
                null, Duration.ofSeconds(5), "draft-start-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, "draft_start_state");
            seed(store, "salesdb", List.of("orders"));
            store.artifacts().save(new SourceResource("dest", null, "mongodb", Map.of("uri", "unused"), null, null, null, null));
            var draft = draft(1, "orders");
            var nodes = List.of(draft.graph().nodes().get(0), draft.graph().nodes().get(1),
                    new PipelineDraft.Node("salesTarget", "target", "dest", "archive_sales", Map.of(), Map.of()));
            var graph = new PipelineDraft.Graph(nodes, draft.graph().edges().subList(0, 2), draft.graph().viewport());
            var authored = new PipelineDraft("sync", 1, 1, draft.mode(), draft.name(), null, graph, null, null, null, null,
                    draft.createdAt(), draft.updatedAt(), "author");
            store.artifacts().save(new io.tapstate.control.core.PipelineDraftCompiler().compile(authored));
            OpenRingGenerations.forSources(store, "salesdb");
            var plans = new DraftModelPlanner(store).plan(authored, Set.of("salesFilter", "salesTarget"));
            var ids = plans.stream().map(PlannedOutput::modelId).collect(java.util.stream.Collectors.toSet());
            var startStore = Mockito.spy(store);
            StoreBackedDagSource.SinkWriterBinder binder = (connector, settings, mode, ddl, target, node) ->
                    (com.hazelcast.function.SupplierEx<io.tapstate.spi.sink.SinkWriter>) () -> null;
            var runtime = new StoreBackedDagSource(startStore, binder);
            for (boolean hit : List.of(false, true)) {
                if (hit) {
                    io.tapstate.control.core.DraftNodeModels.materialize(store.draftModels(), "sync", 1, plans);
                    var changed = new SourceTable("orders", List.of(new SourceField("id", "bigint", TapstateType.INT64),
                            new SourceField("new_column", "bigint", TapstateType.INT64)), List.of("id"), List.of());
                    store.schemas().save(new DiscoveredSourceModel("salesdb", "mysql", 2, new SourceModel(List.of(changed))));
                }
                assertThat(store.draftModels().existing("sync", ids)).hasSize(hit ? ids.size() : 0);
                var calls = new ConcurrentHashMap<String, AtomicInteger>();
                try (var recording = countRules(calls)) {
                    assertThat(runtime.prepareStart("sync", "default").plan().build(null).dag()).isNotNull();
                }
                assertThat(calls.get("salesFilter").get()).isPositive();
                var pin = store.derivedSchemas().pinned("sync", "salesFilter").orElseThrow();
                if (hit) {
                    assertThat(pin.schema()).containsOnlyKeys("id", "new_column");
                    assertThat(store.draftModels().get("sync", ids).values())
                            .allSatisfy(value -> assertThat(value.modelJson()).doesNotContain("new_column"));
                } else {
                    assertThat(pin.schema()).containsOnlyKeys("id");
                }
            }
            Mockito.verify(startStore, Mockito.never()).draftModels();
        }
    }

    @Test void aSecondMapEditPreservesTheOutputNameButChangesTheSourceColumnForEachTable() throws Exception {
        String database = "draft_key_origins";
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl(database),
                null, Duration.ofSeconds(5), "draft-key-origins-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, database + "_state");
            var tables = List.of("orders", "returns");
            seed(store, "salesdb", tables);
            var fields = List.of("id", "tenant", "order_no", "alt_no").stream()
                    .map(name -> new SourceField(name, "bigint", TapstateType.INT64)).toList();
            var uniqueKeys = List.of(List.of("tenant", "order_no"), List.of("tenant", "alt_no"));
            var indexes = uniqueKeys.stream().map(key -> new SourceIndex("uq_" + key.getLast(), key, true)).toList();
            var models = tables.stream().map(table -> new SourceTable(table, fields, List.of("id"),
                    indexes, null, uniqueKeys)).toList();
            store.schemas().save(new DiscoveredSourceModel("salesdb", "mysql", 2, new SourceModel(models)));
            var calls = new ConcurrentHashMap<String, AtomicInteger>();
            Map<DraftModelStore.Output, String> previous = Map.of();
            for (int revision : List.of(1, 2)) {
                var draft = keyProjection(revision, tables);
                if (revision == 1) assertThat(store.drafts().create(draft)).isEqualTo(PipelineDraftMutation.CREATED);
                else assertThat(store.drafts().replace("sync", 1, draft)).isEqualTo(PipelineDraftMutation.REPLACED);
                calls.clear();
                var planner = new DraftModelPlanner(store);
                try (var worker = new DraftModelWorker(store, saved -> planner.plan(saved, null).stream()
                        .map(plan -> observed(plan, calls)).toList(), Clock.systemUTC())) {
                    worker.start();
                    var ready = awaitReady(store.draftModels(), revision, 8);
                    assertThat(calls.get("selectKey").get()).isEqualTo(2);
                    if (revision == 2) assertThat(calls).doesNotContainKey("aliases");
                    for (var table : tables) {
                        var output = new DraftModelStore.Output("target", table, table);
                        String id = ready.get(output);
                        assertThat(id).isNotNull().isNotEqualTo(previous.get(output));
                        var model = store.draftModels().get("sync", Set.of(id)).get(id);
                        var body = (Map<?, ?>) io.tapstate.core.common.JsonReader.parse(model.modelJson());
                        var number = (Map<?, ?>) ((Map<?, ?>) body.get("fieldEvidence")).get("number");
                        assertThat(number.get("origin")).isEqualTo(Map.of("source", "salesdb", "table", table,
                                "field", revision == 1 ? "order_no" : "alt_no"));
                        var keys = (List<?>) body.get("candidateKeys");
                        assertThat(keys).hasSize(1);
                        assertThat(((Map<?, ?>) keys.getFirst()).get("outputNames"))
                                .isEqualTo(List.of(List.of("tenant"), List.of("number")));
                    }
                    previous = ready;
                }
            }
        }
    }

    private static PipelineDraft keyProjection(int revision, List<String> tables) {
        var aliases = Map.of("original", Map.of("sourceField", "order_no"), "alternate", Map.of("sourceField", "alt_no"));
        var selection = Map.of("id", false, "number", Map.of("sourceField", revision == 1 ? "original" : "alternate"),
                revision == 1 ? "alternate" : "original", false);
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "salesdb", null, Map.of("tables", tables), Map.of()),
                new PipelineDraft.Node("aliases", "map", null, null, Map.of("fields", aliases), Map.of()),
                new PipelineDraft.Node("selectKey", "map", null, null, Map.of("fields", selection), Map.of()),
                new PipelineDraft.Node("target", "target", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("1", "source", "aliases"), new PipelineDraft.Edge("2", "aliases", "selectKey"),
                        new PipelineDraft.Edge("3", "selectKey", "target")), new PipelineDraft.Viewport(0, 0, 1));
        return new PipelineDraft("sync", 1, revision, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                null, Instant.EPOCH, Instant.EPOCH.plusSeconds(revision), "author");
    }

    @Test void publishingRediscoveryWithoutTheOnlyUniqueIndexRefreshesSavedModelsWithoutAnotherEdit() throws Exception {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("draft_discovery"),
                null, Duration.ofSeconds(5), "draft-discovery-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, "draft_discovery_state");
            seed(store, "salesdb", List.of("orders"));
            seed(store, "people", List.of("contacts"));
            var fields = List.of(new SourceField("id", "bigint", TapstateType.INT64),
                    new SourceField("order_no", "bigint", TapstateType.INT64));
            var indexed = new SourceTable("orders", fields, List.of("id"),
                    List.of(new SourceIndex("unique_order", List.of("order_no"), true)), null, List.of(List.of("order_no")));
            var unindexed = new SourceTable("orders", fields, List.of("id"), List.of());
            store.schemas().save(new DiscoveredSourceModel("salesdb", "mysql", 2, new SourceModel(List.of(indexed))));
            var planner = new DraftModelPlanner(store);
            var calls = new ConcurrentHashMap<String, AtomicInteger>();
            try (var worker = new DraftModelWorker(store, draft -> planner.plan(draft, null).stream()
                    .map(plan -> observed(plan, calls)).toList(), Clock.systemUTC())) {
                worker.start();
                assertThat(store.drafts().create(draft(1, "orders"))).isEqualTo(PipelineDraftMutation.CREATED);
                var initial = awaitReady(store.draftModels(), 1);
                var generation = store.draftModels().current("sync").orElseThrow();
                calls.clear();
                store.schemas().save(new DiscoveredSourceModel("salesdb", "mysql", 3, new SourceModel(List.of(unindexed))));
                long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                while (store.draftModels().current("sync").orElseThrow().equals(generation) && System.nanoTime() < deadline) {
                    Thread.sleep(100);
                }
                assertThat(store.draftModels().current("sync").orElseThrow()).isNotEqualTo(generation);
                var next = awaitReady(store.draftModels(), 1);
                var sales = new DraftModelStore.Output("salesTarget", "archive_sales", "orders");
                var people = new DraftModelStore.Output("contactsTarget", "archive_people", "contacts");
                assertThat(next.get(people)).isEqualTo(initial.get(people));
                assertThat(next.get(sales)).isNotEqualTo(initial.get(sales));
                var versions = store.draftModels().get("sync", Set.of(initial.get(sales), next.get(sales)));
                var before = (Map<?, ?>) io.tapstate.core.common.JsonReader.parse(versions.get(initial.get(sales)).modelJson());
                var after = (Map<?, ?>) io.tapstate.core.common.JsonReader.parse(versions.get(next.get(sales)).modelJson());
                assertThat(after.get("fields")).isEqualTo(before.get("fields"));
                assertThat(before.get("candidateKeys").toString()).contains("order_no");
                assertThat(after.get("candidateKeys").toString()).contains("id").doesNotContain("order_no");
                assertThat(before.get("indexes").toString()).contains("order_no");
                assertThat(after.get("indexes").toString()).doesNotContain("order_no");
                assertThat(after.get("physicalModelFingerprint")).isNotEqualTo(before.get("physicalModelFingerprint"));
                assertThat(calls).doesNotContainKey("peopleFilter");
                assertThat(calls.get("salesFilter").get()).isOne();
            }
        }
    }

    @Test void previewUsesTheCandidateViewAliasButStillFencesTheSavedRevision() throws Exception {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("draft_view_alias"),
                null, Duration.ofSeconds(5), "draft-view-alias-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, "draft_view_alias_state");
            seed(store, "salesdb", List.of("orders"));
            var compiler = new io.tapstate.control.core.PipelineDraftCompiler();
            var source = new PipelineDraft.Node("s", "source", "salesdb", "orders", Map.of(), Map.of());
            java.util.function.Function<String, PipelineDraft> withView = name -> {
                var view = new PipelineDraft.Node(name, "view", null, null, Map.of("primaryKey", "id"), Map.of("viewId", name + "_view"));
                var graph = new PipelineDraft.Graph(List.of(source, view), List.of(new PipelineDraft.Edge("read", "s", name)),
                        new PipelineDraft.Viewport(0, 0, 1));
                return new PipelineDraft("sync", 1, 1, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                        null, Instant.EPOCH, Instant.EPOCH, "author");
            };
            assertThat(store.drafts().create(withView.apply("old"))).isEqualTo(PipelineDraftMutation.CREATED);
            var candidate = withView.apply("new");
            var pipeline = compiler.compile(candidate);
            var inputs = new DraftModelInputs(store.artifacts(), store.schemas());
            var dag = new StoreBackedDagSource(store).forDraftModels(inputs);
            var chosen = new DraftModelSelection("new", 1, "new_view");
            var preview = DraftPreviewModels.capture(store, dag, inputs, pipeline, "new_view", chosen, () -> {});
            assertThat(preview.outputs()).singleElement().satisfies(item -> {
                assertThat(item.nodeId()).isEqualTo("new");
                assertThat(item.phase()).isEqualTo(DraftModelStore.Phase.READY);
            });
            for (var mismatch : List.of(new DraftModelSelection("new", 1), new DraftModelSelection("new", 1, "other"))) {
                org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        DraftPreviewModels.capture(store, dag, inputs, pipeline, "new_view", mismatch, () -> {}))
                        .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(ActuationError.PREVIEW_REFUSED));
            }
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> DraftPreviewModels.capture(store, dag, inputs, pipeline,
                    "new_view", new DraftModelSelection("new", 2, "new_view"), () -> {}))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(io.tapstate.control.core.PipelineDraftError.REVISION_CONFLICT));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"normal", "model", "progress"})
    void aLiveDerivationKeepsBothItsSlotAndItsModelPastTheOriginalLease(String fault) throws Exception {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("draft_renewal_" + fault),
                null, Duration.ofSeconds(5), "draft-renewal-it"));
                var executor = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            connection.verify();
            var models = new MongoStorePort(connection, "draft_renewal_state_" + fault).draftModels();
            var delegate = org.mockito.AdditionalAnswers.delegatesTo(models);
            var unreliable = Mockito.mock(DraftModelStore.class, delegate);
            var renewed = new java.util.concurrent.CountDownLatch(1);
            var renewals = new AtomicInteger();
            Mockito.doAnswer(call -> {
                if (fault.equals("model") && renewals.getAndIncrement() == 0) {
                    throw new IllegalStateException("temporary model failure");
                }
                boolean accepted = (boolean) delegate.answer(call);
                if (accepted) renewed.countDown();
                return accepted;
            }).when(unreliable).renew(Mockito.anyString(), Mockito.anyString(), Mockito.any(), Mockito.any());
            if (fault.equals("progress")) {
                // The first DERIVING write starts the slot. Fail its first renewal only.
                Mockito.doAnswer(delegate).doThrow(new IllegalStateException("temporary progress failure")).doAnswer(delegate)
                        .when(unreliable).recordProgress(Mockito.anyString(), Mockito.any(), Mockito.notNull(),
                                Mockito.argThat(row -> row.phase() == DraftModelStore.Phase.DERIVING));
            }
            var started = new java.util.concurrent.CountDownLatch(1);
            var finish = new java.util.concurrent.CountDownLatch(1);
            var calls = new AtomicInteger();
            var lease = Duration.ofSeconds(2);
            var originalDeadline = new java.util.concurrent.atomic.AtomicLong();
            var plan = new PlannedOutput(new DraftModelStore.Output("target", "archive", "orders"), "a".repeat(64), null, () -> {
                if (calls.incrementAndGet() == 1) {
                    originalDeadline.set(System.nanoTime() + lease.toNanos());
                    started.countDown();
                    try {
                        if (!finish.await(15, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("no release");
                    } catch (InterruptedException interrupted) { throw new AssertionError(interrupted); }
                }
                return "{}";
            });
            var refresh = new io.tapstate.control.core.DraftModelRefresh(unreliable, ignored -> List.of(plan), Clock.systemUTC(), lease);
            var draft = draft(1, "orders");
            var first = executor.submit(() -> refresh.refresh(draft));
            try {
                assertThat(started.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                var head = models.current("sync").orElseThrow();
                var initial = models.progress("sync", head, Set.of()).getFirst();
                assertThat(renewed.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                java.util.concurrent.TimeUnit.NANOSECONDS.sleep(originalDeadline.get() - System.nanoTime());
                assertThat(models.claim("sync", 1, plan.modelId(), java.util.UUID.randomUUID(), lease))
                        .isEqualTo(DraftModelStore.Claim.BUSY);
                assertThat(models.progress("sync", head, Set.of()).getFirst().version()).isNotEqualTo(initial.version());
                assertThat(refresh.refresh(draft)).isNotNull();
            } finally { finish.countDown(); }
            assertThat(first.get(10, java.util.concurrent.TimeUnit.SECONDS)).isNull();
            assertThat(models.readNodes("sync", 1, Set.of("target")).orElseThrow().models()).containsOnlyKeys(plan.modelId());
            assertThat(calls).hasValue(1);
        }
    }

    @Test void checkpointFailureKeepsTheRenderedModelAndRenderFailureStillFails() {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("draft_checkpoint"),
                null, Duration.ofSeconds(5), "draft-checkpoint-it"))) {
            connection.verify();
            var models = new MongoStorePort(connection, "draft_checkpoint_state").draftModels();
            var checkpoint = Mockito.mock(io.tapstate.control.core.DraftModelRefresh.StageCheckpoint.class);
            Mockito.when(checkpoint.encode()).thenThrow(new IllegalStateException("optional encoding failed"));
            var rule = io.tapstate.control.core.DraftModelRefresh.ModelRule.ORDERED_KEYS;
            var valid = new PlannedOutput(new DraftModelStore.Output("target", "archive", "orders"), "a".repeat(64),
                    null, () -> "{}", List.of(), rule, checkpoint);
            var invalid = new PlannedOutput(new DraftModelStore.Output("target", "archive", "returns"), "b".repeat(64),
                    null, () -> { throw new IllegalArgumentException("cannot render"); }, List.of(), rule, checkpoint);
            var refresh = new io.tapstate.control.core.DraftModelRefresh(models, ignored -> List.of(valid, invalid), Clock.systemUTC());
            assertThat(refresh.refresh(draft(1, "orders"))).isNull();
            var result = models.readNodes("sync", 1, Set.of("target")).orElseThrow();
            assertThat(result.models()).containsOnlyKeys(valid.modelId());
            assertThat(result.models().get(valid.modelId()).modelJson()).isEqualTo("{}");
            assertThat(result.progress()).extracting(DraftModelStore.Progress::phase)
                    .containsExactlyInAnyOrder(DraftModelStore.Phase.READY, DraftModelStore.Phase.FAILED);
            assertThat(models.stages("sync", Set.of(valid.modelId()))).isEmpty();
            Mockito.verify(checkpoint).encode();
        }
    }

    @Test void oversizedTableSummaryFailsOnceAndKeepsItsMembers() throws Exception {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("draft_summary_limit"),
                null, Duration.ofSeconds(5), "draft-summary-limit-it"))) {
            connection.verify();
            var models = Mockito.spy(new MongoStorePort(connection, "draft_summary_limit_state").draftModels());
            var plans = io.tapstate.control.core.DraftTableModels.withSummaries(List.of(
                    new PlannedOutput(new DraftModelStore.Output("target", "all", "one"), "a".repeat(64), null,
                            () -> "{\"fields\":[],\"physicalModelFingerprint\":\"a\"}"),
                    new PlannedOutput(new DraftModelStore.Output("target", "all", "two"), "b".repeat(64), null,
                            () -> "{\"fields\":[],\"physicalModelFingerprint\":\"b\"}")));
            var summary = plans.getLast();
            var attempts = new AtomicInteger();
            Mockito.doAnswer(call -> {
                DraftModelStore.Snapshot snapshot = call.getArgument(1);
                if (snapshot.modelId().equals(summary.modelId())) {
                    attempts.incrementAndGet();
                    throw new io.tapstate.core.common.TapstateException(IoError.DOCUMENT_TOO_LARGE, Map.of("id", "all"), null);
                }
                return call.callRealMethod();
            }).when(models).complete(Mockito.eq("sync"), Mockito.any(), Mockito.any());
            var refresh = new io.tapstate.control.core.DraftModelRefresh(models, ignored -> plans, Clock.systemUTC());
            var draft = draft(1, "orders");
            assertThat(refresh.refresh(draft)).isNull();
            assertThat(refresh.refresh(draft)).isNull();
            assertThat(attempts).hasValue(1);
            assertThat(models.get("sync", Set.copyOf(summary.members()))).hasSize(2);
            var rows = models.progress("sync", models.current("sync").orElseThrow(), Set.of());
            assertThat(rows).filteredOn(row -> row.output().equals(summary.output())).singleElement().satisfies(row -> {
                assertThat(row.phase()).isEqualTo(DraftModelStore.Phase.FAILED);
                assertThat(row.diagnostic()).isEqualTo(IoError.DOCUMENT_TOO_LARGE.code());
            });
            assertThat(models.claim("sync", 1, summary.modelId(), java.util.UUID.randomUUID(), Duration.ofMinutes(1)))
                    .isEqualTo(DraftModelStore.Claim.ACQUIRED);
        }
    }

    @Test void streamsLandingInOneTableKeepTheirOwnModelsAndShareOnlyProvenFields() throws Exception {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("draft_table_merge"),
                null, Duration.ofSeconds(5), "draft-table-summary-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, "draft_table_merge_state");
            seed(store, "salesdb", List.of("orders"));
            seed(store, "people", List.of("contacts"));
            for (var source : List.of("salesdb", "people")) {
                String table = source.equals("salesdb") ? "orders" : "contacts";
                var fields = List.of(new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField(table + "_only", "bigint", TapstateType.INT64));
                store.schemas().save(new DiscoveredSourceModel(source, "mysql", 1,
                        new SourceModel(List.of(new SourceTable(table, fields, List.of("id"), List.of())))));
            }
            var planner = new DraftModelPlanner(store);
            var calls = new ConcurrentHashMap<String, AtomicInteger>();
            try (var worker = new DraftModelWorker(store, draft -> planner.plan(draft, null).stream()
                    .map(plan -> observed(plan, calls)).toList(), Clock.systemUTC())) {
                worker.start();
                var draft = tableMerge(1, "true");
                assertThat(store.drafts().create(draft)).isEqualTo(PipelineDraftMutation.CREATED);
                var first = awaitReady(store.draftModels(), 1, 7);
                var summary = new DraftModelStore.Output("target", "directory", null);
                var orders = new DraftModelStore.Output("target", "directory", "orders");
                var contacts = new DraftModelStore.Output("target", "directory", "contacts");
                var candidate = io.tapstate.control.core.DraftNodeModels.materialize(store.draftModels(), "sync", 1,
                        planner.plan(draft, Set.of("target")));
                assertThat(candidate).hasSize(3);
                var row = candidate.stream().filter(item -> item.stream() == null).findFirst().orElseThrow();
                assertThat(row.modelId()).isEqualTo(first.get(summary));
                var model = (Map<?, ?>) row.model();
                assertThat(model.get("streamModels")).isEqualTo(Map.of("orders", first.get(orders), "contacts", first.get(contacts)));
                var fields = (List<?>) model.get("fields");
                var coverage = new java.util.TreeMap<String, Boolean>();
                for (Object item : fields) {
                    var field = (Map<?, ?>) item;
                    coverage.put((String) field.get("name"), (Boolean) field.get("presentInEveryStreamModel"));
                }
                assertThat(coverage).isEqualTo(Map.of("id", true, "orders_only", false, "contacts_only", false));
                assertThat(model.get("candidateKeys")).isEqualTo(List.of());
                assertThat(model.get("keyDiagnostic")).isEqualTo("cross-stream-uniqueness-unproven");
                calls.clear();
                assertThat(store.drafts().replace("sync", 1, tableMerge(2, "false"))).isEqualTo(PipelineDraftMutation.REPLACED);
                var second = awaitReady(store.draftModels(), 2, 7);
                assertThat(second.get(contacts)).isEqualTo(first.get(contacts));
                assertThat(second.get(orders)).isNotEqualTo(first.get(orders));
                assertThat(second.get(summary)).isNotEqualTo(first.get(summary));
                assertThat(calls).doesNotContainKey("peopleFilter");
                assertThat(calls.get("salesFilter").get()).isPositive();
            }
        }
    }

    private static PipelineDraft tableMerge(int revision, String salesFilter) {
        var draft = draft(revision, "orders");
        var nodes = new java.util.ArrayList<>(draft.graph().nodes());
        nodes.removeIf(node -> "target".equals(node.type()));
        nodes.set(1, new PipelineDraft.Node("salesFilter", "filter", null, null, Map.of("expr", salesFilter), Map.of()));
        nodes.add(new PipelineDraft.Node("target", "target", null, null, Map.of("tableMappings", List.of(
                Map.of("sourceTable", "orders", "targetTable", "directory"),
                Map.of("sourceTable", "contacts", "targetTable", "directory"))), Map.of()));
        var graph = new PipelineDraft.Graph(nodes, List.of(new PipelineDraft.Edge("1", "salesSource", "salesFilter"),
                new PipelineDraft.Edge("2", "salesFilter", "target"), new PipelineDraft.Edge("3", "peopleSource", "peopleFilter"),
                new PipelineDraft.Edge("4", "peopleFilter", "target")), draft.graph().viewport());
        return new PipelineDraft("sync", 1, revision, draft.mode(), "sync", null, graph, null, null, null, null,
                draft.createdAt(), draft.updatedAt(), "author");
    }

    @Test void httpQueriesShareSavedSnapshotsAndKeepTwoUnsavedCandidatesSeparate(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory)
            throws Exception {
        var storage = NativeAppStorage.create(MONGO, "draft_query", StorageBinding.Mode.OP, "draft-query-http");
        var seeds = java.nio.file.Files.createDirectory(directory.resolve("seeds"));
        java.nio.file.Files.copy(CloudConnectorTestInputs.seedDirectory().resolve("mongodb-connector.jar"), seeds.resolve("mongodb-connector.jar"));
        try (var app = new org.springframework.boot.builder.SpringApplicationBuilder(Bootstrap.class, OpAuthenticationRequestCostIT.Measurements.class)
                .environment(CloudFixtureEnvironment.isolated()).run("--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR",
                        "--tapstate.store.mongo.uri=" + storage.configurationUri(), "--tapstate.control.auth.jwt-secret=local-draft-model-query-test-signing-key",
                        "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2",
                        "--tapstate.connectors.seed-dir=" + seeds, "--tapstate.connectors.plugins-dir=" + directory.resolve("plugins"));
             var http = java.net.http.HttpClient.newHttpClient()) {
            NativeAppStorage.awaitBusiness(app);
            var store = NativeAppStorage.business(app).getBean(StorePort.class);
            var inputDatabase = "draft_preview_input";
            var inputUri = MONGO.getReplicaSetUrl(inputDatabase);
            var config = Map.<String, Object>of("isUri", true, "uri", inputUri);
            store.artifacts().save(new SourceResource("salesdb", null, "mongodb", config, SourceMode.CDC,
                    List.of(TableRef.literal("orders"), TableRef.literal("returns")), null, null));
            store.artifacts().save(new SourceResource("outputdb", null, "mongodb", config, null, null, null, null));
            try (var data = com.mongodb.client.MongoClients.create(inputUri)) {
                data.getDatabase(inputDatabase).getCollection("orders").insertOne(new org.bson.Document("_id", 1L).append("id", 42L));
                data.getDatabase(inputDatabase).getCollection("returns").insertOne(new org.bson.Document("_id", 2L).append("id", 43L));
            }
            NativeAppStorage.business(app).getBean(io.tapstate.control.core.SchemaDiscoveryService.class)
                    .discover("salesdb", "mongodb", config, NativeAppStorage.USERNAME);
            seed(store, "people", List.of("contacts"));
            var contacts = new SourceTable("contacts", List.of(new SourceField("id", "bigint", TapstateType.INT64),
                    new SourceField("customer_no", "bigint", TapstateType.INT64)), List.of("id"),
                    List.of(new SourceIndex("uq_customer", List.of("customer_no"), true)), null, List.of(List.of("customer_no")));
            store.schemas().save(new DiscoveredSourceModel("people", "mysql", 2, new SourceModel(List.of(contacts))));
            String base = "http://127.0.0.1:" + ((org.springframework.boot.web.server.context.WebServerApplicationContext) app).getWebServer().getPort();
            var login = OpAuthenticationRequestCostIT.request(http, base, "POST", "/auth/login", null,
                    Map.of("username", NativeAppStorage.USERNAME, "password", NativeAppStorage.PASSWORD, "createSession", false));
            assertThat(login.status()).isEqualTo(200);
            String token = (String) login.body().get("token");
            store.drafts().create(draft(1, "orders"));
            var saved = awaitReady(store.draftModels(), 1);
            String path = "/api/pipelines/sync/draft:node-models";
            var query = Map.<String, Object>of("revision", 1, "nodeIds", List.of("salesTarget"));
            var first = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token, query);
            assertThat(first.status()).as("%s", first.body()).isEqualTo(200);
            var firstItem = firstOutput(first);
            assertThat(firstItem.get("modelId")).isEqualTo(saved.get(new DraftModelStore.Output("salesTarget", "archive_sales", "orders")));
            assertThat(writeCommands(first)).isZero();
            assertThat(commands(first, "find", "pipeline_drafts")).isOne();
            assertThat(commands(first, "find", "source_schemas")).isZero();
            assertThat(commands(first, "find", "derived_schemas")).isLessThanOrEqualTo(4);
            var left = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token, candidate("order_no"));
            var right = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token, candidate("external_id"));
            assertThat(left.status()).as("%s", left.body()).isEqualTo(200);
            assertThat(right.status()).as("%s", right.body()).isEqualTo(200);
            assertThat(firstOutput(left).get("model").toString()).contains("order_no").doesNotContain("external_id");
            assertThat(firstOutput(right).get("model").toString()).contains("external_id").doesNotContain("order_no");
            assertThat(firstOutput(left).get("modelId")).isNotEqualTo(firstOutput(right).get("modelId"));
            assertThat(left.body().get("candidateFingerprint")).isNotEqualTo(right.body().get("candidateFingerprint"));
            var repeated = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token, candidate("external_id"));
            assertThat(firstOutput(repeated).get("modelId")).isEqualTo(firstOutput(right).get("modelId"));
            assertThat(writeCommands(repeated)).isZero();
            assertThat(commands(left, "update", "derived_schemas")).isOne();
            assertThat(commands(left, "findAndModify", "derived_schemas")).isOne();
            assertThat(commands(left, "find", "source_schemas")).isEqualTo(2); // CACHE envelope and its field shard.
            assertThat(commands(repeated, "find", "pipeline_drafts")).isOne();
            verifyClusterScopedQueries(http, base, token, query, path);
            store.artifacts().save(new SourceResource("awaiting-discovery", null, "mysql", Map.of("host", "fixture"),
                    SourceMode.CDC, List.of(TableRef.literal("line_items")), null, null));
            var partial = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token, partialCandidate());
            assertThat(partial.status()).as("%s", partial.body()).isEqualTo(200);
            var branches = ((List<?>) partial.body().get("outputs")).stream().map(Map.class::cast).toList();
            assertThat(branches).anySatisfy(row -> {
                assertThat(row.get("nodeId")).isEqualTo("healthyTarget");
                assertThat(row.get("modelId")).isNotNull();
                assertThat(row.get("table")).isEqualTo("archive_sales");
            }).anySatisfy(row -> {
                assertThat(row.get("nodeId")).isEqualTo("missingTarget");
                assertThat(row.get("diagnostic")).isEqualTo(io.tapstate.core.dsl.DslError.MISSING_REFERENCE.code());
                assertThat(row.get("modelId")).isNull();
            }).anySatisfy(row -> {
                assertThat(row.get("nodeId")).isEqualTo("undiscoveredTarget");
                assertThat(row.get("diagnostic")).isEqualTo("source-model-missing");
                assertThat(row.get("modelId")).isNull();
            });
            verifyCompoundIdentity(http, base, token, store, path);
            verifyScriptOutputs(http, base, token, store, path);
            verifyFinalTableSelection(http, base, token, path, firstItem.get("modelId"));
            verifyBatchedSourceReads(http, base, token, store, path);
            verifyBoundPreview(http, base, token, store, (String) firstOutput(right).get("modelId"));
            verifySharedServePublication(http, base, token, store);
            verifySharedTransformPublication(http, base, token, store);
            verifyLegacyRediscovery(http, base, token, store, path, contacts, saved);
            assertThat(store.drafts().get("sync").orElseThrow().revision()).isOne();
            assertThat(store.draftModels().current("sync").orElseThrow().revision()).isOne();
            assertThat(OpAuthenticationRequestCostIT.request(http, base, "POST", path, token,
                    Map.of("revision", 2, "nodeIds", List.of("salesTarget"))).status()).isEqualTo(412);
        }
    }

    private static void verifyLegacyRediscovery(java.net.http.HttpClient http, String base, String token, StorePort store,
            String path, SourceTable contacts, Map<DraftModelStore.Output, String> saved) throws Exception {
        var models = store.draftModels();
        var people = new DraftModelStore.Output("contactsTarget", "archive_people", "contacts");
        var sales = new DraftModelStore.Output("salesTarget", "archive_sales", "orders");
        var previous = saved.get(people);
        var original = models.get("sync", Set.of(previous)).get(previous);
        var before = (Map<?, ?>) io.tapstate.core.common.JsonReader.parse(original.modelJson());
        assertThat(before.get("candidateKeys").toString()).contains("customer_no");

        // A legacy writer publishes the same columns and unique index without a NOT NULL observation.
        var legacy = new SourceTable(contacts.name(), contacts.fields(), contacts.primaryKey(), contacts.indexes());
        store.schemas().save(new DiscoveredSourceModel("people", "mysql", 3, new SourceModel(List.of(legacy))));
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).until(() -> {
            var generation = models.current("sync").orElseThrow();
            return models.progress("sync", generation, Set.of(people)).stream().anyMatch(row ->
                    row.output().equals(people) && row.phase() == DraftModelStore.Phase.READY && !previous.equals(row.modelId()));
        });
        var refreshed = awaitReady(models, 1);
        assertThat(refreshed.get(sales)).isEqualTo(saved.get(sales));
        var response = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token,
                Map.of("revision", 1, "nodeIds", List.of("contactsTarget")));
        assertThat(response.status()).as("%s", response.body()).isEqualTo(200);
        assertThat(writeCommands(response)).isZero();
        assertThat(commands(response, "find", "source_schemas")).isZero();
        var row = firstOutput(response);
        assertThat(row.get("modelId")).isEqualTo(refreshed.get(people));
        var after = (Map<?, ?>) row.get("model");
        assertThat(after.get("fields")).isEqualTo(before.get("fields"));
        assertThat(after.get("indexes")).isEqualTo(before.get("indexes"));
        assertThat(after.get("candidateKeys").toString()).contains("id").doesNotContain("customer_no");
        assertThat(after.get("unavailableKeys").toString()).contains("customer_no", "PARTIAL_OR_UNVERIFIED_INDEX");
    }

    private static void verifySharedServePublication(java.net.http.HttpClient http, String base, String token,
            StorePort store) throws Exception {
        var parser = new io.tapstate.core.dsl.DslParser();
        var output = store.artifacts().get("outputdb").orElseThrow();
        var target = Map.of("content", new io.tapstate.core.model.canonical.CanonicalWriter().write(output));
        String serve = """
                version: tapstate/v1
                kind: serve
                id: shared_delivery
                sync: [{id: documents, source: outputdb, match_fields: [missing_id]}]
                """;
        var original = parser.parse(serve.replace(", match_fields: [missing_id]", ""));
        store.artifacts().save(original);
        int firstReads = -1;
        for (var table : List.of("orders", "returns")) {
            store.artifacts().save(parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: copy_%s
                    source: [{id: salesdb, srs: true}]
                    serve: {use: shared_delivery, from: salesdb.%s}
                    """.formatted(table, table)));
            var check = OpAuthenticationRequestCostIT.request(http, base, "POST", "/api/artifacts:validate", token,
                    Map.of("drafts", List.of(target, Map.of("content", serve))));
            assertThat(check.status()).as("%s", check.body()).isEqualTo(200);
            assertThat(check.body().get("valid")).isEqualTo(false);
            assertThat(commands(check, "find", "source_schemas")).isEqualTo(2);
            assertThat(writeCommands(check)).isZero();
            int reads = commands(check, "find", "pipelines") + commands(check, "find", "serve_definitions")
                    + commands(check, "aggregate", "sources");
            if (firstReads < 0) firstReads = reads;
            else assertThat(reads).isEqualTo(firstReads);
        }
        String path = "/api/artifacts:apply";
        var refused = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token,
                Map.of("drafts", List.of(target, Map.of("content", serve))));
        assertThat(refused.status()).as("%s", refused.body()).isEqualTo(400);
        assertThat(refused.body().get("code")).isEqualTo("TS0010009");
        assertThat(commands(refused, "find", "source_schemas")).isEqualTo(2);
        assertThat(writeCommands(refused)).isZero();
        assertThat(store.artifacts().get("shared_delivery")).contains(original);
        var valid = serve.replace("[missing_id]", "[_id]");
        var applied = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token,
                Map.of("drafts", List.of(target, Map.of("content", valid))));
        assertThat(applied.status()).as("%s", applied.body()).isEqualTo(200);
        assertThat(commands(applied, "find", "source_schemas")).isEqualTo(2);
        var stored = (io.tapstate.core.model.ServeResource) store.artifacts().get("shared_delivery").orElseThrow();
        assertThat(stored.sync().getFirst().matchFields()).containsExactly("_id");
    }

    private static void verifySharedTransformPublication(java.net.http.HttpClient http, String base, String token,
            StorePort store) throws Exception {
        var parser = new io.tapstate.core.dsl.DslParser();
        String definition = """
                version: tapstate/v1
                kind: transform
                id: public_fields
                type: map
                fields: {id: false}
                """;
        var original = parser.parse(definition);
        store.artifacts().save(original);
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: projected_orders
                source: [{id: salesdb, srs: true}]
                transforms: [{id: project, use: public_fields, from: salesdb.orders}]
                serve: {use: shared_delivery, from: project}
                """));
        var invalid = Map.<String, Object>of("drafts", List.of(Map.of("content", definition.replace("{id: false}", "{_id: false}"))));
        var check = OpAuthenticationRequestCostIT.request(http, base, "POST", "/api/artifacts:validate", token, invalid);
        assertThat(check.status()).as("%s", check.body()).isEqualTo(200);
        assertThat(check.body().get("valid")).as("%s", check.body()).isEqualTo(false);
        var refused = OpAuthenticationRequestCostIT.request(http, base, "POST", "/api/artifacts:apply", token, invalid);
        assertThat(refused.status()).as("%s", refused.body()).isEqualTo(400);
        assertThat(writeCommands(refused)).isZero();
        assertThat(refused.body().get("code")).isEqualTo("TS0010009");
        assertThat(refused.body().get("params")).isEqualTo(Map.of("path", "documents.orders.match_fields",
                "value", "_id", "expected", "a top-level non-container output field"));
        assertThat(store.artifacts().get("public_fields")).contains(original);
        assertThat(commands(refused, "find", "source_schemas")).isEqualTo(2);
        var valid = definition.replace("type: map", "type: filter").replace("fields: {id: false}", "expr: 'true'");
        var applied = OpAuthenticationRequestCostIT.request(http, base, "POST", "/api/artifacts:apply", token,
                Map.of("drafts", List.of(Map.of("content", valid))));
        assertThat(applied.status()).as("%s", applied.body()).isEqualTo(200);
        assertThat(store.artifacts().get("public_fields")).contains(parser.parse(valid));
    }

    private static void verifyCompoundIdentity(java.net.http.HttpClient http, String base, String token,
            StorePort store, String path) throws Exception {
        seed(store, "billing", List.of("orders"));
        var fields = List.of(new SourceField("id", "bigint", TapstateType.INT64),
                new SourceField("tenant", "varchar", TapstateType.STRING));
        var table = new SourceTable("orders", fields, List.of("tenant", "id"), List.of());
        store.schemas().save(new DiscoveredSourceModel("billing", "mysql", 2, new SourceModel(List.of(table))));
        var payload = candidate("billing", Map.of("order_no", Map.of("sourceField", "id")));
        var response = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token, payload);
        assertThat(response.status()).as("%s", response.body()).isEqualTo(200);
        var row = firstOutput(response);
        var model = (Map<?, ?>) row.get("model");
        var key = (Map<?, ?>) ((List<?>) model.get("candidateKeys")).getFirst();
        assertThat(key.get("outputNames")).isEqualTo(List.of(List.of("tenant"), List.of("order_no")));
        var number = (Map<?, ?>) ((Map<?, ?>) model.get("fieldEvidence")).get("order_no");
        assertThat(number.get("origin")).isEqualTo(Map.of("source", "billing", "table", "orders", "field", "id"));
        assertThat(number.get("nullability")).isEqualTo("NON_NULL");
        var id = (String) row.get("modelId");
        var snapshot = store.draftModels().get("sync", Set.of(id)).get(id);
        assertThat(snapshot.ruleVersion()).isEqualTo(3);
        assertThat(io.tapstate.core.common.JsonReader.parse(snapshot.modelJson())).isEqualTo(model);
        var incomplete = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token,
                candidate("billing", Map.of("order_no", Map.of("sourceField", "id"), "tenant", false)));
        assertThat(incomplete.status()).as("%s", incomplete.body()).isEqualTo(200);
        var projected = (Map<?, ?>) firstOutput(incomplete).get("model");
        assertThat(projected.get("candidateKeys")).isEqualTo(List.of());
        var unavailable = (Map<?, ?>) ((List<?>) projected.get("unavailableKeys")).getFirst();
        assertThat(unavailable.get("unavailable")).isEqualTo("INCOMPLETE_COMPONENTS");
    }

    private static void verifyScriptOutputs(java.net.http.HttpClient http, String base, String token, StorePort store, String path) throws Exception {
        var fanout = candidate("billing", "js", Map.of("script", """
                function process(r,c) {
                    if (!r.after) return r;
                    r.after.status = 'new';
                    if (r.after.id) {
                        c.emit(r);
                        r.after.vip_code = null;
                    }
                    return r;
                }
                """));
        var response = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token, fanout);
        assertThat(response.status()).as("%s", response.body()).isEqualTo(200);
        var row = firstOutput(response);
        String modelId = (String) row.get("modelId");
        assertThat(store.draftModels().get("sync", Set.of(modelId)).get(modelId).ruleVersion()).isEqualTo(4);
        var model = (Map<?, ?>) row.get("model");
        var fields = (Map<?, ?>) model.get("fieldEvidence");
        var vip = (Map<?, ?>) fields.get("vip_code");
        assertThat(vip.get("presence")).isEqualTo("CONDITIONAL");
        assertThat(vip.get("nullability")).isEqualTo("NULL_ONLY");
        assertThat(((Map<?, ?>) fields.get("status")).get("presence")).isEqualTo("REQUIRED");
        assertThat(model.get("candidateKeys")).isEqualTo(List.of());
        var script = (Map<?, ?>) ((Map<?, ?>) model.get("scriptExits")).get("project");
        assertThat(((Number) ((Map<?, ?>) script.get("INSERT")).get("maxEmissions")).intValue()).isEqualTo(2);
        var repeat = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token, fanout);
        assertThat(firstOutput(repeat).get("modelId")).isEqualTo(row.get("modelId"));
        assertThat(writeCommands(repeat)).isZero();

        var missingImage = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token,
                candidate("billing", "js", Map.of("script",
                        "function process(r){if(r.op === 'i') return {before:r.before}; return r;}")));
        var incomplete = (Map<?, ?>) firstOutput(missingImage).get("model");
        assertThat(incomplete.get("candidateKeys")).isEqualTo(List.of());
        assertThat(incomplete.get("modelUncertainty")).isEqualTo("JS_PARTIAL");
        var id = (Map<?, ?>) ((Map<?, ?>) incomplete.get("fieldEvidence")).get("id");
        assertThat(id.get("presence")).isEqualTo("CONDITIONAL");

        var invalid = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token,
                candidate("billing", "js", Map.of("script", "function process( {")));
        var unknown = (Map<?, ?>) firstOutput(invalid).get("model");
        assertThat(unknown.get("fields")).isEqualTo(List.of());
        var problems = (Map<?, ?>) ((Map<?, ?>) unknown.get("scriptExits")).get("project");
        var insert = (Map<?, ?>) problems.get("INSERT");
        assertThat(insert.get("diagnostic")).isEqualTo("SYNTAX");
        assertThat(((Number) insert.get("line")).intValue()).isEqualTo(1);
        assertThat(((Number) insert.get("column")).intValue()).isEqualTo(19);
        assertThat(insert.get("detail").toString()).contains("line", "column");
    }

    private static void verifyClusterScopedQueries(java.net.http.HttpClient http, String base, String token,
            Map<String, Object> query, String path) throws Exception {
        var anonymous = OpAuthenticationRequestCostIT.request(http, base, "POST", path, null, query);
        assertThat(anonymous.status()).isEqualTo(401);
        assertThat(commands(anonymous, "find", "pipeline_drafts")).isZero();
        assertThat(writeCommands(anonymous)).isZero();

        var other = NativeAppStorage.create(MONGO, "foreign_draft_query", StorageBinding.Mode.OP, "other-model-cluster");
        try (var configuration = io.tapstate.adapters.mongostore.MongoConfigurationDomain.open(
                new MongoConnectionSettings(other.configurationUri(), null, Duration.ofSeconds(5)), other.clusterId())) {
            var draft = draft(1, "orders");
            var foreign = new PipelineDraft("other-pipeline", draft.schemaVersion(), draft.revision(), draft.mode(),
                    draft.name(), null, draft.graph(), null, null, null, null, draft.createdAt(), draft.updatedAt(), draft.updatedBy());
            assertThat(configuration.drafts().create(foreign)).isEqualTo(PipelineDraftMutation.CREATED);
            // This is the absent Source referenced by the mixed candidate queried immediately afterwards.
            configuration.artifacts().save(new SourceResource("unknown-connection", null, "mysql", Map.of("host", "foreign"),
                    SourceMode.CDC, List.of(TableRef.literal("old")), null, null));
            assertThat(configuration.artifacts().get("unknown-connection")).isPresent();
            var invisible = OpAuthenticationRequestCostIT.request(http, base, "POST",
                    "/api/pipelines/other-pipeline/draft:node-models", token, query);
            assertThat(invisible.status()).isEqualTo(404);
            assertThat(invisible.body().containsKey("outputs")).isFalse();
            assertThat(commands(invisible, "find", "derived_schemas")).isZero();
            assertThat(writeCommands(invisible)).isZero();
        }
    }

    private static void verifyFinalTableSelection(java.net.http.HttpClient http, String base, String token,
            String path, Object savedModelId) throws Exception {
        var saved = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token,
                Map.of("revision", 1, "nodeIds", List.of("salesTarget"), "table", "archive_sales"));
        assertThat(firstOutput(saved).get("modelId")).isEqualTo(savedModelId);
        assertThat(writeCommands(saved)).isZero();
        var absent = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token,
                Map.of("revision", 1, "nodeIds", List.of("salesTarget"), "table", "removed_table"));
        assertThat(absent.body().get("outputs")).isEqualTo(List.of());
        assertThat(writeCommands(absent)).isZero();

        var graph = Map.of("nodes", List.of(
                Map.of("id", "sales", "type", "source", "sourceId", "salesdb", "table", "orders"),
                Map.of("id", "people", "type", "source", "sourceId", "people", "table", "contacts"),
                Map.of("id", "multi", "type", "target", "config", Map.of("tableMappings", List.of(
                        Map.of("sourceTable", "orders", "targetTable", "order_archive"),
                        Map.of("sourceTable", "contacts", "targetTable", "contact_archive"))))),
                "edges", List.of(Map.of("id", "1", "source", "sales", "target", "multi"),
                        Map.of("id", "2", "source", "people", "target", "multi")),
                "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
        var query = new java.util.LinkedHashMap<String, Object>(Map.of("revision", 1, "nodeIds", List.of("multi"),
                "candidate", Map.of("pipelineId", "sync", "mode", "dag", "graph", graph), "table", "order_archive"));
        var selected = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token, query);
        assertThat(selected.status()).as("%s", selected.body()).isEqualTo(200);
        assertThat((List<?>) selected.body().get("outputs")).hasSize(1);
        var row = firstOutput(selected);
        assertThat(row.get("table")).isEqualTo("order_archive");
        assertThat(row.get("stream")).isEqualTo("orders");
        assertThat(row.get("modelId")).isNotNull();
        assertThat(commands(selected, "findAndModify", "derived_schemas")).isOne();
        assertThat(commands(selected, "update", "derived_schemas")).isOne();

        query.remove("table");
        var all = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token, query);
        var outputs = ((List<?>) all.body().get("outputs")).stream().map(Map.class::cast).toList();
        assertThat(outputs).hasSize(2).anySatisfy(item -> assertThat(item.get("modelId")).isEqualTo(row.get("modelId")))
                .anySatisfy(item -> assertThat(item.get("table")).isEqualTo("contact_archive"));
        assertThat(commands(all, "findAndModify", "derived_schemas")).isOne();
    }

    private static void verifyBatchedSourceReads(java.net.http.HttpClient http, String base, String token,
            StorePort store, String path) throws Exception {
        var nodes = new java.util.ArrayList<Map<String, Object>>();
        var edges = new java.util.ArrayList<Map<String, String>>();
        var targets = new java.util.ArrayList<String>();
        for (int i = 0; i < 8; i++) {
            String source = "connection" + i;
            String target = "target" + i;
            // The first physical model is large enough for a Mongo cursor continuation.
            var tables = i == 0 ? java.util.stream.IntStream.range(0, 130).mapToObj(n -> "table" + n).toList()
                    : List.of("table0");
            seed(store, source, tables);
            nodes.add(Map.of("id", source, "type", "source", "sourceId", source, "table", "table0"));
            nodes.add(Map.of("id", target, "type", "target", "table", "archive" + i));
            edges.add(Map.of("id", "edge" + i, "source", source, "target", target));
            targets.add(target);
        }
        var graph = Map.of("nodes", nodes, "edges", edges, "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
        var response = OpAuthenticationRequestCostIT.request(http, base, "POST", path, token, Map.of("revision", 1,
                "nodeIds", targets, "candidate", Map.of("pipelineId", "sync", "mode", "dag", "graph", graph)));
        assertThat(response.status()).as("%s", response.body()).isEqualTo(200);
        var outputs = ((List<?>) response.body().get("outputs")).stream().map(Map.class::cast).toList();
        assertThat(outputs).hasSize(8).allSatisfy(row -> {
            assertThat(row.get("modelId")).isNotNull();
            assertThat(row.get("model").toString()).contains("id");
        });
        assertThat(commands(response, "aggregate", "sources")).isOne();
        assertThat(commands(response, "find", "pipeline_drafts")).isOne();
        assertThat(commands(response, "find", "source_schemas")).isEqualTo(16);
        assertThat(commands(response, "getMore", "source_schemas")).isOne();
    }

    private static void verifyBoundPreview(java.net.http.HttpClient http, String base, String token, StorePort store,
            String modelId) throws Exception {
        var draft = store.drafts().get("sync").orElseThrow();
        var payload = (Map<?, ?>) candidate("external_id").get("candidate");
        var mapper = tools.jackson.databind.json.JsonMapper.builder().build();
        var graph = mapper.convertValue(payload.get("graph"), PipelineDraft.Graph.class);
        var nodes = new java.util.ArrayList<>(graph.nodes());
        nodes.set(2, new PipelineDraft.Node("target", "target", "outputdb", "archive_sales",
                Map.of("matchFieldsByTable", Map.of("archive_sales", List.of("_id"))), Map.of()));
        var executable = new PipelineDraft(draft.pipelineId(), 1, 1, PipelineDraft.Mode.DAG, draft.name(), null,
                new PipelineDraft.Graph(nodes, graph.edges(), graph.viewport()), null, null, null, null, Instant.EPOCH, Instant.EPOCH, "author");
        var pipeline = new io.tapstate.control.core.PipelineDraftCompiler().compile(executable);
        var writer = new io.tapstate.core.model.canonical.CanonicalWriter();
        var docs = List.of(Map.of("source", "pipeline.tap.yml", "content", writer.write(pipeline)),
                Map.of("source", "input.tap.yml", "content", writer.write(store.artifacts().get("salesdb").orElseThrow())),
                Map.of("source", "output.tap.yml", "content", writer.write(store.artifacts().get("outputdb").orElseThrow())));
        var body = Map.of("pipelineId", "sync", "outputId", "target", "rootLimit", 1,
                "draftModel", Map.of("nodeId", "target", "revision", 1), "drafts", docs);
        var request = java.net.http.HttpRequest.newBuilder(java.net.URI.create(base + "/api/artifacts:preview"))
                .header("Authorization", "Bearer " + token).header("Content-Type", "application/json")
                .header("Accept", "application/x-ndjson").timeout(Duration.ofSeconds(90))
                .POST(java.net.http.HttpRequest.BodyPublishers.ofString(io.tapstate.core.common.JsonWriter.write(body))).build();
        var response = http.send(request, java.net.http.HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("%s", response.body()).isEqualTo(200);
        var events = response.body().lines().filter(line -> !line.isBlank())
                .map(io.tapstate.core.common.JsonReader::parse).map(Map.class::cast).toList();
        var result = events.stream().filter(event -> "result.completed".equals(event.get("kind")))
                .findFirst().orElseThrow(() -> new AssertionError(events.toString()));
        var data = (Map<?, ?>) result.get("payload");
        assertThat(data.get("models")).isEqualTo(List.of(Map.of(
                "nodeId", "target", "table", "archive_sales", "stream", "orders", "modelId", modelId)));
        var documents = (List<?>) data.get("logicalDocuments");
        assertThat(documents).hasSize(1);
        assertThat(((Map<?, ?>) documents.getFirst()).get("external_id")).isInstanceOfSatisfying(Number.class,
                value -> assertThat(value.longValue()).isEqualTo(42L));
    }

    private static Map<?, ?> firstOutput(OpAuthenticationRequestCostIT.Response response) {
        return (Map<?, ?>) ((List<?>) response.body().get("outputs")).getFirst();
    }

    private static int commands(OpAuthenticationRequestCostIT.Response response, String name, String collection) {
        return ((List<?>) response.diagnostics().get("mongo_groups")).stream().map(Map.class::cast)
                .filter(group -> name.equals(group.get("command")) && collection.equals(group.get("collection")))
                .mapToInt(group -> ((Number) group.get("started")).intValue()).sum();
    }

    private static int writeCommands(OpAuthenticationRequestCostIT.Response response) {
        var groups = (List<?>) response.diagnostics().get("mongo_groups");
        return groups.stream().map(Map.class::cast).filter(group -> List.of("insert", "update", "delete", "findAndModify")
                        .contains(group.get("command")))
                .mapToInt(group -> ((Number) group.get("started")).intValue()).sum();
    }

    private static Map<String, Object> partialCandidate() {
        var graph = Map.of("nodes", List.of(
                Map.of("id", "s", "type", "source", "sourceId", "salesdb", "table", "orders"),
                Map.of("id", "healthyTarget", "type", "target", "table", "archive_sales"),
                Map.of("id", "absent", "type", "source", "sourceId", "unknown-connection", "table", "old"),
                Map.of("id", "missingTarget", "type", "target", "table", "archive_old"),
                Map.of("id", "undiscovered", "type", "source", "sourceId", "awaiting-discovery", "table", "line_items"),
                Map.of("id", "undiscoveredTarget", "type", "target", "table", "archive_lines")),
                "edges", List.of(Map.of("id", "1", "source", "s", "target", "healthyTarget"),
                        Map.of("id", "2", "source", "absent", "target", "missingTarget"),
                        Map.of("id", "3", "source", "undiscovered", "target", "undiscoveredTarget")),
                "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
        return Map.of("revision", 1, "nodeIds", List.of("healthyTarget", "missingTarget", "undiscoveredTarget"),
                "candidate", Map.of("pipelineId", "sync", "schemaVersion", 1, "mode", "dag", "graph", graph));
    }

    private static Map<String, Object> candidate(String renamed) {
        return candidate("salesdb", Map.of(renamed, Map.of("sourceField", "id")));
    }

    private static Map<String, Object> candidate(String source, Map<String, ?> fields) {
        return candidate(source, "map", Map.of("fields", fields));
    }

    private static Map<String, Object> candidate(String source, String type, Map<String, ?> config) {
        var graph = Map.of("nodes", List.of(Map.of("id", "s", "type", "source", "sourceId", source, "table", "orders"),
                Map.of("id", "project", "type", type, "config", config),
                Map.of("id", "target", "type", "target", "table", "archive_sales")),
                "edges", List.of(Map.of("id", "1", "source", "s", "target", "project"), Map.of("id", "2", "source", "project", "target", "target")),
                "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
        return Map.of("revision", 1, "nodeIds", List.of("target"),
                "candidate", Map.of("pipelineId", "sync", "schemaVersion", 1, "mode", "dag", "graph", graph));
    }

    private static PlannedOutput observed(PlannedOutput plan, ConcurrentHashMap<String, AtomicInteger> counts) {
        if (plan.deriveJson() == null) return plan;
        return new PlannedOutput(plan.output(), plan.inputFingerprint(), null, () -> {
            try (var calls = countRules(counts)) {
                return plan.deriveJson().get();
            }
        }, plan.members(), plan.rule(), plan.checkpoint());
    }

    private static org.mockito.MockedStatic<NodeColumns> countRules(ConcurrentHashMap<String, AtomicInteger> counts) {
        return Mockito.mockStatic(NodeColumns.class, invocation -> {
            if ("of".equals(invocation.getMethod().getName()) && invocation.getArguments().length == 4
                    && invocation.getArgument(0) instanceof String step) {
                counts.computeIfAbsent(step, ignored -> new AtomicInteger()).incrementAndGet();
            }
            return invocation.callRealMethod();
        });
    }

    private static Map<DraftModelStore.Output, String> awaitReady(DraftModelStore store, int revision) throws InterruptedException {
        return awaitReady(store, revision, 6);
    }

    private static Map<DraftModelStore.Output, String> awaitReady(DraftModelStore store, int revision, int expectedOutputs) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        List<DraftModelStore.Progress> rows = List.of();
        while (System.nanoTime() < deadline) {
            var generation = store.current("sync").filter(head -> head.revision() == revision);
            if (generation.isPresent()) {
                rows = store.progress("sync", generation.get(), Set.of());
                if (rows.size() == expectedOutputs && rows.stream().allMatch(row -> row.phase() == DraftModelStore.Phase.READY)) {
                    return rows.stream().collect(java.util.stream.Collectors.toMap(DraftModelStore.Progress::output,
                            DraftModelStore.Progress::modelId));
                }
            }
            Thread.sleep(100);
        }
        throw new AssertionError("revision " + revision + " progress: " + rows);
    }

    private static void seed(StorePort store, String source, List<String> tables) {
        store.artifacts().save(new SourceResource(source, null, "mysql", Map.of("host", "test"), SourceMode.CDC,
                tables.stream().<TableRef>map(TableRef::literal).toList(), null, null));
        var models = tables.stream().map(name -> new SourceTable(name,
                List.of(new SourceField("id", "bigint", TapstateType.INT64)), List.of("id"), List.of())).toList();
        store.schemas().save(new DiscoveredSourceModel(source, "mysql", 1, new SourceModel(models)));
    }

    private static PipelineDraft draft(int revision, String table) {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("salesSource", "source", "salesdb", table, Map.of(), Map.of()),
                new PipelineDraft.Node("salesFilter", "filter", null, null, Map.of("expr", "true"), Map.of()),
                new PipelineDraft.Node("salesTarget", "target", null, "archive_sales", Map.of(), Map.of()),
                new PipelineDraft.Node("peopleSource", "source", "people", "contacts", Map.of(), Map.of()),
                new PipelineDraft.Node("peopleFilter", "filter", null, null, Map.of("expr", "true"), Map.of()),
                new PipelineDraft.Node("contactsTarget", "target", null, "archive_people", Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("s1", "salesSource", "salesFilter"), new PipelineDraft.Edge("s2", "salesFilter", "salesTarget"),
                        new PipelineDraft.Edge("p1", "peopleSource", "peopleFilter"), new PipelineDraft.Edge("p2", "peopleFilter", "contactsTarget")),
                new PipelineDraft.Viewport(0, 0, 1));
        return new PipelineDraft("sync", 1, revision, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null, null,
                Instant.EPOCH, Instant.EPOCH.plusSeconds(revision), "author");
    }
}
