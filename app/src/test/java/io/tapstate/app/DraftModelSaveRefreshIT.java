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
import io.tapstate.spi.store.*;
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
class DraftModelSaveRefreshIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));

    @Test void sameShapeSourceSwapRefreshesOnlyTheAffectedBranchWithoutAQuery() throws Exception {
        try (var connection = new MongoConnection(new MongoConnectionSettings(MONGO.getReplicaSetUrl("draft_models"),
                null, Duration.ofSeconds(5), "draft-model-refresh-it"))) {
            connection.verify();
            var store = new MongoStorePort(connection, "draft_models_state");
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

    private static PlannedOutput observed(PlannedOutput plan, ConcurrentHashMap<String, AtomicInteger> counts) {
        if (plan.deriveJson() == null) return plan;
        return new PlannedOutput(plan.output(), plan.inputFingerprint(), null, () -> {
            try (var calls = Mockito.mockStatic(NodeColumns.class, invocation -> {
                if (invocation.getMethod().getName().equals("of") && invocation.getArguments().length == 4
                        && invocation.getArgument(0) instanceof String step) {
                    counts.computeIfAbsent(step, ignored -> new AtomicInteger()).incrementAndGet();
                }
                return invocation.callRealMethod();
            })) {
                return plan.deriveJson().get();
            }
        });
    }

    private static Map<DraftModelStore.Output, String> awaitReady(DraftModelStore store, int revision) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        List<DraftModelStore.Progress> rows = List.of();
        while (System.nanoTime() < deadline) {
            var generation = store.current("sync").filter(head -> head.revision() == revision);
            if (generation.isPresent()) {
                rows = store.progress("sync", generation.get(), Set.of());
                if (rows.size() == 6 && rows.stream().allMatch(row -> row.phase() == DraftModelStore.Phase.READY)) {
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
