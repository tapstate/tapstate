package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.A;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.B;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.SOURCE;
import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoCollection;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.EventSet;
import com.sun.jdi.request.EventRequest;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.SrsReplicaSettingsStore.Identity;
import io.tapstate.spi.store.SrsReplicaSettingsStore.KeyKind;
import io.tapstate.spi.store.SrsReplicaSettingsStore.RowKey;
import io.tapstate.testsupport.DockerGate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class SrsReplicaHandoffRecoveryIT {
    private static final Duration WAIT = Duration.ofSeconds(90);
    private static final String C = "customers";
    private static final List<String> TABLES = List.of(A, B, C);
    private enum Cut { BEFORE_TRANSFER, BEFORE_HOME_ACCEPTS_COMMITTED_TRANSFER }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Cut.class)
    void groupedReplicaRecoversOneTableAtTheDurableHandoffCut(Cut cut) throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new SrsLogJobRecoveryIT.Fixture()) {
            String chain;
            String capture;
            try (var starter = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = fixture.configure(starter);
                chain = fixture.warm(control);
                capture = fixture.documents.chain(chain).getString("captureId");
                fixture.source.getCollection(C).insertOne(row(1, "customer"));
                fixture.selection(TABLES);
                control.apply(fixture.workspace);
                control.discoverSchema(SOURCE, "mongodb", Map.of("uri", fixture.inputUri, "database", fixture.source.getName(), "isUri", true));
                Await.until("C to join the original log before all three replicas are enabled", WAIT,
                        () -> fixture.documents.chain(chain).getList("servingTables", String.class).contains(C),
                        () -> fixture.documents.chain(chain).toJson());
            }

            try (var configuration = MongoConfigurationDomain.openExisting(
                    new MongoConnectionSettings(fixture.storage.configurationUri(), null, Duration.ofSeconds(5)))) {
                var settings = configuration.srsReplicaSettings();
                for (String table : TABLES) {
                    var id = new Identity(SOURCE, capture, fixture.source.getName(), "", table);
                    assertThat(settings.compareAndSave(id, settings.configurationRevision(), true,
                            new RowKey(KeyKind.DISCOVERED, List.of("_id")))).isPresent();
                }
            }

            var replicas = fixture.cache.getCollection("srs_replica_control");
            Document durableHandoff;
            long delayedC;
            String collection;
            Map<String, Long> oldConsumers;
            try (var process = fixture.debuggableProcess()) {
                var control = new ControlPlane(process.baseUrl());
                fixture.storage.loginAndAwaitBusiness(control);
                for (String table : TABLES) awaitReady(control, table, capture);
                var a = replica(replicas, A);
                var b = replica(replicas, B);
                var c = replica(replicas, C);
                String home = c.getString("homeJob");
                collection = c.getString("collection");
                assertThat(a.getString("homeJob")).isEqualTo(home);
                assertThat(b.getString("homeJob")).isEqualTo(home);
                assertThat(c.getString("activeJob")).isEqualTo(home);
                var vm = process.attachDebugger();
                String type = cut == Cut.BEFORE_TRANSFER
                        ? "io.tapstate.runtime.srs.SrsReplicaTableRun" : "io.tapstate.spi.store.SrsReplicaControl";
                String method = cut == Cut.BEFORE_TRANSFER ? "handoff" : "acceptHandoff";
                var point = vm.classesByName(type).getFirst().methodsByName(method).getFirst().location();
                var breakpoint = vm.eventRequestManager().createBreakpointRequest(point);
                breakpoint.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                breakpoint.enable();
                var scanPoint = vm.classesByName("io.tapstate.runtime.srs.SrsReplicaTableRun").getFirst()
                        .methodsByName("scan").getFirst().location();
                var scan = vm.eventRequestManager().createBreakpointRequest(scanPoint);
                scan.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                scan.enable();

                var detail = control.srsDetails(SOURCE, suffix(C, capture));
                var rebuilt = control.sourceResponse("POST", "/api/sources/" + SOURCE + "/srs/replicas/" + C + "/rebuild?capture=" + capture, Map.of("expectedKeyVersion", detail.get("keyVersion"),
                        "expectedGeneration", detail.get("generation"), "configurationRevision", detail.get("configurationRevision")), null);
                assertThat(rebuilt.statusCode()).as(rebuilt.body()).isEqualTo(200);
                var scanHeld = awaitBreakpoint(vm, scan);
                long backfillMarker;
                try {
                    scan.disable();
                    fixture.source.getCollection(C).insertOne(row(10, "during-scan"));
                    Await.until("the rebuild to have a real CDC event to confirm", WAIT,
                            () -> !fixture.marks(chain, C, 10).isEmpty(), () -> fixture.documents.chain(chain).toJson());
                    backfillMarker = fixture.marks(chain, C, 10).getFirst().get("_id", Document.class).getLong("seq");
                } finally {
                    scanHeld.resume();
                }
                var held = awaitBreakpoint(vm, breakpoint);
                try {
                    durableHandoff = replica(replicas, C);
                    assertThat(durableHandoff).containsEntry("phase", "READY").containsEntry("collection", collection)
                            .containsEntry("homeJob", home);
                    assertThat(durableHandoff.getLong("generation")).isGreaterThan(c.getLong("generation"));
                    if (cut == Cut.BEFORE_TRANSFER) {
                        assertThat(durableHandoff.getString("activeJob")).isNotEqualTo(home);
                        assertThat(durableHandoff.getString("writer")).doesNotStartWith("handoff:");
                    } else {
                        assertThat(durableHandoff).containsEntry("activeJob", home);
                        assertThat(durableHandoff.getString("writer")).startsWith("handoff:");
                    }
                    long h = durableHandoff.getLong("acknowledgedThrough");
                    assertThat(h).isGreaterThanOrEqualTo(backfillMarker).isNotNegative();
                    assertThat(fixture.cache.getCollection(collection).countDocuments(new Document("_id", 10))).isOne();
                    oldConsumers = fixture.confirmed(chain);
                    fixture.writeMixedBatch(3);
                    fixture.source.getCollection(C).insertOne(row(2, "held-handoff"));
                    fixture.awaitTargets(control, chain, 3, oldConsumers);
                    Await.until("both unaffected replicas to advance on their original writers", WAIT,
                            () -> advances(replicas, A, a) && advances(replicas, B, b),
                            () -> replica(replicas, A) + " " + replica(replicas, B));
                    Await.until("C to have a durable log event while its handoff is held", WAIT,
                            () -> !fixture.marks(chain, C, 2).isEmpty(), () -> fixture.documents.chain(chain).toJson());
                    delayedC = fixture.marks(chain, C, 2).getFirst().get("_id", Document.class).getLong("seq");
                    assertThat(delayedC).isEqualTo(h + 1);
                    // Both old readers proved progress across the held handoff. Quiesce them for the process crash.
                    for (String table : List.of(A, B)) control.lifecycle(SrsLogJobRecoveryIT.pipeline(table), LifecycleVerb.PAUSE);
                    Await.until("the two unrelated business readers to settle before killing the process", WAIT,
                            () -> List.of(A, B).stream().allMatch(table -> control.state(SrsLogJobRecoveryIT.pipeline(table))
                                    .filter(PipelineState.PAUSED::equals).isPresent()),
                            () -> List.of(A, B).stream().map(table -> control.state(SrsLogJobRecoveryIT.pipeline(table))).toList().toString());
                    assertThat(replica(replicas, C)).isEqualTo(durableHandoff);
                    oldConsumers = fixture.confirmed(chain);
                    System.out.printf("SRS handoff crash %s H=%d next=%d%n", cut, h, delayedC);
                    process.kill();
                } finally {
                    if (process.isAlive()) held.resume();
                }
            }

            assertThat(replica(replicas, C)).isEqualTo(durableHandoff);
            fixture.writeMixedBatch(4);
            fixture.source.getCollection(C).deleteOne(new Document("_id", 1));
            fixture.source.getCollection(C).insertOne(row(3, "after-restart"));
            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = new ControlPlane(process.baseUrl());
                fixture.storage.loginAndAwaitBusiness(control);
                assertThat(fixture.confirmed(chain)).isEqualTo(oldConsumers);
                for (String table : List.of(A, B)) control.lifecycle(SrsLogJobRecoveryIT.pipeline(table), LifecycleVerb.RESUME);
                fixture.awaitTargets(control, chain, 4, oldConsumers);
                Await.until("C to consume past H on the original Job with its original mapping", WAIT, () -> {
                    var now = replica(replicas, C);
                    return "READY".equals(now.getString("phase")) && now.getString("writer") != null
                            && !now.getString("writer").startsWith("handoff:")
                            && now.getString("homeJob").equals(now.getString("activeJob"))
                            && now.getLong("acknowledgedThrough") > delayedC
                            && fixture.cache.getCollection(collection).countDocuments(new Document("_id", 3)) == 1;
                }, () -> replica(replicas, C).toJson() + " " + control.srsDetails(SOURCE, suffix(C, capture)));
                assertThat(replica(replicas, C)).containsEntry("generation", durableHandoff.getLong("generation"))
                        .containsEntry("collection", collection).containsEntry("homeJob", durableHandoff.getString("homeJob"));
                assertThat(replica(replicas, C).getString("writer")).isNotEqualTo(durableHandoff.getString("writer"));
                for (String table : TABLES) {
                    var expected = fixture.source.getCollection(table).find().map(SrsReplicaHandoffRecoveryIT::identity).into(new ArrayList<>());
                    Await.until("replica " + table + " to converge", WAIT,
                            () -> fixture.cache.getCollection(replica(replicas, table).getString("collection")).countDocuments() == expected.size(),
                            () -> replica(replicas, table).toJson());
                    var actual = fixture.cache.getCollection(replica(replicas, table).getString("collection"))
                            .find().map(SrsReplicaHandoffRecoveryIT::identity).into(new ArrayList<>());
                    assertThat(actual).as(table).containsExactlyInAnyOrderElementsOf(expected);
                }
                assertThat(fixture.documents.miningChainIds()).containsExactly(chain);
            }
        }
    }

    private static boolean advances(MongoCollection<Document> replicas, String table, Document before) {
        var now = replica(replicas, table);
        return before.getString("writer").equals(now.getString("writer"))
                && before.getString("activeJob").equals(now.getString("activeJob"))
                && now.getLong("acknowledgedThrough") > before.getLong("acknowledgedThrough");
    }

    private static void awaitReady(ControlPlane control, String table, String capture) {
        Await.until("initial replica " + table + " to become READY", WAIT,
                () -> "READY".equals(control.srsDetails(SOURCE, suffix(table, capture)).get("state")),
                () -> control.srsDetails(SOURCE, suffix(table, capture)).toString());
    }

    private static EventSet awaitBreakpoint(com.sun.jdi.VirtualMachine vm, com.sun.jdi.request.BreakpointRequest point)
            throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            var events = vm.eventQueue().remove(1000);
            if (events == null) continue;
            if (events.stream().anyMatch(event -> event instanceof BreakpointEvent hit && point.equals(hit.request()))) return events;
            events.resume();
        }
        throw new AssertionError("the replica handoff did not reach " + point.location());
    }

    private static String suffix(String table, String capture) { return "/replicas/" + table + "?capture=" + capture; }
    private static Document replica(MongoCollection<Document> rows, String table) {
        return rows.find(new Document("_id.sourceId", SOURCE).append("_id.table", table)).first();
    }
    private static Document row(int id, String name) { return new Document("_id", id).append("oid", id).append("name", name); }
    private static org.assertj.core.groups.Tuple identity(Document row) {
        return org.assertj.core.groups.Tuple.tuple(((Number) row.get("oid")).longValue(), row.getString("name"));
    }
}
