package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.A;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.B;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.SOURCE;
import static org.assertj.core.api.Assertions.assertThat;

import com.sun.jdi.ThreadReference;
import com.sun.jdi.VirtualMachine;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.EventSet;
import com.sun.jdi.request.BreakpointRequest;
import com.sun.jdi.request.EventRequest;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;

class SrsReplicaCatchUpRecoveryIT {
    private static final String D = "products";
    private static final Duration WAIT = Duration.ofSeconds(90);

    @Test
    void replicaResumesAfterConfirmedCatchUpWithoutReopeningTheScan() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var f = new SrsLogJobRecoveryIT.Fixture()) {
            String chain;
            String capture;
            Document cut;
            long deletion;
            try (var process = f.debuggableProcess()) {
                var control = f.configure(process);
                chain = f.warm(control);
                capture = f.documents.chain(chain).getString("captureId");
                for (String table : List.of(A, B)) control.lifecycle(SrsLogJobRecoveryIT.pipeline(table), LifecycleVerb.PAUSE);
                Await.until("the business readers to quiesce", WAIT, () -> List.of(A, B).stream()
                        .allMatch(table -> control.state(SrsLogJobRecoveryIT.pipeline(table)).filter(PipelineState.PAUSED::equals).isPresent()),
                        () -> List.of(A, B).stream().map(table -> control.state(SrsLogJobRecoveryIT.pipeline(table))).toList().toString());
                var seed = new ArrayList<Document>();
                for (int id = 1; id <= 400; id++) seed.add(row(id, "seed-" + id));
                var input = f.source.getCollection(D);
                input.insertMany(seed);
                f.selection(List.of(A, B, D));
                control.apply(f.workspace);
                control.discoverSchema(SOURCE, "mongodb", Map.of("uri", f.inputUri, "database", f.source.getName(), "isUri", true));
                enable(control, A, capture);
                Await.until("the peer replica to preload the table runtime", WAIT,
                        () -> "READY".equals(control.srsDetails(SOURCE, suffix(A, capture)).get("state")),
                        () -> control.srsDetails(SOURCE, suffix(A, capture)).toString());

                var vm = process.attachDebugger();
                var scan = arm(vm, "scan", null);
                enable(control, D, capture);
                EventSet held = null;
                try {
                    long until = System.nanoTime() + WAIT.toNanos();
                    ThreadReference replicaThread;
                    for (;;) {
                        var hit = await(vm, scan, until);
                        held = hit.events();
                        var current = control(f);
                        var target = f.cache.getCollection(current.getString("collection"));
                        if (target.countDocuments(new Document("_id", 1)) == 1) {
                            assertThat(target.countDocuments()).isBetween(1L, 399L);
                            replicaThread = hit.thread();
                            break;
                        }
                        held.resume();
                        held = null;
                    }
                    scan.disable();
                    var cdc = new ArrayList<Document>();
                    for (int id = 1000; id < 1260; id++) cdc.add(row(id, "during-scan"));
                    input.insertMany(cdc);
                    assertThat(input.deleteOne(new Document("_id", 1)).getDeletedCount()).isOne();
                    assertThat(input.deleteOne(new Document("_id", 2)).getDeletedCount()).isOne();
                    input.insertOne(row(2, "during-catch-up"));
                    var discard = new Document("_id.ring", SrsRingbuffer.ringName(chain, D))
                            .append("before._id", 1).append("op", io.tapstate.core.event.Op.DELETE.symbol());
                    var logged = Await.answered("the delete to reach the durable log", WAIT,
                            () -> java.util.Optional.ofNullable(f.events.find(discard).first()));
                    deletion = SrsLogJobRecoveryIT.logSequence(logged);
                    Await.until("the source checkpoint to cover the held scan's changes", WAIT,
                            () -> SrsLogJobRecoveryIT.frontier(f.checkpoint(chain), D) > deletion,
                            () -> f.checkpoint(chain).toJson());

                    var replay = arm(vm, "replay", replicaThread);
                    held.resume();
                    held = null;
                    long recoveryBound = System.nanoTime() + WAIT.toNanos();
                    for (;;) {
                        held = await(vm, replay, recoveryBound).events();
                        var current = control(f);
                        long ack = current.getLong("acknowledgedThrough");
                        long anchor = current.get("replayAnchor", Document.class).getLong("sequence");
                        if ("CATCHING_UP".equals(current.getString("phase")) && ack > anchor && ack < deletion) {
                            cut = current;
                            assertThat(cut.getLong("catchUpThrough")).isGreaterThan(deletion);
                            assertThat(cut.get("write")).isNull();
                            assertThat(f.cache.getCollection(cut.getString("collection")).countDocuments(new Document("_id", 1))).isOne();
                            System.out.printf("SRS catch-up crash generation=%d ack=%d delete=%d through=%d%n",
                                    cut.getLong("generation"), ack, deletion, cut.getLong("catchUpThrough"));
                            process.kill();
                            break;
                        }
                        if ("READY".equals(current.getString("phase"))) throw new AssertionError("replay passed the unconfirmed delete");
                        held.resume();
                        held = null;
                    }
                } finally {
                    if (held != null && process.isAlive()) held.resume();
                }
            }
            assertThat(control(f)).isEqualTo(cut);
            f.source.getCollection(D).insertOne(row(2000, "after-crash"));
            try (var process = (RealProcessServer) Tiers.REAL_PROCESS.launch(f.storage)) {
                var control = new ControlPlane(process.baseUrl());
                f.storage.loginAndAwaitBusiness(control);
                var target = f.cache.getCollection(cut.getString("collection"));
                Await.until("D to resume from its confirmed batch and catch up past the delete", WAIT, () -> {
                    var current = control(f);
                    return "READY".equals(current.getString("phase")) && current.getLong("acknowledgedThrough") > deletion
                            && target.countDocuments(new Document("_id", 2000)) == 1;
                }, () -> control(f).toJson() + " " + control.srsDetails(SOURCE, suffix(D, capture)));
                assertThat(control(f)).containsEntry("collection", cut.getString("collection"))
                        .containsEntry("generation", cut.getLong("generation"));
                assertThat(Files.readString(process.output())).doesNotContain("Snapshot read started for table " + D);
                assertThat(target.find().sort(new Document("_id", 1)).map(SrsReplicaCatchUpRecoveryIT::rowValue).into(new ArrayList<>()))
                        .containsExactlyElementsOf(f.source.getCollection(D).find().sort(new Document("_id", 1))
                                .map(SrsReplicaCatchUpRecoveryIT::rowValue).into(new ArrayList<>()));
                assertThat(f.documents.miningChainIds()).containsExactly(chain);
            }
        }
    }

    private record Hit(EventSet events, ThreadReference thread) {}

    private static Hit await(VirtualMachine vm, BreakpointRequest point, long deadline) throws InterruptedException {
        while (System.nanoTime() < deadline) {
            var events = vm.eventQueue().remove(1000);
            if (events == null) continue;
            for (var event : events) if (event instanceof BreakpointEvent hit && point.equals(hit.request())) {
                return new Hit(events, hit.thread());
            }
            events.resume();
        }
        throw new AssertionError("D did not reach " + point.location());
    }

    private static BreakpointRequest arm(VirtualMachine vm, String name, ThreadReference thread) {
        var method = vm.classesByName("io.tapstate.runtime.srs.SrsReplicaTableRun").getFirst().methodsByName(name).getFirst();
        var point = vm.eventRequestManager().createBreakpointRequest(method.location());
        point.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
        if (thread != null) point.addThreadFilter(thread);
        point.enable();
        return point;
    }

    private static void enable(ControlPlane control, String table, String capture) {
        var result = control.sourceResponse("PUT", "/api/sources/" + SOURCE + "/srs" + suffix(table, capture),
                Map.of("enabled", true), null);
        assertThat(result.statusCode()).as(result.body()).isEqualTo(200);
    }

    private static Document control(SrsLogJobRecoveryIT.Fixture f) {
        return f.cache.getCollection("srs_replica_control").find(new Document("_id.sourceId", SOURCE).append("_id.table", D)).first();
    }

    private static String suffix(String table, String capture) { return "/replicas/" + table + "?capture=" + capture; }
    private static Document row(int id, String name) { return new Document("_id", id).append("name", name); }
    private static org.assertj.core.groups.Tuple rowValue(Document row) {
        return org.assertj.core.groups.Tuple.tuple(((Number) row.get("_id")).longValue(), row.getString("name"));
    }
}
