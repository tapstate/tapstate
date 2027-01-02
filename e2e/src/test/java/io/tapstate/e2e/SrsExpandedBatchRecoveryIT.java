package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.A;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.B;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.SOURCE;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.frontier;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.logSequence;
import static org.assertj.core.api.Assertions.assertThat;

import com.sun.jdi.VirtualMachine;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.EventSet;
import com.sun.jdi.request.BreakpointRequest;
import com.sun.jdi.request.EventRequest;
import io.tapstate.core.event.Op;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.testsupport.DockerGate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class SrsExpandedBatchRecoveryIT {
    private static final String D = "products";
    private static final Duration WAIT = Duration.ofSeconds(90);
    private enum Fault { BEFORE_NEW_TABLE_APPEND, AFTER_CHECKPOINT_BEFORE_REPLICA }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Fault.class)
    void deleteOnNewReplicaAndUpdateOnOldCopyRecoverAtTheSameSourceBoundary(Fault fault) throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new SrsLogJobRecoveryIT.Fixture()) {
            String chain;
            String capture;
            long replicaAck;
            long generation;
            int updatedId;
            int deletedId;
            String collection;
            Document durable;
            Map<String, Long> oldConsumers;
            try (var process = fixture.debuggableProcess()) {
                var control = fixture.configure(process);
                chain = fixture.warm(control);
                capture = fixture.documents.chain(chain).getString("captureId");
                for (String table : List.of(A, D)) {
                    var rows = new ArrayList<Document>();
                    for (int id = 299; id < 348; id++) rows.add(row(id, table + "-" + id));
                    fixture.source.getCollection(table).insertMany(rows);
                }
                fixture.writeMixedBatch(3);
                fixture.awaitTargets(control, chain, 3, Map.of(A, -1L, B, -1L));
                fixture.selection(List.of(A, B, D));
                control.apply(fixture.workspace);
                control.discoverSchema(SOURCE, "mongodb", Map.of("uri", fixture.inputUri, "database", fixture.source.getName(), "isUri", true));
                var suffix = suffix(capture);
                var enabled = control.sourceResponse("PUT", "/api/sources/" + SOURCE + "/srs" + suffix,
                        Map.of("enabled", true), null);
                assertThat(enabled.statusCode()).as(enabled.body()).isEqualTo(200);
                Await.until("the newly added replica to finish its initial scan", WAIT,
                        () -> "READY".equals(control.srsDetails(SOURCE, suffix).get("state")),
                        () -> control.srsDetails(SOURCE, suffix).toString());
                var readers = List.of(SrsLogJobRecoveryIT.pipeline(A), SrsLogJobRecoveryIT.pipeline(B));
                for (String reader : readers) control.lifecycle(reader, LifecycleVerb.PAUSE);
                Await.until("the old readers to quiesce at their durable ACKs", WAIT,
                        () -> readers.stream().allMatch(reader -> control.state(reader).filter(PipelineState.PAUSED::equals).isPresent()),
                        () -> readers.stream().map(control::state).toList().toString());
                oldConsumers = fixture.confirmed(chain);

                var vm = process.attachDebugger();
                var replica = arm(vm, "io.tapstate.runtime.srs.SrsReplicaTableRun", "replay");
                EventSet replicaHeld = await(vm, replica);
                replica.disable();
                EventSet sourceHeld = null;
                try {
                    var before = replica(fixture);
                    replicaAck = before.getLong("acknowledgedThrough");
                    generation = before.getLong("generation");
                    collection = before.getString("collection");
                    assertThat(before.getString("phase")).isEqualTo("READY");
                    assertThat(fixture.cache.getCollection(collection).countDocuments()).isEqualTo(49);
                    var between = fault == Fault.BEFORE_NEW_TABLE_APPEND;
                    var source = between ? arm(vm, "io.tapstate.runtime.srs.CdcPhase", "admitDurable")
                            : arm(vm, "io.tapstate.runtime.srs.SrsCaptureWriter", "checkpointAt");
                    modifyOldAndNewTables(fixture);
                    var batch = SrsLogJobRecoveryIT.awaitMixedBatch(vm, source,
                            between ? SrsLogJobRecoveryIT.Cut.BETWEEN_TABLE_APPENDS : SrsLogJobRecoveryIT.Cut.BEFORE_SOURCE_CHECKPOINT, A, D);
                    sourceHeld = batch.events();
                    updatedId = batch.first().id();
                    deletedId = batch.second().id();
                    var updates = fixture.marks(chain, A, updatedId).stream().filter(event -> Op.UPDATE.symbol().equals(event.getString("op"))).toList();
                    assertThat(updates).hasSize(1);
                    assertThat(frontier(fixture.checkpoint(chain), A)).isLessThan(logSequence(updates.getFirst()));
                    if (between) {
                        assertThat(deletes(fixture, chain, deletedId)).isEmpty();
                    } else {
                        var logged = deletes(fixture, chain, deletedId);
                        assertThat(logged).hasSize(1);
                        long sequence = logSequence(logged.getFirst());
                        assertThat(sequence).isGreaterThan(replicaAck);
                        source.disable();
                        var flushing = vm.classesByName("io.tapstate.runtime.srs.SrsCaptureWriter").getFirst()
                                .methodsByName("flushCheckpoint").getFirst();
                        var committed = arm(vm, flushing.locationOfCodeIndex(flushing.bytecodes().length - 1L));
                        sourceHeld.resume();
                        sourceHeld = null;
                        sourceHeld = await(vm, committed);
                        assertThat(frontier(fixture.checkpoint(chain), D)).isGreaterThanOrEqualTo(sequence);
                    }
                    durable = fixture.checkpoint(chain);
                    assertThat(replica(fixture)).isEqualTo(before);
                    assertThat(fixture.confirmed(chain)).isEqualTo(oldConsumers);
                    System.out.printf("SRS expanded batch crash %s callbackRows=%d update=%d delete=%d replicaAck=%d%n",
                            fault, batch.rows(), updatedId, deletedId, replicaAck);
                    process.kill();
                } finally {
                    if (process.isAlive()) {
                        if (sourceHeld != null) sourceHeld.resume();
                        replicaHeld.resume();
                    }
                }
            }

            assertThat(fixture.checkpoint(chain)).isEqualTo(durable);
            assertThat(replica(fixture)).containsEntry("acknowledgedThrough", replicaAck);
            fixture.writeMixedBatch(4);
            fixture.source.getCollection(D).insertOne(row(999, "after-failure"));
            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = new ControlPlane(process.baseUrl());
                fixture.storage.loginAndAwaitBusiness(control);
                Await.until("D's delete to be retained through recovery", WAIT,
                        () -> !deletes(fixture, chain, deletedId).isEmpty(), () -> fixture.checkpoint(chain).toJson());
                for (String table : List.of(A, B)) control.lifecycle(SrsLogJobRecoveryIT.pipeline(table), LifecycleVerb.RESUME);
                fixture.awaitTargets(control, chain, 4, oldConsumers);
                var targetRows = fixture.cache.getCollection(collection);
                Await.until("the original replica to apply the deletions and the successor write", WAIT, () -> {
                    var now = replica(fixture);
                    return "READY".equals(now.getString("phase")) && now.getLong("acknowledgedThrough") > replicaAck
                            && targetRows.countDocuments(new Document("_id", 999)) == 1 && targetRows.countDocuments() == 2;
                }, () -> replica(fixture).toJson() + " " + control.srsDetails(SOURCE, suffix(capture)));
                assertThat(replica(fixture)).containsEntry("generation", generation).containsEntry("collection", collection);
                assertThat(targetRows.find().map(SrsExpandedBatchRecoveryIT::identity).into(new ArrayList<>()))
                        .containsExactlyInAnyOrderElementsOf(fixture.source.getCollection(D).find()
                                .map(SrsExpandedBatchRecoveryIT::identity).into(new ArrayList<>()));
                assertThat(fixture.documents.miningChainIds()).containsExactly(chain);
                assertThat(fixture.documents.chain(chain)).containsEntry("captureId", capture);
            }
        }
    }

    private static void modifyOldAndNewTables(SrsLogJobRecoveryIT.Fixture fixture) {
        var old = fixture.source.getCollection(A);
        var added = fixture.source.getCollection(D);
        try (var session = fixture.sourceClient.startSession()) {
            session.withTransaction(() -> {
                for (int id = 299; id < 304; id++)
                    old.updateOne(session, new Document("_id", id), new Document("$set", new Document("name", "changed-" + id)));
                for (int id = 300; id < 304; id++) added.deleteOne(session, new Document("_id", id));
                for (int id = 304; id < 348; id++) {
                    old.updateOne(session, new Document("_id", id), new Document("$set", new Document("name", "changed-" + id)));
                    added.deleteOne(session, new Document("_id", id));
                }
                return null;
            });
        }
    }

    private static List<Document> deletes(SrsLogJobRecoveryIT.Fixture fixture, String chain, int id) {
        return fixture.events.find(new Document("_id.ring", SrsRingbuffer.ringName(chain, D))
                .append("before._id", SrsLogJobRecoveryIT.storedInt32(id)).append("op", Op.DELETE.symbol())).into(new ArrayList<>());
    }

    private static Document replica(SrsLogJobRecoveryIT.Fixture fixture) {
        return fixture.cache.getCollection("srs_replica_control")
                .find(new Document("_id.sourceId", SOURCE).append("_id.table", D)).first();
    }

    private static BreakpointRequest arm(VirtualMachine vm, String type, String method) {
        return arm(vm, vm.classesByName(type).getFirst().methodsByName(method).getFirst().location());
    }

    private static BreakpointRequest arm(VirtualMachine vm, com.sun.jdi.Location point) {
        var request = vm.eventRequestManager().createBreakpointRequest(point);
        request.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
        request.enable();
        return request;
    }

    private static EventSet await(VirtualMachine vm, BreakpointRequest request) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            var events = vm.eventQueue().remove(1000);
            if (events == null) continue;
            if (events.stream().anyMatch(event -> event instanceof BreakpointEvent hit && request.equals(hit.request()))) return events;
            events.resume();
        }
        throw new AssertionError("the replica did not reach " + request.location());
    }

    private static String suffix(String capture) { return "/replicas/" + D + "?capture=" + capture; }
    private static Document row(int id, String name) { return new Document("_id", id).append("oid", id).append("name", name); }
    private static org.assertj.core.groups.Tuple identity(Document row) {
        return org.assertj.core.groups.Tuple.tuple(((Number) row.get("oid")).longValue(), row.getString("name"));
    }
}
