package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.A;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.B;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.SOURCE;
import static org.assertj.core.api.Assertions.assertThat;

import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.EventSet;
import com.sun.jdi.request.EventRequest;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;

class SrsInterruptedReplicaScanIT {
    private static final String D = "products";
    private static final Duration WAIT = Duration.ofSeconds(75);

    @Test
    void scanInterruptedAfterDurablePartialSnapshotRestartsWithTheOriginalMapping() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var f = new SrsLogJobRecoveryIT.Fixture()) {
            String chain;
            String capture;
            String collection;
            int deleted;
            Document started;
            Map<String, Long> copiesAtCrash;
            try (var process = f.debuggableProcess()) {
                var control = f.configure(process);
                chain = f.warm(control);
                capture = f.documents.chain(chain).getString("captureId");
                var rows = new ArrayList<Document>();
                for (int id = 1; id <= 400; id++) rows.add(new Document("_id", id).append("name", "seed-" + id));
                f.source.getCollection(D).insertMany(rows);
                f.selection(List.of(A, B, D));
                control.apply(f.workspace);
                control.discoverSchema(SOURCE, "mongodb", Map.of("uri", f.inputUri, "database", f.source.getName(), "isUri", true));
                enable(control, A, capture);
                Await.until("the existing table replica to pre-load its runtime", WAIT,
                        () -> "READY".equals(control.srsDetails(SOURCE, suffix(A, capture)).get("state")),
                        () -> control.srsDetails(SOURCE, suffix(A, capture)).toString());

                var vm = process.attachDebugger();
                var scan = vm.eventRequestManager().createBreakpointRequest(vm.classesByName(
                        "io.tapstate.runtime.srs.SrsReplicaTableRun").getFirst().methodsByName("scan").getFirst().location());
                scan.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
                scan.enable();
                enable(control, D, capture);
                EventSet held = null;
                try {
                    long deadline = System.nanoTime() + WAIT.toNanos();
                    for (;;) {
                        if (System.nanoTime() >= deadline) throw new AssertionError("D did not write a partial snapshot");
                        held = vm.eventQueue().remove(1000);
                        if (held == null) continue;
                        if (held.stream().anyMatch(event -> event instanceof BreakpointEvent hit && scan.equals(hit.request()))) {
                            started = replica(f);
                            collection = started.getString("collection");
                            var target = f.cache.getCollection(collection);
                            var sample = target.find().first();
                            if (sample != null) {
                                assertThat(started).containsEntry("phase", "BUILDING").containsEntry("write", null);
                                assertThat(target.countDocuments()).isBetween(1L, 399L);
                                deleted = ((Number) sample.get("_id")).intValue();
                                var beforeMarker = f.confirmed(chain);
                                f.writeMixedBatch(3);
                                f.awaitTargets(control, chain, 3, beforeMarker);
                                var atCrash = f.confirmed(chain);
                                copiesAtCrash = atCrash;
                                Await.until("both A/B durable log frontiers to cover the Copy ACKs during D's held scan", WAIT,
                                        () -> atCrash.entrySet().stream().allMatch(entry ->
                                                SrsLogJobRecoveryIT.frontier(f.checkpoint(chain), entry.getKey()) >= entry.getValue()),
                                        () -> f.checkpoint(chain).toJson());
                                for (String table : List.of(A, B))
                                    assertThat(control.state(SrsLogJobRecoveryIT.pipeline(table))).contains(PipelineState.RUNNING);
                                assertThat(replica(f)).isEqualTo(started);
                                System.out.printf("SRS Copies advanced during D's held scan: %s -> %s%n", beforeMarker, copiesAtCrash);
                                System.out.printf("SRS interrupted scan partial=%d deleted=%d generation=%d%n",
                                        target.countDocuments(), deleted, started.getLong("generation"));
                                process.kill();
                                break;
                            }
                        }
                        held.resume();
                        held = null;
                    }
                } finally {
                    if (held != null && process.isAlive()) held.resume();
                }
            }

            assertThat(replica(f)).isEqualTo(started);
            assertThat(f.confirmed(chain)).isEqualTo(copiesAtCrash);
            f.source.getCollection(D).deleteOne(new Document("_id", deleted));
            f.source.getCollection(D).insertOne(new Document("_id", 999).append("name", "during-downtime"));
            f.writeMixedBatch(4);
            try (var process = (RealProcessServer) Tiers.REAL_PROCESS.launch(f.storage)) {
                var control = new ControlPlane(process.baseUrl());
                f.storage.loginAndAwaitBusiness(control);
                var rows = f.cache.getCollection(collection);
                var marker = new Document("_id.ring", io.tapstate.runtime.srs.SrsRingbuffer.ringName(chain, D))
                        .append("after._id", SrsLogJobRecoveryIT.storedInt32(999));
                Await.until("the replacement CAPTURE to durably log D's downtime marker", Duration.ofSeconds(120),
                        () -> f.events.countDocuments(marker) == 1, () -> f.documents.chain(chain).toJson());
                System.out.printf("SRS interrupted scan capture resumed before replica validation, epoch=%d%n",
                        f.documents.chain(chain).getLong("epoch"));
                long loggedThrough = SrsLogJobRecoveryIT.logSequence(f.events.find(marker).first());
                f.awaitTargets(control, chain, 4, copiesAtCrash);
                var recoveredCopies = f.confirmed(chain);
                Await.until("both recovered A/B checkpoints to cover their new Copy ACKs", WAIT,
                        () -> recoveredCopies.entrySet().stream().allMatch(entry ->
                                SrsLogJobRecoveryIT.frontier(f.checkpoint(chain), entry.getKey()) >= entry.getValue()),
                        () -> f.checkpoint(chain).toJson());
                for (String table : List.of(A, B))
                    assertThat(control.state(SrsLogJobRecoveryIT.pipeline(table))).contains(PipelineState.RUNNING);
                System.out.printf("SRS Copies advanced after D's process restarted: %s -> %s%n", copiesAtCrash, recoveredCopies);
                long recoveredGeneration = started.getLong("generation") + 1;
                Await.until("D to rebuild and confirm the downtime marker", WAIT, () -> {
                    var current = replica(f);
                    return "READY".equals(current.getString("phase"))
                            && current.getLong("generation") == recoveredGeneration
                            && current.getLong("acknowledgedThrough") >= loggedThrough;
                }, () -> replica(f).toJson() + " " + control.srsDetails(SOURCE, suffix(D, capture)));
                var recovered = replica(f);
                assertThat(recovered).containsEntry("collection", collection);
                assertThat(recovered.getString("writer")).isNotEqualTo(started.getString("writer"));
                assertThat(rows.countDocuments(new Document("_id", deleted))).isZero();
                var expected = f.source.getCollection(D).find().sort(new Document("_id", 1))
                        .map(SrsInterruptedReplicaScanIT::identity).into(new ArrayList<>());
                var actual = rows.find().sort(new Document("_id", 1))
                        .map(SrsInterruptedReplicaScanIT::identity).into(new ArrayList<>());
                assertThat(actual).containsExactlyElementsOf(expected);
                assertThat(Files.readString(process.output())).contains("Snapshot read started for table " + D)
                        .doesNotContain("Snapshot read started for table " + A, "Snapshot read started for table " + B);
                assertThat(f.documents.miningChainIds()).containsExactly(chain);
                System.out.printf("SRS scan recovered generation=%d ack=%d rows=%d%n",
                        recovered.getLong("generation"), recovered.getLong("acknowledgedThrough"), actual.size());
            }
        }
    }

    private static org.assertj.core.groups.Tuple identity(Document row) {
        return org.assertj.core.groups.Tuple.tuple(((Number) row.get("_id")).longValue(), row.getString("name"));
    }

    private static void enable(ControlPlane control, String table, String capture) {
        var response = control.sourceResponse("PUT", "/api/sources/" + SOURCE + "/srs" + suffix(table, capture),
                Map.of("enabled", true), null);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    }
    private static Document replica(SrsLogJobRecoveryIT.Fixture f) {
        return f.cache.getCollection("srs_replica_control").find(new Document("_id.table", D)).first();
    }
    private static String suffix(String table, String capture) { return "/replicas/" + table + "?capture=" + capture; }
}
