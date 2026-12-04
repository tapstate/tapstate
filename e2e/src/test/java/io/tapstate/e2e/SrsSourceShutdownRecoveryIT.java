package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.A;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.SOURCE;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.TABLES;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.pipeline;
import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.core.common.SourceErrorDefinitions;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class SrsSourceShutdownRecoveryIT {
    private static final Duration WAIT = Duration.ofSeconds(75);
    private static final String PATH = "/api/sources/" + SOURCE;

    @Test
    void sourceShutdownSerializesWithReplicaEnableAndResumesTheOriginalLog() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new SrsLogJobRecoveryIT.Fixture();
                var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
            var control = fixture.configure(process);
            String chain = fixture.warm(control);
            String capture = fixture.documents.chain(chain).getString("captureId");
            String suffix = "/replicas/" + A + "?capture=" + capture;
            String replica = PATH + "/srs" + suffix;
            var consumers = logs(control, fixture, false);
            assertThat(consumers.statusCode()).isGreaterThanOrEqualTo(400);
            assertThat(consumers.body()).contains(SourceErrorDefinitions.SRS_CHANGE_WHILE_RUNNING.code(),
                    pipeline(TABLES.get(0)), pipeline(TABLES.get(1)));
            ok(replica(control, replica, true, null));
            Await.until("the initial replica to become ready", WAIT,
                    () -> "READY".equals(control.srsDetails(SOURCE, suffix).get("state")),
                    () -> control.srsDetails(SOURCE, suffix).toString());
            var ready = control.srsDetails(SOURCE, suffix);
            String collection = (String) ready.get("collection");
            long keyVersion = ((Number) ready.get("keyVersion")).longValue();
            for (String table : TABLES) control.lifecycle(pipeline(table), LifecycleVerb.PAUSE);
            Await.until("both log-only readers to quiesce", WAIT,
                    () -> TABLES.stream().allMatch(table -> control.state(pipeline(table)).filter(PipelineState.PAUSED::equals).isPresent()),
                    () -> TABLES.stream().map(table -> control.state(pipeline(table))).toList().toString());

            var blocker = logs(control, fixture, false);
            assertThat(blocker.statusCode()).isGreaterThanOrEqualTo(400);
            assertThat(blocker.body()).contains(SourceErrorDefinitions.SRS_HAS_ENABLED_REPLICAS.code(), A);
            ok(replica(control, replica, false, keyVersion));
            assertThat(control.srsDetails(SOURCE, suffix)).containsEntry("state", "DISABLED")
                    .containsEntry("collection", collection);
            assertThat(fixture.cache.getCollection(collection).countDocuments()).isPositive();

            try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
                var start = new CountDownLatch(1);
                var enable = workers.submit(() -> { start.await(); return replica(control, replica, true, keyVersion); });
                var shutdown = workers.submit(() -> { start.await(); return logs(control, fixture, false); });
                start.countDown();
                var enabled = enable.get(40, TimeUnit.SECONDS);
                var stopped = shutdown.get(40, TimeUnit.SECONDS);
                assertThat(isOk(enabled) ^ isOk(stopped)).as("enable=%s stop=%s", enabled.body(), stopped.body()).isTrue();
                if (isOk(enabled)) {
                    assertThat(stopped.body()).contains(SourceErrorDefinitions.SRS_HAS_ENABLED_REPLICAS.code(), A);
                    ok(replica(control, replica, false, keyVersion));
                    ok(logs(control, fixture, false));
                }
            }
            Await.until("the capture's last enabled Source to stop its log", WAIT,
                    () -> "STOPPED".equals(control.srsDetails(SOURCE, "").get("logState")),
                    () -> control.srsDetails(SOURCE, "").toString());
            var original = fixture.documents.sourceReadOffset(chain);
            assertThat(original).isNotBlank();
            var confirmed = fixture.confirmed(chain);
            fixture.writeMixedBatch(3);
            assertThat(fixture.documents.sourceReadOffset(chain)).isEqualTo(original);
            ok(logs(control, fixture, true));
            Await.until("the enabled Source to mine the downtime markers on its own", WAIT,
                    () -> TABLES.stream().allMatch(table -> !fixture.marks(chain, table, 3).isEmpty())
                            && !original.equals(fixture.documents.sourceReadOffset(chain)),
                    () -> control.srsDetails(SOURCE, "") + " " + fixture.documents.chain(chain).toJson());
            assertThat(fixture.confirmed(chain)).isEqualTo(confirmed);
            for (String table : TABLES) control.lifecycle(pipeline(table), LifecycleVerb.RESUME);
            fixture.awaitTargets(control, chain, 3, confirmed);
            assertThat(fixture.documents.miningChainIds()).containsExactly(chain);
            assertThat(fixture.documents.chain(chain)).containsEntry("captureId", capture);
            assertThat(fixture.documents.sourceReadOffset(chain)).isNotEqualTo(original);
        }
    }

    @Test
    void closingOneSavedSourceKeepsThePeerReaderAndItsPhysicalLogRunning() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        String peer = SOURCE + "_peer";
        String a = TABLES.getFirst();
        String b = TABLES.getLast();
        try (var fixture = new SrsLogJobRecoveryIT.Fixture();
                var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
            var control = fixture.configure(process, Map.of(b, peer));
            Await.until("both independent Copies to complete their initial snapshots", WAIT,
                    () -> TABLES.stream().allMatch(table -> fixture.target.getCollection(table)
                            .countDocuments(new org.bson.Document("oid", 1)) == 1),
                    () -> TABLES.stream().map(table -> control.failure(pipeline(table))).toList().toString());
            assertThat(fixture.documents.miningChainIds()).hasSize(1);
            String chain = fixture.documents.miningChainIds().iterator().next();
            String capture = fixture.documents.chain(chain).getString("captureId");
            assertThat(control.srsDetails(peer, "")).containsEntry("capture", capture);
            var peerReader = io.tapstate.spi.store.SrsConsumerId.of(pipeline(b), peer).value();
            fixture.writeMixedBatch(2);
            Await.until("both Sources to confirm the first shared CDC marker", WAIT,
                    () -> fixture.sequence(chain, a) >= 0
                            && sequence(fixture.documents.consumerOffset(chain, peerReader), b) >= 0,
                    () -> control.failure(pipeline(a)) + " " + control.failure(pipeline(b)));

            control.lifecycle(pipeline(a), LifecycleVerb.PAUSE);
            Await.until("A to pause before turning off its Source logs", WAIT,
                    () -> control.state(pipeline(a)).filter(PipelineState.PAUSED::equals).isPresent(),
                    () -> control.state(pipeline(a)).toString());
            var original = fixture.documents.chain(chain);
            long peerAck = sequence(fixture.documents.consumerOffset(chain, peerReader), b);
            ok(logs(control, fixture, false));
            assertThat(control.srsDetails(peer, "")).containsEntry("logsEnabled", true);
            fixture.writeMixedBatch(3);
            Await.until("the surviving peer to write and confirm the marker", WAIT,
                    () -> fixture.target.getCollection(b).countDocuments(new org.bson.Document("oid", 3)) == 1
                            && sequence(fixture.documents.consumerOffset(chain, peerReader), b) > peerAck,
                    () -> control.failure(pipeline(b)) + " " + control.srsDetails(peer, ""));
            assertThat(fixture.documents.miningChainIds()).containsExactly(chain);
            assertThat(fixture.documents.chain(chain)).containsEntry("captureId", capture)
                    .containsEntry("epoch", original.getLong("epoch")).containsEntry("captureFence", original.get("captureFence"));
            assertThat(control.state(pipeline(b))).contains(PipelineState.RUNNING);

            ok(logs(control, fixture, true));
            var kept = fixture.confirmed(chain);
            control.lifecycle(pipeline(a), LifecycleVerb.RESUME);
            Await.until("A to consume the peer's retained marker and advance its original ACK", WAIT,
                    () -> fixture.target.getCollection(a).countDocuments(new org.bson.Document("oid", 3)) == 1
                            && fixture.sequence(chain, a) > kept.get(a),
                    () -> control.failure(pipeline(a)) + " " + control.srsDetails(SOURCE, ""));
            for (String table : TABLES) {
                var expected = fixture.source.getCollection(table).find().sort(new org.bson.Document("oid", 1))
                        .map(SrsSourceShutdownRecoveryIT::rowValue).into(new java.util.ArrayList<>());
                var delivered = fixture.target.getCollection(table).find().sort(new org.bson.Document("oid", 1))
                        .map(SrsSourceShutdownRecoveryIT::rowValue).into(new java.util.ArrayList<>());
                assertThat(delivered).containsExactlyElementsOf(expected);
            }
        }
    }

    private static org.assertj.core.groups.Tuple rowValue(org.bson.Document row) {
        return org.assertj.core.groups.Tuple.tuple(((Number) row.get("oid")).longValue(), row.getString("name"));
    }

    private static long sequence(org.bson.Document offset, String table) {
        return offset == null ? -1 : offset.getList("ringDoneThrough", org.bson.Document.class, java.util.List.of()).stream()
                .filter(position -> table.equals(position.getString("table")))
                .mapToLong(position -> position.getLong("sequence")).findFirst().orElse(-1);
    }

    private static HttpResponse<String> replica(ControlPlane control, String path, boolean enabled, Long keyVersion) {
        return control.sourceResponse("PUT", path, keyVersion == null ? Map.of("enabled", enabled)
                : Map.of("enabled", enabled, "expectedKeyVersion", keyVersion), null);
    }

    private static HttpResponse<String> logs(ControlPlane control, SrsLogJobRecoveryIT.Fixture fixture, boolean enabled) {
        var current = control.sourceResponse("GET", PATH, null, null);
        ok(current);
        return control.sourceResponse("PUT", PATH, Map.of("id", SOURCE, "connector", "mongodb", "mode", "cdc",
                "config", Map.of("uri", fixture.inputUri, "database", fixture.source.getName(), "isUri", true),
                "tables", TABLES.stream().map(table -> Map.of("type", "literal", "name", table)).toList(),
                "srs", Map.of("enabled", enabled)), current.headers().firstValue("ETag").orElseThrow());
    }

    private static boolean isOk(HttpResponse<?> response) { return response.statusCode() == 200; }
    private static void ok(HttpResponse<String> response) { assertThat(response.statusCode()).as(response.body()).isEqualTo(200); }
}
