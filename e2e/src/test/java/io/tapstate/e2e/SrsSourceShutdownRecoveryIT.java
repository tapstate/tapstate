package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.A;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.SOURCE;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.TABLES;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.pipeline;
import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.core.common.SourceErrorDefinitions;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.srs.CaptureError;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.testsupport.DockerGate;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void clearThenCorrectARefusedDirectSourceStartsInTheClearedGeneration(boolean refuseAnotherStart) {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        String flow = "correct_cleared_source_mode";
        try (var fixture = new SrsLogJobRecoveryIT.Fixture();
                var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
            var control = fixture.configure(process);
            fixture.warm(control);
            String authored = """
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: [{ id: %s, srs: false }]
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - id: corrected_totals
                        from: [orders]
                        type: aggregate
                        key: [oid]
                        groupBy: { name: $name }
                        fields:
                          row_count: { count: true }
                    serve:
                      from: corrected_totals
                      sync: [{ source: log_recovery_output, write_mode: upsert, on_full_load: clear }]
                    """.formatted(flow, SOURCE);
            fixture.workspace.put("corrected.tap.yml", authored);
            control.apply(fixture.workspace);
            control.lifecycle(flow, LifecycleVerb.START);
            Await.until("the direct Aggregate request to be refused", WAIT,
                    () -> control.failureCode(flow).filter("TS0350018"::equals).isPresent(),
                    () -> control.failure(flow).toString());
            var claims = fixture.cache.getCollection("workload_claims");
            var pipelineClaim = new Document("resourceId", flow).append("resourceType", "PIPELINE_ACTUATION");
            long previousGeneration = claims.find(pipelineClaim).first()
                    .get("pipelineScope", Document.class).getLong("stateGeneration");
            control.stop(flow, true);
            Await.until("the clearing Stop to publish a fresh generation", WAIT, () -> {
                var current = claims.find(pipelineClaim).first();
                return control.state(flow).filter(PipelineState.STOPPED::equals).isPresent()
                        && current != null && current.get("pipelineScope", Document.class)
                                .getLong("stateGeneration") == previousGeneration + 1;
            }, () -> control.state(flow) + " " + control.failure(flow));
            if (refuseAnotherStart) {
                control.lifecycle(flow, LifecycleVerb.START);
                Await.until("an extra direct attempt to fail before opening a writer", WAIT,
                        () -> control.state(flow).filter(PipelineState.FAILED::equals).isPresent()
                                && control.failureCode(flow).filter("TS0350018"::equals).isPresent(),
                        () -> control.failure(flow).toString());
                control.stop(flow, false);
                Await.until("the keeping stop to settle in the fresh generation", WAIT,
                        () -> control.state(flow).filter(PipelineState.STOPPED::equals).isPresent(),
                        () -> control.failure(flow).toString());
                assertThat(claims.find(pipelineClaim).first().get("pipelineScope", Document.class).getLong("stateGeneration"))
                        .isEqualTo(previousGeneration + 1);
            }
            fixture.workspace.put("corrected.tap.yml", authored.replace("srs: false", "srs: true"));
            control.apply(fixture.workspace);
            control.lifecycle(flow, LifecycleVerb.START);
            var totals = fixture.target.getCollection("corrected_totals");
            Await.until("corrected shared Aggregate to start and load the original rows", WAIT,
                    () -> control.state(flow).filter(PipelineState.RUNNING::equals).isPresent()
                            && totals.countDocuments() == fixture.source.getCollection(A).countDocuments(),
                    () -> control.state(flow) + " " + control.failure(flow));
            assertThat(claims.find(pipelineClaim).first().get("pipelineScope", Document.class).getLong("stateGeneration"))
                    .isEqualTo(previousGeneration + 1);
            fixture.source.getCollection(A).insertOne(new Document("_id", 813).append("oid", 813).append("name", "corrected-cdc"));
            Await.until("target contains the first post-start change alongside its snapshot", WAIT,
                    () -> totals.countDocuments(new Document("name", "corrected-cdc")) == 1,
                    () -> control.state(flow) + " " + control.failure(flow));
            assertThat(totals.find().map(row -> row.getString("name")).into(new java.util.ArrayList<>()))
                    .containsExactlyInAnyOrderElementsOf(fixture.source.getCollection(A).find()
                            .map(row -> row.getString("name")).into(new java.util.ArrayList<>()));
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
            Await.until("the disabled Source to detach while its peer keeps the shared log running", WAIT,
                    () -> "STOPPED".equals(control.srsDetails(SOURCE, "").get("logState")),
                    () -> control.srsDetails(SOURCE, "") + " " + control.srsDetails(peer, ""));
            assertThat(control.srsDetails(peer, "")).containsEntry("logState", "RUNNING");

            ok(logs(control, fixture, true));
            Await.until("the detached Source to rejoin the shared log", WAIT,
                    () -> "RUNNING".equals(control.srsDetails(SOURCE, "").get("logState")),
                    () -> control.srsDetails(SOURCE, "").toString());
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

    @Test
    void maximumSourceRetentionProtectsAnUnreadEventAndContinuesPruningAfterTheLastStop() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        String peer = SOURCE + "_peer";
        String a = TABLES.getFirst();
        String b = TABLES.getLast();
        try (var fixture = new SrsLogJobRecoveryIT.Fixture();
                var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
            var control = fixture.configure(process, Map.of(b, peer));
            Await.until("both Copies to finish their initial snapshots", WAIT,
                    () -> TABLES.stream().allMatch(table -> fixture.target.getCollection(table)
                            .countDocuments(new org.bson.Document("oid", 1)) == 1),
                    () -> TABLES.stream().map(table -> control.failure(pipeline(table))).toList().toString());
            String chain = fixture.documents.miningChainIds().iterator().next();
            String capture = fixture.documents.chain(chain).getString("captureId");
            assertThat(control.srsDetails(SOURCE, "")).containsEntry("retention", "7d");
            assertThat(control.srsDetails(peer, "")).containsEntry("capture", capture);
            var suffix = "/replicas/" + a + "?capture=" + capture;
            String replicaPath = PATH + "/srs" + suffix;
            ok(replica(control, replicaPath, true, null));
            var beforeEdit = Await.answered("the original A replica to be ready", WAIT, () -> {
                var status = control.srsDetails(SOURCE, suffix);
                return "READY".equals(status.get("state")) ? java.util.Optional.of(status) : java.util.Optional.empty();
            });
            // Replica readiness can precede the first durable CDC position on the shared chain.
            fixture.writeMixedBatch(2);
            Await.until("the source checkpoint to cover both warmup events", WAIT, () -> {
                var checkpoint = fixture.checkpoint(chain);
                return TABLES.stream().allMatch(table -> SrsLogJobRecoveryIT.frontier(checkpoint, table) >= 0);
            }, () -> fixture.documents.chain(chain).toJson());
            String tokenBeforeEdit = fixture.documents.sourceReadOffset(chain);
            Object membership = fixture.documents.chain(chain).get("requestedTables");
            ok(logs(control, fixture, SOURCE, true, "3d"));
            Await.until("the saved Source to use three days while the chain retains seven", WAIT,
                    () -> "3d".equals(control.srsDetails(SOURCE, "").get("retention"))
                            && effectiveDays(fixture, chain, a) == 7,
                    () -> fixture.documents.chain(chain).toJson());
            var afterEdit = control.srsDetails(SOURCE, suffix);
            assertThat(afterEdit).containsEntry("generation", beforeEdit.get("generation"))
                    .containsEntry("collection", beforeEdit.get("collection"))
                    .containsEntry("keyVersion", beforeEdit.get("keyVersion"));
            assertThat(fixture.documents.sourceReadOffset(chain)).isEqualTo(tokenBeforeEdit);
            assertThat(fixture.documents.chain(chain).get("requestedTables")).isEqualTo(membership);
            Await.until("the shared A consumer to confirm its warmup", WAIT, () -> fixture.sequence(chain, a) >= 0,
                    () -> String.valueOf(control.failure(pipeline(a))));
            control.lifecycle(pipeline(a), LifecycleVerb.PAUSE);
            Await.until("A to pause with its durable checkpoint", WAIT,
                    () -> control.state(pipeline(a)).filter(PipelineState.PAUSED::equals).isPresent(),
                    () -> control.state(pipeline(a)).toString());
            long heldAck = fixture.sequence(chain, a);
            fixture.writeMixedBatch(3, 2);
            Await.until("two new A markers to be retained", WAIT,
                    () -> fixture.marks(chain, a, 3).size() == 1 && fixture.marks(chain, a, 4).size() == 1,
                    () -> fixture.documents.chain(chain).toJson());
            var older = fixture.marks(chain, a, 3).getFirst();
            var newer = fixture.marks(chain, a, 4).getFirst();
            // The acknowledged warmup is still the head of the retained prefix.
            ageEvent(fixture, fixture.marks(chain, a, 2).getFirst(), 8);
            ageEvent(fixture, older, 8);
            ageEvent(fixture, newer, 4);
            Await.until("the 8-day-old unread marker to expire", WAIT,
                    () -> fixture.marks(chain, a, 3).isEmpty(), () -> fixture.documents.chain(chain).toJson());
            assertThat(fixture.marks(chain, a, 4)).as("7-day peer protects the four-day marker").hasSize(1);
            assertThat(fixture.sequence(chain, a)).isEqualTo(heldAck);
            assertThat(fixture.documents.chain(chain)).containsEntry("captureId", capture);

            ok(replica(control, replicaPath, false, ((Number) beforeEdit.get("keyVersion")).longValue()));
            ok(logs(control, fixture, SOURCE, false, "3d"));
            Await.until("the other Source's Copy to apply both markers", WAIT,
                    () -> fixture.target.getCollection(b).countDocuments(new org.bson.Document(
                            "oid", new org.bson.Document("$in", java.util.List.of(3, 4)))) == 2,
                    () -> String.valueOf(control.failure(pipeline(b))));
            var expected = fixture.source.getCollection(b).find().sort(new org.bson.Document("oid", 1))
                    .map(SrsSourceShutdownRecoveryIT::rowValue).into(new java.util.ArrayList<>());
            assertThat(fixture.target.getCollection(b).find().sort(new org.bson.Document("oid", 1))
                    .map(SrsSourceShutdownRecoveryIT::rowValue).into(new java.util.ArrayList<>()))
                    .containsExactlyElementsOf(expected);

            control.lifecycle(pipeline(b), LifecycleVerb.PAUSE);
            Await.until("B to pause before the final Source closes", WAIT,
                    () -> control.state(pipeline(b)).filter(PipelineState.PAUSED::equals).isPresent(),
                    () -> control.state(pipeline(b)).toString());
            ok(logs(control, fixture, peer, false, "7d"));
            Await.until("the original physical chain to enter trim-only maintenance", WAIT, () -> {
                var policy = fixture.documents.chain(chain).get("retentionPolicy", org.bson.Document.class);
                return policy != null && Boolean.TRUE.equals(policy.get("trimOnly"));
            }, () -> fixture.documents.chain(chain).toJson());
            String lastSourceToken = fixture.documents.sourceReadOffset(chain);
            assertThat(lastSourceToken).isNotBlank();
            assertThat(effectiveDays(fixture, chain, a)).isEqualTo(7);
            ageEvent(fixture, newer, 8);
            Await.until("trim-only maintenance to expire the remaining unread marker", WAIT,
                    () -> fixture.marks(chain, a, 4).isEmpty(), () -> fixture.documents.chain(chain).toJson());
            assertThat(fixture.documents.sourceReadOffset(chain)).isEqualTo(lastSourceToken);
            assertThat(fixture.sequence(chain, a)).isEqualTo(heldAck);
        }
    }

    @Test
    void aLegacyZeroTimestampExpiresAndTheAffectedCopyKeepsItsAck() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new SrsLogJobRecoveryIT.Fixture();
                var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
            var control = fixture.configure(process);
            String chain = fixture.warm(control);
            String copy = pipeline(A);
            control.lifecycle(copy, LifecycleVerb.PAUSE);
            Await.until("the affected Copy to pause at its last successful target write", WAIT,
                    () -> control.state(copy).filter(PipelineState.PAUSED::equals).isPresent(),
                    () -> control.state(copy).toString());
            long heldAck = fixture.sequence(chain, A);
            fixture.writeMixedBatch(3, 2);
            var legacy = Await.answered("the next two markers to be durable before seeding legacy BSON", WAIT, () -> {
                var first = fixture.marks(chain, A, 3);
                return first.size() == 1 && fixture.marks(chain, A, 4).size() == 1
                        ? java.util.Optional.of(first.getFirst()) : java.util.Optional.empty();
            });
            long expired = SrsLogJobRecoveryIT.logSequence(legacy);
            assertThat(expired).isEqualTo(heldAck + 1);
            assertThat(legacy.getLong("ts")).isPositive();
            ageEvent(fixture, fixture.marks(chain, A, 2).getFirst(), 8);
            assertThat(fixture.events.updateOne(new Document("_id", legacy.get("_id")),
                    new Document("$set", new Document("ts", 0L))).getModifiedCount()).isOne();
            String ring = SrsRingbuffer.ringName(chain, A);
            var bounds = fixture.cache.getCollection("srs_log_bounds");
            var ringKey = new Document("_id", "srs-log-bounds:" + ring);
            Await.until("retention maintenance to trim the zero-time marker despite the lagging ACK", WAIT,
                    () -> fixture.marks(chain, A, 3).isEmpty()
                            && bounds.find(ringKey).first().getLong("trimmedThrough") == expired,
                    () -> String.valueOf(bounds.find(ringKey).first()));
            assertThat(fixture.marks(chain, A, 4)).singleElement()
                    .satisfies(next -> assertThat(SrsLogJobRecoveryIT.logSequence(next)).isEqualTo(expired + 1));
            assertThat(fixture.sequence(chain, A)).isEqualTo(heldAck);

            control.lifecycle(copy, LifecycleVerb.RESUME);
            String code = CaptureError.SRS_RESUME_WINDOW_EXPIRED.code();
            Await.until("the original consumer to report expiry at the same ACK", WAIT,
                    () -> control.failureCode(copy).filter(code::equals).isPresent() && control.logs(copy).contains(code),
                    () -> control.failure(copy) + " " + control.logs(copy));
            assertThat(fixture.sequence(chain, A)).isEqualTo(heldAck);
            assertThat(fixture.target.getCollection(A).countDocuments(
                    new Document("oid", new Document("$in", java.util.List.of(3, 4))))).isZero();
        }
    }

    @Test
    void anAliasedSourceKeepsTimeRetentionWhileItsCopyRunsAndPauses() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new SrsLogJobRecoveryIT.Fixture()) {
            String chain;
            long heldAck;
            String copy = pipeline(A);
            var memberKey = new Document("pipelineId", copy).append("sourceId", "review_input");
            var memberships = fixture.cache.getCollection("srs_consumers");
            Document originalSource;
            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = fixture.configureWithSourceAlias(process, A, "review_input");
                chain = fixture.warm(control);
                var runningMarker = fixture.marks(chain, A, 2).getFirst();
                ageEvent(fixture, runningMarker, 8);
                Await.until("an acknowledged event of the aliased Copy to expire", WAIT,
                        () -> fixture.marks(chain, A, 2).isEmpty(),
                        () -> fixture.documents.chain(chain).toJson());

                control.lifecycle(copy, LifecycleVerb.PAUSE);
                Await.until("the aliased Copy to pause", WAIT,
                        () -> control.state(copy).filter(PipelineState.PAUSED::equals).isPresent(),
                        () -> control.state(copy).toString());
                heldAck = fixture.sequence(chain, A);
                var member = memberships.find(memberKey).first();
                assertThat(member).containsEntry("formatVersion", 2);
                originalSource = member.get("savedSource", Document.class);
                assertThat(originalSource).containsEntry("id", SOURCE);
                String path = copy + ".tap.yml";
                var renamed = control.sourceResponse("POST", "/api/artifacts:apply",
                        Map.of("resolveStored", true, "drafts", List.of(Map.of("source", path,
                                "content", fixture.workspace.get(path).replace("as: review_input", "as: review_input2")))), null);
                assertThat(renamed.statusCode()).as(renamed.body()).isEqualTo(200);
                ok(logs(control, fixture, SOURCE, true, "3d"));
                assertThat(control.state(copy)).contains(PipelineState.PAUSED);
                assertThat(fixture.sequence(chain, A)).isEqualTo(heldAck);
            }
            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = new ControlPlane(process.baseUrl());
                fixture.storage.loginAndAwaitBusiness(control);
                assertThat(control.state(copy)).contains(PipelineState.PAUSED);
                assertThat(memberships.find(memberKey).first().get("savedSource")).isEqualTo(originalSource);
                assertThat(fixture.sequence(chain, A)).isEqualTo(heldAck);
                Await.until("the edited Source's 3-day retention to take effect after restart", WAIT,
                        () -> effectiveDays(fixture, chain, A) == 3,
                        () -> fixture.documents.chain(chain).toJson());
                fixture.writeMixedBatch(3, 2);
                var unreadMarker = Await.answered("the paused Copy's unread marker to be durable", WAIT, () ->
                        fixture.marks(chain, A, 3).stream().findFirst());
                ageEvent(fixture, unreadMarker, 4);
                long expired = SrsLogJobRecoveryIT.logSequence(unreadMarker);
                var checkpoints = fixture.cache.getCollection("srs_batch_checkpoints");
                var checkpoint = Await.answered("the capture's batch checkpoint to be indexed", WAIT,
                        () -> java.util.Optional.ofNullable(checkpoints.find(new Document("chain", chain)).first()));
                var checkpointKey = new Document("_id", checkpoint.get("_id"));
                assertThat(checkpoints.updateOne(checkpointKey, new Document("$set", new Document("committedAt",
                        java.util.Date.from(Instant.now().minus(Duration.ofDays(4)))))).getModifiedCount()).isOne();
                var bounds = fixture.cache.getCollection("srs_log_bounds");
                var ringKey = new Document("_id", "srs-log-bounds:" + SrsRingbuffer.ringName(chain, A));
                Await.until("the aliased consumer's unread event to expire", WAIT, () ->
                        fixture.marks(chain, A, 3).isEmpty() && bounds.find(ringKey).first().getLong("trimmedThrough") >= expired
                                && checkpoints.find(checkpointKey).first() == null,
                        () -> String.valueOf(bounds.find(ringKey).first()));
                assertThat(fixture.sequence(chain, A)).isEqualTo(heldAck);
            }
        }
    }

    private static void ageEvent(SrsLogJobRecoveryIT.Fixture fixture, org.bson.Document event, int days) {
        assertThat(fixture.events.updateOne(new org.bson.Document("_id", event.get("_id")),
                new org.bson.Document("$set", new org.bson.Document("ts",
                        Instant.now().minus(Duration.ofDays(days)).toEpochMilli()))).getModifiedCount()).isOne();
    }

    private static int effectiveDays(SrsLogJobRecoveryIT.Fixture fixture, String chain, String table) {
        var policy = fixture.documents.chain(chain).get("retentionPolicy", org.bson.Document.class);
        if (policy == null) return -1;
        return policy.getList("tables", org.bson.Document.class).stream()
                .filter(row -> table.equals(row.getString("table"))).findFirst()
                .map(row -> row.getInteger("days")).orElse(-1);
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
        return logs(control, fixture, SOURCE, enabled, null);
    }

    private static HttpResponse<String> logs(ControlPlane control, SrsLogJobRecoveryIT.Fixture fixture, String source,
            boolean enabled, String retention) {
        var path = "/api/sources/" + source;
        var current = control.sourceResponse("GET", path, null, null);
        ok(current);
        var srs = retention == null ? Map.of("enabled", enabled) : Map.of("enabled", enabled, "retention", retention);
        return control.sourceResponse("PUT", path, Map.of("id", source, "connector", "mongodb", "mode", "cdc",
                "config", Map.of("uri", fixture.inputUri, "database", fixture.source.getName(), "isUri", true),
                "tables", TABLES.stream().map(table -> Map.of("type", "literal", "name", table)).toList(),
                "srs", srs), current.headers().firstValue("ETag").orElseThrow());
    }

    private static boolean isOk(HttpResponse<?> response) { return response.statusCode() == 200; }
    private static void ok(HttpResponse<String> response) { assertThat(response.statusCode()).as(response.body()).isEqualTo(200); }
}
