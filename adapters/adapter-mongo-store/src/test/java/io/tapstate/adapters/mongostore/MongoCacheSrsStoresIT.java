package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import static org.assertj.core.api.Assertions.*;

/** Native preparation and actual SRS facets share the cache owner, never the configuration client. */
@RequiresDocker
class MongoCacheSrsStoresIT {

    @Test void confirmedTrimWaitsForThePublishedWindowAndItsOriginalModelHead() {
        withFixture(f -> {
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            var chains = stores.chains();
            chains.requestTables(CHAIN, Set.of("orders"), f.capture);
            chains.openEpoch(CHAIN, 0, f.capture).orElseThrow();
            stores.models().publish(f.model(), f.capture);
            assertThat(chains.publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            var log = stores.log();
            var event = new SrsLogRecord("event", Op.INSERT, Instant.now().minus(Duration.ofDays(10)).toEpochMilli(),
                    null, Map.of("id", 1), 0, f.capture, 1);
            log.store(RING, 0, event);
            assertThat(chains.retentionPolicy(CHAIN)).isEmpty();
            log.trim(RING, 0, f.capture);
            assertThat(log.bounds(RING).trimmedThrough()).isEqualTo(-1);
            assertThat(log.load(RING, 0)).contains(event);
            var policy = chains.setRetentionPolicy(CHAIN, 0, Map.of("orders", 30), false, f.capture).orElseThrow();
            log.trim(RING, 0, f.capture);
            assertThat(log.load(RING, 0)).contains(event);
            chains.setRetentionPolicy(CHAIN, policy.revision(), Map.of("orders", 7), false, f.capture).orElseThrow();
            var roots = SystemCollections.SRS_CHAINS.on(f.database);
            var key = new Document("_id", CHAIN);
            var heads = roots.find(key).first().get("modelContextHeads");
            roots.updateOne(key, new Document("$set", new Document("modelContextHeads", List.of())));
            assertThatThrownBy(() -> log.trim(RING, 0, f.capture)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.SRS_EVENT_MODEL_UNAVAILABLE));
            roots.updateOne(key, new Document("$set", new Document("modelContextHeads", heads)));
            assertThat(log.bounds(RING).trimmedThrough()).isEqualTo(-1);
            assertThat(log.load(RING, 0)).contains(event);
            log.trim(RING, 0, f.capture);
            assertThat(log.bounds(RING).trimmedThrough()).isZero();
            assertThat(log.load(RING, 0)).isEmpty();
        });
    }

    @Test void expirationCrossesMultiplePagesButStopsAtTheFirstRetainedRow() {
        withFixture(f -> {
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            stores.chains().openEpoch(CHAIN, 0, f.capture).orElseThrow();
            stores.models().publish(f.model(), f.capture);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            var policy = stores.chains().setRetentionPolicy(CHAIN, 0, Map.of("orders", 1), false, f.capture).orElseThrow();
            var now = Instant.now();
            var old = new SrsLogRecord("old", Op.INSERT, 1, null, Map.of("id", 1), 0, f.capture, 1);
            var rows = new ArrayList<>(Collections.nCopies(1030, old));
            rows.set(1025, new SrsLogRecord("new", Op.INSERT, now.toEpochMilli(), null, Map.of("id", 2), 0, f.capture, 1));
            stores.log().storeAll(RING, 0, rows);
            ((MongoSrsLogStore) stores.log()).trimExpiredTurn(CHAIN, RING, "orders", policy.revision(), now, f.capture, () -> 0L);
            assertThat(stores.log().bounds(RING).trimmedThrough()).isEqualTo(1024);
            assertThat(stores.log().load(RING, 1025)).isPresent();
            assertThat(stores.log().load(RING, 1026)).isPresent();
        });
    }

    @Test void expiryYieldsAtTheTimeAndPageLimitsAndProtectsTheDefaultWindow() {
        withFixture(f -> {
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            stores.chains().openEpoch(CHAIN, 0, f.capture).orElseThrow();
            stores.models().publish(f.model(), f.capture);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            var log = (MongoSrsLogStore) stores.log();
            var now = Instant.now();
            var event = new SrsLogRecord("event", Op.INSERT, now.minus(Duration.ofDays(2)).toEpochMilli(),
                    null, Map.of("id", 1), 0, f.capture, 1);
            log.storeAll(RING, 0, Collections.nCopies(2561, event));
            var original = stores.chains().setRetentionPolicy(CHAIN, 0, Map.of("orders", 7), false, f.capture).orElseThrow();
            log.trim(RING, 2560, f.capture);
            assertThat(log.bounds(RING).trimmedThrough()).isEqualTo(-1);
            var policy = stores.chains().setRetentionPolicy(CHAIN, original.revision(), Map.of("orders", 1), false, f.capture).orElseThrow();
            var clock = new java.util.concurrent.atomic.AtomicLong();
            log.trimExpiredTurn(CHAIN, RING, "orders", policy.revision(), now, f.capture,
                    () -> clock.getAndAdd(Duration.ofMillis(100).toNanos()));
            assertThat(log.bounds(RING).trimmedThrough()).isEqualTo(511);
            assertThat(log.load(RING, 512)).contains(event);
            log.trimExpiredTurn(CHAIN, RING, "orders", policy.revision(), now, f.capture, () -> 0L);
            assertThat(log.bounds(RING).trimmedThrough()).isEqualTo(2559);
            assertThat(log.load(RING, 2559)).isEmpty();
            assertThat(log.load(RING, 2560)).contains(event);
        });
    }

    @Test void expiryCrossesOneLargeCommittedGapButLeavesTheFirstFreshRow() {
        withFixture(f -> {
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            var chains = stores.chains();
            chains.requestTables(CHAIN, Set.of("orders"), f.capture);
            chains.openEpoch(CHAIN, 0, f.capture).orElseThrow();
            var model = f.model();
            stores.models().publish(model, f.capture);
            assertThat(chains.publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            var policy = chains.setRetentionPolicy(CHAIN, 0, Map.of("orders", 1), false, f.capture).orElseThrow();
            var now = Instant.now();
            var log = stores.log();
            log.store(RING, 0, new SrsLogRecord("first", Op.INSERT, 42, null, Map.of("id", 1), 0, f.capture, 1));
            log.store(RING, 100001, new SrsLogRecord("next", Op.INSERT, now.toEpochMilli(),
                    null, Map.of("id", 2), 0, f.capture, 1));
            var position = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "next"),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), 100001)));
            assertThat(chains.checkpoint(CHAIN, 0, position, f.capture)).isPresent();
            log.trimExpired(CHAIN, RING, "orders", policy.revision(), now, f.capture);
            assertThat(log.bounds(RING).trimmedThrough()).isEqualTo(100000);
            log.trimExpired(CHAIN, RING, "orders", policy.revision(), now, f.capture);
            var notice = log.dueGapNotices(2);
            assertThat(notice).singleElement().satisfies(value -> {
                assertThat(value.table()).isEqualTo("orders");
                assertThat(value.count()).isEqualTo(100000);
                assertThat(value.intervals()).isOne();
                assertThat(value.beforeTime()).isEqualTo(42L);
                assertThat(value.afterTime()).isEqualTo(now.toEpochMilli());
            });
            log.acknowledgeGapNotice(notice.getFirst());
            assertThat(log.dueGapNotices(2)).isEmpty();
            assertThat(log.gaps(RING, null, 10)).singleElement().satisfies(gap -> {
                assertThat(gap.first()).isOne();
                assertThat(gap.last()).isEqualTo(100000);
            });
            assertThat(log.load(RING, 100001)).isPresent();
            assertThat(log.bounds(RING).trimmedTimeComplete()).isFalse();
        });
    }

    @Test void sparseExpiryRetainsItsExactPreviousTimeAndBoundsOutstandingNoticesAcrossPages() {
        withFixture(f -> {
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            var chains = stores.chains();
            chains.requestTables(CHAIN, Set.of("orders"), f.capture);
            chains.openEpoch(CHAIN, 0, f.capture).orElseThrow();
            var model = f.model();
            stores.models().publish(model, f.capture);
            assertThat(chains.publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            var policy = chains.setRetentionPolicy(CHAIN, 0, Map.of("orders", 1), false, f.capture).orElseThrow();
            var log = stores.log();
            var old = new SrsLogRecord("old", Op.INSERT, 500, null, Map.of("id", 1), 0, f.capture, 1);
            var rows = new ArrayList<>(Collections.nCopies(512, old));
            rows.set(511, new SrsLogRecord("end", Op.INSERT, 100, null, Map.of("id", 2), 0, f.capture, 1));
            log.storeAll(RING, 0, rows);
            for (long seq : List.of(513L, 516L, 520L, 525L)) log.store(RING, seq, old);
            var position = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "old"),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), 525)));
            assertThat(chains.checkpoint(CHAIN, 0, position, f.capture)).isPresent();
            ((MongoSrsLogStore) log).trimExpiredTurn(CHAIN, RING, "orders", policy.revision(), Instant.now(), f.capture, () -> 0L);
            assertThat(log.bounds(RING).trimmedThrough()).isEqualTo(525);
            var notices = log.dueGapNotices(4);
            assertThat(notices).singleElement().satisfies(n -> {
                assertThat(n.count()).isEqualTo(10);
                assertThat(n.intervals()).isEqualTo(4);
                assertThat(n.largest()).isEqualTo(4);
                assertThat(n.beforeTime()).isEqualTo(100);
            });
            assertThat(log.gaps(RING, null, 2)).extracting(SrsLogStore.Gap::first).containsExactly(521L, 517L);
            assertThat(log.gaps(RING, 517L, 2)).extracting(SrsLogStore.Gap::first).containsExactly(514L, 512L);
            // No later row means no additional gap, regardless of the elapsed time.
            log.trimExpired(CHAIN, RING, "orders", policy.revision(), Instant.now().plus(Duration.ofDays(3)), f.capture);
            assertThat(log.dueGapNotices(4)).isEqualTo(notices);
        });
    }

    @Test void gapHistoryAndTheBoundaryCommitTogetherAndBacklogIsCoalescedAcrossReopen() {
        withFixture(f -> {
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            var chains = stores.chains();
            chains.requestTables(CHAIN, Set.of("orders"), f.capture);
            chains.openEpoch(CHAIN, 0, f.capture).orElseThrow();
            var model = f.model();
            stores.models().publish(model, f.capture);
            assertThat(chains.publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            var log = stores.log();
            var old = new SrsLogRecord("old", Op.INSERT, 123, null, Map.of("id", 1), 0, f.capture, 1);
            for (long seq : List.of(0L, 2L, 5L, 9L)) log.store(RING, seq, old);
            var position = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "old"),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), 9)));
            assertThat(chains.checkpoint(CHAIN, 0, position, f.capture)).isPresent();
            chains.setRetentionPolicy(CHAIN, 0, Map.of("orders", 7), false, f.capture).orElseThrow();
            var history = SystemCollections.SRS_LOG_GAPS.on(f.database);
            // A collision aborts the whole page, including the trim boundary and all deletes.
            var collision = new Document("_id", MongoSrsLogStore.key(RING, 1));
            history.insertOne(collision);
            assertThatThrownBy(() -> log.trim(RING, 2, f.capture)).isInstanceOf(TapstateException.class);
            assertThat(log.bounds(RING).trimmedThrough()).isEqualTo(-1);
            assertThat(log.load(RING, 0)).isPresent();
            assertThat(log.dueGapNotices(3)).isEmpty();
            history.deleteOne(collision);
            log.trim(RING, 2, f.capture);
            var original = log.dueGapNotices(3).getFirst();
            assertThat(original.count()).isOne();
            log.trim(RING, 5, f.capture);
            log.trim(RING, 9, f.capture);
            var reopened = f.domain.runtimeSrs(f.scope, ACTIVE).log();
            assertThat(reopened.dueGapNotices(3)).containsExactly(original);
            assertThat(reopened.gaps(RING, null, 10)).extracting(SrsLogStore.Gap::reason)
                    .containsExactly("ack", "ack", "ack");
            reopened.acknowledgeGapNotice(original);
            reopened.acknowledgeGapNotice(original);
            assertThat(reopened.dueGapNotices(3)).isEmpty();
            var pending = new Document("_id", new Document("notice", RING));
            var summary = history.find(pending).first();
            assertThat(summary.getLong("due")).isGreaterThanOrEqualTo(original.due() + 300000);
            assertThat(summary.get("current", Document.class)).containsEntry("count", 5L).containsEntry("intervals", 2L);
            history.updateOne(pending, new Document("$set", new Document("due", 0L)));
            assertThat(reopened.dueGapNotices(3)).singleElement().satisfies(next -> {
                assertThat(next.first()).isEqualTo(3);
                assertThat(next.last()).isEqualTo(8);
                assertThat(next.largest()).isEqualTo(3);
            });
        });
    }

    @Test void expirationPreservesAMissingSequenceUntilItsTimestampIsKnown() {
        withFixture(f -> {
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            stores.chains().openEpoch(CHAIN, 0, f.capture).orElseThrow();
            stores.models().publish(f.model(), f.capture);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            var policy = stores.chains().setRetentionPolicy(CHAIN, 0, Map.of("orders", 1), false, f.capture).orElseThrow();
            var now = Instant.now();
            var old = new SrsLogRecord("old", Op.INSERT, 1, null, Map.of("id", 1), 0, f.capture, 1);
            var log = stores.log();
            log.store(RING, 0, old);
            log.store(RING, 2, old);
            for (int pass = 0; pass < 2; pass++) {
                log.trimExpired(CHAIN, RING, "orders", policy.revision(), now, f.capture);
                assertThat(log.bounds(RING).trimmedThrough()).isZero();
                assertThat(log.load(RING, 2)).isPresent();
            }
            log.store(RING, 1, new SrsLogRecord("recent", Op.INSERT, now.toEpochMilli(),
                    null, Map.of("id", 2), 0, f.capture, 1));
            log.trimExpired(CHAIN, RING, "orders", policy.revision(), now, f.capture);
            assertThat(log.load(RING, 1)).isPresent();
            assertThat(log.load(RING, 2)).isPresent();
            log.trimExpired(CHAIN, RING, "orders", policy.revision(), now.plus(Duration.ofDays(2)), f.capture);
            assertThat(log.bounds(RING).trimmedThrough()).isEqualTo(2);
            assertThat(log.load(RING, 2)).isEmpty();
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void expirationRechecksPolicyWithoutChasingNewAppends(boolean changePolicy) {
        withFixture(f -> {
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            stores.chains().openEpoch(CHAIN, 0, f.capture).orElseThrow();
            stores.models().publish(f.model(), f.capture);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            var policy = stores.chains().setRetentionPolicy(CHAIN, 0, Map.of("orders", 1), false, f.capture).orElseThrow();
            var now = Instant.now();
            var old = new SrsLogRecord("old", Op.INSERT, now.minus(Duration.ofDays(2)).toEpochMilli(),
                    null, Map.of("id", 1), 0, f.capture, 1);
            stores.log().storeAll(RING, 0, Collections.nCopies(513, old));
            var deleted = new AtomicBoolean();
            var changed = new AtomicBoolean();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> {
                if (command.equals("delete") && collection.equals("srs_events")) deleted.set(true);
                if (!deleted.get() || !command.equals("update") || !collection.equals("workload_claims")
                        || changed.get()) return;
                MongoCommandObservation.COLLECTIONS.remove();
                if (changePolicy) {
                    stores.chains().setRetentionPolicy(CHAIN, policy.revision(), Map.of("orders", 7), false,
                            f.capture).orElseThrow();
                } else {
                    stores.log().store(RING, 513, old);
                }
                changed.set(true);
            });
            try {
                assertThat(((MongoSrsLogStore) stores.log()).trimExpiredTurn(
                        CHAIN, RING, "orders", policy.revision(), now, f.capture, () -> 0L))
                        .isEqualTo(new SrsLogExpiry.Result(true, true));
            } finally {
                MongoCommandObservation.COLLECTIONS.remove();
            }
            assertThat(changed).isTrue();
            assertThat(stores.log().bounds(RING).trimmedThrough()).isEqualTo(changePolicy ? 511 : 512);
            assertThat(stores.log().load(RING, changePolicy ? 512 : 513)).isPresent();
        });
    }

    @Container private static final MongoDBContainer MONGO = mongo();

    private static MongoDBContainer mongo() {
        var mongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
        return Boolean.getBoolean("tapstate.e2e.mongo-tmpfs")
                ? mongo.withTmpFs(Map.of("/data/db", "rw,size=2g", "/data/configdb", "rw,size=16m")) : mongo;
    }
    private static final Runnable ACTIVE = () -> {};
    private static final String CHAIN = "chain", RING = "ring";
    private static final List<SystemCollections> TABLES = List.of(SystemCollections.SRS_CHAINS,SystemCollections.SRS_MODELS,
            SystemCollections.SRS_MODEL_CONTEXTS,SystemCollections.SRS_EVENTS,SystemCollections.SRS_LOG_BOUNDS,
            SystemCollections.SRS_CONSUMERS,SystemCollections.CACHE_SRS_CONSUMER_OFFSETS,SystemCollections.CACHE_WORKLOAD_CLAIMS);

    private enum SharedBoundary { RETAINED, TRIMMED, UNAVAILABLE_INDEX }

    @Test void routeHandoffKeepsBothCheckpointsOnRefusalAndTranslatesTheConfirmedBoundaryInBothDirections() {
        verifyRouteHandoff(SharedBoundary.RETAINED);
    }

    @Test void routeHandoffKeepsTheDirectAckWhenTheSharedBoundaryWasTrimmed() {
        verifyRouteHandoff(SharedBoundary.TRIMMED);
    }

    @Test void routeHandoffKeepsTheDirectAckWhenTheSharedIndexIsUnavailable() {
        verifyRouteHandoff(SharedBoundary.UNAVAILABLE_INDEX);
    }

    private void verifyRouteHandoff(SharedBoundary boundary) {
        withFixture(f -> {
            var prepared = f.pipeline();
            var claims = f.domain.workloadClaims(f.scope);
            CaptureHistoryFixture.expired(f.database, f.scope, "private-capture", "private-channel",
                    f.node.owner(), 1, Duration.ofMinutes(2));
            var privateClaim = claims.acquire(new WorkloadClaimKey(f.scope.clusterId(), WorkloadClaimType.CAPTURE, "private-capture"),
                    f.node.owner(), 1, Duration.ofMinutes(2)).claim();
            var privateFence = WorkloadClaimFence.from(privateClaim);
            var captureAuthority = f.domain.capturePreparations(f.scope, ACTIVE);
            var channel = new DirectChannelContext(prepared.scope, "private-channel", "source", "private-capture");
            var tables = Set.of("orders");
            var direct = new DirectChannelPreparation(channel, tables, io.tapstate.core.model.ReadMode.CDC_ONLY, "mc-" + "a".repeat(64));
            var directInputs = new PipelinePreparationInputs("a".repeat(64), Map.of("source", "b".repeat(64)),
                    Map.of("source", tables), List.of(direct));
            var sharedInputs = new PipelinePreparationInputs("c".repeat(64), directInputs.sourceHashes(),
                    directInputs.selectedTables(), List.of());
            var pipelineKey = new Document("_id", MongoWorkloadClaimStore.id(prepared.fence.key()));
            var workload = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database);
            workload.updateOne(pipelineKey, new Document("$set", new Document("pipelineSources",
                    MongoPipelineSourcePreparations.encode(directInputs))));
            var offsets = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(f.database);
            offsets.insertOne(MongoDirectChannelRecords.progress(MongoDirectChannelRecords.initial(channel, tables)));
            var privateStore = f.domain.directChannels(f.scope, ACTIVE);
            assertThat(privateStore.beginCapture(channel, 0, 0, privateFence, prepared.fence)).hasValue(1);
            assertThat(privateStore.confirmAnchor(channel, 1, "before", privateFence, prepared.fence)).isTrue();
            assertThat(privateStore.beginWriterRun(channel, 1, "writers", Map.of("orders", List.of("writer")), prepared.fence)).isTrue();
            var token = new ChainPosition(new SourceOrder(1, 0), "equivalent");
            assertThat(privateStore.recordBatch(new DirectBatch(channel, 1, 1, token, Map.of("orders", 0L)),
                    0, privateFence, prepared.fence)).isTrue();
            assertThat(privateStore.advanceWriter(channel, 1, "writers", "orders", "writer",
                    new WriterProgress(token.order(), null), prepared.fence)).isTrue();
            assertThat(privateStore.load(channel).cursor().sinkAcked()).isEqualTo(token);

            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            stores.chains().requestTables(CHAIN, tables, f.capture);
            assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
            var model = f.model();
            stores.models().publish(model, f.capture);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, tables, f.capture)).isTrue();
            stores.log().store(RING, 0, new SrsLogRecord(token.token(), Op.INSERT, 1,
                    null, Map.of("id", 1), 0, f.capture, 1));
            var checkpoint = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), token.token()),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), 0)));
            var sourceCheckpoint = stores.chains().checkpoint(CHAIN, 0, checkpoint, f.capture).orElseThrow();
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database).updateOne(new Document("_id", "pipeline"),
                    new Document("$set", new Document("stateJson", "PAUSED")));
            var execution = WorkloadClaimFence.from(claims.advanceExecution(claims.read(prepared.fence.key()).orElseThrow().claim(),
                    1, Set.of(f.node.owner().nodeId())).orElseThrow());
            var sharedCapture = captureAuthority.load(MongoCaptureCachePreparations.requirePreparation(
                    workload.find(new Document("_id", MongoWorkloadClaimStore.id(f.capture.key()))).first(), f.capture.key(), f.scope));
            var before = f.snapshot();
            assertThatThrownBy(() -> captureAuthority.commitRoutes(prepared.scope, sharedInputs, execution,
                    Map.of("source", sharedCapture), false)).isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.DIRECT_TO_SRS_UNPROVEN));
            assertThat(f.snapshot()).isEqualTo(before);

            stores.batchCheckpoints().index(CHAIN, f.capture, List.of(checkpoint), checkpoint, sourceCheckpoint.checkpointAt());
            if (boundary == SharedBoundary.UNAVAILABLE_INDEX) {
                SystemCollections.SRS_BATCH_CHECKPOINTS.on(f.database).dropIndex(MongoSrsBatchCheckpointStore.TOKEN_INDEX);
                var withoutIndex = f.snapshot();
                assertThatThrownBy(() -> captureAuthority.commitRoutes(prepared.scope, sharedInputs, execution,
                        Map.of("source", sharedCapture), false)).isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(IoError.DIRECT_TO_SRS_UNPROVEN);
                            assertThat(failure.args()).containsEntry("reason", "shared checkpoint index unavailable");
                        });
                assertThat(f.snapshot()).isEqualTo(withoutIndex);
                assertThat(privateStore.load(channel).cursor().sinkAcked()).isEqualTo(token);
                return;
            }
            if (boundary == SharedBoundary.TRIMMED) {
                stores.chains().setRetentionPolicy(CHAIN, 0, Map.of("orders", 7), false, f.capture).orElseThrow();
                var later = new ChainPosition(new SourceOrder(1, 2), "later");
                stores.log().store(RING, 1, new SrsLogRecord(later.token(), Op.INSERT, 2,
                        null, Map.of("id", 2), 0, f.capture, 1));
                var advanced = new SrsCaptureCheckpoint(later, Map.of("orders", new SrsTableCheckpoint(model.key(), 1)));
                assertThat(stores.chains().checkpoint(CHAIN, sourceCheckpoint.checkpointRevision(), advanced, f.capture)).isPresent();
                stores.log().trim(RING, 1, f.capture);
                assertThat(stores.log().bounds(RING).trimmedThrough()).isEqualTo(1);
                assertThat(stores.batchCheckpoints().exact(CHAIN, sharedCapture.preparation().captureId(), token.token(), tables))
                        .contains(Map.of("orders", 0L));
                var afterTrim = f.snapshot();
                assertThatThrownBy(() -> captureAuthority.commitRoutes(prepared.scope, sharedInputs, execution,
                        Map.of("source", sharedCapture), false)).isInstanceOfSatisfying(TapstateException.class, failure ->
                                assertThat(failure.code()).isEqualTo(IoError.DIRECT_TO_SRS_WINDOW_EXPIRED));
                assertThat(f.snapshot()).isEqualTo(afterTrim);
                assertThat(privateStore.load(channel).cursor().sinkAcked()).isEqualTo(token);
                return;
            }
            captureAuthority.commitRoutes(prepared.scope, sharedInputs, execution, Map.of("source", sharedCapture), false);
            var context = new SrsConsumerContext(f.consumer(), prepared.scope.stateGeneration());
            assertThat(stores.consumers().progress(context).orElseThrow().ringDoneThrough()).isEqualTo(Map.of("orders", 0L));
            assertThat(MongoPipelineSourcePreparations.retained(workload.find(pipelineKey).first(), prepared.scope).directChannels()).isEmpty();
            f.domain.pipelinePreparations(f.scope, ACTIVE).verifySources(prepared.scope, sharedInputs);
            captureAuthority.commitRoutes(prepared.scope, sharedInputs, execution, Map.of("source", sharedCapture), false);

            var next = WorkloadClaimFence.from(claims.advanceExecution(claims.read(execution.key()).orElseThrow().claim(),
                    1, Set.of(f.node.owner().nodeId())).orElseThrow());
            var directCapture = captureAuthority.load(MongoCaptureCachePreparations.requirePreparation(
                    workload.find(new Document("_id", MongoWorkloadClaimStore.id(privateFence.key()))).first(), privateFence.key(), f.scope));
            var captures = Map.of("source", directCapture);
            var paused = f.snapshot();
            var starts = captureAuthority.directRouteStarts(prepared.scope, directInputs, next, captures, false);
            assertThat(starts).containsOnlyKeys("source");
            assertThat(starts.get("source").resumeToken()).isEqualTo(token.token());
            assertThat(f.snapshot()).isEqualTo(paused);
            assertThatThrownBy(() -> captureAuthority.commitRoutes(prepared.scope, directInputs, next, captures, false))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.SRS_TO_DIRECT_UNPROVEN));
            assertThat(f.snapshot()).isEqualTo(paused);
            captureAuthority.commitRoutes(prepared.scope, directInputs, next, captures, false, starts);
            assertThat(privateStore.load(channel)).isEqualTo(starts.get("source"));
            assertThat(privateStore.load(channel).resumeToken()).isEqualTo(token.token());
            assertThat(privateStore.load(channel).current().pipelineFence()).isEqualTo(next);
            assertThat(stores.consumers().progress(context).orElseThrow().ringDoneThrough()).isEqualTo(Map.of("orders", 0L));
        });
    }

    @Test void replicaMappingAndPendingWriteSurviveReopeningTheStore() {
        withFixture(f -> {
            f.domain.prepareSrsReplicaControls(f.scope, ACTIVE);
            var first = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var id = new SrsReplicaId(f.scope, "first-source", CHAIN, "sales", "", "orders");
            var other = new SrsReplicaId(f.scope, "second-source", CHAIN, "sales", "", "orders");
            var anchor = new SrsTableCheckpoint(new SrsModelKey(CHAIN, "orders", f.scope.cacheIncarnation(), 1, 0), -1);
            assertThat(f.domain.hasSrsReplicaControl(f.scope, CHAIN, ACTIVE)).isFalse();
            var unrelated = first.reserveFirst(other, 1);
            assertThat(f.domain.hasSrsReplicaControl(f.scope, CHAIN, ACTIVE)).isTrue();
            assertThat(f.domain.hasSrsReplicaControl(f.scope, "other-capture", ACTIVE)).isFalse();
            var reserved = first.reserveFirst(id, 1);
            assertThat(unrelated.collection()).isNotEqualTo(reserved.collection());

            var running = reserved.startBuild("original-job", 1, anchor);
            assertThat(first.replace(reserved, running)).isTrue();
            var write = new SrsReplicaControl.Write("snapshot-batch", -1);
            var pending = running.beginWrite("original-job", write);
            assertThat(first.replace(running, pending)).isTrue();

            var reopened = f.domain.srsReplicaControls(f.scope, ACTIVE);
            assertThat(reopened.load(id)).contains(pending);
            assertThat(reopened.reserveFirst(id, 1)).isEqualTo(pending);
            assertThat(reopened.replace(running, running.release("original-job"))).isFalse();
            assertThat(reopened.replace(running, pending)).isTrue();
            assertThat(reopened.load(other)).contains(unrelated);
            assertThat(f.database.listCollectionNames()).doesNotContain(reserved.collection(), unrelated.collection());
        });
    }

    @Test void replicaJobPlacementUpgradesOnlyAfterDrainingTheOriginalWriter() {
        withFixture(f -> {
            var store = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var id = new SrsReplicaId(f.scope, "source", CHAIN, "sales", "", "orders");
            var anchor = new SrsTableCheckpoint(new SrsModelKey(CHAIN, "orders", f.scope.cacheIncarnation(), 1, 0), -1);
            var reserved = store.reserveFirst(id, 1);
            var running = reserved.startBuild("legacy-writer", 1, anchor).finishScan("legacy-writer", anchor)
                    .publishReady("legacy-writer");
            var building = reserved.startBuild("legacy-writer", 1, anchor);
            var catching = building.finishScan("legacy-writer", anchor);
            assertThat(store.replace(reserved, building)).isTrue();
            assertThat(store.replace(building, catching)).isTrue();
            assertThat(store.replace(catching, running)).isTrue();

            var placement = new SrsReplicaControl.Placement("a".repeat(64), "a".repeat(64));
            assertThatThrownBy(() -> running.place(placement)).isInstanceOf(IllegalStateException.class);
            var drained = running.release("legacy-writer");
            assertThat(store.replace(running, drained)).isTrue();
            assertThat(f.domain.hasSrsReplicaControl(f.scope, CHAIN, ACTIVE)).isTrue();
            var upgraded = drained.place(placement);
            var sibling = store.reserveFirst(new SrsReplicaId(f.scope, "source", CHAIN, "sales", "", "items"), 1);
            var siblingPlacement = sibling.place(placement);
            var cohort = new LinkedHashMap<SrsReplicaControl, SrsReplicaControl>();
            cohort.put(sibling, siblingPlacement);
            cohort.put(reserved, reserved.place(placement));
            assertThat(store.placeDrained(cohort)).isFalse();
            assertThat(store.load(sibling.id())).contains(sibling);
            cohort.put(drained, upgraded);
            cohort.remove(reserved);
            assertThat(store.placeDrained(cohort)).isTrue();
            assertThat(store.load(sibling.id())).contains(siblingPlacement);
            assertThat(store.placeDrained(Map.of(drained, upgraded))).isTrue();
            assertThat(f.domain.srsReplicaControls(f.scope, ACTIVE).load(id)).contains(upgraded);
            assertThat(upgraded.collection()).isEqualTo(drained.collection());
            assertThat(upgraded.generation()).isEqualTo(drained.generation());
            assertThat(upgraded.acknowledgedThrough()).isEqualTo(drained.acknowledgedThrough());
            var raw = SystemCollections.SRS_REPLICA_CONTROL.on(f.database).find(new Document("_id.sourceId", "source")).first();
            assertThat(raw).containsEntry("formatVersion", 2).containsEntry("homeJob", placement.homeJob())
                    .containsEntry("activeJob", placement.activeJob());
            assertThat(store.replace(running, drained)).isFalse();

            verifyRebuildHandoff(f, store, id, upgraded, placement);
        });
    }

    private static void verifyRebuildHandoff(Fixture f, SrsReplicaControlStore store,
            SrsReplicaId id, SrsReplicaControl upgraded, SrsReplicaControl.Placement placement) {
        var rebuilding = upgraded.place(new SrsReplicaControl.Placement(placement.homeJob(), "b".repeat(64)));
        assertThat(store.replace(upgraded, rebuilding)).isTrue();
        var replacementWriter = rebuilding.resume("temporary-writer", rebuilding.keyVersion());
        assertThat(store.replace(rebuilding, replacementWriter)).isTrue();
        var grant = replacementWriter.transfer("temporary-writer", "handoff:after-commit", replacementWriter.acknowledgedThrough());
        assertThat(store.replace(replacementWriter, grant)).isTrue();
        assertThat(store.replace(replacementWriter, grant)).isTrue();
        var reopened = f.domain.srsReplicaControls(f.scope, ACTIVE);
        var work = reopened.load(id).orElseThrow();
        assertThat(work.handoffPending()).isTrue();
        var accepted = work.acceptHandoff("original-job-writer");
        assertThat(reopened.replace(work, accepted)).isTrue();
        assertThat(store.replace(grant, grant.release(grant.writer()))).isFalse();
        assertThat(store.load(id)).contains(accepted);
        assertThat(accepted.nextSequence()).isEqualTo(replacementWriter.acknowledgedThrough() + 1);
        assertThat(accepted.collection()).isEqualTo(upgraded.collection());
        assertThat(accepted.placement()).isEqualTo(placement);
        assertThat(reopened.replace(replacementWriter, grant)).isFalse();
    }

    @Test void cacheRetirementCannotCommitBetweenReplicaAdmissionAndWriteIntent() {
        withFixture(f -> {
            var store = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var id = new SrsReplicaId(f.scope, "source", CHAIN, "sales", "", "orders");
            var anchor = new SrsTableCheckpoint(new SrsModelKey(CHAIN, "orders", f.scope.cacheIncarnation(), 1, 0), -1);
            var reserved = store.reserveFirst(id, 1);
            var running = reserved.startBuild("job", 1, anchor);
            assertThat(store.replace(reserved, running)).isTrue();
            var pending = running.beginWrite("job", new SrsReplicaControl.Write("write", -1));
            var attempted = new AtomicBoolean();
            var retiredBeforeIntent = new AtomicBoolean();
            var timed = f.database.withTimeout(1, java.util.concurrent.TimeUnit.SECONDS);
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> {
                if (!"find".equals(command) || !"srs_replica_control".equals(collection)
                        || !attempted.compareAndSet(false, true)) return;
                try {
                    retiredBeforeIntent.set(SystemCollections.CACHE_IDENTITY.on(timed)
                            .updateOne(new Document("_id", "cluster"),
                                    new Document("$set", new Document("businessPhase", "RETIRED")))
                            .getModifiedCount() == 1);
                } catch (com.mongodb.MongoOperationTimeoutException writesCompete) {
                    // Retirement must wait while the replica holds CACHE admission in this transaction.
                }
            });
            try {
                assertThat(store.replace(running, pending)).isTrue();
            } finally {
                MongoCommandObservation.COLLECTIONS.remove();
            }
            assertThat(attempted).isTrue();
            assertThat(retiredBeforeIntent).as("retirement cannot overtake a replica admission transaction").isFalse();
        });
    }

    @Test void rejectedPeerDoesNotConsumeTheFirstJoinAdmission() throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        withFixture("joint-admission", f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var anchors = Map.of("orders", "chain/1/10");
            var leader = f.domain.joinResults(pipeline.scope(), pipeline.fence(), "join", "orders",
                    new JoinTargetAllocation(issuer.getPublic(), "orders"), ACTIVE);
            var peer = f.domain.joinResults(pipeline.scope(), pipeline.fence(), "join", "copy",
                    new JoinTargetAllocation(issuer.getPublic(), "copy"), ACTIVE);
            long expiry = Instant.now().plusSeconds(120).getEpochSecond();
            var request = leader.prepare("orders", "grant", expiry);
            peer.prepare("copy", "grant", expiry);
            JoinTargetAllocation.Receipt receipt;
            try {
                var signer = java.security.Signature.getInstance("Ed25519");
                signer.initSign(issuer.getPrivate());
                signer.update(request);
                receipt = new JoinTargetAllocation.Receipt("grant", expiry, signer.sign());
            } catch (java.security.GeneralSecurityException failure) {
                throw new AssertionError(failure);
            }
            var primaryChallenge = leader.challenge();
            var peerChallenge = peer.challenge();
            code(() -> leader.admitTogether(List.of(
                    new MongoJoinResultStore.Admission(leader, primaryChallenge, receipt, "orders", anchors),
                    new MongoJoinResultStore.Admission(peer, peerChallenge, receipt, "copy", anchors))),
                    IoError.JOIN_TARGET_UNPROVEN);
            assertThat(leader.challenge()).isEqualTo(primaryChallenge);
            assertThat(leader.pendingRequest().orElseThrow()).isEqualTo(request);
            assertThat(peer.challenge()).isEqualTo(peerChallenge);
        });
    }

    @Test void bothJoinDestinationsKeepTheSameInputUntilTheLastTargetConfirms() throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var acquire = joinDestinations(f, pipeline, issuer);
            var leader = acquire.apply("orders");
            var other = acquire.apply("copy");
            leader.coordinate(List.of(other));
            long scan = leader.startScan().scan();
            var row = new byte[]{1};
            leader.beginFact("41", row);
            var change = new MongoJoinResultStore.Change("41", "shared", row, 1, true);
            var first = leader.dispatch(change);
            leader.committed(first.operation());
            leader.settle(first.operation());
            var pending = other.dispatch(change);
            code(() -> leader.confirmPrivate("41", true), IoError.JOIN_TARGET_UNPROVEN);
            assertThat(leader.checkpoint().prefix()).isZero();
            assertThat(other.checkpoint()).isEqualTo(leader.checkpoint());
            var resumed = acquire.apply("orders");
            var copy = acquire.apply("copy");
            resumed.coordinate(List.of(copy));
            assertThat(copy.pending().orElseThrow().operation()).isEqualTo(pending.operation());
            assertThat(resumed.recoveryInput("41")).containsExactly(row);
            code(() -> resumed.recoveryInput("another-fact"), IoError.DOCUMENT_UNREADABLE);
            copy.committed(pending.operation());
            copy.settle(pending.operation());
            resumed.confirmPrivate("41", true);
            assertThat(resumed.nextCoveredFact(null)).contains("41");
            assertThat(resumed.nextCoveredFact("41")).isEmpty();
            resumed.finishScan(scan);
            assertThat(copy.checkpoint()).isEqualTo(resumed.checkpoint());
            var event = new MongoJoinResultStore.Event("orders", 1, 11);
            code(() -> leader.beginEvent(event, 10, false), IoError.JOIN_TARGET_UNPROVEN);
            var before = checkpointFence(f);
            assertThat(resumed.beginEvent(new MongoJoinResultStore.Event("orders", 1, 10), 10, false)).isFalse();
            assertThat(checkpointFence(f)).as("settled skip takes original fence").isEqualTo(before + 1);
            before = checkpointFence(f);
            assertThat(resumed.beginEvent(event, 10, false)).isTrue();
            assertThat(copy.openEvent()).isEmpty();
            assertThat(resumed.openEvent()).isEmpty();
            assertThat(checkpointFence(f)).as("order probe before install").isEqualTo(before);
            assertThat(resumed.beginEvent(event, 10)).isTrue();
            assertThat(checkpointFence(f)).isEqualTo(before + 1);
            assertThat(resumed.beginEvent(event, 10, false)).isTrue();
            assertThat(checkpointFence(f)).isEqualTo(before + 1);
            code(() -> resumed.beginEvent(new MongoJoinResultStore.Event("orders", 1, 12), 10, false),
                    IoError.JOIN_TARGET_UNPROVEN);
            resumed.beginFact("42", row);
            var conflict = new MongoJoinResultStore.Change("42", "shared", row, 1, true);
            code(() -> copy.dispatch(conflict), IoError.JOIN_RESULT_KEY_CONFLICT);
            assertThat(copy.pending()).isEmpty();
            code(() -> resumed.finishEvent(event), IoError.JOIN_TARGET_UNPROVEN);
            assertThat(copy.openEvent()).contains(event);
            assertThat(resumed.openEvent()).contains(event);
            assertThat(copy.checkpoint().prefix()).isOne();
        });
    }

    private static java.util.function.Function<String, MongoJoinResultStore> joinDestinations(
            Fixture f, PreparedPipeline pipeline, java.security.KeyPair issuer) {
        return destination -> {
            var authority = new JoinTargetAllocation(issuer.getPublic(), destination);
            var store = f.domain.joinResults(pipeline.scope(), pipeline.fence(), "join", destination, authority, ACTIVE);
            try {
                var signer = java.security.Signature.getInstance("Ed25519");
                signer.initSign(issuer.getPrivate());
                long until = Instant.now().plusSeconds(120).getEpochSecond();
                signer.update(store.prepare(destination, "grant", until));
                store.admit(store.challenge(), new JoinTargetAllocation.Receipt("grant", until, signer.sign()),
                        destination, Map.of("orders", "chain/1/10"));
            } catch (java.security.GeneralSecurityException failed) { throw new AssertionError(failed); }
            return store;
        };
    }

    @Test void onlyAnUnissuedFirstFactCanDiscardItsOwnPageAcrossTargets() throws Exception {
        verifyFirstAttempt("fresh");
    }

    @Test void aPendingEffectBlocksDiscard() throws Exception {
        verifyFirstAttempt("pending");
    }

    @Test void aSettledEffectBlocksDiscard() throws Exception {
        verifyFirstAttempt("settled");
    }

    @Test void aRestartCannotDiscardAnOpenPage() throws Exception {
        verifyFirstAttempt("restart");
    }

    @Test void aNewWriterCannotDiscardAnOpenPage() throws Exception {
        verifyFirstAttempt("takeover");
    }

    @Test void aReopenedEventBlocksDiscard() throws Exception {
        verifyFirstAttempt("reopened");
    }

    @Test void anEarlierFactBlocksDiscard() throws Exception {
        verifyFirstAttempt("previous");
    }

    @Test void aMissingFactImageBlocksDiscard() throws Exception {
        verifyFirstAttempt("missing");
    }

    private void verifyFirstAttempt(String scenario) throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var acquire = joinDestinations(f, pipeline, issuer);
            var leader = acquire.apply("orders");
            var other = acquire.apply("copy");
            leader.coordinate(List.of(other));
            long scan = leader.startScan().scan();
            var prior = new MongoJoinResultStore.Change("41", "original", new byte[]{1}, 1, true);
            leader.beginFact("41", prior.row());
            for (var store : List.of(leader, other)) {
                store.stage(prior);
                var effect = store.dispatch(prior);
                store.committed(effect.operation());
                store.settle(effect.operation());
            }
            leader.confirmPrivate("41", true);
            leader.finishScan(scan);
            var event = new MongoJoinResultStore.Event("orders", 1, 11);
            var original = leader.checkpoint();
            var owners = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
            var live = new Document("active", true).append("fact", "41");
            var saved = owners.find(live).into(new java.util.ArrayList<>());
            assertThat(saved).hasSize(2);
            assertThat(leader.beginEvent(event, 10)).isTrue();
            if (scenario.equals("reopened")) assertThat(leader.beginEvent(event, 10)).isTrue();
            if (scenario.equals("previous")) {
                leader.beginFact("40", new byte[]{2});
                leader.confirmPrivate("40", true);
            }
            var next = new MongoJoinResultStore.Change("41", "candidate", new byte[]{3}, 1, true);
            var initial = leader.beginInitialFact("41", scenario.equals("missing") ? null : next.row(), null);
            leader.stage(next);
            other.stage(next);
            var staged = new Document("active", false).append("fact", "41");
            if (scenario.equals("fresh")) {
                // A duplicate in this batch must not be classified as a competing owner.
                other.checkOtherOwner((before, after) -> { throw new AssertionError(); });
                code(() -> other.stage(next), IoError.JOIN_RESULT_KEY_CONFLICT);
                initial.discardUnissued();
                assertThat(owners.countDocuments(staged)).isZero();
                assertThat(owners.find(live).into(new java.util.ArrayList<>())).containsExactlyInAnyOrderElementsOf(saved);
                for (var store : List.of(leader, other)) {
                    assertThat(store.checkpoint()).isEqualTo(original);
                    assertThat(store.openEvent()).isEmpty();
                    assertThat(store.pending()).isEmpty();
                }
                assertThat(leader.beginEvent(event, 10)).isTrue();
                var competing = new MongoJoinResultStore.Change("42", prior.identity(), new byte[]{4}, 1, true);
                var attempt = leader.beginInitialFact("42", competing.row(), event);
                leader.stage(competing);
                other.stage(competing);
                var observed = new java.util.concurrent.atomic.AtomicBoolean();
                other.checkOtherOwner((before, after) -> {
                    assertThat(before).isEqualTo(prior.row());
                    assertThat(after).isEqualTo(competing.row());
                    observed.set(true);
                });
                code(() -> other.dispatch(competing), IoError.JOIN_RESULT_KEY_CONFLICT);
                assertThat(observed).isTrue();
                attempt.discardUnissued();
                for (var store : List.of(leader, other)) {
                    assertThat(store.checkpoint()).isEqualTo(original);
                    assertThat(store.openEvent()).isEmpty();
                    assertThat(store.pending()).isEmpty();
                }
                assertThat(owners.find(live).into(new java.util.ArrayList<>())).containsExactlyInAnyOrderElementsOf(saved);
                assertThat(leader.beginEvent(event, 10)).isTrue();
                leader.beginFact("41", prior.row());
                code(initial::discardUnissued, IoError.JOIN_TARGET_UNPROVEN);
                for (var store : List.of(leader, other)) {
                    store.stage(prior);
                    var effect = store.dispatch(prior);
                    store.committed(effect.operation());
                    store.settle(effect.operation());
                }
                leader.confirmPrivate("41", true);
                leader.finishEvent(event);
                assertThat(leader.beginEvent(event, 10)).isFalse();
                return;
            }
            if (scenario.equals("pending") || scenario.equals("settled")) {
                var effect = other.dispatch(next);
                if (scenario.equals("settled")) {
                    other.committed(effect.operation());
                    other.settle(effect.operation());
                }
            }
            if (scenario.equals("restart")) other.restartFact("41");
            if (scenario.equals("takeover")) acquire.apply("copy");
            var before = owners.find(staged).into(new java.util.ArrayList<>());
            var checkpoint = leader.checkpoint();
            code(initial::discardUnissued, scenario.equals("missing")
                    ? IoError.DOCUMENT_UNREADABLE : IoError.JOIN_TARGET_UNPROVEN);
            assertThat(leader.checkpoint()).isEqualTo(checkpoint);
            assertThat(leader.openEvent()).contains(event);
            assertThat(owners.find(staged).into(new java.util.ArrayList<>())).containsExactlyInAnyOrderElementsOf(before);
            assertThat(leader.staged()).contains(next);
            assertThat(owners.find(live).into(new java.util.ArrayList<>())).containsAll(saved);
        });
    }

    private static java.util.function.Supplier<MongoJoinResultStore> joinAcquisition(Fixture f, PreparedPipeline pipeline,
            java.security.KeyPair issuer, JoinTargetAllocation authority) {
        return () -> {
            var store = f.domain.joinResults(pipeline.scope(), pipeline.fence(), "join", "physical", authority, ACTIVE);
            try {
                var signer = java.security.Signature.getInstance("Ed25519");
                signer.initSign(issuer.getPrivate());
                long until = Instant.now().plusSeconds(120).getEpochSecond();
                signer.update(store.prepare("contract", "grant", until));
                store.admit(store.challenge(), new JoinTargetAllocation.Receipt("grant", until, signer.sign()),
                        "contract", Map.of("orders", "chain/1/10"));
            } catch (java.security.GeneralSecurityException failed) { throw new AssertionError(failed); }
            return store;
        };
    }

    @Test void oversizedFanoutCannotAccumulateAnUnboundedUnissuedRevision() throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var store = joinAcquisition(f, pipeline, issuer, authority).get();
            store.startScan();
            store.beginFact("order");
            for (int i = 0; i < 3; i++) {
                var result = store.stage(new MongoJoinResultStore.Change("order", "line-" + i, new byte[400000], 1, true));
                assertThat(result).isEqualTo(i == 2 ? MongoJoinResultStore.Stage.FULL : MongoJoinResultStore.Stage.ACCEPTED);
            }
            var results = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
            assertThat(results.countDocuments(new Document("active", false))).isEqualTo(2);
            assertThat(store.checkpoint().prefix()).isZero();
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void partialPagesRecountOnlyWithinTheCurrentAttemptAndRetireOnlyAfterConfirmation(boolean keyed) throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var store = joinAcquisition(f, pipeline, issuer, authority).get();
            store.startScan();
            store.beginFact("order", new byte[]{1});
            // A destination keeps one writer mode across every fragment of the fact.
            long occurrences = keyed ? 1 : 2;
            var kept = new MongoJoinResultStore.Change("order", "red", new byte[]{2}, occurrences, keyed);
            var removed = new MongoJoinResultStore.Change("order", "key", new byte[]{3}, 1, keyed);
            for (var change : List.of(kept, removed)) {
                assertThat(store.stage(change)).isEqualTo(MongoJoinResultStore.Stage.ACCEPTED);
                var effect = store.dispatch(store.staged().orElseThrow());
                store.committed(effect.operation());
                store.settle(effect.operation());
            }
            if (keyed) {
                code(() -> store.stage(kept), IoError.JOIN_RESULT_KEY_CONFLICT);
            } else {
                store.stage(kept);
                assertThat(store.staged().orElseThrow().count()).isEqualTo(4);
            }
            store.restartFact("order");
            store.stage(kept);
            assertThat(store.staged().orElseThrow().count()).isEqualTo(occurrences);
            var replacement = store.dispatch(store.staged().orElseThrow());
            store.committed(replacement.operation());
            store.settle(replacement.operation());
            assertThatThrownBy(() -> store.confirmPrivate("order", true)).isInstanceOf(TapstateException.class);
            var stale = store.dispatch(store.stale().orElseThrow());
            assertThat(stale.desired()).isZero();
            store.committed(stale.operation());
            store.settle(stale.operation());
            assertThat(store.confirmPrivate("order", true).prefix()).isOne();
        });
    }

    @Test void keyedConversionIsOutsideTheRetryableMetadataTransaction() throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var store = joinAcquisition(f, pipeline, issuer, authority).get();
            store.startScan();
            store.beginFact("order", new byte[]{1});
            var change = new MongoJoinResultStore.Change("order", "red", new byte[]{2}, 1, true);
            store.stage(change);
            var first = store.dispatch(change);
            store.committed(first.operation());
            store.settle(first.operation());
            store.confirmPrivate("order", true);
            store.beginFact("order", new byte[]{3});
            var next = new MongoJoinResultStore.Change("order", "red", new byte[]{4}, 1, true);
            store.stage(next);
            var callbacks = new java.util.concurrent.atomic.AtomicInteger();
            var failure = new com.mongodb.MongoException("target conversion interrupted");
            failure.addLabel(com.mongodb.MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
            store.checkKeyedReplacements((prior, proposed) -> {
                assertThat(prior).containsExactly(2);
                assertThat(proposed).containsExactly(4);
                if (callbacks.incrementAndGet() == 1) throw failure;
                if (callbacks.get() == 2) store.restartFact("order");
            });
            var error = org.assertj.core.api.Assertions.catchThrowable(() -> store.dispatch(next));
            assertThat(callbacks.get()).isOne();
            assertThat(error).isSameAs(failure);
            assertThat(store.pending()).isEmpty();
            assertThat(store.staged()).contains(next);
            code(() -> store.dispatch(next), IoError.JOIN_TARGET_UNPROVEN);
            assertThat(store.pending()).isEmpty();
            store.stage(next);
            var retry = store.dispatch(next);
            assertThat(callbacks.get()).isEqualTo(3);
            store.committed(retry.operation());
            store.settle(retry.operation());
            assertThat(store.confirmPrivate("order", true).prefix()).isEqualTo(2);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"later", "narrow", "missingActive"})
    void stagedRowsMustBelongToTheOpenBatch(String edit) throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var store = joinAcquisition(f, pipeline, issuer, authority).get();
            store.startScan();
            store.beginFact("order", new byte[]{1});
            var change = new MongoJoinResultStore.Change("order", "red", new byte[]{2}, 1, false);
            store.stage(change);
            var results = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
            var staged = new Document("active", false).append("fact", "order");
            var damage = edit.equals("later") ? new Document("revision", 2L) : new Document("revision", 1);
            var id = new Document("_id", results.find(staged).first().get("_id"));
            var editRow = edit.equals("missingActive") ? new Document("$unset", new Document("active", ""))
                    : new Document("$set", damage);
            assertThat(results.updateOne(id, editRow).getModifiedCount()).isOne();
            var saved = results.find(id).first();
            var before = store.checkpoint();
            var read = org.assertj.core.api.Assertions.catchThrowable(store::staged);
            var confirm = org.assertj.core.api.Assertions.catchThrowable(() -> store.confirmPrivate("order", true));
            var append = org.assertj.core.api.Assertions.catchThrowable(() -> store.stage(change));
            assertThat(java.util.Arrays.asList(read, confirm, append)).allSatisfy(error ->
                    assertThat(error).isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsOnly(Map.entry("id", pipeline.scope().pipelineId()),
                                Map.entry("field", "join-results"));
                    }));
            assertThat(store.pending()).isEmpty();
            assertThat(store.checkpoint()).isEqualTo(before);
            assertThat(results.find(id).first()).isEqualTo(saved);
        });
    }

    @Test void repeatedCountedPagesPreserveEachOccurrence() throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var store = joinAcquisition(f, pipeline, issuer, authority).get();
            store.startScan();
            store.beginFact("order", new byte[]{1});
            var counted = new MongoJoinResultStore.Change("order", "red", new byte[]{2}, 1, false);
            for (int page = 1; page <= 2; page++) {
                var commands = new ArrayList<String>();
                var collectionName = SystemCollections.CACHE_JOIN_RESULTS.on(f.database).getNamespace().getCollectionName();
                MongoCommandObservation.COLLECTIONS.set((command, name) -> {
                    if (collectionName.equals(name)) commands.add(command);
                });
                try {
                    store.stage(counted);
                    store.stage(counted);
                } finally {
                    MongoCommandObservation.COLLECTIONS.remove();
                }
                if (page == 1) assertThat(commands).containsExactly("find", "find", "insert", "find", "update");
                else assertThat(commands).containsExactly("find", "insert", "find", "update");
                var effect = store.dispatch(store.staged().orElseThrow());
                assertThat(effect.desired()).isEqualTo(2L * page);
                store.committed(effect.operation());
                store.settle(effect.operation());
            }
            assertThat(store.staged()).isEmpty();
            assertThat(store.confirmPrivate("order", true).prefix()).isOne();
        });
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3})
    void aRepeatedPageMustIncreaseTheSettledCount(long edited) throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var store = joinAcquisition(f, pipeline, issuer, authority).get();
            store.startScan();
            store.beginFact("order", new byte[]{1});
            var counted = new MongoJoinResultStore.Change("order", "red", new byte[]{2}, 1, false);
            store.stage(counted);
            var first = store.dispatch(store.staged().orElseThrow());
            store.committed(first.operation());
            store.settle(first.operation());
            store.stage(counted);
            var results = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
            if (edited == 1) {
                var staged = new Document("active", false).append("fact", "order");
                assertThat(results.updateOne(staged, new Document("$set", new Document("count", edited)))
                        .getModifiedCount()).isOne();
                var before = store.checkpoint();
                var change = store.staged().orElseThrow();
                assertThat(change.count()).isOne();
                assertThatThrownBy(() -> store.dispatch(change)).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsOnly(Map.entry("id", pipeline.scope().pipelineId()),
                            Map.entry("field", "join-results"));
                });
                assertThatThrownBy(() -> store.stage(counted)).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsOnly(Map.entry("id", pipeline.scope().pipelineId()),
                            Map.entry("field", "join-results"));
                });
                assertThat(store.pending()).isEmpty();
                assertThat(store.checkpoint()).isEqualTo(before);
                assertThat(store.staged()).contains(change);
                return;
            }
            var next = store.dispatch(store.staged().orElseThrow());
            assertThat(next.desired()).isEqualTo(2);
            store.clearPeers(next.operation());
            var owner = new Document("active", true).append("fact", "order");
            assertThat(results.updateOne(owner, new Document("$set", new Document("count", edited)))
                    .getModifiedCount()).isOne();
            var before = store.checkpoint();
            assertThatThrownBy(() -> store.clearPeers(next.operation())).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                assertThat(failure.args()).containsOnly(Map.entry("id", pipeline.scope().pipelineId()),
                        Map.entry("field", "join-results"));
            });
            assertThat(store.checkpoint()).isEqualTo(before);
            assertThat(store.pending().orElseThrow().operation()).isEqualTo(next.operation());
            assertThat(results.find(owner).first().getLong("count")).isEqualTo(edited);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"delete", "delete-array", "replace", "replace-array"})
    void aRemainingWithdrawalCannotHideBehindTheOpenAttempt(String edit) throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var store = joinAcquisition(f, pipeline, issuer, authority).get();
            store.startScan();
            store.beginFact("order", new byte[]{1});
            for (var key : List.of("red", "blue")) {
                store.stage(new MongoJoinResultStore.Change("order", key, new byte[]{2}, 1, true));
                var effect = store.dispatch(store.staged().orElseThrow());
                store.committed(effect.operation());
                store.settle(effect.operation());
            }
            store.confirmPrivate("order", true);
            boolean deleting = edit.startsWith("delete");
            store.beginFact("order", deleting ? new byte[0] : new byte[]{3});
            var first = store.dispatch(store.stale().orElseThrow());
            store.committed(first.operation());
            store.settle(first.operation());
            assertThat(store.stale()).isPresent();
            var progress = SystemCollections.CACHE_JOIN_PROGRESS.on(f.database);
            var before = progress.find().first();
            var attempt = before.getString("attempt");
            var results = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
            var owner = new Document("active", true).append("fact", "order");
            var damage = new Document("attempt", edit.endsWith("array") ? List.of(attempt) : attempt);
            assertThat(results.updateOne(owner, new Document("$set", damage)).getModifiedCount()).isOne();
            var saved = results.find(owner).first();
            var stale = org.assertj.core.api.Assertions.catchThrowable(store::stale);
            var confirmation = org.assertj.core.api.Assertions.catchThrowable(() -> store.confirmPrivate("order", !deleting));
            assertThat(java.util.Arrays.asList(stale, confirmation)).allSatisfy(error ->
                    assertThat(error).isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsOnly(Map.entry("id", pipeline.scope().pipelineId()),
                                Map.entry("field", "join-results"));
                    }));
            assertThat(progress.find().first()).isEqualTo(before);
            assertThat(results.find(owner).first()).isEqualTo(saved);
        });
    }

    @Test void oneCandidateRevisionCanSpanMultipleReplayWindows() throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var store = joinAcquisition(f, pipeline, issuer, authority).get();
            store.startScan();
            store.beginFact("order");
            var progress = SystemCollections.CACHE_JOIN_PROGRESS.on(f.database);
            var sibling = progress.find().first();
            sibling.get("_id", Document.class).append("destination", "busy");
            // Leave two slots for the preceding receipt and the next serialized operation.
            progress.insertOne(sibling.append("items", 16_382L));
            for (int i = 0; i < 5; i++) {
                store.stage(new MongoJoinResultStore.Change("order", "line-" + i, new byte[]{(byte) i}, 1, true));
            }
            assertThatThrownBy(() -> store.confirmPrivate("order", true)).isInstanceOf(TapstateException.class);
            var dispatched = new HashSet<String>();
            for (int i = 0; i < 5; i++) {
                var change = store.staged().orElseThrow();
                dispatched.add(change.identity());
                var effect = store.dispatch(change);
                store.committed(effect.operation());
                store.settle(effect.operation());
                assertThat(store.reclaim()).isOne();
            }
            assertThat(dispatched).containsExactlyInAnyOrder("line-0", "line-1", "line-2", "line-3", "line-4");
            assertThat(store.staged()).isEmpty();
            assertThat(store.confirmPrivate("order", true).prefix()).isOne();
            assertThat(store.reclaim()).isZero();
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"valid", "size", "budget", "peer-only", "single-slot"})
    void temporaryPeerReleasesOnlyItsReservation(String edit) throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var acquire = joinAcquisition(f, pipeline, issuer, authority);
            var first = acquire.get();
            first.startScan();
            first.beginFact("order", new byte[]{1});
            var change = new MongoJoinResultStore.Change("order", "result", new byte[]{1}, 1, false);
            first.stage(change);
            var op = first.dispatch(change).operation();
            var progress = SystemCollections.CACHE_JOIN_PROGRESS.on(f.database);
            var results = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
            var initial = progress.find().first();
            first.peer(op, "temporary", new byte[]{2}, false);
            var tag = new Document("peerOf", op);
            if (edit.equals("size")) {
                assertThat(results.updateOne(tag, new Document("$set", new Document("size", Long.MAX_VALUE)))
                        .getModifiedCount()).isOne();
            } else if (!edit.equals("valid")) {
                var budget = switch (edit) {
                    case "peer-only" -> new Document("bytes", results.find(tag).first().getLong("size"));
                    case "single-slot" -> new Document("items", 1L);
                    default -> new Document("bytes", 1L);
                };
                assertThat(progress.updateOne(new Document("pending", op), new Document("$set", budget))
                        .getModifiedCount()).isOne();
            }
            if (edit.equals("budget")) {
                var retained = progress.find().first();
                var peer = results.find(tag).first();
                assertThatThrownBy(acquire::get).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsOnly(Map.entry("id", pipeline.scope().pipelineId()),
                            Map.entry("field", "join-recovery-input"));
                });
                assertThat(progress.find().first()).isEqualTo(retained);
                assertThat(results.find(tag).first()).isEqualTo(peer);
                return;
            }
            var next = acquire.get();
            if (edit.equals("valid")) {
                next.clearPeers(op);
                assertThat(progress.find().first()).isEqualTo(initial);
                assertThat(results.find(tag).first()).isNull();
                return;
            }
            var retained = progress.find().first();
            var peer = results.find(tag).first();
            var fault = org.assertj.core.api.Assertions.catchThrowable(() -> next.clearPeers(op));
            assertThat(fault).as("remaining bytes %s", progress.find().first().get("bytes"))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsOnly(Map.entry("id", pipeline.scope().pipelineId()),
                                Map.entry("field", "join-results"));
                    });
            assertThat(progress.find().first()).isEqualTo(retained);
            assertThat(results.find(tag).first()).isEqualTo(peer);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"first", "second"})
    void duplicateOwnersOnTheSamePageMustAgree(String edited) throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var acquire = joinAcquisition(f, pipeline, issuer, authority);
            var first = acquire.get();
            first.startScan();
            for (var fact : List.of("first", "second")) {
                first.beginFact(fact, new byte[]{1});
                var op = first.dispatch(new MongoJoinResultStore.Change(fact, "common", new byte[]{1}, 1, false)).operation();
                first.committed(op);
                first.settle(op);
                first.confirmPrivate(fact, true);
            }
            first.beginFact("new", new byte[]{2});
            var op = first.dispatch(new MongoJoinResultStore.Change("new", "other", new byte[]{2}, 1, false)).operation();
            var next = acquire.get();
            assertThat(next.countedImages(op, null)).hasSize(1);
            var retained = next.pending();
            assertThat(SystemCollections.CACHE_JOIN_RESULTS.on(f.database).updateOne(
                    new Document("fact", edited).append("active", true),
                    new Document("$set", new Document("row", new org.bson.types.Binary(new byte[]{3}))))
                    .getModifiedCount()).isOne();
            assertThatThrownBy(() -> next.countedImages(op, null)).isInstanceOfSatisfying(TapstateException.class, fault -> {
                assertThat(fault.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                assertThat(fault.args()).containsOnly(Map.entry("id", pipeline.scope().pipelineId()),
                        Map.entry("field", "join-results"));
            });
            assertThat(next.pending()).isEqualTo(retained);
        });
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"true,valid", "false,valid", "true,revision", "false,revision",
            "true,items", "false,items", "true,bytes", "false,bytes", "true,debit", "false,debit",
            "true,open", "false,open", "true,target", "false,target",
            "true,fact", "false,fact", "true,keyed", "false,keyed",
            "true,count", "false,count", "true,desired", "false,desired"})
    void aSecondWithdrawalRetainsThePriorReceipt(boolean keyed, String edit) throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var acquire = joinAcquisition(f, pipeline, issuer, authority);
            var first = acquire.get();
            first.startScan();
            first.beginFact("order", new byte[]{1});
            for (var value : List.of("a", "b")) {
                var op = first.dispatch(new MongoJoinResultStore.Change("order", value, new byte[]{1}, 1, keyed)).operation();
                first.committed(op);
                first.settle(op);
            }
            first.confirmPrivate("order", true);
            first.beginFact("order", new byte[0]);
            var removed = first.dispatch(first.stale().orElseThrow());
            first.committed(removed.operation());
            first.settle(removed.operation());
            var progress = SystemCollections.CACHE_JOIN_PROGRESS.on(f.database);
            var receipts = SystemCollections.CACHE_JOIN_REPLAY.on(f.database);
            if (edit.equals("open")) {
                var fact = new Document("fact", "order");
                var settled = receipts.find(new Document("_id", removed.operation())).first();
                assertThat(progress.updateOne(fact, new Document("$set", new Document("items", 1L)))
                        .getModifiedCount()).isOne();
                var retained = progress.find(fact).first();
                assertThatThrownBy(acquire::get).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsOnly(Map.entry("id", pipeline.scope().pipelineId()),
                            Map.entry("field", "join-results"));
                });
                assertThat(receipts.find(new Document("_id", removed.operation())).first()).isEqualTo(settled);
                assertThat(progress.find(fact).first()).isEqualTo(retained);
                return;
            }
            var pending = first.dispatch(first.stale().orElseThrow());
            var next = acquire.get();
            var frozen = next.checkpoint();
            var owner = new Document("fact", "order").append("active", true);
            var rows = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
            boolean changedReceipt = List.of("target", "fact", "keyed", "count", "desired").contains(edit);
            if (changedReceipt) {
                Object value = switch (edit) {
                    case "fact" -> "other";
                    case "keyed" -> !keyed;
                    case "count" -> 1L;
                    case "desired" -> keyed ? 2L : -1L;
                    default -> false;
                };
                var fields = new Document(edit, value);
                if (edit.equals("count")) fields.put("desired", 1L);
                assertThat(receipts.updateOne(new Document("_id", removed.operation()),
                        new Document("$set", fields)).getModifiedCount()).isOne();
            }
            var previous = receipts.find(new Document("_id", removed.operation())).first();
            var position = new Document("pending", pending.operation());
            Runnable recover = () -> {
                if (keyed) next.keyedBeforeImage(pending.operation());
                else next.clearPeers(pending.operation());
            };
            if (edit.equals("revision")) {
                assertThat(rows.updateOne(owner, new Document("$set", new Document("revision", frozen.prefix() + 1)))
                        .getModifiedCount()).isOne();
            } else if (!edit.equals("valid") && !changedReceipt) {
                var state = progress.find(position).first();
                long onlyOpen = edit.equals("items") ? 2L : state.get("input", Document.class).getLong("size")
                        + receipts.find(new Document("_id", pending.operation())).first().getLong("size");
                if (edit.equals("debit")) onlyOpen += previous.getLong("size") - 1;
                String field = edit.equals("items") ? "items" : "bytes";
                assertThat(progress.updateOne(position, new Document("$set", new Document(field, onlyOpen)))
                        .getModifiedCount()).isOne();
            }
            var retained = progress.find(position).first();
            if (edit.equals("valid")) recover.run();
            else assertThatThrownBy(recover::run).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                assertThat(failure.args()).containsOnly(Map.entry("id", pipeline.scope().pipelineId()),
                        Map.entry("field", "join-results"));
            });
            assertThat(receipts.find(new Document("_id", removed.operation())).first()).isEqualTo(previous);
            assertThat(progress.find(position).first()).isEqualTo(retained);
            assertThat(rows.countDocuments(owner)).isOne();
            assertThat(next.checkpoint()).isEqualTo(frozen);
            assertThat(next.pending()).contains(pending);
            assertThat(receipts.find(new Document("_id", pending.operation())).first()).containsEntry("target", false);
            if (changedReceipt || edit.equals("debit")) {
                // A receipt recorded before takeover cannot make a conflicting prior debit safe either.
                next.committed(pending.operation());
                assertThatThrownBy(() -> next.settle(pending.operation())).isInstanceOfSatisfying(
                        TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                            assertThat(failure.args()).containsOnly(Map.entry("id", pipeline.scope().pipelineId()),
                                    Map.entry("field", "join-results"));
                        });
                assertThat(receipts.find(new Document("_id", removed.operation())).first()).isEqualTo(previous);
                assertThat(progress.find(position).first()).isEqualTo(retained);
                assertThat(rows.countDocuments(owner)).isOne();
                assertThat(next.pending()).contains(pending);
            }
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"valid", "inflated", "image"})
    void aFrozenMarkerCountsEveryActiveContributor(String edit) throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var acquire = joinAcquisition(f, pipeline, issuer, authority);
            var first = acquire.get();
            first.startScan();
            first.beginFact("original");
            var prior = first.dispatch(new MongoJoinResultStore.Change("original", "same", new byte[]{1}, 1, false));
            first.committed(prior.operation());
            first.settle(prior.operation());
            first.confirmPrivate("original", true);
            var results = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
            var original = results.find(new Document("active", true)).first();
            var siblings = new ArrayList<Document>();
            for (int i = 0; i < 256; i++) {
                String fact = "sibling-" + i;
                var id = new Document(original.get("_id", Document.class)).append("fact", fact);
                siblings.add(new Document(original).append("_id", id).append("fact", fact)
                        .append("attempt", UUID.randomUUID().toString()));
            }
            results.insertMany(siblings);
            first.beginFact("new");
            var op = first.dispatch(new MongoJoinResultStore.Change("new", "other", new byte[]{2}, 1, false)).operation();
            first.peer(op, "same", new byte[]{1}, false);
            var tag = new Document("peerOf", op);
            assertThat(results.find(tag).first()).containsEntry("peerTotal", 257L);
            var next = acquire.get();
            if (edit.equals("inflated")) {
                assertThat(results.updateOne(tag, new Document("$inc", new Document("peerTotal", 1L)))
                        .getModifiedCount()).isOne();
            } else if (edit.equals("image")) {
                var different = new Document("fact", "sibling-255").append("peerOf", new Document("$exists", false));
                assertThat(results.updateOne(different, new Document("$set", new Document("row", new org.bson.types.Binary(new byte[]{3}))))
                        .getModifiedCount()).isOne();
            }
            var before = next.checkpoint();
            var marked = results.find(tag).first();
            var failure = catchThrowable(() -> next.clearPeers(op));
            if (edit.equals("valid")) {
                assertThat(failure).isNull();
                assertThat(results.find(tag).first()).isNull();
            } else {
                assertThat(failure).isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(error.args()).containsOnly(Map.entry("id", pipeline.scope().pipelineId()),
                            Map.entry("field", "join-results"));
                });
                assertThat(results.find(tag).first()).isEqualTo(marked);
            }
            assertThat(next.checkpoint()).isEqualTo(before);
            assertThat(next.pending().orElseThrow().operation()).isEqualTo(op);
            assertThat(results.countDocuments(new Document("active", true))).isEqualTo(257L);
        });
    }

    @Test void livePeersSurviveAFullWindowAndLostTargetReceipt() throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var acquire = joinAcquisition(f, pipeline, issuer, authority);
            var first = acquire.get();
            first.startScan();
            for (int i = 0; i < 12; i++) {
                String fact = "order-" + i;
                first.beginFact(fact);
                int index = i % 11;
                var effect = first.dispatch(new MongoJoinResultStore.Change(fact, "peer-" + index,
                        new byte[]{(byte) index}, 1, false));
                first.committed(effect.operation());
                first.settle(effect.operation());
                first.confirmPrivate(fact, true);
            }
            assertThat(first.reclaim()).isZero();
            first.beginFact("new");
            var op = first.dispatch(new MongoJoinResultStore.Change("new", "other", new byte[]{42}, 1, false)).operation();
            var progress = SystemCollections.CACHE_JOIN_PROGRESS.on(f.database);
            var head = progress.find().first();
            long bytes = head.getLong("bytes");
            // The outstanding effect uses the final slot. No separate peer copy can fit.
            var sibling = new Document(head).append("_id", new Document(head.get("_id", Document.class))
                    .append("destination", "sibling")).append("items", 16_383L);
            progress.insertOne(sibling);
            var results = SystemCollections.CACHE_JOIN_RESULTS.on(f.database);
            var live = new Document("active", true);
            var original = results.find(live).into(new java.util.ArrayList<>());
            assertThat(first.countedImages(op, null)).extracting(MongoJoinResultStore.Peer::identity)
                    .containsExactly("peer-0", "peer-1", "peer-10", "peer-2", "peer-3", "peer-4",
                            "peer-5", "peer-6", "peer-7", "peer-8", "peer-9");
            assertThat(first.countedImages(op, "peer-8")).singleElement()
                    .satisfies(peer -> assertThat(peer.before()).containsExactly((byte) 9));
            assertThat(first.countedImages(op, "peer-9")).isEmpty();
            assertThatThrownBy(() -> first.countedImages("other", null)).isInstanceOf(TapstateException.class);
            first.peer(op, "peer-0", new byte[]{0}, false);
            assertThatThrownBy(() -> first.validatePeers(op)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.JOIN_TARGET_UNPROVEN));
            assertThatThrownBy(() -> first.committed(op)).isInstanceOf(TapstateException.class);
            var recovered = acquire.get();
            assertThat(recovered.pending().orElseThrow().operation()).isEqualTo(op);
            assertThatThrownBy(() -> first.countedImages(op, null)).isInstanceOf(TapstateException.class);
            recovered.clearPeers(op);
            assertThat(results.find(live).into(new java.util.ArrayList<>())).containsExactlyInAnyOrderElementsOf(original);
            for (int i = 0; i < 12; i++) {
                int index = i % 11;
                recovered.peer(op, "peer-" + index, new byte[]{(byte) index}, false);
            }
            recovered.validatePeers(op);
            assertThatThrownBy(() -> recovered.peer(op, "peer-0", new byte[]{33}, false))
                    .isInstanceOf(TapstateException.class);
            var counts = new java.util.LinkedHashMap<String, Long>();
            for (var peer = recovered.nextPeer(op, null); peer.isPresent(); peer = recovered.nextPeer(op, peer.get().identity())) {
                var row = peer.orElseThrow();
                assertThat(row.identity()).isEqualTo("peer-" + row.before()[0]);
                counts.put(row.identity(), row.count());
            }
            assertThat(counts).hasSize(11).containsEntry("peer-0", 2L);
            assertThat(counts.values().stream().mapToLong(Long::longValue).sum()).isEqualTo(12);
            assertThat(progress.find(new Document("_id", head.get("_id"))).first())
                    .containsEntry("items", 1L).containsEntry("bytes", bytes);
            for (int i = 11; i >= 0; i--) {
                int index = i % 11;
                recovered.peer(op, "peer-" + index, new byte[]{(byte) index}, true);
            }
            assertThat(recovered.nextPeer(op, null)).isEmpty();
            assertThat(results.find(live).into(new java.util.ArrayList<>())).containsExactlyInAnyOrderElementsOf(original);
            recovered.committed(op);
            recovered.settle(op);
            recovered.confirmPrivate("new", true);
            assertThat(recovered.reclaim()).isZero();
            recovered.beginFact("paging");
            var pending = recovered.dispatch(new MongoJoinResultStore.Change("paging", "z9999",
                    new byte[]{1}, 1, false)).operation();
            // The same image straddles the document limit. The next two distinct
            // images fit individually but not together under the byte limit.
            var extra = new ArrayList<Document>();
            for (int i = 0; i < 259; i++) {
                String identity = "z" + (1000 + (i <= 255 ? i : i - 1));
                String fact = "page-" + i;
                var key = new Document("run", head.get("_id")).append("fact", fact).append("value", identity);
                extra.add(new Document(original.getFirst()).append("_id", key).append("fact", fact)
                        .append("value", identity).append("row", new org.bson.types.Binary(new byte[i < 257 ? 1 : 524289])));
            }
            results.insertMany(extra);
            var page = recovered.countedImages(pending, "peer-9");
            assertThat(page).hasSize(256).extracting(MongoJoinResultStore.Peer::identity).doesNotHaveDuplicates();
            assertThat(page.getLast().identity()).isEqualTo("z1255");
            assertThat(recovered.countedImages(pending, "z1255")).extracting(MongoJoinResultStore.Peer::identity)
                    .containsExactly("z1256");
            assertThat(recovered.countedImages(pending, "z1256")).extracting(MongoJoinResultStore.Peer::identity)
                    .containsExactly("z1257");
            assertThat(recovered.countedImages(pending, "z1257")).isEmpty();
        });
    }

    @Test void joinSettlementSurvivesLostReceiptAndRejectsUnprovenTakeover() throws Exception {
        var issuer = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var authority = new JoinTargetAllocation(issuer.getPublic(), "orders-writer");
        withFixture(f -> {
            var pipeline = f.pipeline();
            var scope = pipeline.scope();
            f.domain.prepareJoinResults(f.scope, ACTIVE);
            var anchors = Map.of("orders", "chain/1/10", "customers", "chain/1/20");
            java.util.function.Supplier<MongoJoinResultStore> open = () -> f.domain.joinResults(scope,
                    pipeline.fence(), "join", "physical-target", authority, ACTIVE);
            java.util.function.Function<MongoJoinResultStore.Challenge, JoinTargetAllocation.Receipt> sign = challenge -> {
                try {
                    long until = Instant.now().plusSeconds(90).getEpochSecond();
                    var signer = java.security.Signature.getInstance("Ed25519");
                    signer.initSign(issuer.getPrivate());
                    signer.update(authority.statement(scope, "join", challenge, "contract", "lease", until));
                    return new JoinTargetAllocation.Receipt("lease", until, signer.sign());
                } catch (java.security.GeneralSecurityException failure) { throw new AssertionError(failure); }
            };
            var preparing = open.get();
            var initialChallenge = preparing.challenge();
            var initial = sign.apply(initialChallenge);
            var request = preparing.request(initialChallenge, "contract", initial.allocation(), initial.expiresAt());
            var first = open.get();
            assertThat(first.challenge()).isEqualTo(initialChallenge);
            assertThat(first.pendingRequest().orElseThrow()).isEqualTo(request);
            assertThatThrownBy(() -> first.startScan()).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> first.admit(initialChallenge, initial, "changed", anchors))
                    .isInstanceOf(TapstateException.class);
            assertThat(first.pendingRequest().orElseThrow()).isEqualTo(request);
            assertThat(preparing.prepare("contract", "lease", initial.expiresAt() + 100)).isEqualTo(request);
            assertThatThrownBy(() -> preparing.prepare("other", "lease", initial.expiresAt()))
                    .isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> preparing.submit("contract", new byte[64])).isInstanceOf(TapstateException.class);
            java.util.function.Supplier<MongoJoinResultStore.Submission> submitted = () -> f.domain.submittedJoinTarget(
                    scope, pipeline.fence(), "join", "contract", issuer.getPublic(), ACTIVE);
            assertThatThrownBy(submitted::get).isInstanceOf(TapstateException.class);
            preparing.submit("contract", initial.signature());
            assertThatThrownBy(() -> preparing.submit("contract", new byte[64])).isInstanceOf(TapstateException.class);
            var signed = submitted.get();
            assertThat(signed.challenge()).isEqualTo(initialChallenge);
            assertThat(signed.receipt().signature()).isEqualTo(initial.signature());
            first.admit(signed.challenge(), signed.receipt(), "contract", anchors);
            assertThatThrownBy(submitted::get).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> preparing.submit("contract", initial.signature())).isInstanceOf(TapstateException.class);
            assertThat(first.pendingRequest()).isEmpty();
            assertThatThrownBy(() -> preparing.admit(initialChallenge, initial, "contract", anchors))
                    .isInstanceOf(TapstateException.class);
            assertThatThrownBy(preparing::checkpoint).isInstanceOf(TapstateException.class);
            first.startScan();
            byte[] row = {1, 2};
            first.beginFact("42@1");
            var other = first.dispatch(new MongoJoinResultStore.Change("42@1", "same", row, 1, false));
            assertThat(other.desired()).isOne();
            var progress = f.database.getCollection("join_progress");
            long initialBytes = progress.find().first().getLong("bytes");
            for (int attempt = 0; attempt < 2; attempt++) {
                first.peer(other.operation(), "neighbor", row, false);
                var current = progress.find().first();
                assertThat(current.getLong("items")).isEqualTo(2);
                assertThat(current.getLong("bytes")).isGreaterThan(initialBytes + row.length);
                assertThatThrownBy(() -> first.committed(other.operation())).isInstanceOf(TapstateException.class);
                if (attempt == 0) first.clearPeers(other.operation());
                else first.peer(other.operation(), "neighbor", row, true);
                assertThat(progress.find().first().getLong("bytes")).isEqualTo(initialBytes);
            }
            assertThatThrownBy(() -> first.peer(other.operation(), "large", new byte[1024 * 1024], false))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_TOO_LARGE));
            var secondTarget = progress.find().first();
            var secondId = secondTarget.get("_id", Document.class).append("destination", "second-target");
            // Simulate debt left behind by a different physical target in the same Pipeline.
            for (var occupancy : List.of(new long[]{16_383, 8_000_000}, new long[]{80, 64L * 1024 * 1024 - initialBytes})) {
                secondTarget.put("items", occupancy[0]);
                secondTarget.put("bytes", occupancy[1]);
                progress.insertOne(secondTarget);
                assertThatThrownBy(() -> first.peer(other.operation(), "neighbor", row, false))
                        .isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(IoError.JOIN_STAGING_CAPACITY));
                assertThat(first.nextPeer(other.operation(), null)).isEmpty();
                progress.deleteOne(new Document("_id", secondId));
            }
            first.committed(other.operation());
            first.settle(other.operation());
            assertThat(first.confirmPrivate("42@1", true).prefix()).isOne();
            first.beginFact("41@1");
            first.stage(new MongoJoinResultStore.Change("41@1", "same", row, 1, false));
            first.stage(new MongoJoinResultStore.Change("41@1", "same", row, 1, false));
            assertThat(first.staged().orElseThrow().count()).isEqualTo(2);
            var interrupted = first.dispatch(first.staged().orElseThrow());
            assertThat(interrupted.desired()).isEqualTo(3);
            assertThatThrownBy(() -> first.settle(interrupted.operation())).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> first.confirmPrivate("41@1", true)).isInstanceOf(TapstateException.class);
            assertThat(first.reclaim()).isOne();
            code(() -> open.get().prepare(MongoJoinResultStore.retirementContract("out"), "lease",
                    Instant.now().plusSeconds(90).getEpochSecond()), IoError.JOIN_TARGET_UNPROVEN);
            var nextRequest = open.get();
            var takeover = nextRequest.challenge();
            var renewed = sign.apply(takeover);
            nextRequest.request(takeover, "contract", renewed.allocation(), renewed.expiresAt());
            assertThatThrownBy(() -> first.committed(interrupted.operation())).isInstanceOf(TapstateException.class);
            var second = open.get();
            assertThat(second.challenge()).isEqualTo(takeover);
            assertThat(takeover.pending()).isEqualTo(interrupted.operation());
            assertThatThrownBy(() -> second.admit(takeover, initial, "contract", anchors))
                    .isInstanceOfSatisfying(TapstateException.class,
                            e -> assertThat(e.code()).isEqualTo(IoError.JOIN_TARGET_UNPROVEN));
            assertThatThrownBy(() -> second.admit(takeover, renewed, "contract", Map.of("orders", "new")))
                    .isInstanceOf(TapstateException.class);
            var state = second.admit(takeover, renewed, "contract", anchors);
            assertThat(state.prefix()).isOne();
            assertThatThrownBy(() -> first.committed(interrupted.operation())).isInstanceOf(TapstateException.class);
            var replayed = second.pending().orElseThrow();
            assertThat(replayed.desired()).isEqualTo(3);
            second.committed(replayed.operation());
            second.settle(replayed.operation());
            second.confirmPrivate("41@1", true);
            long scan = second.startScan().scan();
            second.beginFact("42@1");
            var existing = second.dispatch(new MongoJoinResultStore.Change("42@1", "same", row, 1, false));
            second.committed(existing.operation());
            second.settle(existing.operation());
            second.confirmPrivate("42@1", true);
            assertThatThrownBy(() -> second.finishScan(scan)).isInstanceOf(TapstateException.class);
            String absent = second.unseen().orElseThrow();
            assertThat(absent).isEqualTo("41@1");
            second.beginFact(absent);
            var retract = second.dispatch(second.stale().orElseThrow());
            assertThat(retract.desired()).isOne();
            // Append history records one before-image for each removed occurrence.
            assertThat(second.history(retract.operation(), "orders")).isEqualTo(new MongoJoinResultStore.History(row, 2));
            second.committed(retract.operation());
            second.settle(retract.operation());
            assertThat(second.confirmPrivate(absent, false).prefix()).isEqualTo(4);
            second.beginFact("41@2");
            var keyed = new MongoJoinResultStore.Change("41@2", "new-key", new byte[]{3}, 1, true);
            second.stage(keyed);
            assertThatThrownBy(() -> second.stage(keyed)).isInstanceOf(TapstateException.class);
            second.restartFact("41@2");
            assertThat(second.staged()).isEmpty();
            second.stage(keyed);
            var inserted = second.dispatch(second.staged().orElseThrow());
            second.committed(inserted.operation());
            second.settle(inserted.operation());
            second.restartFact("41@2");
            var staleKey = second.dispatch(second.stale().orElseThrow());
            assertThat(staleKey.desired()).isZero();
            assertThat(second.history(staleKey.operation(), "orders"))
                    .isEqualTo(new MongoJoinResultStore.History(new byte[]{3}, 1));
            second.committed(staleKey.operation());
            second.settle(staleKey.operation());
            second.confirmPrivate("41@2", true);
            assertThat(second.finishScan(scan).complete()).isTrue();
            assertThat(second.reclaim()).isZero();
            assertThat(second.reclaim()).isZero();
            assertThat(second.completedAnchors()).isEqualTo(anchors);
            var order = new MongoJoinResultStore.Event("orders", 2, 11);
            var dimension = new MongoJoinResultStore.Event("customers", 2, 21);
            assertThat(second.beginEvent(order, 10)).isTrue();
            second.beginFact("41@2", row, order);
            var write = second.dispatch(new MongoJoinResultStore.Change("41@2", "same", row, 1, false));
            assertThat(write.desired()).isEqualTo(2);
            assertThatThrownBy(() -> second.finishEvent(order)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> second.beginEvent(dimension, 20)).isInstanceOf(TapstateException.class);
            assertThat(second.reclaimPage()).isFalse();
            var third = open.get();
            var nextWriter = third.challenge();
            var signedAgain = sign.apply(nextWriter);
            third.request(nextWriter, "contract", signedAgain.allocation(), signedAgain.expiresAt());
            third.admit(nextWriter, signedAgain, "contract", anchors);
            assertThat(third.openEvent()).contains(order);
            assertThat(third.pending().orElseThrow().operation()).isEqualTo(write.operation());
            assertThatThrownBy(() -> second.committed(write.operation())).isInstanceOf(TapstateException.class);
            third.committed(write.operation());
            third.settle(write.operation());
            assertThatThrownBy(() -> third.finishEvent(order)).isInstanceOf(TapstateException.class);
            third.confirmPrivate("41@2", true);
            assertThat(third.origin("41@2")).contains(order);
            third.finishEvent(order);
            assertThat(third.openEvent()).isEmpty();
            assertThat(third.beginEvent(order, 10)).isFalse();
            assertThatThrownBy(() -> third.beginEvent(new MongoJoinResultStore.Event("orders", 2, 13), 10))
                    .isInstanceOf(TapstateException.class);
            assertThat(third.beginEvent(dimension, 20)).isTrue();
            third.beginFact("41@2", row);
            var refreshed = third.dispatch(new MongoJoinResultStore.Change("41@2", "same", row, 1, false));
            assertThat(third.history(refreshed.operation(), "orders").occurrences()).isZero();
            third.committed(refreshed.operation());
            third.settle(refreshed.operation());
            third.confirmPrivate("41@2", true);
            third.finishEvent(dimension);
            assertThat(third.origin("41@2")).contains(order);
            assertThat(third.beginEvent(dimension, 20)).isFalse();
            for (long sequence = 12; sequence <= 13; sequence++) {
                var update = new MongoJoinResultStore.Event("orders", 2, sequence);
                assertThat(third.beginEvent(update, 10)).isTrue();
                third.beginFact("41@2", row);
                var same = third.dispatch(new MongoJoinResultStore.Change("41@2", "same", row, 1, false));
                assertThat(third.history(same.operation(), "orders").occurrences()).as("unchanged projection at %s", sequence).isOne();
                third.committed(same.operation());
                third.settle(same.operation());
                third.confirmPrivate("41@2", true);
                third.finishEvent(update);
            }
            assertThat(third.reclaim()).isZero();
            for (long sequence = 22; sequence <= 23; sequence++) {
                var resize = new MongoJoinResultStore.Event("customers", 2, sequence);
                assertThat(third.beginEvent(resize, 20)).isTrue();
                third.beginFact("41@2", row);
                long count = sequence == 22 ? 3 : 1;
                var resized = third.dispatch(new MongoJoinResultStore.Change("41@2", "same", row, count, false));
                assertThat(resized.desired()).isEqualTo(count + 1);
                assertThat(third.history(resized.operation(), "orders").occurrences()).isEqualTo(2);
                third.committed(resized.operation());
                third.settle(resized.operation());
                third.confirmPrivate("41@2", true);
                third.finishEvent(resize);
            }
            var deletion = new MongoJoinResultStore.Event("orders", 2, 14);
            assertThat(third.beginEvent(deletion, 10)).isTrue();
            third.beginFact("41@2");
            var deleted = third.dispatch(third.stale().orElseThrow());
            assertThat(deleted.desired()).as("one other fact still contributes").isOne();
            assertThat(third.history(deleted.operation(), "orders")).isEqualTo(new MongoJoinResultStore.History(row, 1));
            third.committed(deleted.operation());
            third.settle(deleted.operation());
            third.confirmPrivate("41@2", false);
            third.finishEvent(deletion);
            f.domain.joinTrust(id -> issuer.getPublic());
            code(() -> f.domain.requireJoinRetirement(scope, ACTIVE), IoError.JOIN_TARGET_UNPROVEN);
            var retire = open.get();
            var purpose = MongoJoinResultStore.retirementContract("out");
            var statement = retire.prepare(purpose, "lease", Instant.now().plusSeconds(90).getEpochSecond());
            try {
                var signer = java.security.Signature.getInstance("Ed25519");
                signer.initSign(issuer.getPrivate());
                signer.update(statement);
                var signature = signer.sign();
                code(() -> retire.submit("contract", signature), IoError.JOIN_TARGET_UNPROVEN);
                retire.submit(purpose, signature);
            } catch (java.security.GeneralSecurityException failure) { throw new AssertionError(failure); }
            f.domain.requireJoinRetirement(scope, ACTIVE);
            code(third::checkpoint, IoError.JOIN_TARGET_UNPROVEN);
            assertThat(f.domain.hasJoinTarget(scope, ACTIVE)).isTrue();
            try (var observer = MongoClients.create(MONGO.getReplicaSetUrl()); var session = observer.startSession()) {
                var database = observer.getDatabase(f.database.getName());
                session.startTransaction();
                MongoJoinResultStore.retirement(session, database, scope, id -> issuer.getPublic(), true);
                session.abortTransaction();
                assertThat(f.domain.hasJoinTarget(scope, ACTIVE)).isTrue();
                session.startTransaction();
                MongoJoinResultStore.retirement(session, database, scope, id -> issuer.getPublic(), true);
                session.commitTransaction();
                assertThat(f.domain.hasJoinTarget(scope, ACTIVE)).isFalse();
            }
        });
    }

    @Test void pagedReplicaScanFencesTheWholeSnapshotAndCountsRawBson() {
        withFixture(f -> {
            var store = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var lookup = (SrsReplicaScan) f.domain.srsReplicaLookup(f.scope, ACTIVE);
            var id = new SrsReplicaId(f.scope, "source", CHAIN, "sales", "", "orders");
            var point = new SrsTableCheckpoint(new SrsModelKey(CHAIN, "orders", f.scope.cacheIncarnation(), 1, 0), -1);
            var reserved = store.reserveFirst(id, 1);
            var building = reserved.startBuild("job", 1, point);
            assertThat(store.replace(reserved, building)).isTrue();
            var index = new SrsReplicaScan.Index(new SrsReplicaScan.Table(id, 1, 1, -1), List.of("category"));
            var physical = f.database.getCollection(reserved.collection());
            physical.insertMany(java.util.stream.IntStream.range(0, 129)
                    .mapToObj(i -> new Document("_id", i).append("category", 7).append("body", "x".repeat(1024)))
                    .toList());
            assertThat(lookup.prepare(index)).isFalse();
            var caught = building.finishScan("job", point);
            assertThat(store.replace(building, caught)).isTrue();
            var ready = caught.publishReady("job");
            assertThat(store.replace(caught, ready)).isTrue();
            assertThat(lookup.prepare(index)).isTrue();
            assertThat(physical.listIndexes().map(doc -> doc.get("key")).into(new ArrayList<>()))
                    .contains(new Document("category", 1).append("_id", 1));
            f.database.runCommand(new Document("profile", 2));
            var budget = new SrsReplicaScan.Budget(8, 4096);
            var found = new ArrayList<Integer>();
            var write = new SrsReplicaControl.Write("delete-last", 0);
            var pending = ready.beginWrite("job", write);
            var applied = pending.confirmWrite("job", write);
            assertThat(lookup.snapshot(Set.of(index), view -> view.scan(index, Map.of("category", 7), budget, page -> {
                assertThat(page.rows()).hasSizeLessThanOrEqualTo(3);
                assertThat(page.bsonBytes()).isBetween(1024L, 4096L);
                if (found.isEmpty()) {
                    assertThat(store.replace(ready, pending)).isTrue();
                    assertThat(lookup.snapshot(Set.of(index), ignored -> fail("pending write"))).isFalse();
                    physical.deleteOne(new Document("_id", 128));
                    assertThat(store.replace(pending, applied)).isTrue();
                }
                page.rows().forEach(row -> found.add((Integer) row.get("_id")));
            }))).isTrue();
            assertThat(found).containsExactlyElementsOf(java.util.stream.IntStream.range(0, 129).boxed().toList());
            f.database.runCommand(new Document("profile", 0));
            var reads = f.database.getCollection("system.profile").find(new Document("ns", physical.getNamespace().getFullName())
                    .append("op", new Document("$in", List.of("query", "getmore"))))
                    .projection(new Document("nreturned", 1)).into(new ArrayList<>());
            assertThat(reads).isNotEmpty().allSatisfy(read ->
                    assertThat(((Number) read.get("nreturned")).intValue()).isLessThanOrEqualTo(1));
            found.clear();
            assertThat(lookup.snapshot(Set.of(index), view -> {
                view.scan(index, Map.of("category", 7), new SrsReplicaScan.Budget(2, 4096), page -> {
                    assertThat(page.rows()).hasSize(2);
                    page.rows().forEach(row -> found.add((Integer) row.get("_id")));
                });
                view.scan(index, Map.of("category", 9), budget, page -> fail("proved empty"));
            })).isTrue();
            assertThat(found).hasSize(128).doesNotContain(128);
            for (var table : List.of(new SrsReplicaScan.Table(id, 2, 1, -1),
                    new SrsReplicaScan.Table(id, 1, 2, -1), new SrsReplicaScan.Table(id, 1, 1, 1))) {
                var stale = new SrsReplicaScan.Index(table, index.fields());
                assertThat(lookup.snapshot(Set.of(stale), ignored -> fail("stale read"))).isFalse();
            }
            assertThatThrownBy(() -> lookup.snapshot(Set.of(index), view -> view.scan(index,
                    Map.of("category", 7), new SrsReplicaScan.Budget(8, 128), page -> fail("oversized row"))))
                    .isInstanceOfSatisfying(TapstateException.class,
                            e -> assertThat(e.code()).isEqualTo(IoError.DOCUMENT_TOO_LARGE));
            var next = applied.release("job").startBuild("next", 2, point);
            assertThat(lookup.snapshot(Set.of(index), view -> {
                var released = applied.release("job");
                assertThat(store.replace(applied, released)).isTrue();
                assertThat(store.replace(released, next)).isTrue();
            })).isFalse();
        });
    }

    @Test void replicaLookupUsesOriginalGenerationAndAllIndexedMatches() {
        withFixture(f -> {
            var store = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var lookup = f.domain.srsReplicaLookup(f.scope, ACTIVE);
            var id = new SrsReplicaId(f.scope, "source", CHAIN, "sales", "", "orders");
            var point = new SrsTableCheckpoint(new SrsModelKey(CHAIN, "orders", f.scope.cacheIncarnation(), 1, 0), -1);
            var reserved = store.reserveFirst(id, 1);
            var building = reserved.startBuild("job", 1, point);
            assertThat(store.replace(reserved, building)).isTrue();
            var physical = f.database.getCollection(reserved.collection());
            physical.createIndex(new Document("category", 1));
            physical.insertMany(List.of(new Document("_id", "a").append("category", 10),
                    new Document("_id", "b").append("category", 10), new Document("_id", "c").append("category", 20),
                    new Document("_id", "explicit-null").append("category", null), new Document("_id", "missing-field")));
            var byId = List.of("_id");
            var firstRow = List.<Map<String, Object>>of(Map.of("_id", "a"));
            assertThat(lookup.matching(id, building.generation(), 1, -1, byId, firstRow)).isEmpty();

            var catchingUp = building.finishScan("job", point);
            assertThat(store.replace(building, catchingUp)).isTrue();
            assertThat(lookup.matching(id, catchingUp.generation(), 1, -1, byId, firstRow)).isEmpty();
            var ready = catchingUp.publishReady("job");
            assertThat(store.replace(catchingUp, ready)).isTrue();

            var found = lookup.matching(id, 1, 1, -1, List.of("category"), List.of(Map.of("category", 10)));
            assertThat(found.orElseThrow()).extracting(row -> row.get("_id")).containsExactlyInAnyOrder("a", "b");
            var category = List.of("category");
            var nullCategory = new HashMap<String, Object>();
            nullCategory.put("category", null);
            var both = lookup.matching(id, 1, 1, -1, category, List.of(nullCategory, Map.of("category", 20)));
            assertThat(both.orElseThrow()).extracting(row -> row.get("_id")).containsExactlyInAnyOrder("c", "explicit-null");
            assertThat(lookup.matching(id, 1, 1, -1, category, List.of())).contains(List.of());
            assertThatThrownBy(() -> lookup.matching(id, 1, 1, -1, List.of("category", "category"), List.of(nullCategory)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> lookup.matching(id, 1, 1, -1, List.of("$where"), List.of(Map.of("$where", "invalid"))))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> lookup.matching(id, 1, 1, -1, category, firstRow))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(store.precedingKeys(ready, List.of("a", "c", "missing-key"))).containsExactlyInAnyOrder("a", "c");
            assertThat(store.precedingRows(ready, List.of())).isEmpty();
            assertThat(lookup.matching(id, 2, 1, -1, List.of("_id"), List.of(Map.of("_id", "a")))).isEmpty();
            assertThat(lookup.matching(id, 1, 1, -1, List.of("_id"), List.of(Map.of("_id", "missing"))))
                    .contains(List.of());

            var pendingRead = ready.beginWrite(ready.writer(), new SrsReplicaControl.Write("read-race", 0));
            assertThat(store.replace(ready, pendingRead)).isTrue();
            assertThat(lookup.matching(id, 1, 1, -1, byId, firstRow)).isEmpty();
            assertThat(store.replace(pendingRead, pendingRead.rejectWrite(ready.writer(), pendingRead.pendingWrite()))).isTrue();

            var readable = store.load(id).orElseThrow();
            long required = 0;
            assertThat(lookup.matching(id, readable.generation(), 1, required, byId, firstRow)).isEmpty();
            var write = new SrsReplicaControl.Write("apply-first-change", required);
            var pending = readable.beginWrite("job", write);
            assertThat(store.replace(readable, pending)).isTrue();
            for (var denied : List.of(readable, pending)) {
                assertThatThrownBy(() -> store.precedingRows(denied, List.of("a")))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                            assertThat(failure.args()).containsEntry("field", "replayPredecessor");
                        });
            }
            assertThat(physical.updateOne(new Document("_id", "a"), new Document("$set", new Document("state", "updated")))
                    .getModifiedCount()).isOne();
            assertThat(lookup.matching(id, readable.generation(), 1, required, byId, firstRow)).isEmpty();

            var applied = pending.confirmWrite("job", write);
            assertThatThrownBy(() -> store.confirmUpdates(pending, List.of("a", "lost-after-check")))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsEntry("field", "replicaUpdateMatch");
                    });
            assertThat(store.load(id)).contains(pending);
            assertThat(store.confirmUpdates(pending, List.of("a"))).isTrue();
            assertThat(store.confirmUpdates(pending, List.of("a"))).isTrue();
            assertThat(store.replace(pending, applied)).isTrue();
            assertThat(store.load(id)).contains(applied);
            assertThat(applied.generation()).isEqualTo(readable.generation());
            assertThat(applied.collection()).isEqualTo(readable.collection());
            var expected = Map.<String, Object>of("_id", "a", "category", 10, "state", "updated");
            assertThat(store.precedingRows(applied, List.of("a"))).containsExactly(expected);
            assertThat(lookup.matching(id, readable.generation(), 1, required, byId, firstRow))
                    .contains(List.of(expected));
            assertThat(lookup.matching(id, readable.generation(), 1, required, List.of("category"),
                    List.of(Map.of("category", 10))).orElseThrow())
                    .containsExactlyInAnyOrder(expected, Map.of("_id", "b", "category", 10));
            assertThat(store.targetExists(applied)).isTrue();
            assertThatThrownBy(() -> store.targetExists(readable)).isInstanceOf(TapstateException.class);

            physical.drop();
            assertThat(store.targetExists(applied)).isFalse();
            assertThat(store.load(id)).contains(applied);
            assertThat(lookup.matching(id, 1, 1, -1, List.of("_id"), List.of(Map.of("_id", "a")))).isEmpty();
        });
    }

    @Test void boundedReplicaReadsWaitForAFirstBuildAndPreserveCursorOrderWhenReady() {
        withFixture(f -> {
            var control = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var lookup = (io.tapstate.spi.store.SrsReplicaLookup.Bounded) f.domain.srsReplicaLookup(f.scope, ACTIVE);
            var id = new SrsReplicaId(f.scope, "source", CHAIN, "sales", "", "items");
            var anchor = new SrsTableCheckpoint(new SrsModelKey(CHAIN, "items", f.scope.cacheIncarnation(), 1, 0), -1);
            var relation = List.of("orderId");
            var order = List.<Map<String, Object>>of(Map.of("orderId", 101));
            var reserved = control.reserveFirst(id, 1);
            var building = reserved.startBuild("job", 1, anchor);
            assertThat(control.replace(reserved, building)).isTrue();
            var physical = f.database.getCollection(reserved.collection());
            physical.createIndex(new Document("orderId", 1));
            physical.insertMany(java.util.stream.IntStream.range(0, 70)
                    .mapToObj(i -> new Document("_id", 1000 - i).append("orderId", 101))
                    .toList());
            physical.insertOne(new Document("_id", 2000).append("orderId", 102));

            assertThat(lookup.matchingWithin(id, 1, 1, -1, relation, order, 70, 10000)).isEmpty();
            var chasing = building.finishScan("job", anchor);
            assertThat(control.replace(building, chasing)).isTrue();
            assertThat(lookup.matchingWithin(id, 1, 1, -1, relation, order, 70, 10000)).isEmpty();
            var ready = chasing.publishReady("job");
            assertThat(control.replace(chasing, ready)).isTrue();
            var cursorOrder = physical.find(new Document("orderId", new Document("$eq", 101)))
                    .hint(new Document("orderId", 1)).limit(71).batchSize(64)
                    .map(row -> row.get("_id")).into(new java.util.ArrayList<>());
            assertThat(cursorOrder).hasSize(70).doesNotHaveDuplicates();
            assertThat(lookup.matchingWithin(id, 1, 1, -1, relation, order, 70, 10000).orElseThrow().rows())
                    .extracting(row -> row.get("_id")).containsExactlyElementsOf(cursorOrder);
            var existing = (io.tapstate.spi.store.SrsReplicaLookup.Bounded) f.domain.srsReplicaLookup(f.scope, ACTIVE);
            assertThat(existing.matchingWithin(id, 1, 1, -1, relation, order, 70, 10000))
                    .isEqualTo(lookup.matchingWithin(id, 1, 1, -1, relation, order, 70, 10000));
            assertThat(existing.matchingWithin(id, 1, 1, 0, relation, order, 70, 10000)).isEmpty();
            assertThat(existing.matchingWithin(id, 2, 1, -1, relation, order, 70, 10000)).isEmpty();
            var exceeded = new io.tapstate.spi.store.SrsReplicaLookup.Batch(List.of(), true);
            assertThat(existing.matchingWithin(id, 1, 1, -1, relation, order, 69, 10000)).contains(exceeded);
            assertThat(existing.matchingWithin(id, 1, 1, -1, relation, order, 70, 1)).contains(exceeded);
            assertThat(existing.matchingWithin(id, 1, 1, -1, relation,
                    List.of(Map.of("orderId", 999)), 70, 10000))
                    .contains(new io.tapstate.spi.store.SrsReplicaLookup.Batch(List.of(), false));
        });
    }

    @Test void collidingReplicaNamesStayIsolatedOnTheLongestCacheDatabaseName() {
        withFixture("_" + "f".repeat(20), f -> {
            var store = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var first = new SrsReplicaId(f.scope, "source", CHAIN, "sales", "", "orders");
            var other = new SrsReplicaId(f.scope, "source", "separate-binding", "sales", "", "orders");
            var original = store.reserveFirst(other, 1);
            String collision = first.shortName(0);
            assertThat(original.collection()).isNotEqualTo(collision);
            assertThat(f.database.getName().getBytes(java.nio.charset.StandardCharsets.UTF_8)).hasSize(63);

            // Seed a valid stored mapping that won the first short-name candidate before this reservation.
            var controls = SystemCollections.SRS_REPLICA_CONTROL.on(f.database);
            assertThat(controls.updateOne(new Document("collection", original.collection()),
                    new Document("$set", new Document("collection", collision))).getModifiedCount()).isOne();
            var occupied = store.load(other).orElseThrow();
            assertThat(occupied.collection()).isEqualTo(collision);
            var alternate = store.reserveFirst(first, 1);
            assertThat(alternate.collection()).isEqualTo(first.shortName(1)).isNotEqualTo(occupied.collection());

            var readyReplicas = new ArrayList<SrsReplicaControl>();
            for (var replica : List.of(occupied, alternate)) {
                assertThat(replica.collection().getBytes(java.nio.charset.StandardCharsets.UTF_8)).hasSize(29);
                String binding = replica.id().captureBinding();
                var point = new SrsTableCheckpoint(new SrsModelKey(binding, "orders", f.scope.cacheIncarnation(), 1, 0), -1);
                var building = replica.startBuild("job", 1, point);
                assertThat(store.replace(replica, building)).isTrue();
                var physical = f.database.getCollection(replica.collection());
                assertThat(physical.getNamespace().getFullName()).isEqualTo(f.database.getName() + "." + replica.collection());
                physical.createIndex(new Document("category", 1));
                physical.insertOne(new Document("_id", "same-row").append("category", 10).append("binding", binding));
                var catchingUp = building.finishScan("job", point);
                assertThat(store.replace(building, catchingUp)).isTrue();
                var ready = catchingUp.publishReady("job");
                assertThat(store.replace(catchingUp, ready)).isTrue();
                readyReplicas.add(ready);
            }

            var reopened = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var lookup = f.domain.srsReplicaLookup(f.scope, ACTIVE);
            for (var replica : readyReplicas) {
                assertThat(reopened.load(replica.id())).contains(replica);
                assertThat(reopened.reserveFirst(replica.id(), 1)).isEqualTo(replica);
                Map<String, Object> expected = Map.of("_id", "same-row", "category", 10, "binding", replica.id().captureBinding());
                assertThat(lookup.matching(replica.id(), replica.generation(), replica.keyVersion(), -1,
                        List.of("_id"), List.of(Map.of("_id", "same-row")))).contains(List.of(expected));
                assertThat(lookup.matching(replica.id(), replica.generation(), replica.keyVersion(), -1,
                        List.of("category"), List.of(Map.of("category", 10)))).contains(List.of(expected));
            }
        });
    }

    @Test void replicaBuildKeepsUnreadLogUntilItsDurableAcknowledgementAdvances() {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope, ACTIVE);
            var model = f.model();
            stores.chains().prepare(CHAIN, "retention", f.capture);
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
            stores.models().publish(model, f.capture);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            stores.log().store(RING, 0, new SrsLogRecord("first", Op.INSERT, 1, null, Map.of("id", 1), 0, f.capture, 1));
            stores.log().store(RING, 1, new SrsLogRecord("second", Op.INSERT, 2, null, Map.of("id", 2), 0, f.capture, 1));
            var controls = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var replica = new SrsReplicaId(f.scope, "source", "capture", "sales", "", "orders");
            var reserved = controls.reserveFirst(replica, 1);
            var building = reserved.startBuild("job", 1, new SrsTableCheckpoint(model.key(), -1));
            stores.chains().setRetentionPolicy(CHAIN, 0, Map.of("orders", 7), false, f.capture).orElseThrow();
            assertThat(controls.beginBuild(reserved, building)).isTrue();
            stores.log().trim(RING, 1, f.capture);
            assertThat(stores.log().load(RING, 0)).isPresent();

            var chasing = building.finishScan("job", new SrsTableCheckpoint(model.key(), 1));
            assertThat(controls.replace(building, chasing)).isTrue();
            var write = new SrsReplicaControl.Write("first-replay", 0);
            var pending = chasing.beginWrite("job", write);
            assertThat(controls.replace(chasing, pending)).isTrue();
            assertThat(controls.replace(pending, pending.confirmWrite("job", write))).isTrue();
            stores.log().trim(RING, 1, f.capture);

            assertThat(stores.log().bounds(RING).trimmedThrough()).isZero();
            assertThat(stores.log().load(RING, 0)).isEmpty();
            assertThat(stores.log().load(RING, 1)).isPresent();
        });
    }

    @Test void firstReplicaBuildWaitsForADurableAnchorPastAnExpiredPrefix() {
        withFixture(f -> {
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            var model = f.model();
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
            stores.models().publish(model, f.capture);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();

            var controls = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var id = new SrsReplicaId(f.scope, "source", "capture", "sales", "", "orders");
            var reserved = controls.reserveFirst(id, 1);
            var placement = new SrsReplicaControl.Placement("a".repeat(64), "a".repeat(64));
            var placed = reserved.place(placement);
            assertThat(controls.placeDrained(Map.of(reserved, placed))).isTrue();
            var chain = SystemCollections.SRS_CHAINS.on(f.database);
            var chainKey = new Document("_id", CHAIN);
            var beforeCheckpoint = chain.find(chainKey).first();
            assertThatThrownBy(() -> controls.beginInitialBuild(placed, "writer", 1, CHAIN))
                    .isInstanceOf(SrsReplicaControlStore.InitialBuildDeferred.class);
            assertThat(controls.load(id)).contains(placed);
            assertThat(chain.find(chainKey).first()).isEqualTo(beforeCheckpoint);

            var quiet = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 0), "quiet"),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), -1)));
            assertThat(stores.chains().checkpoint(CHAIN, 0, quiet, f.capture)).isPresent();
            var now = Instant.now();
            stores.log().storeAll(RING, 0, List.of(
                    new SrsLogRecord("expired", Op.INSERT, now.minus(Duration.ofDays(2)).toEpochMilli(),
                            null, Map.of("id", 1), 0, f.capture, 1),
                    new SrsLogRecord("retained", Op.INSERT, now.toEpochMilli(),
                            null, Map.of("id", 2), 0, f.capture, 1)));
            var policy = stores.chains().setRetentionPolicy(CHAIN, 0, Map.of("orders", 1), false, f.capture).orElseThrow();
            stores.log().trimExpired(CHAIN, RING, "orders", policy.revision(), now, f.capture);
            assertThat(stores.log().bounds(RING).trimmedThrough()).isZero();
            assertThat(stores.log().load(RING, 0)).isEmpty();
            var beforeDeferred = chain.find(chainKey).first();
            assertThatThrownBy(() -> controls.beginInitialBuild(placed, "writer", 1, CHAIN))
                    .isInstanceOf(SrsReplicaControlStore.InitialBuildDeferred.class);
            assertThat(controls.load(id)).contains(placed);
            assertThat(chain.find(chainKey).first()).isEqualTo(beforeDeferred);

            var anchor = new SrsTableCheckpoint(model.key(), 0);
            var current = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "expired"),
                    Map.of("orders", anchor));
            assertThat(stores.chains().checkpoint(CHAIN, 1, current, f.capture)).isPresent();
            var installed = controls.beginInitialBuild(placed, "writer", 1, CHAIN).orElseThrow();
            assertThat(installed).isEqualTo(placed.startBuild("writer", 1, anchor));
            assertThat(controls.load(id)).contains(installed);
            var afterInstall = chain.find(chainKey).first();
            assertThat(controls.beginInitialBuild(placed, "writer", 1, CHAIN)).contains(installed);
            assertThat(controls.beginInitialBuild(placed, "other-writer", 1, CHAIN)).isEmpty();
            assertThat(controls.load(id)).contains(installed);
            assertThat(chain.find(chainKey).first()).isEqualTo(afterInstall);

            stores.log().trim(RING, 1, f.capture);
            assertThat(stores.log().bounds(RING).trimmedThrough()).isZero();
            assertThat(stores.log().load(RING, 1)).isPresent();

            var wrongBinding = new SrsReplicaId(f.scope, "source", "different-capture", "sales", "", "orders");
            var other = controls.reserveFirst(wrongBinding, 1);
            var beforeRefusal = chain.find(chainKey).first();
            assertThatThrownBy(() -> controls.beginInitialBuild(other, "writer", 1, CHAIN))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(controls.load(wrongBinding)).contains(other);
            assertThat(chain.find(chainKey).first()).isEqualTo(beforeRefusal);

            var later = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 2), "retained"),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), 1)));
            assertThat(stores.chains().checkpoint(CHAIN, 2, later, f.capture)).isPresent();
            var bounds = SystemCollections.SRS_LOG_BOUNDS.on(f.database);
            assertThat(bounds.updateOne(new Document("_id", MongoSrsLogStore.boundsId(RING)),
                    new Document("$set", new Document("largestSequence", 0L))).getModifiedCount()).isOne();
            var anotherId = new SrsReplicaId(f.scope, "other-source", "capture", "sales", "", "orders");
            var another = controls.reserveFirst(anotherId, 1);
            var beforeInvalidCheckpoint = chain.find(chainKey).first();
            assertThatThrownBy(() -> controls.beginInitialBuild(another, "writer", 1, CHAIN))
                    .isInstanceOf(TapstateException.class);
            assertThat(controls.load(anotherId)).contains(another);
            assertThat(chain.find(chainKey).first()).isEqualTo(beforeInvalidCheckpoint);
        });
    }

    @Test void checkpointAndEveryCoveredVectorCommitTogetherOrRollBackTogether() {
        withFixture(f -> {
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            var chains = stores.chains();
            var tables = Set.of("orders");
            chains.requestTables(CHAIN, tables, f.capture);
            assertThat(chains.openEpoch(CHAIN, 0, f.capture)).hasValue(1);
            var model = f.model();
            stores.models().publish(model, f.capture);
            assertThat(chains.publishServingTables(CHAIN, 1, tables, f.capture)).isTrue();
            var seam = new SrsCaptureCheckpoint(new ChainPosition(SourceOrder.snapshotRow(1), "start"),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), -1)));
            var original = chains.checkpoint(CHAIN, 0, seam, f.capture).orElseThrow();
            stores.log().storeAll(RING, 0, List.of(
                    new SrsLogRecord("one", Op.INSERT, 1, null, Map.of("id", 1), 0, f.capture, 1),
                    new SrsLogRecord("two", Op.INSERT, 2, null, Map.of("id", 2), 0, f.capture, 1)));
            var first = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "one"),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), 0)));
            var second = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 2), "two"),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), 1)));
            var group = List.of(first, second);
            var rows = SystemCollections.SRS_BATCH_CHECKPOINTS.on(f.database);
            var conflict = new Document("chain", CHAIN).append("epoch", 1L).append("batch", 2L);
            rows.insertOne(new Document("_id", conflict).append("token", "conflict"));
            assertThatThrownBy(() -> chains.checkpointWithIndex(CHAIN, 1, group, f.capture))
                    .isInstanceOf(TapstateException.class);
            assertThat(chains.load(CHAIN)).contains(original);
            assertThat(rows.countDocuments()).isOne();
            assertThat(stores.batchCheckpoints().exact(CHAIN, "capture", "one", tables)).isEmpty();
            assertThat(rows.deleteOne(new Document("_id", conflict)).getDeletedCount()).isOne();
            assertThatThrownBy(() -> chains.checkpointWithIndex(CHAIN, 1, List.of(second), f.capture))
                    .isInstanceOf(TapstateException.class);
            assertThat(chains.load(CHAIN)).contains(original);
            var saved = chains.checkpointWithIndex(CHAIN, 1, group, f.capture).orElseThrow();
            var reopened = f.domain.runtimeSrs(f.scope, ACTIVE);
            assertThat(reopened.chains().checkpointWithIndex(CHAIN, 1, group, f.capture)).contains(saved);
            assertThat(reopened.chains().load(CHAIN).orElseThrow().checkpoint()).isEqualTo(second);
            assertThat(reopened.batchCheckpoints().exact(CHAIN, "capture", "one", tables)).contains(Map.of("orders", 0L));
            assertThat(reopened.batchCheckpoints().exact(CHAIN, "capture", "two", tables)).contains(Map.of("orders", 1L));
            assertThat(rows.countDocuments()).isEqualTo(2);
            assertThat(rows.find().into(new ArrayList<>())).allSatisfy(row ->
                    assertThat(row.getDate("committedAt").toInstant()).isEqualTo(saved.checkpointAt()));
            rows.deleteOne(new Document("_id", conflict));
            assertThatThrownBy(() -> chains.checkpointWithIndex(CHAIN, 1, group, f.capture))
                    .isInstanceOf(TapstateException.class);
            assertThat(rows.countDocuments()).isOne();
        });
    }

    @Test void logManagementUsesCommittedBatchesAndPrunesAnExpiredPrefixBeforeAnUnexpiredEvent() {
        withFixture(f -> {
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            var model = f.model();
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
            stores.models().publish(model, f.capture);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            var now = Instant.now();
            var fresh = now.toEpochMilli();
            var old = now.minus(Duration.ofDays(3)).toEpochMilli();
            var events = List.of(new SrsLogRecord("first", Op.INSERT, old, null, Map.of("id", 1), 0, f.capture, 1),
                    new SrsLogRecord("second", Op.INSERT, fresh, null, Map.of("id", 2), 0, f.capture, 1),
                    new SrsLogRecord("last", Op.INSERT, old - 1, null, Map.of("id", 3), 0, f.capture, 1));
            var first = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "first"),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), 0)));
            var last = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 3), "last"),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), 2)));
            stores.log().storeAll(RING, 0, events);
            stores.log().storeAll(RING, 0, events);
            var today = LocalDate.ofInstant(now, ZoneOffset.UTC);
            assertThat(stores.log().dailyCounts(RING, today.minusDays(1), today)).containsExactlyEntriesOf(Map.of(today, 3L));

            var index = stores.batchCheckpoints();
            assertThatThrownBy(() -> index.index(CHAIN, f.capture, List.of(first), last, now)).isInstanceOf(TapstateException.class);
            assertThat(index.exact(CHAIN, "capture", "first", Set.of("orders"))).isEmpty();
            var saved = stores.chains().checkpoint(CHAIN, 0, last, f.capture).orElseThrow();
            index.index(CHAIN, f.capture, List.of(first, last), last, saved.checkpointAt());
            index.index(CHAIN, f.capture, List.of(first, last), last, saved.checkpointAt());
            assertThat(SystemCollections.SRS_BATCH_CHECKPOINTS.on(f.database).countDocuments()).isEqualTo(2);
            assertThat(index.exact(CHAIN, "capture", "first", Set.of("orders"))).contains(Map.of("orders", 0L));
            assertThat(index.exact(CHAIN, "capture", "older-token", Set.of("orders"))).isEmpty();
            assertThat(index.exact(CHAIN, "different-capture", "first", Set.of("orders"))).isEmpty();

            var shortPolicy = stores.chains().setRetentionPolicy(CHAIN, 0, Map.of("orders", 1), false, f.capture).orElseThrow();
            var relaxed = stores.chains().setRetentionPolicy(CHAIN, shortPolicy.revision(), Map.of("orders", 7), false, f.capture).orElseThrow();
            stores.log().trimExpired(CHAIN, RING, "orders", shortPolicy.revision(), now, f.capture);
            assertThat(stores.log().bounds(RING).trimmedThrough()).isEqualTo(-1);
            var reduced = stores.chains().setRetentionPolicy(CHAIN, relaxed.revision(), Map.of("orders", 1), false, f.capture).orElseThrow();
            stores.log().trimExpired(CHAIN, RING, "orders", reduced.revision(), now, f.capture);
            assertThat(stores.log().bounds(RING)).isEqualTo(new SrsLogBounds(2, 0, old, true));
            assertThat(stores.log().readBatch(RING, 1, 2).records().keySet()).containsExactly(1L, 2L);
            assertThatThrownBy(() -> stores.log().store(RING, 0, events.getFirst())).isInstanceOf(TapstateException.class);
            assertThat(stores.log().load(RING, 0)).isEmpty();
            assertThat(stores.log().dailyCounts(RING, today, today)).containsEntry(today, 3L);
            var detail = stores.log().details(RING, 7).orElseThrow();
            assertThat(detail.collection()).isEqualTo("srs_events");
            assertThat(detail.collectionRows()).isEqualTo(2L);
            assertThat(detail.collectionBytes()).isPositive();
            assertThat(detail.firstReadable()).isEqualTo(1L);
            assertThat(detail.largestWritten()).isEqualTo(2L);
            assertThat(detail.firstEventTime()).isEqualTo(fresh);
            assertThat(detail.lastEventTime()).isEqualTo(old - 1);
            assertThat(detail.dailyCounts()).containsEntry(today, 3L);

            var batchRows = SystemCollections.SRS_BATCH_CHECKPOINTS.on(f.database);
            var retainedBatch = batchRows.find().first();
            for (int batch = 10; batch < 266; batch++) {
                var row = new Document(retainedBatch);
                row.put("_id", new Document("chain", CHAIN).append("epoch", 1L).append("batch", (long) batch));
                row.put("token", "seed-" + batch);
                row.put("tokenHash", new org.bson.types.Binary(new byte[] {(byte) batch, (byte) (batch >> 8)}));
                batchRows.insertOne(row);
            }
            index.prune(CHAIN, reduced.revision(), saved.checkpointAt(), f.capture);
            for (int pass = 0; pass < 4; pass++) {
                var arriving = new ArrayList<Document>();
                for (int offset = 0; offset < 128; offset++) {
                    var row = new Document(retainedBatch);
                    row.put("_id", new Document("chain", CHAIN).append("epoch", 1L)
                            .append("batch", 1000L + pass * 128 + offset));
                    row.put("token", "arriving-" + pass + "-" + offset);
                    row.put("tokenHash", new org.bson.types.Binary(new byte[] {42, (byte) pass, (byte) offset, 99}));
                    arriving.add(row);
                }
                batchRows.insertMany(arriving);
                index.prune(CHAIN, reduced.revision(), saved.checkpointAt().plus(Duration.ofDays(2)), f.capture);
            }
            assertThat(index.exact(CHAIN, "capture", "first", Set.of("orders"))).isEmpty();
            assertThat(stores.chains().statuses(Set.of(CHAIN, "unused-chain")))
                    .containsExactlyEntriesOf(Map.of(CHAIN, new SrsChainStore.Status(f.capture.key().resourceId(), true, false)));
            SystemCollections.SRS_BATCH_CHECKPOINTS.on(f.database).dropIndex(MongoSrsBatchCheckpointStore.TOKEN_INDEX);
            assertThatThrownBy(() -> index.exact(CHAIN, "capture", "last", Set.of("orders"))).isInstanceOf(TapstateException.class);
            assertThat(stores.chains().load(CHAIN).orElseThrow().checkpoint()).isEqualTo(last);
            assertThat(SystemCollections.SRS_EVENTS.on(f.database)
                    .deleteOne(new Document("_id", MongoSrsLogStore.key(RING, 2))).getDeletedCount()).isOne();
            var chains = SystemCollections.SRS_CHAINS.on(f.database);
            assertThat(chains.updateOne(new Document("_id", CHAIN), new Document("$currentDate",
                    new Document("checkpointAt", true))).getModifiedCount()).isOne();
            assertThatThrownBy(() -> stores.chains().statuses(Set.of(CHAIN, "unused-chain")))
                    .isInstanceOf(TapstateException.class);
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void expirationStopsAtInvalidTimes(boolean missing) {
        withFixture(f -> {
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            stores.chains().openEpoch(CHAIN, 0, f.capture).orElseThrow();
            stores.models().publish(f.model(), f.capture);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            var policy = stores.chains().setRetentionPolicy(CHAIN, 0, Map.of("orders", 1), false, f.capture).orElseThrow();
            var old = new SrsLogRecord("old", Op.INSERT, 1, null, Map.of("id", 1), 0, f.capture, 1);
            stores.log().storeAll(RING, 0, Collections.nCopies(3, old));
            var rows = SystemCollections.SRS_EVENTS.on(f.database);
            var key = new Document("_id", MongoSrsLogStore.key(RING, 1L));
            var invalid = new Document(missing ? "$unset" : "$set", new Document("ts", -1L));
            assertThat(rows.updateOne(key, invalid).getModifiedCount()).isOne();
            stores.log().trimExpired(CHAIN, RING, "orders", policy.revision(), Instant.now(), f.capture);
            assertThat(stores.log().bounds(RING).trimmedThrough()).isZero();
            assertThat(rows.countDocuments(key)).isOne();
            assertThat(stores.log().load(RING, 2)).isPresent();
        });
    }

    @Test void legacyZeroTimesExpireOnlyInTheEligiblePrefixWithoutMovingTheConsumerAck() {
        withFixture(f -> {
            var pipeline = f.pipeline();
            f.domain.prepareSrsLogManagement(f.scope, ACTIVE);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
            stores.models().publish(f.model(), f.capture);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();

            var firstPass = Instant.parse("2026-01-05T00:00:00Z");
            long barrier = firstPass.minus(Duration.ofHours(12)).toEpochMilli();
            long retained = firstPass.minus(Duration.ofHours(1)).toEpochMilli();
            stores.log().storeAll(RING, 0, List.of(
                    new SrsLogRecord("oldest", Op.INSERT, barrier, null, Map.of("id", 1), 0, f.capture, 1),
                    new SrsLogRecord("barrier", Op.INSERT, barrier, null, Map.of("id", 2), 0, f.capture, 1),
                    new SrsLogRecord("old-behind-barrier", Op.INSERT, barrier, null, Map.of("id", 3), 0, f.capture, 1),
                    new SrsLogRecord("retained", Op.INSERT, retained, null, Map.of("id", 4), 0, f.capture, 1),
                    new SrsLogRecord("last", Op.INSERT, retained + 1, null, Map.of("id", 5), 0, f.capture, 1)));
            var physicalRows = SystemCollections.SRS_EVENTS.on(f.database);
            for (long sequence : List.of(0L, 2L)) {
                var key = new Document("_id", MongoSrsLogStore.key(RING, sequence));
                // Current capture refuses zero source times, so seed legacy BSON after initializing the valid ring.
                assertThat(physicalRows.updateOne(key, new Document("$set", new Document("ts", 0L)))
                        .getModifiedCount()).isOne();
            }

            var consumer = new SrsConsumerContext(f.consumer(), pipeline.scope().stateGeneration());
            var membership = stores.consumers().attach(consumer, 0, Set.of("orders"), pipeline.fence()).orElseThrow();
            var roster = Map.of("orders", List.of("writer"));
            var acknowledged = new ChainPosition(new SourceOrder(1, 0), "oldest");
            assertThat(stores.consumers().beginWriterRun(consumer, membership.revision(), "run", roster, pipeline.fence())).isTrue();
            assertThat(stores.consumers().advanceWriter(consumer, membership.revision(), "run", "orders", "writer",
                    new WriterProgress(acknowledged.order(), acknowledged), pipeline.fence())).isTrue();
            var original = stores.consumers().progress(consumer).orElseThrow();
            assertThat(original.cursor().sinkAcked()).isEqualTo(acknowledged);
            assertThat(original.ringDoneThrough()).containsEntry("orders", 0L);
            var policy = stores.chains().setRetentionPolicy(CHAIN, 0, Map.of("orders", 1), false, f.capture).orElseThrow();

            stores.log().trimExpired(CHAIN, RING, "orders", policy.revision(), firstPass, f.capture);
            assertThat(stores.log().bounds(RING)).isEqualTo(new SrsLogBounds(4, 0, 0, false));
            assertThat(physicalRows.countDocuments()).isEqualTo(4);
            var firstBatch = stores.log().readBatch(RING, 1, 4);
            assertThat(firstBatch.records().keySet()).containsExactly(1L, 2L, 3L, 4L);
            assertThat(firstBatch.records().get(2L).ts()).isZero();
            assertThat(stores.consumers().progress(consumer)).contains(original);

            stores.log().trimExpired(CHAIN, RING, "orders", policy.revision(), firstPass.plus(Duration.ofHours(13)), f.capture);
            assertThat(stores.log().bounds(RING)).isEqualTo(new SrsLogBounds(4, 2, barrier, false));
            assertThat(physicalRows.countDocuments()).isEqualTo(2);
            assertThat(stores.log().readBatch(RING, 1, 4).records().keySet()).containsExactly(3L, 4L);
            assertThat(stores.consumers().progress(consumer)).contains(original);
        });
    }

    @Test void replicaSettingsKeepDisabledKeysInConfigAndRejectAnOutdatedDependencyRead() {
        withFixture(f -> {
            var config = f.configuration.srsReplicaSettings();
            var id = new SrsReplicaSettingsStore.Identity("crm", "capture", "sales", "", "orders");
            var source = new SourceResource("crm", null, "mongodb", Map.of("uri", "mongodb://source.invalid/sales"),
                    io.tapstate.core.model.SourceMode.CDC, null, null, null);
            assertThat(f.configuration.artifacts().create(source)).isEqualTo(ArtifactMutation.CREATED);
            var discovered = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.DISCOVERED, List.of("id"));
            var selected = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.SELECTED, List.of("sku", "tenant"));
            var revision = SystemCollections.CONFIGURATION_VERSION.on(f.configDatabase);
            assertThat(config.get(id)).isEmpty();
            assertThat(config.compareAndSave(id, ConfigurationVersion.revision(revision.find().first()), false, discovered)).isEmpty();
            long before = ConfigurationVersion.revision(revision.find().first());
            var enabled = config.compareAndSave(id, before, true, discovered).orElseThrow();
            assertThat(enabled).isEqualTo(new SrsReplicaSettingsStore.Settings(id, true, discovered, 1));
            var disabled = new SourceResource(source.id(), source.metadata(), source.connector(), source.config(),
                    source.mode(), source.tables(), new io.tapstate.core.model.Srs(null, null, null, null, false), null);
            var sourceHash = io.tapstate.core.model.canonical.CanonicalHash.of(source);
            assertThatThrownBy(() -> f.configuration.artifacts().replace(source.id(), sourceHash, disabled))
                    .isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(StoreError.SRS_HAS_ENABLED_REPLICAS));
            assertThatThrownBy(() -> f.configuration.artifacts().delete(source.id(), sourceHash))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(StoreError.SRS_HAS_ENABLED_REPLICAS);
                        assertThat(error.args()).containsEntry("tables", List.of("orders"));
                    });
            assertThat(f.configuration.artifacts().get(source.id())).isPresent();
            assertThat(config.get(id)).contains(enabled);
            assertThat(config.compareAndSave(id, before, false, selected)).isEmpty();
            long after = ConfigurationVersion.revision(revision.find().first());
            assertThat(config.requestRebuild(enabled, before)).isEmpty();
            assertThat(config.requestRebuild(enabled, after)).contains(new SrsReplicaSettingsStore.Settings(id, true, discovered, 2));
            long rebuilt = ConfigurationVersion.revision(revision.find().first());
            assertThat(config.requestRebuild(enabled, rebuilt)).isEmpty();
            assertThat(config.compareAndSave(id, rebuilt, false, selected)).contains(new SrsReplicaSettingsStore.Settings(id, false, selected, 3));
            assertThat(f.configuration.artifacts().replace(source.id(), sourceHash, disabled)).isEqualTo(ArtifactMutation.REPLACED);
            assertThat(config.compareAndSave(id, ConfigurationVersion.revision(revision.find().first()), true, selected)).isEmpty();
            assertThat(f.configuration.srsReplicaSettings().get(id)).contains(new SrsReplicaSettingsStore.Settings(id, false, selected, 3));
            assertThat(SystemCollections.SRS_REPLICA_SETTINGS.on(f.configDatabase).countDocuments()).isOne();
            assertThat(f.database.listCollectionNames()).doesNotContain("srs_replica_settings");
        });
    }

    @Test void aSavedSourceCanCreateItsOriginalCaptureBeforeAnyBusinessPipeline() {
        withFixture(f -> {
            var source = new SourceResource("crm", null, "mongodb", Map.of("uri", "mongodb://source.invalid/sales"),
                    io.tapstate.core.model.SourceMode.CDC, null, null, null);
            assertThat(f.configuration.artifacts().create(source)).isEqualTo(ArtifactMutation.CREATED);
            var config = f.configuration.capturePreparations();
            var hash = io.tapstate.core.model.canonical.CanonicalHash.of(source);
            var claim = "a".repeat(64);
            var issued = (CaptureCreationResult.Issued) config.issueForSource(f.scope, source.id(), hash, claim, f.node);
            var prepares = f.domain.capturePreparations(f.scope, ACTIVE);
            var birth = prepares.createFirst(issued.creation());
            assertThat(birth.chain()).get().extracting(SrsChainState::epoch).isEqualTo(0L);
            assertThat(birth.preparation().chainId()).isEqualTo(io.tapstate.core.model.PipelineSourceConfig.chain(
                    io.tapstate.core.model.SourceRef.bare(source.id()), source));
            assertThat(config.issueForSource(f.scope, source.id(), hash, claim, f.node))
                    .isEqualTo(new CaptureCreationResult.AlreadyIssued(birth.preparation()));
            assertThat(config.readForSource(f.scope, source.id(), birth.preparation().captureId())).contains(birth.preparation());
            assertThat(config.readForSource(f.scope, "unrelated", birth.preparation().captureId())).isEmpty();
            assertThat(prepares.load(birth.preparation())).isEqualTo(birth);
            assertThat(SystemCollections.PIPELINE_INTENTS.on(f.configDatabase).countDocuments()).isZero();

            var key = new WorkloadClaimKey(f.scope.clusterId(), WorkloadClaimType.CAPTURE, birth.preparation().captureId());
            var absent = new WorkloadClaimKey(f.scope.clusterId(), WorkloadClaimType.CAPTURE, "absent-capture");
            var claims = f.domain.workloadClaims(f.scope);
            assertThat(claims.readAll(List.of(key, absent))).containsOnlyKeys(key);

            // A scoped bulk read must reject the same unreadable preparation as the point read.
            var documents = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database);
            var byKey = new Document("_id", MongoWorkloadClaimStore.id(key));
            assertThat(documents.updateOne(byKey, new Document("$unset", new Document("capturePreparation", "")))
                    .getModifiedCount()).isOne();
            code(() -> claims.readAll(List.of(key, absent)), IoError.DOCUMENT_UNREADABLE);
        });
    }

    @Test void stoppedLogPruningUsesANewTenureAndCannotOpenACaptureEpoch() {
        withFixture(f -> {
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            var model = f.model();
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
            stores.models().publish(model, f.capture);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            stores.log().store(RING, 0, new SrsLogRecord("token", Op.INSERT, 1, null, Map.of("id", 1), 0, f.capture, 1));
            var checkpoint = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "token"),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), 0)));
            assertThat(stores.chains().checkpoint(CHAIN, 0, checkpoint, f.capture)).isPresent();
            var config = Map.of("orders", 1);
            var policy = stores.chains().setRetentionPolicy(CHAIN, 0, config, false, f.capture).orElseThrow();
            assertThatThrownBy(() -> stores.chains().setRetentionPolicy(CHAIN, policy.revision(), config, true, f.capture))
                    .isInstanceOf(TapstateException.class);

            var claims = f.domain.workloadClaims(f.scope);
            assertThat(claims.release(claims.read(f.capture.key()).orElseThrow().claim())).isTrue();
            var held = claims.acquire(f.capture.key(), f.capture.owner(), 1, Duration.ofMinutes(2)).claim();
            var cleaner = WorkloadClaimFence.from(held);
            var stopped = stores.chains().setRetentionPolicy(CHAIN, policy.revision(), config, true, cleaner).orElseThrow();
            assertThat(stores.chains().trimOnlyChains(null, 8).chains()).containsExactly(new SrsChainStore.TrimOnlyChain(CHAIN,
                    f.capture.key().resourceId(), stopped));
            assertThatThrownBy(() -> stores.chains().openEpoch(CHAIN, 1, cleaner)).isInstanceOf(TapstateException.class);
            stores.log().trimExpired(CHAIN, RING, "orders", stopped.revision(), Instant.now(), cleaner);
            assertThat(stores.log().bounds(RING)).isEqualTo(new SrsLogBounds(0, 0, 1, true));
            assertThat(stores.chains().load(CHAIN).orElseThrow().checkpoint()).isEqualTo(checkpoint);

            assertThat(claims.release(held)).isTrue();
            var restarted = claims.acquire(f.capture.key(), f.capture.owner(), 1, Duration.ofMinutes(2)).claim();
            var reader = WorkloadClaimFence.from(restarted);
            assertThat(stores.chains().setRetentionPolicy(CHAIN, stopped.revision(), config, false, reader))
                    .isPresent().get().extracting(SrsRetentionPolicy::trimOnly).isEqualTo(false);
            assertThat(stores.chains().trimOnlyChains(null, 8).chains()).isEmpty();
            assertThat(stores.chains().openEpoch(CHAIN, 1, reader)).hasValue(2);
        });
    }

    @Test void failedTableExpansionCanRestoreTheOriginalSubscriptionOnlyBeforeModelPublication() {
        withFixture(f -> {
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            var chain = stores.chains();
            var model = f.model();
            chain.openServingEpoch(CHAIN, 0, Set.of("orders"), f.capture).orElseThrow();
            stores.models().publish(model, f.capture);
            stores.log().store(RING, 0, new SrsLogRecord("original", Op.INSERT, 1, null, Map.of("id", 1), 0, f.capture, 1));
            var checkpoint = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "original"),
                    Map.of("orders", new SrsTableCheckpoint(model.key(), 0)));
            var previous = chain.checkpoint(CHAIN, 0, checkpoint, f.capture).orElseThrow();
            var attempted = chain.openServingEpoch(CHAIN, 1, Set.of("orders", "customers"), f.capture).orElseThrow();
            var restored = chain.rollbackUnpublishedExpansion(previous, attempted, f.capture).orElseThrow();
            assertThat(restored.epoch()).isEqualTo(attempted.epoch());
            assertThat(restored.checkpoint()).isEqualTo(checkpoint);
            assertThat(restored.servingTables()).containsExactly("orders");
            assertThat(restored.requestedTables()).containsExactly("orders");

            var published = chain.openServingEpoch(CHAIN, restored.epoch(), Set.of("orders", "customers"), f.capture).orElseThrow();
            stores.models().publish(new SrsModel(new SrsModelKey(CHAIN, "customers", f.scope.cacheIncarnation(), published.epoch(), 0),
                    "customers-ring",
                    new SourceTable("customers", List.of(new SourceField("id", "integer")), List.of("id"), List.of()), 0), f.capture);
            assertThat(chain.rollbackUnpublishedExpansion(restored, published, f.capture)).isEmpty();
            assertThat(chain.load(CHAIN).orElseThrow().servingTables()).containsExactlyInAnyOrder("orders", "customers");
        });
    }

    @Test void admittedReadersDoNotRepeatTheBusinessIndexAudit() {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            var context = new SrsConsumerContext(f.consumer(), 1);
            stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            f.domain.verifyBusinessReady(f.scope);
            var states = f.domain.pipelineStates(prepared.scope(), prepared.fence(), ACTIVE);
            var observations = f.domain.pipelineObservations(prepared.scope(), prepared.fence(), ACTIVE);
            var at = java.time.Instant.parse("2026-11-16T00:00:00Z");
            var checkpoint = states.read("pipeline").orElseThrow();
            assertThat(states.compareAndSwap("pipeline", checkpoint.epoch(), "STOPPED", at))
                    .isInstanceOf(io.tapstate.core.lifecycle.CasOutcome.Applied.class);
            var stopped = new io.tapstate.core.lifecycle.Observation("pipeline", io.tapstate.core.lifecycle.PipelineState.STOPPED,
                    Map.of(), Map.of(), Map.of(), null, at, List.of());
            observations.save(stopped, checkpoint.epoch() + 1);
            var commands = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> commands.add(command + ":" + collection));
            try {
                assertThat(states.read("pipeline")).isPresent();
                assertThat(commands).containsExactly("aggregate:cache_identity");
                commands.clear();
                assertThat(observations.read("pipeline")).contains(stopped);
                assertReadBudget(commands, 5);
                commands.clear();
                assertThat(observations.refreshTerminal(stopped, checkpoint.epoch() + 1, at.plusSeconds(1))).isPresent();
                assertReadBudget(commands, 6);
                commands.clear();
                assertThat(f.domain.observationCursor(f.scope, context, ACTIVE)).isPresent();
                assertThat(commands.stream().filter(c -> c.startsWith("listIndexes:"))).isEmpty();
                assertThat(commands.stream().filter(c -> c.startsWith("listCollections:"))).isEmpty();
                assertThat(commands.stream().filter(c -> c.startsWith("commitTransaction:"))).hasSize(1);
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
        });
    }

    private static void assertReadBudget(List<String> commands, int count) {
        assertThat(commands).hasSize(count);
        assertThat(commands.stream().filter(c -> c.startsWith("listIndexes:"))).isEmpty();
        assertThat(commands.stream().filter(c -> c.startsWith("listCollections:"))).isEmpty();
        assertThat(commands.stream().filter(c -> c.startsWith("commitTransaction:"))).hasSize(1);
    }

    @ParameterizedTest @ValueSource(strings = {"observation-drop", "state-view", "cursor-drop", "retired", "generation", "claim", "guard"})
    void admittedReadersKeepNamespaceAndAuthorityChecks(String damage) {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            var context = new SrsConsumerContext(f.consumer(), 1);
            stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            var active = new AtomicBoolean(true);
            Runnable guard = () -> { if (!active.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); };
            var states = f.domain.pipelineStates(prepared.scope(), prepared.fence(), guard);
            var observations = f.domain.pipelineObservations(prepared.scope(), prepared.fence(), guard);
            f.domain.verifyBusinessReady(f.scope);
            assertThat(states.read("pipeline")).isPresent();
            assertThat(f.domain.observationCursor(f.scope, context, guard)).isPresent();
            Runnable read = () -> states.read("pipeline");
            IoError expected = IoError.DOCUMENT_UNREADABLE;
            switch (damage) {
                case "observation-drop" -> {
                    SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database).drop();
                    assertThat(observations.read("pipeline")).isEmpty();
                    return;
                }
                case "state-view" -> {
                    var state = SystemCollections.CACHE_PIPELINE_STATE.on(f.database);
                    f.database.getCollection("state_copy").insertOne(state.find().first());
                    state.drop();
                    f.database.createView(SystemCollections.CACHE_PIPELINE_STATE.collectionName(), "state_copy", List.of());
                    var checkpoint = states.read("pipeline").orElseThrow();
                    assertThatThrownBy(() -> states.compareAndSwap("pipeline", checkpoint.epoch(), "RUNNING", java.time.Instant.now()))
                            .isInstanceOfSatisfying(TapstateException.class, error -> {
                                assertThat(error.code()).isEqualTo(IoError.STORE_UNAVAILABLE);
                                assertThat(error.args().get("detail").toString()).contains("pipeline_state", "COLLECTION_TYPE");
                            });
                    assertThat(states.read("pipeline")).contains(checkpoint);
                    return;
                }
                case "cursor-drop" -> {
                    SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(f.database).drop();
                    read = () -> f.domain.observationCursor(f.scope, context, guard);
                }
                case "retired" -> {
                    SystemCollections.CACHE_IDENTITY.on(f.database).updateOne(new Document("_id", "cluster"),
                            new Document("$set", new Document("businessPhase", "RETIRED")));
                    expected = IoError.CACHE_BUSINESS_FENCED;
                    code(() -> f.domain.observationCursor(f.scope, context, guard), expected);
                }
                case "generation" -> {
                    SystemCollections.CACHE_PIPELINE_STATE.on(f.database).updateOne(new Document("_id", "pipeline"),
                            new Document("$set", new Document("scope.stateGeneration", 2L)));
                    expected = IoError.CACHE_BUSINESS_FENCED;
                }
                case "claim" -> {
                    SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database).updateOne(
                            new Document("_id", MongoWorkloadClaimStore.id(prepared.fence().key())),
                            new Document("$set", new Document("pipelineScope.stateGeneration", 2L)));
                    expected = IoError.WORKLOAD_CLAIM_FENCED;
                }
                default -> {
                    active.set(false);
                    expected = IoError.WORKLOAD_CLAIM_FENCED;
                    code(() -> f.domain.observationCursor(f.scope, context, guard), expected);
                }
            }
            code(read::run, expected);
        });
    }

    @Test void checkpointWritesLeaveIndexDriftToInspection() {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            var context = new SrsConsumerContext(f.consumer(), 1);
            stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            f.domain.verifyBusinessReady(f.scope);
            var states = f.domain.pipelineStates(prepared.scope(), prepared.fence(), ACTIVE);
            var checkpoint = states.read("pipeline").orElseThrow();
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database).createIndex(new Document("touchMillis", 1),
                    new IndexOptions().name("unexpected_ttl").expireAfter(10L, java.util.concurrent.TimeUnit.SECONDS));
            SystemCollections.SRS_CONSUMERS.on(f.database).dropIndex(SystemCollections.SRS_CONSUMERS.indexes().getFirst().indexName());
            assertThat(states.read("pipeline")).contains(checkpoint);
            assertThat(f.domain.observationCursor(f.scope, context, ACTIVE)).isPresent();
            assertThat(states.compareAndSwap("pipeline", checkpoint.epoch(), "RUNNING", java.time.Instant.now()))
                    .isInstanceOf(io.tapstate.core.lifecycle.CasOutcome.Applied.class);
            code(() -> f.domain.verifyBusinessReady(f.scope), IoError.DOCUMENT_UNREADABLE);
            assertThat(states.read("pipeline").orElseThrow().epoch()).isEqualTo(checkpoint.epoch() + 1);
            assertThat(f.domain.observationCursor(f.scope, context, ACTIVE)).isPresent();
        });
    }

    @Test void coherentRetentionUsesOneNativeTransactionAndKeepsItsCallerGuard() {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope, ACTIVE);
            var active = new AtomicBoolean(true);
            var consumers = stores.consumers().guardedBy(() -> {
                if (!active.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            });
            var fallback = (SrsChainStore) java.lang.reflect.Proxy.newProxyInstance(SrsChainStore.class.getClassLoader(),
                    new Class<?>[]{SrsChainStore.class}, (proxy, method, arguments) -> { throw new AssertionError("native retention must not reopen its chain"); });
            var commands = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> commands.add(command + ":" + collection));
            try {
                var read = consumers.retentionSnapshot(CHAIN, fallback);
                assertThat(read.chain().miningChainId()).isEqualTo(CHAIN);
                assertThat(read.topology().scope()).isEqualTo(f.scope);
                assertThat(commands.stream().filter(("find:" + SystemCollections.SRS_CHAINS.collectionName())::equals)).hasSize(1);
                assertThat(commands.stream().filter(value -> value.startsWith("commitTransaction:"))).hasSize(1);
                int before = commands.size();
                active.set(false);
                code(() -> consumers.retentionSnapshot(CHAIN, fallback), IoError.WORKLOAD_CLAIM_FENCED);
                assertThat(commands).hasSize(before);
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
        });
    }

    @Test void retentionFloorsUseOneSnapshotWithoutCatalogQueries() {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            var first = new SrsConsumerContext(f.consumer(), 1);
            var second = new SrsConsumerContext(new SrsConsumerKey(CHAIN, "pipeline", "second"), 1);
            stores.consumers().attach(first, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            stores.consumers().attach(second, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            assertThat(stores.consumers().startReadingAfter(first, 1, 0, "orders", 12, prepared.fence())).isTrue();
            assertThat(stores.consumers().startReadingAfter(second, 1, 0, "orders", 4, prepared.fence())).isTrue();
            assertThat(stores.consumers().advanceReadSequence(first, 1, "orders", 99, prepared.fence())).isTrue();
            assertThat(stores.consumers().advanceReadSequence(second, 1, "orders", 100, prepared.fence())).isTrue();
            var commands = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> commands.add(command + ":" + collection));
            try {
                assertThat(stores.consumers().retentionFloors(CHAIN, stores.chains())).hasValue(Map.of("orders", 4L));
                assertThat(commands.stream().filter(value -> value.startsWith("commitTransaction:")))
                        .as("topology and every confirmed floor share the original native snapshot").hasSize(1);
                assertThat(commands).noneMatch(value -> value.startsWith("listCollections:") || value.startsWith("listIndexes:"));
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
        });
    }

    @Test void coherentRetentionKeepsItsMissingRootDiagnosis() {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope, ACTIVE);
            var root = SystemCollections.SRS_CHAINS.on(f.database).find(new Document("_id", CHAIN)).first();
            assertThat(root).isNotNull();
            SystemCollections.SRS_CHAINS.on(f.database).deleteOne(new Document("_id", CHAIN));
            code(() -> stores.consumers().retentionSnapshot(CHAIN, stores.chains()), IoError.SRS_CHECKPOINT_UNPROVEN);
            SystemCollections.SRS_CHAINS.on(f.database).insertOne(root);
            SystemCollections.SRS_CONSUMERS.on(f.database).dropIndex(SystemCollections.SRS_CONSUMERS.indexes().getFirst().indexName());
            var original = stores.consumers().attached(CHAIN);
            assertThat(stores.consumers().retentionSnapshot(CHAIN, stores.chains()).topology()).isEqualTo(original);
        });
    }

    @Test void admittedObservationChecksAuthorityInOneTransactionWithoutCatalog() {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            var context = new SrsConsumerContext(f.consumer(), 1);
            stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            var commands = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> commands.add(command + ":" + collection));
            try {
                assertThat(f.domain.observationCursor(f.scope, context, ACTIVE)).isPresent();
                assertThat(commands.stream().filter(value -> value.startsWith("commitTransaction:")))
                        .as("admission and cursor proof belong to one snapshot").hasSize(1);
                assertThat(commands).noneMatch(value -> value.startsWith("listCollections:") || value.startsWith("listIndexes:"));
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
        });
    }

    @ParameterizedTest @ValueSource(strings = {"admission", "retired", "guard"})
    void combinedObservationKeepsFreshAdmissionAndCallerChecks(String damage) {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            var context = new SrsConsumerContext(f.consumer(), 1);
            stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            var active = new AtomicBoolean(true);
            Runnable guard = () -> { if (!active.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); };
            assertThat(f.domain.observationCursor(f.scope, context, guard)).isPresent();
            IoError expected = switch (damage) {
                case "admission" -> {
                    SystemCollections.CACHE_IDENTITY.on(f.database).updateOne(new Document("_id", "cluster"),
                            new Document("$unset", new Document("claimAdmissionFence", "")));
                    yield IoError.DOCUMENT_UNREADABLE;
                }
                case "retired" -> {
                    SystemCollections.CACHE_IDENTITY.on(f.database).updateOne(new Document("_id", "cluster"),
                            new Document("$set", new Document("businessPhase", "RETIRED")));
                    yield IoError.CACHE_BUSINESS_FENCED;
                }

                default -> { active.set(false); yield IoError.WORKLOAD_CLAIM_FENCED; }
            };
            code(() -> f.domain.observationCursor(f.scope, context, guard), expected);
        });
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void combinedRetentionRefusesMissingCursorOrPinnedModel(boolean missingModel) {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            stores.models().publish(f.model(), f.capture);
            var context = new SrsConsumerContext(f.consumer(), 1);
            var member = stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            assertThat(stores.consumers().pinSnapshot(context, member.revision(), 0,
                    new SrsSnapshotPin(1, "seam", Map.of("orders", f.model().key())), prepared.fence())).isTrue();
            assertThat(stores.consumers().retentionFloors(CHAIN, stores.chains())).hasValue(Map.of("orders", -1L));
            if (missingModel) SystemCollections.SRS_MODELS.on(f.database).deleteMany(new Document());
            else SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(f.database).deleteMany(new Document());
            var before = f.snapshot();
            assertThatThrownBy(() -> stores.consumers().retentionFloors(CHAIN, stores.chains()))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @ParameterizedTest @ValueSource(booleans = {true, false})
    void scopedSrsKeepsModelAndLogWritesWithoutCatalogQueries(boolean runtime) {
        withFixture(f -> {
            var prepared = f.pipeline();
            f.domain.verifyBusinessReady(f.scope);
            var index = SystemCollections.SRS_MODELS.indexes().getFirst();
            SystemCollections.SRS_MODELS.on(f.database).dropIndex(index.indexName());
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                var stores = runtime ? f.domain.runtimeSrs(f.scope, ACTIVE) : f.domain.srs(f.scope, ACTIVE);
                var model = f.model();
                stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
                assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
                assertThat(stores.models().publish(model, f.capture)).isEqualTo(model);
                assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
                var event = new SrsLogRecord("token", Op.INSERT, 1, null, Map.of("id", 1), 0, f.capture, 1);
                stores.log().store(RING, 0, event);
                assertThat(stores.log().load(RING, 0)).contains(event);
                var context = new SrsConsumerContext(f.consumer(), 1);
                var member = stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
                assertThat(stores.consumers().pinSnapshot(context, member.revision(), 0,
                        new SrsSnapshotPin(1, "seam", Map.of("orders", model.key())), prepared.fence())).isTrue();
                var snapshot = diagnostics.snapshot();
                assertThat(snapshot).containsEntry("complete", true);
                assertThat((List<?>) snapshot.get("mongo_groups")).noneSatisfy(group ->
                        assertThat(((Map<?, ?>) group).get("command")).isIn("listCollections", "listIndexes"));
            }
            assertThat(f.domain.inspectStructure(f.auth, new MongoReadBudget(Duration.ofSeconds(5))))
                    .anySatisfy(difference -> {
                        assertThat(difference.index()).isEqualTo(index.indexName());
                        assertThat(difference.problem()).isEqualTo(MongoStructureInspection.Problem.INDEX_MISSING);
                    });
        });
    }

    @Test void actualModelPublicationAndLogReadsSurviveReopeningOnlyTheCacheOwner() {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope,ACTIVE); var model = f.model();
            stores.chains().prepare(CHAIN,"retention",f.capture); stores.chains().requestTables(CHAIN,Set.of("orders"),f.capture);
            assertThat(stores.chains().openEpoch(CHAIN,0,f.capture)).hasValue(1);
            assertThat(stores.models().publish(model,f.capture)).isEqualTo(model);
            assertThat(stores.chains().publishServingTables(CHAIN,1,Set.of("orders"),f.capture)).isTrue();
            var event = new SrsLogRecord("token",Op.INSERT,1,null,Map.of("id",1),0,f.capture,1);
            stores.log().store(RING,0,event); assertThat(stores.log().load(RING,0)).contains(event);
            assertThat(stores.consumers().find(f.consumer())).isEmpty();
            try (var reopened = MongoCacheDomain.connect(f.endpoint,Duration.ofSeconds(5),"srs-reopen")) {
                var views = reopened.srs(f.scope,ACTIVE);
                assertThat(views.models().require(model.key())).isEqualTo(model);
                assertThat(views.log().load(RING,0)).contains(event); assertThat(views.chains().load(CHAIN).orElseThrow().epoch()).isEqualTo(1);
            }
            assertThat(f.configDatabase.listCollectionNames().into(new ArrayList<>())).doesNotContainAnyElementsOf(TABLES.stream().map(SystemCollections::collectionName).toList());
            code(() -> stores.log().store(RING,1,new SrsLogRecord("wrong-model",Op.INSERT,2,null,Map.of("id",2),1,f.capture,1)),IoError.SRS_EVENT_MODEL_UNAVAILABLE);
            assertThat(stores.log().load(RING,1)).isEmpty();
        });
    }

    @Test void aConsumerCannotInventAStateGenerationDifferentFromItsNativelyPreparedPipeline() {
        withFixture(f -> {
            var prepared = f.pipeline(); var stores = f.domain.srs(f.scope,ACTIVE); stores.chains().prepare(CHAIN,"retention",f.capture);
            var wrong = new SrsConsumerContext(f.consumer(),2); var before = f.snapshot();
            assertThatThrownBy(() -> stores.consumers().attach(wrong,0,Set.of("orders"),prepared.fence())).isInstanceOf(TapstateException.class);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void aRetainedConsumerCannotBorrowANewClaimAfterTheCurrentPipelineScopeChanged() {
        withFixture(f -> {
            var prepared = f.pipeline(); var stores = f.domain.srs(f.scope,ACTIVE); stores.chains().prepare(CHAIN,"retention",f.capture);
            var old = new SrsConsumerContext(f.consumer(),1); var held = stores.consumers().attach(old,0,Set.of("orders"),prepared.fence()).orElseThrow();
            var nextScope = new PipelineIntentScope(f.scope.clusterId(),f.scope.bindingVersion(),f.scope.cacheIncarnation(),"pipeline",2);
            // Simulate an already published CACHE generation replacement; this is not a recovery-entrypoint test.
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database).updateOne(new Document("_id","pipeline"),
                    new Document("$set",new Document("scope",MongoPipelinePreparationFacts.scope(nextScope))));
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database).updateOne(new Document("_id",MongoWorkloadClaimStore.id(prepared.fence().key())),
                    new Document("$set",new Document("pipelineScope",MongoPipelinePreparationFacts.scope(nextScope))));
            var claims = f.domain.workloadClaims(f.scope); var current = claims.acquirePipeline(nextScope,f.node.owner(),1,Duration.ofMinutes(2)).claim();
            var advanced = claims.advanceExecution(current,1,Set.of(f.node.owner().nodeId())).orElseThrow();
            var next = WorkloadClaimFence.from(advanced); assertThat(next.executionGeneration()).isGreaterThan(prepared.fence().executionGeneration());
            assertThat(f.domain.pipelineStates(nextScope).read("pipeline")).isPresent(); var before = f.snapshot();
            assertThatThrownBy(() -> stores.consumers().attach(old,held.revision(),Set.of("orders"),next)).isInstanceOf(TapstateException.class);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void aNewExecutionOfTheSamePreparedScopeCanReassertItsConsumerWithoutResettingProgress() {
        withFixture(f -> {
            var prepared = f.pipeline(); var stores = f.domain.srs(f.scope,ACTIVE); stores.chains().prepare(CHAIN,"retention",f.capture);
            var context = new SrsConsumerContext(f.consumer(),1);
            var first = stores.consumers().attach(context,0,Set.of("orders"),prepared.fence()).orElseThrow();
            assertThat(stores.consumers().beginWriterRun(context,first.revision(),"old-run",Map.of("orders",List.of("writer")),prepared.fence())).isTrue();
            assertThat(stores.consumers().advanceWriter(context,first.revision(),"old-run","orders","writer",
                    new WriterProgress(new io.tapstate.core.event.SourceOrder(1,4),new io.tapstate.core.event.ChainPosition(new io.tapstate.core.event.SourceOrder(1,4),"saved")),prepared.fence())).isTrue();
            assertThat(stores.consumers().advanceReadSequence(context,first.revision(),"orders",7,prepared.fence())).isTrue();
            var before = stores.consumers().progress(context).orElseThrow();
            var claims = f.domain.workloadClaims(f.scope); var retained = claims.acquirePipeline(prepared.scope(),f.node.owner(),1,Duration.ofMinutes(2)).claim();
            var current = WorkloadClaimFence.from(claims.advanceExecution(retained,1,Set.of(f.node.owner().nodeId())).orElseThrow());
            var next = stores.consumers().attach(context,first.revision(),Set.of("orders"),current).orElseThrow();
            assertThat(next.commandFence()).isEqualTo(current); assertThat(next.revision()).isEqualTo(first.revision()+1);
            var progress = stores.consumers().progress(context).orElseThrow();
            assertThat(progress.revision()).isEqualTo(before.revision()); assertThat(progress.cursor()).isEqualTo(before.cursor());
            assertThat(progress.writerRun()).isEqualTo(before.writerRun());
            assertThat(stores.consumers().advanceWriter(context,first.revision(),"old-run","orders","writer",
                    new WriterProgress(new io.tapstate.core.event.SourceOrder(1,9),null),current)).isFalse();
            assertThat(stores.consumers().beginWriterRun(context,next.revision(),"new-run",Map.of("orders",List.of("writer")),current)).isTrue();
            assertThat(stores.consumers().progress(context).orElseThrow().cursor()).isEqualTo(before.cursor());
        });
    }

    @Test void everyConsumerMutationWritesTheOriginalCurrentCheckpointFenceExactlyOnce() {
        withFixture(f -> {
            var prepared = f.pipeline(); var stores = f.domain.srs(f.scope,ACTIVE); stores.chains().prepare(CHAIN,"retention",f.capture);
            assertThat(stores.chains().openEpoch(CHAIN,0,f.capture)).hasValue(1); stores.models().publish(f.model(),f.capture);
            var context = new SrsConsumerContext(f.consumer(),1);
            long before = checkpointFence(f);
            var member = stores.consumers().attach(context,0,Set.of("orders"),prepared.fence()).orElseThrow();
            assertThat(checkpointFence(f)).isEqualTo(before+1); before = checkpointFence(f);
            var pin = new SrsSnapshotPin(1,"seam",Map.of("orders",f.model().key()));
            assertThat(stores.consumers().pinSnapshot(context,member.revision(),0,pin,prepared.fence())).isTrue();
            assertThat(checkpointFence(f)).isEqualTo(before+1); before = checkpointFence(f);
            assertThat(stores.consumers().beginWriterRun(context,member.revision(),"run",Map.of("orders",List.of("writer")),prepared.fence())).isTrue();
            assertThat(checkpointFence(f)).isEqualTo(before+1); before = checkpointFence(f);
            assertThat(stores.consumers().advanceWriter(context,member.revision(),"run","orders","writer",
                    new WriterProgress(io.tapstate.core.event.SourceOrder.snapshotRow(1),null),prepared.fence())).isTrue();
            assertThat(checkpointFence(f)).isEqualTo(before+1); before = checkpointFence(f);
            assertThat(stores.consumers().startReadingAfter(context,member.revision(),stores.consumers().progress(context).orElseThrow().revision(),"orders",-1,prepared.fence())).isTrue();
            assertThat(checkpointFence(f)).isEqualTo(before+1); before = checkpointFence(f);
            assertThat(stores.consumers().advanceReadSequence(context,member.revision(),"orders",0,prepared.fence())).isTrue();
            assertThat(checkpointFence(f)).isEqualTo(before+1); before = checkpointFence(f);
            assertThat(stores.consumers().detach(context,member.revision(),prepared.fence())).isPresent();
            assertThat(checkpointFence(f)).isEqualTo(before+1);
        });
    }
    private static long checkpointFence(Fixture f) {
        return SystemCollections.CACHE_PIPELINE_STATE.on(f.database).find(new Document("_id","pipeline")).first().getLong("runtimeWriteFence");
    }

    @Test void allCapturedFacetsAndFurtherFactoriesRefuseAClosedOwner() {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope,ACTIVE); f.domain.close();
            refuseReads(f,stores,IoError.CACHE_BUSINESS_FENCED);
            code(() -> f.domain.srs(f.scope,ACTIVE),IoError.CACHE_BUSINESS_FENCED);
        });
    }

    @Test void callerLossIsRetainedAcrossEveryFacetAndAdditionalGuard() {
        withFixture(f -> {
            var alive = new AtomicBoolean(true);
            var stores = f.domain.srs(f.scope,() -> { if (!alive.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null); });
            var models = stores.models().guardedBy(ACTIVE); var before = f.snapshot(); alive.set(false);
            refuseReads(f,stores,IoError.WORKLOAD_CLAIM_FENCED);
            code(() -> models.load(f.model().key()),IoError.WORKLOAD_CLAIM_FENCED);
            code(() -> stores.chains().prepare(CHAIN,"retention",f.capture),IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void retirementFencesRetainedViewsWithoutRetiringAuthentication() {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope,ACTIVE); f.domain.retireBusiness(f.scope,"retire",ACTIVE);
            refuseReads(f,stores,IoError.CACHE_BUSINESS_FENCED);
            code(() -> f.domain.srs(f.scope,ACTIVE),IoError.CACHE_BUSINESS_FENCED);
            assertThat(f.domain.loadAuthScope(f.auth)).isEqualTo(f.auth);
        });
    }

    @ParameterizedTest @ValueSource(strings={"srs_chains","srs_models","srs_model_contexts","srs_events","srs_log_bounds","srs_consumers","srs_consumer_offsets","workload_claims"})
    void ordinaryViewsOpenWhileInspectionReportsMissingSrsCollections(String table) {
        withFixture(f -> {
            f.database.getCollection(table).drop();
            var before = f.snapshot();
            assertThat(f.domain.srs(f.scope, ACTIVE)).isNotNull();
            assertThat(f.domain.inspectStructure(f.auth, new MongoReadBudget(Duration.ofSeconds(5))))
                    .anySatisfy(issue -> {
                        assertThat(issue.collection()).isEqualTo(table);
                        assertThat(issue.problem()).isEqualTo(MongoStructureInspection.Problem.COLLECTION_MISSING);
                    });
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @ParameterizedTest @ValueSource(strings={"missing","hidden","ttl","keys"})
    void changedIndexesAreReportedWithoutBlockingOrdinarySrsReads(String fault) {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope,ACTIVE); var table = SystemCollections.SRS_MODELS.on(f.database);
            var declared = SystemCollections.SRS_MODELS.indexes().getFirst(); table.dropIndex(declared.indexName());
            var keys = new Document(); for (String key : declared.keys()) keys.put(key,1);
            if (fault.equals("keys")) keys = new Document("wrong",1);
            if (!fault.equals("missing")) {
                var options = new IndexOptions().name(declared.indexName()).unique(declared.unique());
                if (fault.equals("hidden")) options.hidden(true);
                if (fault.equals("ttl")) { keys = new Document("expiresAt",1); options.expireAfter(60L,java.util.concurrent.TimeUnit.SECONDS); }
                table.createIndex(keys,options);
            }
            var before = table.listIndexes().into(new ArrayList<>());
            assertThat(stores.chains().load(CHAIN)).isPresent();
            assertThat(f.domain.srs(f.scope, ACTIVE)).isNotNull();
            assertThat(f.domain.inspectStructure(f.auth, new MongoReadBudget(Duration.ofSeconds(5))))
                    .anySatisfy(issue -> assertThat(issue.index()).isEqualTo(declared.indexName()));
            assertThat(table.listIndexes().into(new ArrayList<>())).isEqualTo(before);
        });
    }

    private static void refuseReads(Fixture f,SrsStores stores,IoError expected) {
        code(() -> stores.chains().load(CHAIN),expected); code(() -> stores.models().load(f.model().key()),expected);
        code(() -> stores.log().bounds(RING),expected); code(() -> stores.consumers().find(f.consumer()),expected);
    }
    private static void code(org.assertj.core.api.ThrowableAssert.ThrowingCallable action,IoError expected) {
        assertThatThrownBy(action).isInstanceOfSatisfying(TapstateException.class,failure -> assertThat(failure.code()).isEqualTo(expected));
    }
    private static void withFixture(java.util.function.Consumer<Fixture> action) {
        withFixture("", action);
    }

    private static void withFixture(String cacheNameSuffix, java.util.function.Consumer<Fixture> action) {
        String suffix = UUID.randomUUID().toString().replace("-","");
        try (var observer = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var database = observer.getDatabase("srs_cache_" + suffix + cacheNameSuffix);
            var configDatabase = observer.getDatabase("srs_config_" + suffix);
            var endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,MONGO.getReplicaSetUrl(),database.getName(),null);
            var settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(configDatabase.getName()),null,Duration.ofSeconds(5));
            try (var configuration = MongoConfigurationBootstrap.prepare(settings,"cluster","installation","setup",1);
                 var domain = MongoCacheDomain.connect(endpoint,Duration.ofSeconds(5),"srs-facets")) {
                var source = new SourceResource(StorageBinding.defaultSourceId(StorageBinding.Mode.OP),null,"mongodb",Map.of("uri","mongodb://master.invalid/master"),null,null,null,null);
                var committed = configuration.bindings().commitWithFirstCache(new StorageSetupScope("cluster","installation","setup",1),StorageBinding.Mode.OP,endpoint,source);
                domain.prepareFirstAuth(committed.firstCreation().orElseThrow()); var scope = domain.prepareInitialBusiness(committed.preparation(),ACTIVE);
                var claims = domain.workloadClaims(scope); var owner = new WorkloadOwner("node","boot");
                var node = claims.acquire(new WorkloadClaimKey("cluster",WorkloadClaimType.NODE_SESSION,"node"),owner,1,Duration.ofMinutes(2)).claim();
                var initial=CaptureHistoryFixture.expired(database,scope,"capture",CHAIN,owner,1,Duration.ofMinutes(2));
                CaptureHistoryFixture.shared(database,scope,initial,CHAIN,"retention");
                var capture = claims.acquire(new WorkloadClaimKey("cluster",WorkloadClaimType.CAPTURE,"capture"),owner,1,Duration.ofMinutes(2)).claim();
                action.accept(new Fixture(configuration,domain,database,configDatabase,endpoint,scope,committed.preparation().authScope(),WorkloadClaimFence.from(capture),WorkloadClaimFence.from(node)));
            } finally { database.drop(); configDatabase.drop(); }
        }
    }
    private record PreparedPipeline(PipelineIntentScope scope,WorkloadClaimFence fence) {}
    private record Fixture(MongoConfigurationDomain configuration,MongoCacheDomain domain,MongoDatabase database,MongoDatabase configDatabase,
            StorageBinding.Connection endpoint,CacheBusinessScope scope,CacheAuthScope auth,WorkloadClaimFence capture,WorkloadClaimFence node) {
        PreparedPipeline pipeline() {
            var pipeline = new io.tapstate.core.model.PipelineResource("pipeline",null,List.of(),null,null,null,null,null);
            configuration.artifacts().create(pipeline);
            var physical = new PipelineIntentScope(scope.clusterId(),scope.bindingVersion(),scope.cacheIncarnation(),pipeline.id(),1);
            configuration.intents().compareAndSet(physical,0,new io.tapstate.core.lifecycle.DesiredState(pipeline.id(),io.tapstate.core.lifecycle.PipelineState.RUNNING,
                    io.tapstate.core.model.canonical.CanonicalHash.of(pipeline),false));
            var grant = ((FirstPipelineCreationResult.Issued)configuration.preparations().issueFirstCreate(physical,node)).creation();
            var preparations = domain.pipelinePreparations(scope,ACTIVE); var reservation = preparations.reserveFirst(grant,Duration.ofMinutes(2));
            var receipt = preparations.seed(reservation,configuration.preparations(),java.time.Instant.parse("2026-10-19T00:00:00Z"));
            configuration.preparations().complete(receipt);
            var claims = domain.workloadClaims(scope); var retained = claims.acquirePipeline(physical,node.owner(),1,Duration.ofMinutes(2)).claim();
            var running = claims.advanceExecution(retained,1,Set.of(node.owner().nodeId())).orElseThrow();
            return new PreparedPipeline(physical,WorkloadClaimFence.from(running));
        }
        SrsModel model() { return new SrsModel(new SrsModelKey(CHAIN,"orders",scope.cacheIncarnation(),1,0),RING,
                new SourceTable("orders",List.of(new SourceField("id","integer")),List.of("id"),List.of()),0); }
        SrsConsumerKey consumer() { return new SrsConsumerKey(CHAIN,"pipeline","source"); }
        Map<String,List<Document>> snapshot() {
            var rows = new TreeMap<String,List<Document>>();
            for (String table : database.listCollectionNames()) rows.put(table,database.getCollection(table).find().sort(new Document("_id",1)).into(new ArrayList<>()));
            return rows;
        }
    }
}
