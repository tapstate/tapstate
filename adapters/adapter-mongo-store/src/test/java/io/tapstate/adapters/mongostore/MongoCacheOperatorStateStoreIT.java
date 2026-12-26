package io.tapstate.adapters.mongostore;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.bson.types.Binary;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import static io.tapstate.adapters.mongostore.MongoNestStateFixture.nestState;
import static org.assertj.core.api.Assertions.*;

/** Actual transactions bind opaque operator bytes to one physical scope and original execution. */
@RequiresDocker
class MongoCacheOperatorStateStoreIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster-a", 1, "cache-a", "orders", 1);
    private static final CacheBusinessScope BUSINESS = new CacheBusinessScope("cluster-a", 1, "cache-a");
    private static final WorkloadClaimKey KEY = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
    private static final WorkloadOwner OWNER = new WorkloadOwner("node-a", "boot-a");
    private static final Runnable ACTIVE = () -> {};

    @Test
    void aDeletedRootReplayRetiresTheOldConfirmedEffectOnlyAfterCdcAcknowledgement() {
        replayRootUnderNewClaim(true);
    }

    @Test
    void anUnchangedRootReplaySettlesTheOldConfirmedEffectUnderTheNewClaim() {
        replayRootUnderNewClaim(false);
    }

    private void replayRootUnderNewClaim(boolean deleted) {
        withFixture(f -> {
            var context = new SrsConsumerContext(new SrsConsumerKey("orders-chain", "orders", "source"), 1);
            var floors = Map.of("orders", 4L, "items", 100L);
            var pin = new SrsSnapshotPin(7, "seam", Map.of(
                    "orders", new SrsModelKey("orders-chain", "orders", "cache-a", 1, 2),
                    "items", new SrsModelKey("orders-chain", "items", "cache-a", 1, 3)));
            var offset = new ConsumerOffset(context.key().consumerId(), floors, null, List.of(),
                    "seam", 7, Map.of(), ConsumerProgressKind.SRS);
            var replicas = Map.of("items", new MongoNestFullLoadStore.Replica(1, 2));
            var run = SrsConsumerRun.of(SCOPE, new SrsConsumerMembership(context, 1, false,
                    floors.keySet(), WorkloadClaimFence.from(f.claim)));
            var store = f.domain.nestFullLoad(run, "step", "orders", ACTIVE);
            store.pin("binding", new SrsConsumerProgress(context, 1, 2, offset, pin, null, floors), replicas);
            long lost = store.register("view", "id", List.of("A"));
            store.dispatch("view", "id", List.of("A"));
            store.targetConfirmed("view", "id", List.of("A"));
            var next = f.domain.workloadClaims(BUSINESS).advanceExecution(f.claim, 1, Set.of(OWNER.nodeId())).orElseThrow();
            assertThatThrownBy(() -> store.stateConfirmed(lost)).isInstanceOf(TapstateException.class);
            var replacement = SrsConsumerRun.of(SCOPE, new SrsConsumerMembership(context, 2, false,
                    floors.keySet(), WorkloadClaimFence.from(next)));
            var resumed = f.domain.nestFullLoad(replacement, "step", "orders", ACTIVE);
            resumed.pin("binding", new SrsConsumerProgress(context, 2, 3, offset, pin, null, floors), replicas);
            var visible = List.of(deleted ? "B" : "A");
            long replay = resumed.register("view", "id", visible);
            resumed.dispatch("view", "id", visible);
            resumed.targetConfirmed("view", "id", visible);
            var tables = SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS.on(f.database);
            assertThat(tables.find().first().getLong("settled")).isZero();
            resumed.stateConfirmed(replay);
            if (deleted) {
                assertThat(tables.find().first().getLong("settled")).isZero();
                assertThat(resumed.recoveryKeys("view", "id")).containsExactly("A");
                // A missing root must not fill the 128-batch in-flight window before CDC can start.
                for (int i = 0; i < 129; i++) {
                    var nextKeys = List.of("later-" + i);
                    replay = resumed.register("view", "id", nextKeys);
                    assertThat(replay).isPositive();
                    resumed.dispatch("view", "id", nextKeys);
                    resumed.stateConfirmed(replay);
                    resumed.targetConfirmed("view", "id", nextKeys);
                }
                assertThat(tables.find().first().getLong("settled")).isZero();
                assertThatThrownBy(() -> resumed.recoveryKeys("unrelated", "id")).isInstanceOf(TapstateException.class);
                // Snapshot completion alone cannot release the missing root, even after many later batches.
                var boundary = new io.tapstate.core.event.ChainPosition(io.tapstate.core.event.SourceOrder.snapshotRow(7), null);
                var snapshot = new ConsumerOffset(context.key().consumerId(), floors, boundary, List.of("orders", "items"),
                        "seam", 7, Map.of("orders", boundary), ConsumerProgressKind.SRS);
                assertThat(resumed.retireChanges(new SrsConsumerProgress(context, 2, 4, snapshot, pin, null, floors))).isFalse();
                assertThat(resumed.recoveryKeys("view", "id")).containsExactly("A");
                resumed.changesConfirmed("view", "id", Map.of("A", 5L));
                assertThat(resumed.retireChanges(new SrsConsumerProgress(context, 2, 4, offset, pin, null, floors))).isFalse();
                assertThat(resumed.recoveryKeys("view", "id")).containsExactly("A");
                var nextFloor = Map.of("orders", 5L, "items", 100L);
                var ack = new io.tapstate.core.event.ChainPosition(new io.tapstate.core.event.SourceOrder(7, 5), "delete");
                var landed = new ConsumerOffset(context.key().consumerId(), nextFloor, ack, List.of("orders", "items"),
                        "seam", 7, Map.of("orders", ack), ConsumerProgressKind.SRS);
                assertThat(resumed.retireChanges(new SrsConsumerProgress(context, 2, 5, landed, pin, null, nextFloor))).isTrue();
            }
            assertThat(resumed.recoveryKeys("view", "id")).isEmpty();
            assertThat(tables.find().first().getLong("settled")).isEqualTo(replay);
        });
    }

    @Test void aLostTargetResponseDuringReplayKeepsBothWritersEvidenceAcrossAnotherTakeover() {
        withFixture(f -> {
            var context = new SrsConsumerContext(new SrsConsumerKey("orders-chain", "orders", "source"), 1);
            var floors = Map.of("orders", 4L, "items", 100L);
            var pin = new SrsSnapshotPin(7, "seam", Map.of(
                    "orders", new SrsModelKey("orders-chain", "orders", "cache-a", 1, 2),
                    "items", new SrsModelKey("orders-chain", "items", "cache-a", 1, 3)));
            var offset = new ConsumerOffset(context.key().consumerId(), floors, null, List.of(),
                    "seam", 7, Map.of(), ConsumerProgressKind.SRS);
            var replicas = Map.of("items", new MongoNestFullLoadStore.Replica(1, 2));
            var claims = f.domain.workloadClaims(BUSINESS);
            var batches = SystemCollections.CACHE_NEST_FULL_LOAD_REPLAY.on(f.database);
            var progress = SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS.on(f.database);
            var keys = List.of("A");
            class Attempt {
                final MongoNestFullLoadStore store;
                final SrsConsumerProgress position;
                Attempt(WorkloadClaim claim, long revision) {
                    var run = SrsConsumerRun.of(SCOPE, new SrsConsumerMembership(context, revision, false,
                            floors.keySet(), WorkloadClaimFence.from(claim)));
                    store = f.domain.nestFullLoad(run, "step", "orders", ACTIVE);
                    position = new SrsConsumerProgress(context, revision, revision + 1, offset, pin, null, floors);
                }
                boolean resume() { return store.pin("binding", position, replicas); }
            }
            var first = new Attempt(f.claim, 1);
            assertThat(first.resume()).isFalse();
            long pending = first.store.register("view", "id", keys);
            first.store.dispatch("view", "id", keys);
            first.store.targetConfirmed("view", "id", keys);
            var originalId = new Document("_id.ordinal", pending);
            var original = batches.find(originalId).first();
            var secondClaim = claims.advanceExecution(f.claim, 1, Set.of(OWNER.nodeId())).orElseThrow();
            var second = new Attempt(secondClaim, 2);
            assertThat(second.resume()).isTrue();
            assertThat(second.store.recoveryKeys("view", "id")).containsExactly("A");
            long retry = second.store.register("view", "id", keys);
            second.store.dispatch("view", "id", keys);
            // A duplicate dispatch would race the first request, whose outcome is still unknown.
            code(() -> second.store.dispatch("view", "id", keys), IoError.DOCUMENT_UNREADABLE);
            // The target may already contain A. Neither its presence nor the new state proves a receipt.
            second.store.stateConfirmed(retry);
            var retryId = new Document("_id.ordinal", retry);
            var unconfirmed = batches.find(retryId).first();
            assertThat(unconfirmed).containsEntry("dispatched", keys).containsEntry("confirmed", List.of());
            var safe = progress.find().first();
            assertThat(safe).containsEntry("settled", 0L).containsEntry("registered", retry);
            var third = new Attempt(claims.advanceExecution(secondClaim, 1, Set.of(OWNER.nodeId())).orElseThrow(), 3);
            code(() -> first.store.stateConfirmed(pending), IoError.WORKLOAD_CLAIM_FENCED);
            code(() -> second.store.targetConfirmed("view", "id", keys), IoError.WORKLOAD_CLAIM_FENCED);
            assertThatThrownBy(third::resume).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                assertThat(error.args()).containsEntry("field", "nest-load-writer");
            });
            assertThat(progress.find().first()).isEqualTo(safe);
            assertThat(batches.find(originalId).first()).isEqualTo(original);
            assertThat(batches.find(retryId).first()).isEqualTo(unconfirmed);
        });
    }

    @Test void nestLoadKeepsTheOriginalCutoffAndOnlyRetiresAConfirmedPrefix() {
        withFixture(f -> {
            var context = new SrsConsumerContext(new SrsConsumerKey("orders-chain", "orders", "source"), 1);
            var run = SrsConsumerRun.of(SCOPE, new SrsConsumerMembership(context, 1, false,
                    Set.of("orders", "items"), WorkloadClaimFence.from(f.claim)));
            var floors = Map.of("orders", 4L, "items", 100L);
            var pin = new SrsSnapshotPin(7, "seam", Map.of(
                    "orders", new SrsModelKey("orders-chain", "orders", "cache-a", 1, 2),
                    "items", new SrsModelKey("orders-chain", "items", "cache-a", 1, 3)));
            var offset = new ConsumerOffset(context.key().consumerId(), floors, null, List.of(),
                    "seam", 7, Map.of(), ConsumerProgressKind.SRS);
            var progress = new SrsConsumerProgress(context, 1, 2, offset, pin, null, floors);
            var replicas = Map.of("items", new MongoNestFullLoadStore.Replica(1, 2));
            var store = f.domain.nestFullLoad(run, "step", "orders", ACTIVE);
            store.pin("binding", progress, replicas);
            var tables = SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS.on(f.database);
            var effects = SystemCollections.CACHE_NEST_FULL_LOAD_REPLAY.on(f.database);
            var first = store.register("view", "id", List.of("A", "B"));
            var second = store.register("view", "id", List.of("C"));
            assertThat(effects.countDocuments(new Document("_id.ordinal", first))).isOne();
            assertThatThrownBy(() -> store.dispatch("other", "id", List.of("A"))).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> store.targetConfirmed("view", "id", List.of("A"))).isInstanceOf(TapstateException.class);
            store.dispatch("view", "id", List.of("C", "A"));
            assertThatThrownBy(() -> store.pin("binding", progress, replicas)).isInstanceOf(TapstateException.class);
            store.stateConfirmed(second);
            store.targetConfirmed("view", "id", List.of("C", "A"));
            store.dispatch("view", "id", List.of("B"));
            store.targetConfirmed("view", "id", List.of("B"));
            assertThat(tables.find().first().getLong("settled")).isZero();
            var reopened = f.domain.nestFullLoad(run, "step", "orders", ACTIVE);
            reopened.pin("binding", progress, replicas);
            assertThatThrownBy(() -> reopened.pin("binding", new SrsConsumerProgress(context, 1, 3, offset, pin,
                    null, Map.of("orders", 4L, "items", 101L)), replicas)).isInstanceOf(TapstateException.class);
            reopened.stateConfirmed(first);
            assertThat(tables.find().first().getLong("settled")).isEqualTo(second);
            assertThat(effects.countDocuments(new Document("_id.ordinal", new Document("$gt", 0)))).isZero();
            var next = reopened.register("view", "id", List.of("D"));
            effects.deleteOne(new Document("_id.ordinal", next));
            assertThatThrownBy(() -> reopened.pin("binding", progress, replicas)).isInstanceOf(TapstateException.class);
            assertThat(tables.find().first().getLong("settled")).isEqualTo(second);
        });
    }

    @Test void aCurrentRowCannotHideLegacyStateInTheSamePlacement() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE);
            var writer = f.writer(at);
            writer.save(at.mapName(), "first", nestState(1, 2));
            writer.save(at.mapName(), "second", nestState(3, 4));
            f.stop(7);
            var table = SystemCollections.CACHE_NEST_STATE.on(f.database);
            var rows = table.find().hintString("operator_placement").into(new ArrayList<>());
            assertThat(rows).hasSize(2);
            f.domain.startCheckpoint(SCOPE, ACTIVE, true);
            var id = rows.getLast().get("_id");
            var legacy = new Document("_id", id).append("formatVersion", 2).append("state", new Binary(javaObject()));
            var malformed = new Document(legacy).append("state", new Binary(new byte[]{1}));
            var unknown = new Document(rows.getLast()).append("formatVersion", 4);
            for (var witness : List.of(legacy, malformed, unknown)) {
                table.replaceOne(new Document("_id", id), witness);
                assertThat(table.find().hintString("operator_placement").first().getInteger("formatVersion")).isEqualTo(3);
                var before = f.snapshot();
                var expected = witness.equals(legacy) ? IoError.PIPELINE_STATE_REBUILD_REQUIRED : IoError.DOCUMENT_UNREADABLE;
                code(() -> f.domain.startCheckpoint(SCOPE, ACTIVE, true), expected);
                code(() -> f.domain.prepareOperatorDatabase(SCOPE, f.database.getName(),
                        WorkloadClaimFence.from(f.claim), UUID.randomUUID().toString(), ACTIVE), expected);
                assertThat(f.snapshot()).isEqualTo(before);
            }
        });
    }

    @Test void formatChecksDistinguishLegacyRowsFromUnknownAndDamagedRowsWithoutChangingTheCheckpoint() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE);
            var writer = f.writer(at);
            writer.save(at.mapName(), "key", nestState(1, 2));
            f.stop(7);
            var table = SystemCollections.CACHE_NEST_STATE.on(f.database);
            var current = table.find().first();
            assertThat(current.getInteger("formatVersion")).isEqualTo(3);
            assertThat(current.get("state", Document.class).getInteger("payloadVersion")).isEqualTo(1);
            assertThat(writer.load(at.mapName(), "missing")).isEmpty();

            var legacy = new Document(current).append("formatVersion", 2).append("state", new Binary(javaObject()));
            var unknown = new Document(current).append("formatVersion", 4);
            var malformed = new Document(current).append("formatVersion", 2).append("state", new Binary(new byte[]{1}));
            var unknownPayload = new Document(current).append("state",
                    new Document(current.get("state", Document.class)).append("payloadVersion", 2));
            for (var row : List.of(legacy, unknown, malformed, unknownPayload)) {
                table.replaceOne(new Document("_id", current.get("_id")), row);
                var before = f.snapshot();
                var expected = row.equals(legacy) ? IoError.PIPELINE_STATE_REBUILD_REQUIRED : IoError.DOCUMENT_UNREADABLE;
                code(() -> writer.load(at.mapName(), "key"), expected);
                code(() -> writer.loadAll(at.mapName(), List.of("key")), expected);
                code(() -> f.inspect(7, (placement, key, bytes, pending) -> fail("unreadable state was returned")), expected);
                code(() -> f.domain.startCheckpoint(SCOPE, ACTIVE, true), expected);
                code(() -> f.domain.prepareOperatorDatabase(SCOPE, f.database.getName(),
                        WorkloadClaimFence.from(f.claim), UUID.randomUUID().toString(), ACTIVE), expected);
                assertThat(f.snapshot()).isEqualTo(before);
            }
        });
    }

    private static byte[] javaObject() {
        try (var bytes = new java.io.ByteArrayOutputStream();
             var objects = new java.io.ObjectOutputStream(bytes)) {
            objects.writeObject(new LinkedHashMap<>(Map.of("legacy", 1)));
            objects.flush();
            return bytes.toByteArray();
        } catch (java.io.IOException impossible) {
            throw new AssertionError(impossible);
        }
    }

    @Test void openingNestRechecksBytesWhenOtherWritesAdvanceTheFence() {
        withFixture(f -> {
            var root = f.at(OperatorPlacement.Resource.NEST_STATE);
            var writer = f.writer(root);
            writer.save(root.mapName(), "one", nestState(1));
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database).updateOne(new Document("_id", SCOPE.pipelineId()),
                    new Document("$set", new Document("stateJson", "RUNNING").append("epoch", 7L)));
            var access = new MongoCachePipelineAccess(f.client, f.database, SCOPE, WorkloadClaimFence.from(f.claim), ACTIVE);
            var image = new MongoStoppedNest(access, 7).starting(f.client, ACTIVE, (p, key, state, pending) -> {},
                    root, replay -> replay.accept("one", nestState(3)));
            Runnable replace = () -> access.stateTransaction(true, session -> {
                MongoStoppedNest.replace(session, access, image.replacement());
                return null;
            });
            writer.save(root.mapName(), "one", nestState(2));
            code(replace::run, IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(writer.load(root.mapName(), "one").orElseThrow()).isEqualTo(nestState(2));
            writer.save(root.mapName(), "one", nestState(1));
            replace.run();
            assertThat(writer.load(root.mapName(), "one").orElseThrow()).isEqualTo(nestState(3));
            code(replace::run, IoError.WORKLOAD_CLAIM_FENCED);
        });
    }

    @Test void stoppedNestVisitsRegisteredRowsOnceAndDiscardsAnInterruptedScan() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE);
            var peer = new OperatorPlacement(SCOPE, at.database(), at.resource(), "step", "root", "empty");
            var writer = (NestReleaseStore) f.writer(at);
            var rows = new LinkedHashMap<String, byte[]>();
            for (int i = 0; i < 260; i++) rows.put("order-" + i, nestState((byte) i));
            writer.saveAll(at.mapName(), rows);
            String pending = "\u8ba2\u5355\0\u5f85\u79fb\u4ea4";
            writer.saveWithRelease(at.mapName(), pending, nestState(7), new byte[]{8});
            rows.put(pending, nestState(7));
            var empty = f.writer(peer);
            empty.save(peer.mapName(), "gone", nestState(1));
            empty.delete(peer.mapName(), "gone");
            PipelineStoreViews.NestVisitor unexpected = (p, key, bytes, release) -> fail("unexpected row");
            code(() -> f.inspect(0, unexpected), IoError.WORKLOAD_CLAIM_FENCED);
            f.stop(7);
            code(() -> f.inspect(6, unexpected), IoError.WORKLOAD_CLAIM_FENCED);
            var before = f.snapshot();
            var interrupted = new IllegalStateException("interrupted");
            assertThatThrownBy(() -> f.inspect(7, (p, key, bytes, release) -> { throw interrupted; }))
                    .isSameAs(interrupted);
            var seen = new HashSet<String>();
            var counts = f.inspect(7, (p, key, bytes, release) -> {
                assertThat(p).isEqualTo(at);
                assertThat(seen.add(key)).isTrue();
                assertThat(bytes).isEqualTo(rows.get(key));
                assertThat(release).isEqualTo(key.equals(pending));
                bytes[0]++;
            });
            assertThat(counts).isEqualTo(Map.of(at, 261L, peer, 0L));
            assertThat(seen).isEqualTo(rows.keySet());
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void stoppedNestRejectsLossOfOwnershipBeforeTheNextBatch() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE);
            var rows = new LinkedHashMap<String, byte[]>();
            for (int i = 0; i < 300; i++) rows.put("order-" + i, nestState(1));
            f.writer(at).saveAll(at.mapName(), rows);
            f.stop(7);
            var visited = new HashSet<String>();
            code(() -> f.inspect(7, (p, key, bytes, release) -> {
                if (visited.isEmpty()) f.domain.workloadClaims(BUSINESS)
                        .advanceExecution(f.claim, 1, Set.of(OWNER.nodeId())).orElseThrow();
                visited.add(key);
            }), IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(visited).hasSize(256);
        });
    }

    @Test void binaryDeleteReceiptsShareTheRootPlacementWithoutBecomingRoots() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE);
            var writer = f.writer(at);
            String namespace = at.mapName();
            String receipt = io.tapstate.core.common.NestDeleteReceiptKey.of("root", "sink");
            var value = "v1/identity".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
            writer.save(namespace, receipt, value);
            writer.save(namespace, "root", nestState(1));
            assertThat(f.writer(at).load(namespace, receipt).orElseThrow()).isEqualTo(value);
            assertThat(f.writer(at).load(namespace, "root").orElseThrow()).isEqualTo(nestState(1));
            f.stop(7);
            f.domain.startCheckpoint(SCOPE, ACTIVE, true);
            assertThat(f.inspect(7, (placement, key, bytes, release) -> {
                assertThat(key).isEqualTo("root");
                assertThat(bytes).isEqualTo(nestState(1));
            })).isEqualTo(Map.of(at, 1L));
        });
    }

    @Test void stoppedNestRejectsSameSizeWritesAndNewCheckpointDuringLastBatch() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE);
            var writer = f.writer(at);
            writer.save(at.mapName(), "key", nestState(1));
            f.stop(7);
            code(() -> f.inspect(7, (p, key, bytes, release) ->
                    writer.save(at.mapName(), key, nestState(2))), IoError.WORKLOAD_CLAIM_FENCED);
            code(() -> f.inspect(7, (p, key, bytes, release) -> f.stop(8)), IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(f.inspect(8, (p, key, bytes, release) -> assertThat(bytes).isEqualTo(nestState(2))))
                    .isEqualTo(Map.of(at, 1L));
        });
    }

    @Test void stoppedNestUsesOneSnapshotAcrossPlacementsAndRejectsBrokenReleaseMarkers() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE);
            var peer = new OperatorPlacement(SCOPE, at.database(), at.resource(), "step", "root", "peer");
            for (var p : List.of(at, peer)) f.writer(p).save(p.mapName(), "key", nestState(1));
            f.stop(7);
            var table = SystemCollections.CACHE_NEST_STATE.on(f.database);
            var first = new AtomicBoolean(true);
            var counts = f.inspect(7, (p, key, bytes, release) -> {
                assertThat(bytes).isEqualTo(nestState(1));
                // Bypass the application counter to isolate Mongo's snapshot across two cursors.
                if (first.getAndSet(false)) table.updateMany(new Document(),
                        new Document("$set", new Document("state", org.bson.BsonDocument.parse(new String(nestState(2), java.nio.charset.StandardCharsets.UTF_8)))));
            });
            assertThat(counts).isEqualTo(Map.of(at, 1L, peer, 1L));
            assertThat(f.inspect(7, (p, key, bytes, release) -> assertThat(bytes).isEqualTo(nestState(2))))
                    .isEqualTo(counts);
            table.updateMany(new Document(), new Document("$set", new Document("pendingRelease", true)));
            code(() -> f.inspect(7, (p, key, bytes, release) -> fail("broken row")), IoError.DOCUMENT_UNREADABLE);
        });
    }

    @Test void stoppedNestRejectsAnUnretiredProcessWriterEvenWhenTheCheckpointSaysStopped() {
        withFixture(f -> {
            MongoPreparedPipelineHistoryFixture.seed(f.client, f.database, SCOPE);
            var claims = f.domain.workloadClaims(BUSINESS);
            assertThat(claims.release(f.claim)).isTrue();
            var ttl = Duration.ofSeconds(30);
            var nodeKey = new WorkloadClaimKey(BUSINESS.clusterId(), WorkloadClaimType.NODE_SESSION, BUSINESS.clusterId());
            var node = claims.acquireProcessNode(nodeKey, new WorkloadOwner(BUSINESS.clusterId(), "scan-boot"), ttl).claim();
            ProcessNodeSession.open(node, ttl);
            try {
                var pipeline = claims.acquireNodeBackedPipeline(SCOPE, WorkloadClaimFence.from(node), 1).claim();
                var first = claims.advanceExecution(pipeline, 1, Set.of(node.owner().nodeId())).orElseThrow();
                var at = f.at(OperatorPlacement.Resource.NEST_STATE);
                var fence = WorkloadClaimFence.from(first);
                f.domain.executionBoundNestState(at, fence, ACTIVE).save(at.mapName(), "key", nestState(1));
                f.stop(7);
                code(() -> f.domain.inspectStoppedNest(SCOPE, fence, 7, ACTIVE,
                        (p, key, bytes, release) -> fail("writer still owns placement")), IoError.WORKLOAD_CLAIM_FENCED);
                var next = claims.advanceExecution(first, 1, Set.of(node.owner().nodeId())).orElseThrow();
                assertThat(f.domain.inspectStoppedNest(SCOPE, WorkloadClaimFence.from(next), 7, ACTIVE,
                        (p, key, bytes, release) -> assertThat(key).isEqualTo("key"))).isEqualTo(Map.of(at, 1L));
            } finally {
                ProcessNodeSession.close(node);
            }
        });
    }

    @Test void stoppedNestRechecksExternalOwnershipAndNeverTreatsLostStateAsEmpty() {
        withFixture(f -> withExtra(f, (bound, target) -> {
            var fence = WorkloadClaimFence.from(f.claim);
            bound.prepareOperatorDatabase(SCOPE, target.getName(), fence, UUID.randomUUID().toString(), ACTIVE);
            bound.nestShapes(SCOPE, target.getName(), fence, ACTIVE).recordIfAbsent("extra", Set.of("root"));
            var at = new OperatorPlacement(SCOPE, target.getName(), OperatorPlacement.Resource.NEST_STATE,
                    "extra", "root", "orders");
            bound.operatorState(at, fence, ACTIVE).save(at.mapName(), "key", nestState(1));
            f.stop(7);
            assertThat(bound.inspectStoppedNest(SCOPE, fence, 7, ACTIVE,
                    (p, key, bytes, release) -> assertThat(key).isEqualTo("key"))).isEqualTo(Map.of(at, 1L));
            var versions = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(target);
            var original = versions.find().first();
            code(() -> bound.inspectStoppedNest(SCOPE, fence, 7, ACTIVE, (p, key, bytes, release) ->
                    versions.updateOne(new Document(), new Document("$set",
                            new Document("operationId", UUID.randomUUID().toString())))), IoError.DOCUMENT_UNREADABLE);
            versions.replaceOne(new Document(), original);
            SystemCollections.CACHE_NEST_STATE.on(target).drop();
            code(() -> bound.inspectStoppedNest(SCOPE, fence, 7, ACTIVE,
                    (p, key, bytes, release) -> fail("lost state")), IoError.DOCUMENT_UNREADABLE);
        }));
    }

    @Test void executionBoundNestReusesProofAcrossTheTimedWindowAndFencesStaleWrites() {
        withFixture(f -> {
            MongoPreparedPipelineHistoryFixture.seed(f.client, f.database, SCOPE);
            var placement = f.at(OperatorPlacement.Resource.NEST_STATE);
            var namespace = placement.mapName();
            var writer = (MongoCacheOperatorStateStore) f.domain.executionBoundNestState(placement, WorkloadClaimFence.from(f.claim), ACTIVE);
            writer.save(namespace, "order", nestState(1));
            long opens = MongoCacheOperatorStateStore.LEASE_OPENS.get();
            Thread.sleep(MongoCacheOperatorStateStore.DEFAULT_LEASE_MILLIS + 100);
            writer.save(namespace, "order", nestState(2));
            assertThat(writer.load(namespace, "order")).hasValue(nestState(2));
            assertThat(MongoCacheOperatorStateStore.LEASE_OPENS.get()).isEqualTo(opens);
            writer.dropLease();
            writer.save(namespace, "order", nestState(3));
            assertThat(MongoCacheOperatorStateStore.LEASE_OPENS.get()).isEqualTo(opens + 1);
            assertThat(f.domain.workloadClaims(BUSINESS).release(f.claim)).isTrue();
            code(() -> writer.delete(namespace, "order"), IoError.WORKLOAD_CLAIM_FENCED);
        });
    }

    @Test void processOwnedStateFencesEachPlacementAndRejectsAnInFlightOldWriter() {
        withFixture(f -> {
            MongoPreparedPipelineHistoryFixture.seed(f.client, f.database, SCOPE);
            var claims = f.domain.workloadClaims(BUSINESS);
            assertThat(claims.release(f.claim)).isTrue();
            var ttl = Duration.ofSeconds(30);
            var nodeKey = new WorkloadClaimKey(BUSINESS.clusterId(), WorkloadClaimType.NODE_SESSION, BUSINESS.clusterId());
            var node = claims.acquireProcessNode(nodeKey, new WorkloadOwner(BUSINESS.clusterId(), "local-boot"), ttl).claim();
            ProcessNodeSession.open(node, ttl);
            try {
                var pipeline = claims.acquireNodeBackedPipeline(SCOPE, WorkloadClaimFence.from(node), 1).claim();
                var first = claims.advanceExecution(pipeline, 1, Set.of(node.owner().nodeId())).orElseThrow();
                var at = new OperatorPlacement(SCOPE, f.database.getName(), OperatorPlacement.Resource.NEST_STATE,
                        "split", "root", "state");
                var namespace = at.mapName();
                var fence = WorkloadClaimFence.from(first);
                f.domain.nestShapes(SCOPE, at.database(), fence, ACTIVE)
                        .recordIfAbsent(at.stepId(), Set.of("root", "accounts", "cards"));
                var otherPositions = List.of("accounts", "cards").stream()
                        .map(path -> new OperatorPlacement(SCOPE, at.database(), at.resource(), at.stepId(), path, at.namespace()))
                        .toList();
                for (var position : otherPositions) {
                    f.domain.executionBoundNestState(position, fence, ACTIVE).save(position.mapName(), "other", nestState(5));
                }
                var fences = SystemCollections.CACHE_NEST_WRITE_FENCES.on(f.database);
                var gate = new CountDownLatch(1);
                var resume = new CountDownLatch(1);
                var pause = new AtomicBoolean();
                String fenceCollection = SystemCollections.CACHE_NEST_WRITE_FENCES.collectionName();
                var commands = new CopyOnWriteArrayList<String>();
                var observer = new CommandListener() {
                    @Override public void commandStarted(CommandStartedEvent event) {
                        var name = event.getCommandName();
                        if (name.equals("commitTransaction")) commands.add(name);
                        var target = event.getCommand().get(name);
                        if (target != null && target.isString()) {
                            var collection = target.asString().getValue();
                            commands.add(name + ":" + collection);
                            if ("update".equals(name) && fenceCollection.equals(collection)
                                    && pause.compareAndSet(true, false)) {
                                gate.countDown();
                                await(resume);
                            }
                        }
                    }
                };
                try (var client = observed(observer); var worker = Executors.newSingleThreadExecutor()) {
                    var database = client.getDatabase(f.database.getName());
                    var access = new MongoCachePipelineAccess(client, database, SCOPE, fence, ACTIVE);
                    var writer = new MongoCacheOperatorStateStore(access, at, true);
                    writer.openLease();
                    commands.clear();
                    writer.save(namespace, "first", nestState(1));
                    assertThat(commands).containsExactly("find:operator_cleanup", "update:" + fenceCollection,
                            "update:nest_state", "commitTransaction");
                    commands.clear();
                    writer.saveAllWithRelease(namespace, Map.of(
                            "first", new NestReleaseStore.ReleaseWrite(nestState(2), new byte[]{8}),
                            "second", new NestReleaseStore.ReleaseWrite(nestState(3), null)));
                    assertThat(commands).containsExactly("find:operator_cleanup", "update:" + fenceCollection,
                            "update:nest_state", "commitTransaction");
                    assertThat(fences.countDocuments()).isEqualTo(3);
                    assertThat(writer.pendingReleases(namespace, null)).containsExactly(
                            new NestReleaseStore.PendingKey("first", new byte[]{8}));
                    assertThat(writer.load(namespace, "first")).hasValue(nestState(2));
                    assertThat(writer.load(namespace, "second")).hasValue(nestState(3));
                    pause.set(true);
                    var delayed = worker.submit(() -> writer.save(namespace, "old", nestState(9)));
                    WorkloadClaim next;
                    try {
                        assertThat(gate.await(5, TimeUnit.SECONDS)).isTrue();
                        next = claims.advanceExecution(first, 1, Set.of(node.owner().nodeId())).orElseThrow();
                        assertThat(fences.countDocuments()).isZero();
                    } finally {
                        resume.countDown();
                    }
                    assertThatThrownBy(() -> delayed.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class)
                            .satisfies(failure -> assertThat(((TapstateException) failure.getCause()).code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
                    var successor = (MongoCacheOperatorStateStore) f.domain.executionBoundNestState(at, WorkloadClaimFence.from(next), ACTIVE);
                    assertThat(successor.load(namespace, "old")).isEmpty();
                    assertThat(successor.pendingReleases(namespace, null)).containsExactly(
                            new NestReleaseStore.PendingKey("first", new byte[]{8}));
                    code(() -> writer.save(namespace, "late-open", nestState(9)), IoError.WORKLOAD_CLAIM_FENCED);
                    successor.save(namespace, "new", nestState(2));
                    assertThat(successor.load(namespace, "new")).hasValue(nestState(2));
                    assertThat(claims.release(next)).isTrue();
                    code(() -> successor.save(namespace, "late", nestState(3)), IoError.WORKLOAD_CLAIM_FENCED);
                }
            } finally {
                ProcessNodeSession.close(node);
            }
        });
    }

    private static boolean readingPipelineState(CommandStartedEvent event) {
        var command = event.getCommand();
        String checkpoint = SystemCollections.CACHE_PIPELINE_STATE.collectionName();
        if (event.getCommandName().equals("find")) {
            return command.getString("find").getValue().equals(checkpoint);
        }
        if (!event.getCommandName().equals("aggregate")
                || !command.getString("aggregate").getValue().equals(SystemCollections.CACHE_IDENTITY.collectionName())) {
            return false;
        }
        return command.getArray("pipeline").stream()
                .map(stage -> stage.asDocument().getDocument("$lookup", null))
                .filter(Objects::nonNull)
                .anyMatch(lookup -> lookup.getString("from").getValue().equals(checkpoint));
    }

    @Test void leaseRenewalDoesNotWaitForALocalNestWriterBlockedBeforeItsFence() {
        withFixture(f -> {
            var paused = new CountDownLatch(1); var resume = new CountDownLatch(1); var once = new AtomicBoolean();
            var listener = new CommandListener() { @Override public void commandStarted(CommandStartedEvent event) {
                if (f.database.getName().equals(event.getDatabaseName())
                        && readingPipelineState(event) && once.compareAndSet(false, true)) {
                    paused.countDown(); await(resume);
                }
            }};
            try (var client = observed(listener); var workers = Executors.newFixedThreadPool(2)) {
                var at = f.at(OperatorPlacement.Resource.NEST_STATE);
                var writer = new MongoCacheOperatorStateStore(new MongoCachePipelineAccess(client,
                        client.getDatabase(f.database.getName()), SCOPE, WorkloadClaimFence.from(f.claim), ACTIVE,
                        MongoRateHistoryStore.DEFAULT_RETENTION), at);
                var write = workers.submit(() -> writer.save(at.mapName(), "key", nestState(4)));
                try {
                    assertThat(paused.await(5, TimeUnit.SECONDS)).isTrue();
                    var renewed = workers.submit(() -> f.domain.workloadClaims(BUSINESS).renew(f.claim, Duration.ofMinutes(6)));
                    assertThat(renewed.get(5, TimeUnit.SECONDS)).isPresent();
                    assertThat(write.isDone()).isFalse();
                } finally { resume.countDown(); }
                write.get(15, TimeUnit.SECONDS);
                assertThat(writer.load(at.mapName(), "key")).hasValue(nestState(4));
            }
        });
    }

    @Test void concurrentNestWritersCannotAdoptANewExecutionAfterClaimTurnover() {
        withFixture(f -> {
            var paused = new CountDownLatch(2); var resume = new CountDownLatch(1);
            Set<Thread> observedWorkers = ConcurrentHashMap.newKeySet();
            var listener = new CommandListener() { @Override public void commandStarted(CommandStartedEvent event) {
                if (f.database.getName().equals(event.getDatabaseName())
                        && "aggregate".equals(event.getCommandName())
                        && event.getCommand().getString("aggregate").getValue()
                                .equals(SystemCollections.CACHE_IDENTITY.collectionName())
                        && observedWorkers.add(Thread.currentThread())) {
                    paused.countDown(); await(resume);
                }
            }};
            // Each client has its own local write lane, as it would on a different worker.
            try (var client = observed(listener); var otherClient = observed(listener);
                    var workers = Executors.newFixedThreadPool(2)) {
                var at = f.at(OperatorPlacement.Resource.NEST_STATE);
                var writer = new MongoCacheOperatorStateStore(new MongoCachePipelineAccess(client,
                        client.getDatabase(f.database.getName()), SCOPE, WorkloadClaimFence.from(f.claim), ACTIVE,
                        MongoRateHistoryStore.DEFAULT_RETENTION), at);
                var otherWriter = new MongoCacheOperatorStateStore(new MongoCachePipelineAccess(otherClient,
                        otherClient.getDatabase(f.database.getName()), SCOPE, WorkloadClaimFence.from(f.claim), ACTIVE), at);
                var first = workers.submit(() -> writer.save(at.mapName(), "old-one", nestState(1)));
                var second = workers.submit(() -> otherWriter.save(at.mapName(), "old-two", nestState(2)));
                try {
                    assertThat(paused.await(5, TimeUnit.SECONDS)).isTrue();
                    f.domain.workloadClaims(BUSINESS).advanceExecution(f.claim, 1, Set.of(OWNER.nodeId())).orElseThrow();
                }
                finally { resume.countDown(); }
                for (var future : List.of(first, second)) assertThatThrownBy(() -> future.get(15, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(TapstateException.class)
                        .satisfies(error -> assertThat(((TapstateException) error.getCause()).code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
                assertThat(SystemCollections.CACHE_NEST_STATE.on(f.database).countDocuments()).isZero();
            }
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"200,1,1", "257,1,2", "2,3145728,2"})
    void ordinaryBatchWritesUseBoundedCommandsAndClearOnlyReplacedMarkers(int count, int stateBytes, int commands) {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE);
            var original = (NestReleaseStore) f.writer(at);
            original.saveWithRelease(at.mapName(), "key-0", nestState(9), new byte[]{8});
            original.saveWithRelease(at.mapName(), "untouched", nestState(7), new byte[]{6});
            var sizes = new ArrayList<Integer>();
            var listener = new CommandListener() { @Override public void commandStarted(CommandStartedEvent event) {
                if (event.getDatabaseName().equals(f.database.getName()) && event.getCommandName().equals("update")
                        && event.getCommand().getString("update").getValue().equals("nest_state")) {
                    assertThat(event.getCommand()).containsKey("txnNumber");
                    sizes.add(event.getCommand().getArray("updates").size());
                }
            }};
            var values = new LinkedHashMap<String, byte[]>();
            for (int index = 0; index < count; index++) values.put("key-" + index, nestState(new byte[stateBytes]));
            try (var client = observed(listener)) {
                var writer = new MongoCacheOperatorStateStore(new MongoCachePipelineAccess(client, client.getDatabase(f.database.getName()),
                        SCOPE, WorkloadClaimFence.from(f.claim), ACTIVE), at);
                writer.saveAll(at.mapName(), values);
            }
            assertThat(sizes).hasSize(commands).allSatisfy(size -> assertThat(size).isBetween(1, 256));
            assertThat(sizes.stream().mapToInt(Integer::intValue).sum()).isEqualTo(count);
            assertThat(original.loadAll(at.mapName(), values.keySet())).hasSize(count)
                    .allSatisfy((key, value) -> assertThat(value).containsExactly(values.get(key)));
            assertThat(original.pendingReleases(at.mapName(), null)).extracting(NestReleaseStore.PendingKey::stateKey)
                    .containsExactly("untouched");
        });
    }

    @Test void aBatchCannotCommitAfterItsOriginalGuardIsLost() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE);
            var lost = new AtomicBoolean(); Map<String,List<Document>> before;
            var listener = new CommandListener() { @Override public void commandStarted(CommandStartedEvent event) {
                if (event.getDatabaseName().equals(f.database.getName()) && event.getCommandName().equals("update")
                        && event.getCommand().getString("update").getValue().equals("nest_state")) lost.set(true);
            }};
            try (var client = observed(listener)) {
                var writer = new MongoCacheOperatorStateStore(new MongoCachePipelineAccess(client, client.getDatabase(f.database.getName()),
                        SCOPE, WorkloadClaimFence.from(f.claim), () -> {
                            if (lost.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
                        }), at);
                // The lease's own bookkeeping (placement, claim proof) belongs to the open, not to the refused write.
                writer.openLease(); before = f.snapshot();
                code(() -> writer.saveAll(at.mapName(), Map.of("first", nestState(1), "second", nestState(2))),
                        IoError.WORKLOAD_CLAIM_FENCED);
            }
            assertThat(lost).isTrue(); assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void pendingReleasePagesUseTheirPartialIndexWithoutLoadingOrdinaryState() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE);
            var writer = (NestReleaseStore) f.writer(at);
            writer.saveWithRelease(at.mapName(), "initial", nestState(1), new byte[]{9});
            var table = SystemCollections.CACHE_NEST_STATE.on(f.database); var template = table.find().first();
            var placement = template.get("_id",Document.class).get("placement",Document.class);
            var rows = new ArrayList<Document>(); var expected = new HashSet<String>(); expected.add("initial");
            for (int index = 0; index < 1800; index++) {
                var row = new Document(template); row.put("_id",new Document("placement",placement).append("key",OperatorStateText.encode("ordinary-"+index)));
                row.remove("pendingRelease"); row.remove("releaseKey"); rows.add(row);
            }
            for (int index = 0; index < NestReleaseStore.MAX_PAGE_KEYS+3; index++) {
                String key = "pending-"+index; expected.add(key); var row = new Document(template);
                row.put("_id",new Document("placement",placement).append("key",OperatorStateText.encode(key))); rows.add(row);
            }
            var foreign = new Document(template); var otherPlacement = new Document(placement); otherPlacement.put("namespace",OperatorStateText.encode("foreign"));
            foreign.put("_id",new Document("placement",otherPlacement).append("key",OperatorStateText.encode("foreign"))); rows.add(foreign);
            table.insertMany(rows);
            var observedFind = new java.util.concurrent.atomic.AtomicReference<Document>();
            var listener = new CommandListener() { @Override public void commandStarted(CommandStartedEvent event) {
                if (event.getCommandName().equals("find") && event.getCommand().getString("find").getValue().equals("nest_state")
                        && event.getCommand().getDocument("filter").containsKey("pendingRelease"))
                    observedFind.set(Document.parse(event.getCommand().toJson()));
            }};
            Document actualFind;
            try (var client = observed(listener)) {
                var reader = new MongoCacheOperatorStateStore(new MongoCachePipelineAccess(client,client.getDatabase(f.database.getName()),
                        SCOPE,WorkloadClaimFence.from(f.claim),ACTIVE),at);
                var first = reader.pendingReleases(at.mapName(),null); assertThat(first).hasSize(NestReleaseStore.MAX_PAGE_KEYS);
                actualFind = observedFind.get(); assertThat(actualFind).isNotNull().containsEntry("hint","nest_pending_releases");
                assertThat(actualFind.get("projection",Document.class)).doesNotContainKey("state");
                var second = reader.pendingReleases(at.mapName(),first.getLast().stateKey()); assertThat(second).hasSize(4);
                assertThat(reader.pendingReleases(at.mapName(),second.getLast().stateKey())).isEmpty();
                var actual = new ArrayList<String>(); first.forEach(key -> actual.add(key.stateKey())); second.forEach(key -> actual.add(key.stateKey()));
                assertThat(actual).doesNotHaveDuplicates().containsExactlyInAnyOrderElementsOf(expected);
                assertThat(first).allSatisfy(key -> assertThat(key.routingKey()).containsExactly((byte)9));
            }
            var command = new Document();
            for (String key : List.of("find","filter","sort","projection","limit","hint"))
                if (actualFind.containsKey(key)) command.put(key,actualFind.get(key));
            var explained = f.database.runCommand(new Document("explain",command).append("verbosity","executionStats"));
            var stats = explained.get("executionStats",Document.class);
            assertThat(((Number)stats.get("nReturned")).intValue()).isEqualTo(NestReleaseStore.MAX_PAGE_KEYS);
            assertThat(((Number)stats.get("totalDocsExamined")).intValue()).isLessThanOrEqualTo(NestReleaseStore.MAX_PAGE_KEYS);
            assertThat(explained.get("queryPlanner",Document.class).toJson()).contains("nest_pending_releases").doesNotContain("COLLSCAN");
            writer.saveWithRelease(at.mapName(),"initial",nestState(2),null);
            var current = table.find(new Document("_id.key",OperatorStateText.encode("initial"))).first();
            assertThat(current).doesNotContainKeys("pendingRelease","releaseKey");
            assertThat(current.get("state", Document.class).getString("kind")).isEqualTo("lookup");
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aPendingMarkerAndPayloadRollBackTogetherAfterTheOriginalGuardIsLost(boolean batch) {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE); f.writer(at).save(at.mapName(),"key",nestState(1));
            var lost = new AtomicBoolean();
            var listener = new CommandListener() { @Override public void commandStarted(CommandStartedEvent event) {
                if (event.getCommandName().equals("update") && event.getCommand().getString("update").getValue().equals("nest_state")) lost.set(true);
            }};
            try (var client = observed(listener)) {
                var writer = new MongoCacheOperatorStateStore(new MongoCachePipelineAccess(client,client.getDatabase(f.database.getName()),SCOPE,
                        WorkloadClaimFence.from(f.claim),() -> { if (lost.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null); }),at);
                writer.openLease(); var before = f.snapshot();
                code(() -> {
                    if (batch) writer.saveAllWithRelease(at.mapName(), Map.of(
                            "key", new NestReleaseStore.ReleaseWrite(nestState(2), new byte[]{9}),
                            "other", new NestReleaseStore.ReleaseWrite(nestState(3), null)));
                    else writer.saveWithRelease(at.mapName(), "key", nestState(2), new byte[]{9});
                }, IoError.WORKLOAD_CLAIM_FENCED);
                assertThat(lost).isTrue(); assertThat(f.snapshot()).isEqualTo(before);
            }
        });
    }

    @Test void missingPendingIndexFailsTheHintedReadButDoesNotBlockOpaqueWrites() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE);
            var writer = (NestReleaseStore) f.writer(at);
            writer.saveWithRelease(at.mapName(), "key", nestState(1), new byte[]{9});
            var table = SystemCollections.CACHE_NEST_STATE.on(f.database);
            table.dropIndex("nest_pending_releases");
            code(() -> writer.pendingReleases(at.mapName(), null), IoError.STORE_UNAVAILABLE);
            writer.saveWithRelease(at.mapName(), "key", nestState(2), null);
            assertThat(f.writer(at).load(at.mapName(), "key")).hasValue(nestState(2));
            assertThat(table.listIndexes().into(new ArrayList<>())).noneSatisfy(index ->
                    assertThat(index.getString("name")).isEqualTo("nest_pending_releases"));
        });
    }

    @Test void anOldExecutionCannotDiscoverOrClearPendingReleaseRows() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE); var writer = (NestReleaseStore) f.writer(at);
            writer.saveWithRelease(at.mapName(),"key",nestState(1),new byte[]{9});
            f.domain.workloadClaims(BUSINESS).advanceExecution(f.claim,1,Set.of(OWNER.nodeId())).orElseThrow();
            var before = f.snapshot();
            code(() -> writer.pendingReleases(at.mapName(),null),IoError.WORKLOAD_CLAIM_FENCED);
            code(() -> writer.saveWithRelease(at.mapName(),"key",nestState(2),null),IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void aPendingRowWithAnExtendedIdCannotBecomeANonexistentCanonicalKey() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE); var writer = (NestReleaseStore)f.writer(at);
            writer.saveWithRelease(at.mapName(),"key",nestState(1),new byte[]{9});
            var table = SystemCollections.CACHE_NEST_STATE.on(f.database); var row = table.find().first();
            var extended = new Document(row); extended.put("_id",new Document(row.get("_id",Document.class)).append("extra","unexpected"));
            table.deleteMany(new Document()); table.insertOne(extended); var before = f.snapshot();
            code(() -> writer.pendingReleases(at.mapName(),null),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void losingBothKnownShapeAndColdBytesStillCannotBecomeANewFirstShape() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE); f.writer(at).save(at.mapName(),"key",nestState(1));
            SystemCollections.CACHE_NEST_STATE.on(f.database).deleteMany(new Document());
            SystemCollections.CACHE_NEST_SHAPES.on(f.database).deleteMany(new Document()); var before = f.snapshot();
            code(() -> f.domain.nestShapes(SCOPE,f.database.getName(),WorkloadClaimFence.from(f.claim),ACTIVE)
                    .recordIfAbsent("step",Set.of("replacement")),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void losingTheInventoryCannotBeHiddenByEmptyShapeAndStateCollections() {
        withFixture(f -> {
            SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.database).deleteMany(new Document());
            SystemCollections.CACHE_NEST_SHAPES.on(f.database).deleteMany(new Document()); var before = f.snapshot();
            var shape = f.domain.nestShapes(SCOPE,f.database.getName(),WorkloadClaimFence.from(f.claim),ACTIVE);
            code(() -> shape.read("step"),IoError.DOCUMENT_UNREADABLE);
            code(() -> shape.recordIfAbsent("step",Set.of("root")),IoError.DOCUMENT_UNREADABLE);
            for (var kind : OperatorPlacement.Resource.values()) {
                var at = f.at(kind);
                if (kind == OperatorPlacement.Resource.AGGREGATE_STATE) {
                    // The ordered resource is read and written by its own operations, under the same checks.
                    var ordered = (io.tapstate.spi.store.OrderedStateStore) f.writer(at);
                    code(() -> ordered.loadAll(List.of(new byte[]{1})),IoError.DOCUMENT_UNREADABLE);
                    code(() -> ordered.commit(List.of(new io.tapstate.spi.store.OrderedStateStore.Entry(new byte[]{1},new byte[]{1})),List.of()),IoError.DOCUMENT_UNREADABLE);
                    continue;
                }
                code(() -> f.writer(at).load(at.mapName(),"key"),IoError.DOCUMENT_UNREADABLE);
                code(() -> f.writer(at).save(at.mapName(),"key",nestState(1)),IoError.DOCUMENT_UNREADABLE);
            }
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void damagedInventoryCountersOrLocationsNeverAuthorizeAReplacementRecord() {
        withFixture(f -> {
            var table = SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.database); var saved = table.find().first();
            var at = f.at(OperatorPlacement.Resource.JOIN_FACTS);
            for (var mutation : List.of(new Document("revision",0L),new Document("preparationId",UUID.randomUUID().toString()),
                    new Document("shapes",List.of(new Document("database",f.database.getName()).append("stepId","bad!"))),
                    new Document("placements",List.of(new Document("database","private-sentinel"))))) {
                table.updateOne(new Document(),new Document("$set",mutation)); var before = f.snapshot();
                code(() -> f.writer(at).save(at.mapName(),"key",MongoJoinStateFixture.payload(at.resource(), 1)),IoError.DOCUMENT_UNREADABLE);
                code(() -> f.writer(at).load(at.mapName(),"key"),IoError.DOCUMENT_UNREADABLE);
                assertThat(f.snapshot()).isEqualTo(before); table.replaceOne(new Document(),saved);
            }
        });
    }

    @Test void aLegalOlderInventoryCannotMakeUnregisteredColdBytesReadable() {
        withFixture(f -> {
            var table = SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.database); Document original = table.find().first();
            var at = f.at(OperatorPlacement.Resource.JOIN_FACTS); var writer = f.writer(at); writer.save(at.mapName(),"key",MongoJoinStateFixture.payload(at.resource(), 1));
            table.replaceOne(new Document(),original); var before = f.snapshot();
            // Reads are not fenced within a lease: the writer still reads back its own bytes until its next proof.
            assertThat(writer.load(at.mapName(),"key")).hasValue(MongoJoinStateFixture.payload(at.resource(), 1));
            ((LeasedStateStore) writer).dropLease();
            code(() -> writer.load(at.mapName(),"key"),IoError.DOCUMENT_UNREADABLE);
            code(() -> writer.loadAll(at.mapName(),List.of("key")),IoError.DOCUMENT_UNREADABLE);
            var fresh = f.writer(at);
            code(() -> fresh.load(at.mapName(),"key"),IoError.DOCUMENT_UNREADABLE);
            code(() -> fresh.loadAll(at.mapName(),List.of("key")),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void aLegalOlderInventoryCannotAdoptUnregisteredColdBytesThroughANewWrite() {
        withFixture(f -> {
            var table = SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.database); Document original = table.find().first();
            var at = f.at(OperatorPlacement.Resource.JOIN_FACTS); var writer = f.writer(at); writer.save(at.mapName(),"key",MongoJoinStateFixture.payload(at.resource(), 1));
            table.replaceOne(new Document(),original); var before = f.snapshot();
            code(() -> writer.save(at.mapName(),"key",MongoJoinStateFixture.payload(at.resource(), 2)),IoError.DOCUMENT_UNREADABLE);
            code(() -> writer.saveIfAbsent(at.mapName(),"other",MongoJoinStateFixture.payload(at.resource(), 2)),IoError.DOCUMENT_UNREADABLE);
            code(() -> writer.delete(at.mapName(),"key"),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void aMissingShapeMustNotAuthorizeANewInterpretationOfExistingColdBytes() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE); f.writer(at).save(at.mapName(),"key",nestState(1));
            SystemCollections.CACHE_NEST_SHAPES.on(f.database).deleteMany(new Document()); var before = f.snapshot();
            code(() -> f.domain.nestShapes(SCOPE,f.database.getName(),WorkloadClaimFence.from(f.claim),ACTIVE)
                    .recordIfAbsent("step",Set.of("another-path")),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void missingOrIncompatibleShapeRefusesMapStoreReadsAndWrites() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE); var writer = f.writer(at);
            SystemCollections.CACHE_NEST_SHAPES.on(f.database).deleteMany(new Document()); var before = f.snapshot();
            code(() -> writer.save(at.mapName(),"key",nestState(1)),IoError.DOCUMENT_UNREADABLE);
            code(() -> writer.load(at.mapName(),"key"),IoError.DOCUMENT_UNREADABLE); assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void shapePublicationRetainsOneWinnerAndRoundTripsAllOpaquePaths() {
        withFixture(f -> {
            var shapes = f.domain.nestShapes(SCOPE,f.database.getName(),WorkloadClaimFence.from(f.claim),ACTIVE);
            Set<String> paths = Set.of("root", "root.items\nfield", new String(new char[]{0xd800}), Character.toString(0xfffd));
            assertThat(shapes.recordIfAbsent("another-step",paths)).isEmpty();
            assertThat(shapes.recordIfAbsent("another-step",Set.of("different"))).hasValue(paths);
            assertThat(shapes.read("another-step")).hasValue(paths);
            assertThat(shapes.recordIfAbsent("empty-step",Set.of())).isEmpty();
            assertThat(shapes.recordIfAbsent("empty-step",Set.of("root"))).hasValue(Set.of());
        });
    }

    @Test void concurrentShapePublicationReturnsTheSameDurableWinnerAcrossClients() {
        withFixture(f -> {
            var gate = new CountDownLatch(1);
            try (var other = MongoCacheDomain.connect(f.binding,Duration.ofSeconds(5),"shape-other"); var workers = Executors.newFixedThreadPool(2)) {
                var left = f.domain.nestShapes(SCOPE,f.database.getName(),WorkloadClaimFence.from(f.claim),ACTIVE);
                var right = other.nestShapes(SCOPE,f.database.getName(),WorkloadClaimFence.from(f.claim),ACTIVE);
                var one = workers.submit(() -> { await(gate); return left.recordIfAbsent("race",Set.of("one")); });
                var two = workers.submit(() -> { await(gate); return right.recordIfAbsent("race",Set.of("two")); });
                gate.countDown(); var first = one.get(15,TimeUnit.SECONDS); var second = two.get(15,TimeUnit.SECONDS);
                assertThat(List.of(first,second).stream().filter(Optional::isEmpty).count()).isOne();
                var actual = left.read("race").orElseThrow(); assertThat(first.orElse(Set.of("one"))).isEqualTo(actual);
                assertThat(second.orElse(Set.of("two"))).isEqualTo(actual);
            }
        });
    }

    @Test void malformedShapesAndMissingShapeStructureNeverBecomeAnEmptyShape() {
        withFixture(f -> {
            var shapes = f.domain.nestShapes(SCOPE,f.database.getName(),WorkloadClaimFence.from(f.claim),ACTIVE);
            var table = SystemCollections.CACHE_NEST_SHAPES.on(f.database); var saved = table.find().first();
            for (var mutation : List.of(new Document("paths",List.of("bad!")),new Document("paths",List.of("AA")),
                    new Document("paths",List.of(OperatorStateText.encode("root"),OperatorStateText.encode("root"))),
                    new Document("formatVersion",1L),new Document("extra","private-sentinel"))) {
                table.updateOne(new Document(),new Document("$set",mutation));
                code(() -> shapes.read("step"),IoError.DOCUMENT_UNREADABLE);
                code(() -> f.writer(f.at(OperatorPlacement.Resource.NEST_STATE)).load(f.at(OperatorPlacement.Resource.NEST_STATE).mapName(),"key"),IoError.DOCUMENT_UNREADABLE);
                table.replaceOne(new Document(),saved);
            }
            table.drop(); code(() -> shapes.recordIfAbsent("step",Set.of("root")),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.database.listCollectionNames().into(new ArrayList<>())).doesNotContain("nest_shapes");
        });
    }

    @Test void shapeCandidatesAreCapturedBeforeCallbacksAndOldClaimsCannotPublishAnotherShape() {
        withFixture(f -> {
            var paths = new LinkedHashSet<>(Set.of("root")); var once = new AtomicBoolean();
            var captured = new MongoCacheNestShapeStore(new MongoCachePipelineAccess(f.client,f.database,SCOPE,WorkloadClaimFence.from(f.claim),() -> {
                if (once.compareAndSet(false,true)) paths.add("mutated");
            }),f.database.getName());
            captured.recordIfAbsent("captured",paths);
            assertThat(captured.read("captured")).hasValue(Set.of("root"));
            var old = f.domain.nestShapes(SCOPE,f.database.getName(),WorkloadClaimFence.from(f.claim),ACTIVE);
            f.domain.workloadClaims(BUSINESS).advanceExecution(f.claim,1,Set.of(OWNER.nodeId())).orElseThrow(); var before = f.snapshot();
            code(() -> old.recordIfAbsent("late",Set.of("root")),IoError.WORKLOAD_CLAIM_FENCED);
            code(() -> f.domain.nestShapes(SCOPE,f.database.getName()).recordIfAbsent("readonly",Set.of("root")),IoError.CACHE_BUSINESS_FENCED);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void aLegacyJoinPlacementCannotHideBehindACurrentRow() {
        withFixture(f -> {
            for (var kind : List.of(OperatorPlacement.Resource.JOIN_FACTS, OperatorPlacement.Resource.JOIN_DIMENSIONS,
                    OperatorPlacement.Resource.JOIN_INDEXES, OperatorPlacement.Resource.JOIN_WRITERS)) {
                var at = f.at(kind);
                var writer = f.writer(at);
                writer.save(at.mapName(), "first", MongoJoinStateFixture.payload(kind, 1));
                writer.save(at.mapName(), "second", MongoJoinStateFixture.payload(kind, 2));
                var rows = MongoCacheOperatorStateStore.table(kind).on(f.database);
                var old = new Document("_id.key", OperatorStateText.encode("second"));
                rows.updateOne(old, new Document("$set", new Document("formatVersion", 3)));
                var before = f.snapshot();
                var saved = rows.find(old).first();
                code(() -> f.domain.requireCompatibleJoin(SCOPE, ACTIVE), IoError.JOIN_STATE_REBUILD_REQUIRED);
                code(() -> f.domain.requireCompatibleJoin(SCOPE, ACTIVE,
                        ignored -> { throw new AssertionError("unexpected schema lookup"); },
                        (columns, row) -> { throw new AssertionError("unexpected row decode"); }),
                        IoError.JOIN_STATE_REBUILD_REQUIRED);
                code(() -> writer.load(at.mapName(), "second"), IoError.JOIN_STATE_REBUILD_REQUIRED);
                assertThat(f.snapshot()).isEqualTo(before);
                assertThat(rows.find(old).first()).isEqualTo(saved);
                for (Object invalid : List.of(4L, 4.0, List.of(4))) {
                    rows.updateOne(old, new Document("$set", new Document("formatVersion", invalid)));
                    var invalidSnapshot = f.snapshot();
                    unreadableJoinVersion(() -> f.domain.requireCompatibleJoin(SCOPE, ACTIVE));
                    unreadableJoinVersion(() -> f.domain.requireCompatibleJoin(SCOPE, ACTIVE,
                            ignored -> { throw new AssertionError("unexpected schema lookup"); },
                            (columns, row) -> { throw new AssertionError("unexpected row decode"); }));
                    assertThat(f.snapshot()).isEqualTo(invalidSnapshot);
                    assertThat(rows.find(old).first()).containsEntry("formatVersion", invalid);
                }
                writer.save(at.mapName(), "second", MongoJoinStateFixture.payload(kind, 2));
                f.domain.requireCompatibleJoin(SCOPE, ACTIVE);
            }
        });
    }

    @Test void legacyReplicaProgressAloneRequiresARebuildInItsOwnGeneration() {
        withFixture(f -> {
            var rows = SystemCollections.CACHE_JOIN_PROGRESS.on(f.database);
            var id = new Document("scope", MongoPipelinePreparationFacts.scope(SCOPE))
                    .append("step", "join").append("destination", "physical");
            var old = new Document("_id", id).append("version", 1).append("contract", "old").append("prefix", 7L);
            var other = new PipelineIntentScope("cluster-a", 1, "cache-a", "other", 1);
            var foreign = new Document(old).append("_id", new Document(id)
                    .append("scope", MongoPipelinePreparationFacts.scope(other)));
            rows.insertOne(foreign);
            f.domain.requireCompatibleJoin(SCOPE, ACTIVE);
            rows.insertOne(old);
            code(() -> f.domain.requireCompatibleJoin(SCOPE, ACTIVE), IoError.JOIN_STATE_REBUILD_REQUIRED);
            assertThat(rows.find(new Document("_id", id)).first()).isEqualTo(old);
        });
    }

    @Test void joinDocumentsPreserveVersionedStateAndRefuseLegacyWithoutChangingProgress() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.JOIN_FACTS);
            var writer = f.writer(at);
            var name = at.mapName();
            writer.saveAll(name, Map.of("first", MongoJoinStateFixture.fact(42), "second", MongoJoinStateFixture.fact(43)));
            var table = SystemCollections.CACHE_JOIN_FACTS.on(f.database);
            var saved = table.find().first();
            assertThat(saved.get("formatVersion")).isEqualTo(4);
            assertThat(saved.get("state", Document.class)).containsEntry("kind", "fact").containsEntry("payloadVersion", 1);
            f.domain.requireCompatibleJoin(SCOPE, ACTIVE);
            assertThat(writer.loadAll(name, List.of("first", "second", "absent"))).containsOnlyKeys("first", "second");
            assertThat(writer.load(name, "absent")).isEmpty();

            var stream = new java.io.ByteArrayOutputStream();
            try (var out = new java.io.ObjectOutputStream(stream)) { out.writeObject(Map.of("id", 42)); }
            table.updateMany(new Document(), new Document("$set", new Document("formatVersion", 1)
                    .append("state", new Binary(stream.toByteArray()))));
            var before = f.snapshot();
            code(() -> f.domain.requireCompatibleJoin(SCOPE, ACTIVE), IoError.JOIN_STATE_REBUILD_REQUIRED);
            code(() -> writer.load(name, "first"), IoError.JOIN_STATE_REBUILD_REQUIRED);
            code(() -> writer.loadAll(name, List.of("first", "second")), IoError.JOIN_STATE_REBUILD_REQUIRED);
            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(table.countDocuments(new Document("formatVersion", 1))).isEqualTo(2);

            for (var change : List.of(new Document("formatVersion", 2), new Document("formatVersion", 12),
                    new Document("formatVersion", 3).append("state.payloadVersion", 99), new Document("state.payloadVersion", 99),
                    new Document("state.kind", "dimension"), new Document("state.payload", "bad"))) {
                table.updateMany(new Document(), new Document("$set", new Document("formatVersion", 4)
                        .append("state", saved.get("state"))));
                table.updateMany(new Document(), new Document("$set", change));
                code(() -> f.domain.requireCompatibleJoin(SCOPE, ACTIVE), IoError.DOCUMENT_UNREADABLE);
                code(() -> writer.loadAll(name, List.of("first")), IoError.DOCUMENT_UNREADABLE);
            }
            table.updateMany(new Document(), new Document("$set", new Document("formatVersion", 1)
                    .append("state", new Binary(new byte[]{1, 2}))));
            code(() -> f.domain.requireCompatibleJoin(SCOPE, ACTIVE), IoError.DOCUMENT_UNREADABLE);
        });
    }

    @Test void resourceTypesUseIndependentCollectionsAndKeyedBatches() {
        withFixture(f -> {
            for (var kind : OperatorPlacement.Resource.values()) {
                var placement = f.at(kind); var store = f.writer(placement);
                if (kind == OperatorPlacement.Resource.AGGREGATE_STATE) {
                    // The ordered resource has its own collection too, written by whole commits and not by the keyed operations.
                    var ordered = (io.tapstate.spi.store.OrderedStateStore) store;
                    ordered.commit(List.of(new io.tapstate.spi.store.OrderedStateStore.Entry(new byte[]{1}, new byte[]{(byte)kind.ordinal()})), List.of());
                    var read = ordered.loadAll(List.of(new byte[]{1}, new byte[]{2}));
                    assertThat(read.get(0)).isEqualTo(new byte[]{(byte)kind.ordinal()}); assertThat(read.get(1)).isNull();
                    assertThat(MongoCacheOperatorStateStore.table(kind).on(f.database).countDocuments()).isOne();
                    continue;
                }
                store.save(placement.mapName(), "key", state(kind, (byte)kind.ordinal()));
                assertThat(store.saveIfAbsent(placement.mapName(), "key", state(kind, 99))).hasValue(state(kind, (byte)kind.ordinal()));
                assertThat(store.saveIfAbsent(placement.mapName(), "other", state(kind, 42))).isEmpty();
                assertThat(store.loadAll(placement.mapName(), List.of("key", "other", "missing"))).containsOnlyKeys("key", "other");
                assertThat(store.load(placement.mapName(), "key")).hasValue(state(kind, (byte)kind.ordinal()));
                assertThat(store.count(placement.mapName())).isEqualTo(2);
                store.delete(placement.mapName(), "other"); assertThat(store.count(placement.mapName())).isOne();
                assertThat(MongoCacheOperatorStateStore.table(kind).on(f.database).countDocuments()).isOne();
            }
            assertThat(f.database.listCollectionNames().into(new ArrayList<>())).doesNotContain("operator_state", "pdk_notes", "nest_dead_letters");
        });
    }

    @Test void originalScopeCanReloadAfterReopenWithoutCreatingOrChangingAnything() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE); f.writer(at).save(at.mapName(), "key", nestState(1,2)); var before = f.snapshot();
            try (var reopened = MongoCacheDomain.connect(f.binding, Duration.ofSeconds(5), "reopen")) {
                assertThat(reopened.operatorState(at).load(at.mapName(), "key")).hasValue(nestState(1,2));
            }
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void readOnlyViewsCannotMutateAndAnActiveWriterCannotPerformRetirement() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.JOIN_FACTS); var store = f.domain.operatorState(at); var before = f.snapshot();
            code(() -> store.save(at.mapName(), "key", MongoJoinStateFixture.payload(at.resource(), 1)), IoError.CACHE_BUSINESS_FENCED);
            code(() -> store.saveIfAbsent(at.mapName(), "key", MongoJoinStateFixture.payload(at.resource(), 1)), IoError.CACHE_BUSINESS_FENCED);
            code(() -> store.delete(at.mapName(), "key"), IoError.CACHE_BUSINESS_FENCED);
            code(() -> f.writer(at).dropNamespace(at.mapName()), IoError.WORKLOAD_CLAIM_FENCED);
            code(() -> store.load("join.orders.step.fact", "key"), IoError.CACHE_BUSINESS_FENCED);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void inputBytesAreCapturedBeforeAnyGuardCallback() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE); byte[] bytes = nestState(1, 2); var once = new AtomicBoolean();
            var writer = new MongoCacheOperatorStateStore(new MongoCachePipelineAccess(f.client, f.database, SCOPE, WorkloadClaimFence.from(f.claim), () -> {
                if (once.compareAndSet(false,true)) bytes[0] = 99;
            }), at);
            writer.save(at.mapName(), "key", bytes);
            assertThat(f.writer(at).load(at.mapName(), "key")).hasValue(nestState(1,2)); assertThat(bytes[0]).isEqualTo((byte)99);
        });
    }

    @Test void anOldExecutionCannotWriteDeleteOrAllocateWithTheAdvancedClaim() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.JOIN_WRITERS); var old = f.writer(at); old.save(at.mapName(), "key", MongoJoinStateFixture.payload(at.resource(), 1));
            var advanced = f.domain.workloadClaims(BUSINESS).advanceExecution(f.claim,1,Set.of(OWNER.nodeId())).orElseThrow(); var before = f.snapshot();
            code(() -> old.save(at.mapName(), "key", MongoJoinStateFixture.payload(at.resource(), 2)), IoError.WORKLOAD_CLAIM_FENCED);
            code(() -> old.saveIfAbsent(at.mapName(), "new", MongoJoinStateFixture.payload(at.resource(), 2)), IoError.WORKLOAD_CLAIM_FENCED);
            code(() -> old.delete(at.mapName(), "key"), IoError.WORKLOAD_CLAIM_FENCED); assertThat(f.snapshot()).isEqualTo(before);
            var current = f.domain.operatorState(at,WorkloadClaimFence.from(advanced),ACTIVE); current.save(at.mapName(), "key", MongoJoinStateFixture.payload(at.resource(), 3));
            assertThat(current.load(at.mapName(), "key")).hasValue(MongoJoinStateFixture.payload(at.resource(), 3));
        });
    }

    @Test void aNewStableGenerationUsesDifferentHotAndColdAddressesAndDoesNotAdoptOldBytes() {
        // The old writer's first read and write below rely on its standing lease; a lease longer than any
        // fixture keeps that from depending on how long the setup took.
        System.setProperty(MongoCacheOperatorStateStore.LEASE_PROPERTY, "600000");
        try {
            aNewStableGenerationUnderAStandingLease();
        } finally {
            System.clearProperty(MongoCacheOperatorStateStore.LEASE_PROPERTY);
        }
    }

    private static void aNewStableGenerationUnderAStandingLease() {
        withFixture(f -> {
            var oldAt = f.at(OperatorPlacement.Resource.NEST_STATE); var old = f.writer(oldAt); old.save(oldAt.mapName(), "key", nestState(1));
            var next = new PipelineIntentScope("cluster-a",1,"cache-a","orders",2);
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database).updateOne(new Document("_id","orders"),new Document("$set",new Document("scope",MongoPipelinePreparationFacts.scope(next))));
            f.claims().updateOne(new Document("_id",MongoWorkloadClaimStore.id(KEY)),new Document("$set",new Document("pipelineScope",MongoPipelinePreparationFacts.scope(next))));
            var nextAt = new OperatorPlacement(next,f.database.getName(),oldAt.resource(),oldAt.stepId(),oldAt.pathId(),oldAt.namespace());
            f.genesis(next);
            f.domain.nestShapes(next,f.database.getName(),WorkloadClaimFence.from(f.claim),ACTIVE).recordIfAbsent("step",Set.of("root"));
            var current = f.domain.operatorState(nextAt,WorkloadClaimFence.from(f.claim),ACTIVE);
            assertThat(nextAt.mapName()).isNotEqualTo(oldAt.mapName()); assertThat(current.load(nextAt.mapName(),"key")).isEmpty();
            current.save(nextAt.mapName(),"key",nestState(2)); var before = f.snapshot();
            // Within its lease the old writer may still read its own old address; its next write is refused by
            // the claim compare-and-set, and that refusal ends the lease, so everything after it proves again.
            assertThat(old.load(oldAt.mapName(),"key")).hasValue(nestState(1));
            code(() -> old.save(oldAt.mapName(),"key",nestState(99)),IoError.WORKLOAD_CLAIM_FENCED);
            code(() -> old.load(oldAt.mapName(),"key"),IoError.CACHE_BUSINESS_FENCED);
            code(() -> old.save(oldAt.mapName(),"key",nestState(99)),IoError.CACHE_BUSINESS_FENCED);
            code(() -> old.delete(oldAt.mapName(),"key"),IoError.CACHE_BUSINESS_FENCED);
            assertThat(f.snapshot()).isEqualTo(before); assertThat(SystemCollections.CACHE_NEST_STATE.on(f.database).countDocuments()).isEqualTo(2);
            assertThat(current.load(nextAt.mapName(),"key")).hasValue(nestState(2));
        });
    }

    @Test void ordinaryOpaqueReadsAndWritesUseMongoWhenCatalogEntriesAreMissing() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE); var table = SystemCollections.CACHE_NEST_STATE.on(f.database);
            table.dropIndex("operator_placement"); var before = f.snapshot();
            assertThat(f.writer(at).load(at.mapName(), "key")).isEmpty();
            assertThat(f.snapshot()).isEqualTo(before);
            table.drop();
            var writer = f.writer(at);
            writer.save(at.mapName(), "key", nestState(1));
            assertThat(writer.load(at.mapName(), "key")).hasValue(nestState(1));
            assertThat(table.listIndexes().into(new ArrayList<>())).extracting(index -> index.getString("name")).containsExactly("_id_");
        });
    }

    @Test void damagedOpaqueRecordsAreNotConvertedToAnEmptyMapOrLeakedThroughCauses() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.JOIN_DIMENSIONS); var writer = f.writer(at); writer.save(at.mapName(),"key",MongoJoinStateFixture.payload(at.resource(), 1));
            var table = MongoCacheOperatorStateStore.table(at.resource()).on(f.database); var saved = table.find().first();
            for (var mutation : List.of(new Document("formatVersion",1L),new Document("state","private-sentinel"),new Document("state",new Binary((byte)0x80,new byte[]{1})))) {
                table.updateOne(new Document(),new Document("$set",mutation));
                code(() -> writer.load(at.mapName(),"key"),IoError.DOCUMENT_UNREADABLE);
                code(() -> writer.loadAll(at.mapName(),List.of("key")),IoError.DOCUMENT_UNREADABLE);
                table.replaceOne(new Document(),saved);
            }
        });
    }

    @Test void losingTheGuardAfterPayloadWriteRollsBackClaimCheckpointAndPayloadTogether() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.JOIN_INDEXES); var lost = new AtomicBoolean();
            var listener = new CommandListener() { @Override public void commandStarted(CommandStartedEvent event) {
                if (event.getCommandName().equals("update") && event.getCommand().getString("update").getValue().equals("join_indexes")) lost.set(true);
            }};
            try (var observed = observed(listener)) {
                var writer = new MongoCacheOperatorStateStore(new MongoCachePipelineAccess(observed,observed.getDatabase(f.database.getName()),SCOPE,WorkloadClaimFence.from(f.claim),() -> {
                    if (lost.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null);
                }),at);
                writer.openLease(); var before = f.snapshot();
                code(() -> writer.save(at.mapName(),"key",MongoJoinStateFixture.payload(at.resource(), 1)),IoError.WORKLOAD_CLAIM_FENCED);
                assertThat(lost).isTrue(); assertThat(f.snapshot()).isEqualTo(before);
            }
        });
    }

    @Test void aDelayedWriteCannotPassItsOriginalClaimAfterAnotherClientAdvancedTheExecution() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE); var pause = new CountDownLatch(1); var resume = new CountDownLatch(1); var once = new AtomicBoolean();
            var listener = new CommandListener() { @Override public void commandStarted(CommandStartedEvent event) {
                if (event.getCommandName().equals("update") && event.getCommand().getString("update").getValue().equals("workload_claims") && once.compareAndSet(false,true)) {
                    pause.countDown(); await(resume);
                }
            }};
            try (var observed = observed(listener); var worker = Executors.newSingleThreadExecutor()) {
                var writer = new MongoCacheOperatorStateStore(new MongoCachePipelineAccess(observed,observed.getDatabase(f.database.getName()),SCOPE,WorkloadClaimFence.from(f.claim),ACTIVE),at);
                var future = worker.submit(() -> writer.save(at.mapName(),"key",nestState(1)));
                try { assertThat(pause.await(10,TimeUnit.SECONDS)).isTrue(); f.domain.workloadClaims(BUSINESS).advanceExecution(f.claim,1,Set.of(OWNER.nodeId())).orElseThrow(); }
                finally { resume.countDown(); }
                assertThatThrownBy(() -> future.get(15,TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class)
                    .satisfies(failure -> assertThat(((TapstateException)failure.getCause()).code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
                assertThat(SystemCollections.CACHE_NEST_STATE.on(f.database).countDocuments()).isZero();
                assertThat(f.claims().find().first().get("fencedPipelineWrites")).isEqualTo(1L);
            }
        });
    }

    @Test void concurrentSaveIfAbsentReturnsOneDurableWinnerToBothCallers() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.JOIN_WRITERS); var gate = new CountDownLatch(1);
            try (var other = MongoCacheDomain.connect(f.binding,Duration.ofSeconds(5),"other"); var workers = Executors.newFixedThreadPool(2)) {
                var one = workers.submit(() -> { await(gate); return f.writer(at).saveIfAbsent(at.mapName(),"key",MongoJoinStateFixture.payload(at.resource(), 1)); });
                var two = workers.submit(() -> { await(gate); return other.operatorState(at,WorkloadClaimFence.from(f.claim),ACTIVE).saveIfAbsent(at.mapName(),"key",MongoJoinStateFixture.payload(at.resource(), 2)); });
                gate.countDown(); var first = one.get(15,TimeUnit.SECONDS); var second = two.get(15,TimeUnit.SECONDS);
                assertThat(List.of(first,second).stream().filter(Optional::isEmpty).count()).isOne();
                byte[] actual = f.writer(at).load(at.mapName(),"key").orElseThrow();
                assertThat(first.orElse(MongoJoinStateFixture.payload(at.resource(), 1))).isEqualTo(actual); assertThat(second.orElse(MongoJoinStateFixture.payload(at.resource(), 2))).isEqualTo(actual);
                assertThat(f.writer(at).count(at.mapName())).isOne();
            }
        });
    }

    @Test void aMalformedUtf16KeyCannotOverwriteTheReplacementCharacterKey() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE); var store = f.writer(at);
            String replacement = Character.toString(0xfffd); String unpaired = new String(new char[]{0xd800});
            store.save(at.mapName(),replacement,nestState(1)); store.save(at.mapName(),unpaired,nestState(2));
            assertThat(store.load(at.mapName(),replacement)).hasValue(nestState(1));
            assertThat(store.load(at.mapName(),unpaired)).hasValue(nestState(2));
            assertThat(store.loadAll(at.mapName(),List.of(replacement,unpaired))).hasSize(2);
        });
    }

    @Test void malformedUtf16PlacementTextCannotAliasAnotherOperatorsColdAddress() {
        withFixture(f -> {
            var original = f.at(OperatorPlacement.Resource.NEST_STATE);
            var replacement = new OperatorPlacement(SCOPE,f.database.getName(),original.resource(),"step","root",Character.toString(0xfffd));
            var unpaired = new OperatorPlacement(SCOPE,f.database.getName(),original.resource(),"step","root",new String(new char[]{0xd800}));
            f.writer(replacement).save(replacement.mapName(),"key",nestState(1)); f.writer(unpaired).save(unpaired.mapName(),"key",nestState(2));
            assertThat(f.writer(replacement).load(replacement.mapName(),"key")).hasValue(nestState(1));
            assertThat(f.writer(unpaired).load(unpaired.mapName(),"key")).hasValue(nestState(2));
            assertThat(SystemCollections.CACHE_NEST_STATE.on(f.database).countDocuments()).isEqualTo(2);
        });
    }

    @Test void aPreparedExtraDatabaseHoldsNestStateAndShapeWhileControlStaysInTheDefaultCache() {
        withFixture(f -> withExtra(f,(bound,target) -> {
            bound.prepareOperatorDatabase(SCOPE,target.getName(),WorkloadClaimFence.from(f.claim),UUID.randomUUID().toString(),ACTIVE);
            var shape = bound.nestShapes(SCOPE,target.getName(),WorkloadClaimFence.from(f.claim),ACTIVE);
            assertThat(shape.recordIfAbsent("extra-step",Set.of("root"))).isEmpty();
            var at = new OperatorPlacement(SCOPE,target.getName(),OperatorPlacement.Resource.NEST_STATE,"extra-step","root","extra-logical");
            var state = bound.operatorState(at,WorkloadClaimFence.from(f.claim),ACTIVE);
            ((NestReleaseStore)state).saveWithRelease(at.mapName(),"key",nestState(1,2,3),new byte[]{9});
            assertThat(((NestReleaseStore)state).pendingReleases(at.mapName(),null)).singleElement().satisfies(key -> assertThat(key.stateKey()).isEqualTo("key"));
            assertThat(state.load(at.mapName(),"key")).hasValue(nestState(1,2,3));
            assertThat(SystemCollections.CACHE_NEST_STATE.on(target).countDocuments()).isEqualTo(1);
            assertThat(SystemCollections.CACHE_NEST_SHAPES.on(target).countDocuments()).isEqualTo(1);
            assertThat(SystemCollections.CACHE_NEST_STATE.on(f.database).countDocuments()).isZero();
            assertThat(target.listCollectionNames()).containsExactlyInAnyOrder("cache_identity","schema_migrations","nest_state","nest_shapes");
            var inventory = SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.database).find().first();
            assertThat(inventory.getList("shapes",Document.class)).contains(new Document("database",target.getName()).append("stepId",OperatorStateText.encode("extra-step")));
            assertThat(inventory.getList("placements",Document.class)).contains(MongoOperatorInventory.location(at));
            assertThatThrownBy(() -> bound.operatorState(new OperatorPlacement(SCOPE,target.getName(),OperatorPlacement.Resource.JOIN_FACTS,"join","fact","join-logical")))
                    .isInstanceOfSatisfying(TapstateException.class,e -> assertThat(e.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));
        }));
    }

    @Test void historyResetSealsTheRegisteredOperatorDatabaseWithThePrimaryCache() {
        withFixture(f -> withExtra(f, (bound, target) -> {
            var original = new CachePreparation("auth-a", new CacheAuthScope("cluster-a", 1, StorageBinding.Mode.OP, "cache-a", 1));
            var fence = WorkloadClaimFence.from(f.claim);
            var oldOperation = UUID.randomUUID().toString();
            bound.prepareOperatorDatabase(SCOPE, target.getName(), fence, oldOperation, ACTIVE);
            var shape = bound.nestShapes(SCOPE, target.getName(), fence, ACTIVE);
            assertThat(shape.recordIfAbsent("extra-step", Set.of("root"))).isEmpty();
            var location = new OperatorPlacement(SCOPE, target.getName(), OperatorPlacement.Resource.NEST_STATE,
                    "extra-step", "root", "extra-logical");
            var oldWriter = bound.operatorState(location, fence, ACTIVE);
            oldWriter.save(location.mapName(), "retired", nestState(1));
            // The legacy business fixture did not go through cluster membership preparation.
            SystemCollections.CACHE_CLUSTER_MEMBERSHIP.on(f.database).insertOne(new Document("_id", BUSINESS.clusterId())
                    .append("cacheScope", MongoValidationControlStore.scope(BUSINESS)).append("phase", "COMMITTED")
                    .append("revision", 1L).append("activeNodeIds", List.of(OWNER.nodeId())));
            // The format 1 fixture stops its legacy lease before the business migration.
            assertThat(new MongoWorkloadClaimStore(f.claims()).release(f.claim)).isTrue();

            var preparationId = f.claims().find(new Document("_id", MongoWorkloadClaimStore.id(KEY))).first()
                    .get("pipelinePreparation", Document.class).getString("preparationId");
            var node = new WorkloadClaimFence(new WorkloadClaimKey("cluster-a", WorkloadClaimType.NODE_SESSION, OWNER.nodeId()),
                    OWNER, 1, 0, 1);
            var pipelines = List.of(new PipelinePreparation(SCOPE.pipelineId(), SCOPE.stateGeneration(),
                    PipelinePreparation.Phase.COMPLETE, SCOPE, preparationId, node));
            new MongoCacheClusterRecoveryPreparation(f.client, f.database, original, MongoRateHistoryStore.DEFAULT_RETENTION, ACTIVE)
                    .prepare(after -> new MongoCacheClusterRecoveryPreparation.Page(0, after == null ? pipelines : List.of(), false));
            SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(f.database).drop();
            var inventory = bound.inspectClusterHistoryReset(original, pipelines, ACTIVE);
            assertThat(inventory.namespaces()).containsOnlyKeys(f.database.getName(), target.getName());

            String operation = UUID.randomUUID().toString();
            var replacement = new CachePreparation(operation, new CacheAuthScope("cluster-a", 1, StorageBinding.Mode.OP,
                    UUID.randomUUID().toString(), 2));
            assertThat(bound.retireClusterHistoryReset(original, operation, inventory, pipelines, ACTIVE)).isZero();
            long sealed = bound.sealClusterHistoryReset(original, operation, inventory, ACTIVE);
            assertThat(bound.sealClusterHistoryReset(original, operation, inventory, ACTIVE)).isEqualTo(sealed);
            var operatorIdentity = SystemCollections.CACHE_IDENTITY.on(target).find(new Document("_id", "operator")).first();
            var cacheIdentity = SystemCollections.CACHE_IDENTITY.on(f.database).find(new Document("_id", "cluster")).first();
            assertThatThrownBy(() -> bound.replaceClusterHistoryReset(original, replacement, operation, inventory,
                    sealed + 1, ACTIVE)).isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(SystemCollections.CACHE_IDENTITY.on(target).find(new Document("_id", "operator")).first())
                    .isEqualTo(operatorIdentity);
            assertThat(SystemCollections.CACHE_IDENTITY.on(f.database).find(new Document("_id", "cluster")).first())
                    .isEqualTo(cacheIdentity);
            assertThat(bound.replaceClusterHistoryReset(original, replacement, operation, inventory, sealed, ACTIVE))
                    .isEqualTo(replacement);
            assertThat(bound.replaceClusterHistoryReset(original, replacement, operation, inventory, sealed, ACTIVE))
                    .isEqualTo(replacement);
            assertThat(SystemCollections.CACHE_IDENTITY.on(target).find(new Document("_id", "operator")).first())
                    .containsEntry("cacheIncarnation", replacement.authScope().cacheIncarnation());
            assertThat(SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(target).find(new Document("_id", "operator")).first())
                    .containsEntry("operationId", operation);
            assertThat(SystemCollections.CACHE_NEST_STATE.on(target).countDocuments()).isZero();
            assertThat(SystemCollections.CACHE_NEST_SHAPES.on(target).countDocuments()).isZero();

            var business = new CachePreparation(UUID.randomUUID().toString(), replacement.authScope());
            bound.prepareClusterHistoryResetBusiness(business, operation, inventory, 1, null, ACTIVE);
            assertThat(bound.loadBusinessScope(business.businessScope())).isEqualTo(business.businessScope());
            assertThat(SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(f.database).find(new Document("_id", "business")).first())
                    .containsEntry("installedVersion", 3);
        }));
    }

    @Test void ordinaryExtraDatabaseReadsCannotPrepareAnUnknownTarget() {
        withFixture(f -> withExtra(f,(bound,target) -> {
            var at = new OperatorPlacement(SCOPE,target.getName(),OperatorPlacement.Resource.NEST_STATE,"extra-step","root","extra-logical");
            var state = bound.operatorState(at,WorkloadClaimFence.from(f.claim),ACTIVE);
            assertThatThrownBy(() -> state.load(at.mapName(),"key")).isInstanceOf(TapstateException.class);
            assertThat(target.listCollectionNames()).isEmpty();
            assertThatThrownBy(() -> bound.nestShapes(SCOPE,target.getName()).read("extra-step")).isInstanceOf(TapstateException.class);
            assertThat(target.listCollectionNames()).isEmpty();
        }));
    }
    @Test void theSameStateGenerationCannotMoveAnExistingNestStepToAnotherDatabase() {
        withFixture(f -> withExtra(f,(bound,target) -> {
            bound.prepareOperatorDatabase(SCOPE,target.getName(),WorkloadClaimFence.from(f.claim),UUID.randomUUID().toString(),ACTIVE);
            var before = SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.database).find().first();
            code(() -> bound.nestShapes(SCOPE,target.getName(),WorkloadClaimFence.from(f.claim),ACTIVE).recordIfAbsent("step",Set.of("root")),IoError.CACHE_BUSINESS_FENCED);
            assertThat(SystemCollections.CACHE_NEST_SHAPES.on(target).countDocuments()).isZero();
            assertThat(SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.database).find().first()).isEqualTo(before);
        }));
    }
    @Test void aReleasedOriginalClaimCannotWriteThePreparedExtraDatabase() {
        withFixture(f -> withExtra(f,(bound,target) -> {
            MongoPreparedPipelineHistoryFixture.seed(f.client, f.database, SCOPE);
            var fence = WorkloadClaimFence.from(f.claim);
            bound.prepareOperatorDatabase(SCOPE,target.getName(),fence,UUID.randomUUID().toString(),ACTIVE);
            bound.nestShapes(SCOPE,target.getName(),fence,ACTIVE).recordIfAbsent("extra-step",Set.of("root"));
            var at = new OperatorPlacement(SCOPE,target.getName(),OperatorPlacement.Resource.NEST_STATE,"extra-step","root","extra-logical");
            var writer = bound.operatorState(at,fence,ACTIVE); writer.save(at.mapName(),"kept",nestState(1));
            assertThat(f.domain.workloadClaims(BUSINESS).release(f.claim)).isTrue();
            var before = SystemCollections.CACHE_PIPELINE_STATE.on(f.database).find().first();
            var inventory = SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.database).find().first();
            code(() -> writer.save(at.mapName(),"late",nestState(2)),IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(SystemCollections.CACHE_NEST_STATE.on(target).countDocuments()).isEqualTo(1);
            assertThat(SystemCollections.CACHE_PIPELINE_STATE.on(f.database).find().first()).isEqualTo(before);
            assertThat(SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.database).find().first()).isEqualTo(inventory);
        }));
    }
    @Test void anOccupiedUnknownTargetCannotBeAdoptedOrPartlyPrepareTheControlState() {
        withFixture(f -> withExtra(f,(bound,target) -> {
            try (var session = f.client.startSession()) {
                session.withTransaction(() -> { SystemCollections.CACHE_NEST_STATE.prepareCollectionOn(target,session); return null; },
                        TransactionOptions.builder().readConcern(ReadConcern.LOCAL).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build());
            }
            var before = SystemCollections.CACHE_PIPELINE_STATE.on(f.database).find().first();
            var claim = f.claims().find().first();
            assertThatThrownBy(() -> bound.prepareOperatorDatabase(SCOPE,target.getName(),WorkloadClaimFence.from(f.claim),UUID.randomUUID().toString(),ACTIVE))
                    .isInstanceOf(TapstateException.class);
            assertThat(target.listCollectionNames()).containsExactly("nest_state");
            assertThat(SystemCollections.CACHE_PIPELINE_STATE.on(f.database).find().first()).isEqualTo(before);
            assertThat(f.claims().find().first()).isEqualTo(claim);
        }));
    }
    @Test void hourlyInspectionIncludesTheOriginallyRegisteredOperatorDatabase() {
        withFixture(f -> withExtra(f, (bound, target) -> {
            var auth = new CacheAuthScope(BUSINESS.clusterId(), BUSINESS.bindingVersion(), StorageBinding.Mode.OP,
                    BUSINESS.cacheIncarnation(), 1);
            assertThat(bound.inspectStructure(auth, new MongoReadBudget(Duration.ofSeconds(5))))
                    .noneMatch(issue -> issue.database().equals(target.getName()));
            bound.prepareOperatorDatabase(SCOPE, target.getName(), WorkloadClaimFence.from(f.claim),
                    UUID.randomUUID().toString(), ACTIVE);
            var state = SystemCollections.CACHE_NEST_STATE;
            var index = state.indexes().getFirst();
            state.on(target).dropIndex(index.indexName());
            assertThat(bound.inspectStructure(auth, new MongoReadBudget(Duration.ofSeconds(5))))
                    .anySatisfy(issue -> {
                        assertThat(issue.database()).isEqualTo(target.getName());
                        assertThat(issue.collection()).isEqualTo(state.collectionName());
                        assertThat(issue.index()).isEqualTo(index.indexName());
                        assertThat(issue.problem()).isEqualTo(MongoStructureInspection.Problem.INDEX_MISSING);
                    });
            assertThat(IndexEnsure.existing(state.on(target), index)).isNull();
        }));
    }

    @Test void trustedConfigurationAndMasterNamesAndSystemDatabasesAreRejectedWithoutRawCauses() {
        withFixture(f -> withExtra(f,(bound,target) -> {
            var before = SystemCollections.CACHE_PIPELINE_STATE.on(f.database).find().first();
            for (String name : List.of("admin","config","local","configuration","master","bad/private-sentinel")) {
                assertThatThrownBy(() -> bound.prepareOperatorDatabase(SCOPE,name,WorkloadClaimFence.from(f.claim),UUID.randomUUID().toString(),ACTIVE))
                        .isInstanceOfSatisfying(TapstateException.class,error -> {
                            assertThat(error.code()).isEqualTo(StoreError.INVALID_OPERATOR_STATE_DATABASE); assertThat(error.getCause()).isNull();
                            assertThat(error.args().toString()).doesNotContain("private-sentinel");
                        });
            }
            assertThat(target.listCollectionNames()).isEmpty();
            assertThat(SystemCollections.CACHE_PIPELINE_STATE.on(f.database).find().first()).isEqualTo(before);
        }));
    }
    @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void aKnownExtraDatabaseCannotBeRecreatedAfterTotalLossEvenBeforeItsFirstStateWrite(boolean used) {
        withFixture(f -> withExtra(f,(bound,target) -> {
            var fence = WorkloadClaimFence.from(f.claim); String operation = UUID.randomUUID().toString();
            bound.prepareOperatorDatabase(SCOPE,target.getName(),fence,operation,ACTIVE);
            if (used) {
                bound.nestShapes(SCOPE,target.getName(),fence,ACTIVE).recordIfAbsent("extra-step",Set.of("root"));
                var at = new OperatorPlacement(SCOPE,target.getName(),OperatorPlacement.Resource.NEST_STATE,"extra-step","root","extra-logical");
                bound.operatorState(at,fence,ACTIVE).save(at.mapName(),"key",nestState(1));
            }
            target.drop(); var before = f.snapshot();
            code(() -> bound.prepareOperatorDatabase(SCOPE,target.getName(),fence,operation,ACTIVE),IoError.DOCUMENT_UNREADABLE);
            assertThat(target.listCollectionNames()).isEmpty(); assertThat(f.snapshot()).isEqualTo(before);
        }));
    }
    @Test void anotherPipelineCannotAdoptAChildPreparationThatContradictsRetainedHistory() {
        withFixture(f -> withExtra(f,(bound,target) -> {
            bound.prepareOperatorDatabase(SCOPE,target.getName(),WorkloadClaimFence.from(f.claim),UUID.randomUUID().toString(),ACTIVE);
            var sibling = new PipelineIntentScope(BUSINESS.clusterId(),BUSINESS.bindingVersion(),BUSINESS.cacheIncarnation(),"billing",1);
            var fence = f.sibling(sibling);
            SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(target).updateOne(new Document("_id","operator"),
                    new Document("$set",new Document("operationId",UUID.randomUUID().toString())));
            var before = f.snapshot();
            code(() -> bound.prepareOperatorDatabase(sibling,target.getName(),fence,UUID.randomUUID().toString(),ACTIVE),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(before);
        }));
    }
    @Test void aSiblingUsesTheOriginalChildPreparationWithoutDependingOnTheOtherPipelinesLiveClaim() {
        withFixture(f -> withExtra(f,(bound,target) -> {
            String first = UUID.randomUUID().toString();
            bound.prepareOperatorDatabase(SCOPE,target.getName(),WorkloadClaimFence.from(f.claim),first,ACTIVE);
            var sibling = new PipelineIntentScope(BUSINESS.clusterId(),BUSINESS.bindingVersion(),BUSINESS.cacheIncarnation(),"billing",1);
            var fence = f.sibling(sibling);
            bound.prepareOperatorDatabase(sibling,target.getName(),fence,UUID.randomUUID().toString(),ACTIVE);
            f.claims().deleteOne(new Document("_id",MongoWorkloadClaimStore.id(KEY)));
            bound.prepareOperatorDatabase(sibling,target.getName(),fence,UUID.randomUUID().toString(),ACTIVE);
            assertThat(SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(target).find().first()).containsEntry("operationId",first);
            var own = SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.database).find(new Document("_id",MongoPipelinePreparationFacts.scope(sibling))).first();
            assertThat(own.getList("databases",Document.class)).containsExactly(new Document("database",target.getName()).append("operationId",first));
        }));
    }
    @Test void defaultDatabasePreparationVerifiesExistingSchemaWithoutOperatorIdentityOrRegistration() {
        withFixture(f -> {
            MongoPreparedPipelineHistoryFixture.seed(f.client, f.database, SCOPE);
            var fence = WorkloadClaimFence.from(f.claim);
            var inventory = SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.database).find().first();
            f.domain.prepareOperatorDatabase(SCOPE,f.database.getName(),fence,UUID.randomUUID().toString(),ACTIVE);
            assertThat(SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.database).find().first()).isEqualTo(inventory);
            assertThat(SystemCollections.CACHE_IDENTITY.on(f.database).countDocuments(new Document("_id","operator"))).isZero();
            assertThat(f.domain.workloadClaims(BUSINESS).release(f.claim)).isTrue(); var before = f.snapshot();
            code(() -> f.domain.prepareOperatorDatabase(SCOPE,f.database.getName(),fence,UUID.randomUUID().toString(),ACTIVE),IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }
    @Test void crossDatabasePayloadWriteRollsBackWithDefaultControlAfterTheGuardIsLost() {
        withFixture(f -> withExtra(f,(bound,target) -> {
            var fence = WorkloadClaimFence.from(f.claim);
            bound.prepareOperatorDatabase(SCOPE,target.getName(),fence,UUID.randomUUID().toString(),ACTIVE);
            bound.nestShapes(SCOPE,target.getName(),fence,ACTIVE).recordIfAbsent("extra-step",Set.of("root"));
            var at = new OperatorPlacement(SCOPE,target.getName(),OperatorPlacement.Resource.NEST_STATE,"extra-step","root","logical");
            var lost = new AtomicBoolean(); var writing = new AtomicBoolean(); Map<String,List<Document>> before;
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (event.getDatabaseName().equals(target.getName()) && event.getCommandName().equals("update")
                            && event.getCommand().getString("update").getValue().equals("nest_state")) writing.set(true);
                }
                @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event) {
                    if (event.getCommandName().equals("update") && writing.compareAndSet(true,false)) lost.set(true);
                }
            };
            var policy = new OperatorDatabaseBinding(BUSINESS,f.database.getName(),"configuration","master");
            try (var client = observed(listener)) {
                var writer = new MongoCacheOperatorStateStore(new MongoCachePipelineAccess(client,client.getDatabase(f.database.getName()),
                        SCOPE,fence,() -> { if (lost.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null); },
                        MongoRateHistoryStore.DEFAULT_RETENTION,policy),at);
                writer.openLease(); before = f.snapshot();
                code(() -> writer.save(at.mapName(),"late",nestState(1)),IoError.WORKLOAD_CLAIM_FENCED);
            }
            assertThat(lost).isTrue(); assertThat(f.snapshot()).isEqualTo(before);
            assertThat(SystemCollections.CACHE_NEST_STATE.on(target).countDocuments()).isZero();
        }));
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"cache_identity","schema_migrations","nest_state","nest_shapes"})
    void ordinaryAccessAndPreparationCannotRepairMissingExtraDatabaseStructure(String missing) {
        withFixture(f -> withExtra(f,(bound,target) -> {
            var fence = WorkloadClaimFence.from(f.claim); String operation = UUID.randomUUID().toString();
            bound.prepareOperatorDatabase(SCOPE,target.getName(),fence,operation,ACTIVE);
            bound.nestShapes(SCOPE, target.getName(), fence, ACTIVE).recordIfAbsent("extra-step", Set.of("root"));
            target.getCollection(missing).drop(); var names = new HashSet<>(target.listCollectionNames().into(new ArrayList<>()));
            var before = f.snapshot();
            if (missing.equals("nest_state")) {
                assertThat(bound.nestShapes(SCOPE, target.getName()).read("extra-step")).contains(Set.of("root"));
            } else {
                code(() -> bound.nestShapes(SCOPE, target.getName()).read("extra-step"), IoError.DOCUMENT_UNREADABLE);
            }
            code(() -> bound.prepareOperatorDatabase(SCOPE,target.getName(),fence,operation,ACTIVE),IoError.DOCUMENT_UNREADABLE);
            assertThat(target.listCollectionNames()).containsExactlyInAnyOrderElementsOf(names);
            assertThat(f.snapshot()).isEqualTo(before);
        }));
    }

    @Test void anOperatorViewFailureInspectsOnlyTheRegisteredChildNamespace() {
        withFixture(f -> withExtra(f, (bound, target) -> {
            var fence = WorkloadClaimFence.from(f.claim);
            bound.prepareOperatorDatabase(SCOPE, target.getName(), fence, UUID.randomUUID().toString(), ACTIVE);
            bound.nestShapes(SCOPE, target.getName(), fence, ACTIVE).recordIfAbsent("extra-step", Set.of("root"));
            var at = new OperatorPlacement(SCOPE, target.getName(), OperatorPlacement.Resource.NEST_STATE,
                    "extra-step", "root", "logical");
            var writer = bound.operatorState(at, fence, ACTIVE);
            var physicalName = SystemCollections.CACHE_NEST_STATE.collectionName();
            SystemCollections.CACHE_NEST_STATE.on(target).drop();
            target.createView(physicalName, "unrelated_fixture", List.of());
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                assertThatThrownBy(() -> writer.save(at.mapName(), "late", nestState(1)))
                        .isInstanceOfSatisfying(TapstateException.class, error -> {
                            assertThat(error.code()).isEqualTo(IoError.STORE_UNAVAILABLE);
                            assertThat(error.args().get("detail").toString())
                                    .contains(target.getName() + "." + physicalName, "COLLECTION_TYPE");
                        });
                var groups = (List<?>) diagnostics.snapshot().get("mongo_groups");
                assertThat(groups).filteredOn(group -> "listCollections".equals(((Map<?, ?>) group).get("command")))
                        .singleElement().satisfies(group ->
                                assertThat(((Map<?, ?>) group).get("database")).isEqualTo(target.getName()));
            }
        }));
    }

    private static void withExtra(Fixture fixture,ExtraScenario scenario) throws Exception {
        String name = fixture.database.getName()+"_nest";
        var policy = new io.tapstate.spi.store.OperatorDatabaseBinding(BUSINESS,fixture.database.getName(),"configuration","master");
        try (var bound = MongoCacheDomain.connect(fixture.binding,Duration.ofSeconds(5),"extra-operator-it",MongoRateHistoryStore.DEFAULT_RETENTION,policy)) {
            scenario.run(bound,fixture.client.getDatabase(name));
        } finally { fixture.client.getDatabase(name).drop(); }
    }
    @FunctionalInterface private interface ExtraScenario { void run(MongoCacheDomain domain,com.mongodb.client.MongoDatabase target) throws Exception; }

    @Test void onlyTheCurrentCacheDatabaseIsAvailableUntilAnExtraPlacementHasBeenPrepared() {
        withFixture(f -> {
            var at = f.at(OperatorPlacement.Resource.NEST_STATE);
            for (String database : List.of("admin","config","local","configuration","master","other")) {
                var foreign = new OperatorPlacement(SCOPE,database,at.resource(),at.stepId(),at.pathId(),at.namespace());
                code(() -> f.domain.operatorState(foreign),IoError.CACHE_BUSINESS_FENCED);
            }
        });
    }


    private static byte[] state(OperatorPlacement.Resource resource, int value) {
        return resource == OperatorPlacement.Resource.NEST_STATE ? nestState(value) : MongoJoinStateFixture.payload(resource, value);
    }

    private static MongoClient observed(CommandListener listener) { return MongoClients.create(MongoClientSettings.builder()
        .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(listener).build()); }
    private static void await(CountDownLatch latch) { try { if (!latch.await(15,TimeUnit.SECONDS)) throw new AssertionError("test barrier did not open"); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new AssertionError(e); } }
    private static void unreadableJoinVersion(org.assertj.core.api.ThrowableAssert.ThrowingCallable action) {
        assertThatThrownBy(action).isInstanceOfSatisfying(TapstateException.class, error -> {
            assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
            assertThat(error.getCause()).isNull();
            assertThat(error.args()).containsOnly(Map.entry("id", SCOPE.pipelineId()), Map.entry("field", "join-state-version"));
        });
    }

    private static void code(org.assertj.core.api.ThrowableAssert.ThrowingCallable action, IoError code) {
        assertThatThrownBy(action).isInstanceOfSatisfying(TapstateException.class,e -> {
            assertThat(e.code()).isEqualTo(code); assertThat(e.getCause()).isNull(); assertThat(e.args().toString()).doesNotContain("private-sentinel");
        });
    }
    private static void withFixture(Scenario scenario) {
        String name = "cache_operator_"+UUID.randomUUID().toString().replace("-", "");
        var binding = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,MONGO.getReplicaSetUrl(name),name,null);
        try (var client = MongoClients.create(MONGO.getReplicaSetUrl()); var domain = MongoCacheDomain.connect(binding,Duration.ofSeconds(5),"operator-it")) {
            var database = client.getDatabase(name);
            try {
                domain.prepareAuth(new CacheAuthScope("cluster-a",1,StorageBinding.Mode.OP,"cache-a",1),"auth-a",ACTIVE);
                try (var session = client.startSession()) { session.withTransaction(() -> {
                    new MongoCacheMetadataStructure(database,MongoRateHistoryStore.DEFAULT_RETENTION).prepareBusinessInTransaction(session,ACTIVE); return null;
                },TransactionOptions.builder().readConcern(ReadConcern.LOCAL).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build()); }
                SystemCollections.CACHE_IDENTITY.on(database).updateOne(new Document("_id","cluster"),new Document("$set",new Document("businessPhase","READY")
                    .append("businessPreparationId","business-a").append("claimAdmissionFence",0L)));
                SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(database).insertOne(new Document("_id","business").append("installedVersion",1)
                    .append("phase","READY").append("epoch",1L).append("operationId","business-a"));
                SystemCollections.CACHE_PIPELINE_STATE.on(database).insertOne(new Document("_id","orders").append("scope",MongoPipelinePreparationFacts.scope(SCOPE))
                    .append("stateJson","NEW").append("epoch",0L).append("touchMillis",0L).append("runtimeWriteFence",1L));
                var raw = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database));
                var retained = raw.acquire(KEY,OWNER,1,Duration.ofMinutes(5)).claim(); raw.release(retained);
                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).updateOne(new Document("_id",MongoWorkloadClaimStore.id(KEY)),new Document("$set",
                    new Document("pipelineScope",MongoPipelinePreparationFacts.scope(SCOPE)).append("pipelinePreparation",
                        MongoCachePipelinePreparations.marker(UUID.randomUUID().toString(),PipelineCachePreparations.Phase.PREPARED))));
                try (var session = client.startSession()) { session.withTransaction(() -> {
                    String preparationId = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session).first().get("pipelinePreparation",Document.class).getString("preparationId");
                    MongoOperatorInventory.prepareInitial(session,database,SCOPE,preparationId); return null;
                }); }
                var claim = domain.workloadClaims(BUSINESS).acquirePipeline(SCOPE,OWNER,1,Duration.ofMinutes(5)).claim();
                claim = domain.workloadClaims(BUSINESS).advanceExecution(claim,1,Set.of(OWNER.nodeId())).orElseThrow();
                domain.nestShapes(SCOPE,name,WorkloadClaimFence.from(claim),ACTIVE).recordIfAbsent("step",Set.of("root"));
                scenario.run(new Fixture(client,database,domain,binding,claim));
            } finally { database.drop(); }
        } catch (RuntimeException | Error e) { throw e; } catch (Exception e) { throw new AssertionError(e); }
    }
    private record Fixture(MongoClient client, MongoDatabase database, MongoCacheDomain domain, StorageBinding.Connection binding, WorkloadClaim claim) {
        void stop(long epoch) {
            SystemCollections.CACHE_PIPELINE_STATE.on(database).updateOne(new Document("_id", SCOPE.pipelineId()),
                    new Document("$set", new Document("stateJson", "STOPPED").append("epoch", epoch)));
        }
        Map<OperatorPlacement, Long> inspect(long epoch, PipelineStoreViews.NestVisitor visitor) {
            return domain.inspectStoppedNest(SCOPE, WorkloadClaimFence.from(claim), epoch, ACTIVE, visitor);
        }
        OperatorPlacement at(OperatorPlacement.Resource kind) { return new OperatorPlacement(SCOPE,database.getName(),kind,"step","root","logical.namespace"); }
        KeyedStateStore writer(OperatorPlacement at) { return domain.operatorState(at,WorkloadClaimFence.from(claim),ACTIVE); }
        com.mongodb.client.MongoCollection<Document> claims() { return SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database); }
        WorkloadClaimFence sibling(PipelineIntentScope scope) {
            SystemCollections.CACHE_PIPELINE_STATE.on(database).insertOne(new Document("_id",scope.pipelineId()).append("scope",MongoPipelinePreparationFacts.scope(scope))
                    .append("stateJson","NEW").append("epoch",0L).append("touchMillis",0L).append("runtimeWriteFence",1L));
            var key = new WorkloadClaimKey(scope.clusterId(),WorkloadClaimType.PIPELINE_ACTUATION,scope.pipelineId());
            var raw = new MongoWorkloadClaimStore(claims()); var initial = raw.acquire(key,OWNER,1,Duration.ofMinutes(5)).claim(); raw.release(initial);
            String preparation = UUID.randomUUID().toString();
            claims().updateOne(new Document("_id",MongoWorkloadClaimStore.id(key)),new Document("$set",new Document("pipelineScope",MongoPipelinePreparationFacts.scope(scope))
                    .append("pipelinePreparation",MongoCachePipelinePreparations.marker(preparation,PipelineCachePreparations.Phase.PREPARED))));
            try (var session = client.startSession()) { session.withTransaction(() -> { MongoOperatorInventory.prepareInitial(session,database,scope,preparation); return null; }); }
            var original = domain.workloadClaims(BUSINESS).acquirePipeline(scope,OWNER,1,Duration.ofMinutes(5)).claim();
            return WorkloadClaimFence.from(domain.workloadClaims(BUSINESS).advanceExecution(original,1,Set.of(OWNER.nodeId())).orElseThrow());
        }
        void genesis(PipelineIntentScope scope) {
            try (var session = client.startSession()) { session.withTransaction(() -> {
                String id = claims().find(session).first().get("pipelinePreparation",Document.class).getString("preparationId");
                MongoOperatorInventory.prepareInitial(session,database,scope,id); return null;
            }); }
        }
        Map<String,List<Document>> snapshot() {
            var out = new TreeMap<String,List<Document>>();
            for (var kind : OperatorPlacement.Resource.values()) { var table = MongoCacheOperatorStateStore.table(kind); out.put(table.collectionName(),table.on(database).find().into(new ArrayList<>())); }
            for (var table : List.of(SystemCollections.CACHE_PIPELINE_STATE,SystemCollections.CACHE_WORKLOAD_CLAIMS,SystemCollections.CACHE_NEST_SHAPES,SystemCollections.CACHE_OPERATOR_CLEANUP)) out.put(table.collectionName(),table.on(database).find().into(new ArrayList<>()));
            return out;
        }
    }
    @FunctionalInterface private interface Scenario { void run(Fixture f) throws Exception; }
}
