package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Explicit business facts isolate the chain protocol; production capture and consumer wiring are separate. */
@RequiresDocker
class MongoSrsChainStoreIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    private static final CacheBusinessScope SCOPE = new CacheBusinessScope("cluster-a", 1, "cache-a");
    private static final String CHAIN = "chain-a";
    private static final String ORDERS = "orders";
    private static final String QUIET = "quiet";

    @ParameterizedTest
    @CsvSource({"false,true", "true,true", "false,false"})
    void recoveryConsumeAndRevokeCompeteWithoutEditingTheOriginalOffset(boolean quarantined, boolean race) {
        withBusiness(f -> {
            var claims = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()));
            var acquired = claims.acquire(new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, "retry-pipeline"),
                    new WorkloadOwner("retry-node", "retry-boot"), 1, Duration.ofSeconds(60)).claim();
            var live = claims.advanceExecution(acquired, 1, Set.of(acquired.owner().nodeId())).orElseThrow();
            var writer = WorkloadClaimFence.from(live);
            var context = new SrsConsumerContext(new SrsConsumerKey(CHAIN, "retry-pipeline", "source"), 1);
            var member = new SrsConsumerMembership(context, 1, false, Set.of(ORDERS), writer);
            var records = new MongoSrsConsumerRecords(SCOPE);
            var membership = records.membership(member);
            var cursor = records.cursor(member, records.initial(context.key(), Set.of(ORDERS)), 0);
            var original = MongoSrsChainStore.initialRow(SCOPE, CHAIN, "retention", f.fence());
            original.put("epoch", 1L);
            original.put("consumerCount", 1L);
            original.put("consumerRevision", 1L);
            SystemCollections.SRS_CHAINS.on(f.database()).replaceOne(new Document("_id", CHAIN), original);
            SystemCollections.SRS_CONSUMERS.on(f.database()).insertOne(membership);
            SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(f.database()).insertOne(cursor);
            var pipeline = new PipelineIntentScope(SCOPE.clusterId(), SCOPE.bindingVersion(), SCOPE.cacheIncarnation(), "retry-pipeline", 1);
            var request = new SrsKeyMoveRecovery.Reservation(CHAIN, UUID.randomUUID(), pipeline, ORDERS, original.getLong("modelWriteFence"), 1,
                    0, 0, -1, io.tapstate.core.model.canonical.CanonicalHash.ofText(new Document("membership", membership).append("offset", cursor).toJson()),
                    io.tapstate.core.model.canonical.CanonicalHash.ofText(original.toJson()), quarantined);
            var recovery = f.chains().keyMoveRecovery();
            assertThatThrownBy(() -> recovery.prepare(request, f.fence(), () -> {})).isInstanceOf(TapstateException.class);
            assertThat(SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(f.database()).find().first()).isEqualTo(cursor);
            // The fixture enables the CACHE side only to exercise this transaction protocol.
            SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(f.database()).updateOne(new Document("_id", "business"),
                    new Document("$set", new Document("keyMoveRecoveryVersion", 1)));
            var prepared = recovery.prepare(request, f.fence(), () -> {});
            assertThat(recovery.prepare(request, f.fence(), () -> {})).isEqualTo(prepared);
            assertThat(f.chains().readForSourceAck(CHAIN).frozen()).isEqualTo(quarantined);
            if (!quarantined) assertThat(f.chains().load(CHAIN)).isPresent();
            else assertThatThrownBy(() -> f.chains().load(CHAIN)).isInstanceOf(TapstateException.class);
            var seal = new SrsKeyMoveRecovery.Seal(UUID.randomUUID(), "c".repeat(64), new SourceOrder(1, 0), 0, f.fence());
            var sealed = recovery.seal(prepared, seal, f.fence(), () -> {});
            var candidate = new SrsKeyMoveRecovery.Candidate(UUID.randomUUID(), writer, "one-retry");
            var offsets = SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(f.database());
            var address = new Document("_id", cursor.get("_id"));
            offsets.updateOne(address, new Document("$inc", new Document("revision", 1L)));
            assertThatThrownBy(() -> recovery.attach(sealed, candidate, () -> {})).isInstanceOf(TapstateException.class);
            offsets.replaceOne(address, cursor);
            var attached = recovery.attach(sealed, candidate, () -> {});
            if (!race) {
                var consumed = recovery.consume(attached, () -> {});
                assertThat(recovery.consume(attached, () -> {})).isEqualTo(consumed);
                var claim = new Document("ownerNodeId", writer.owner().nodeId());
                var writes = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(claim,
                        new Document("$set", new Document("leaseUntil", new java.util.Date(0))));
                assertThat(writes.getMatchedCount()).isEqualTo(1);
                assertThatThrownBy(() -> recovery.consume(attached, () -> {})).isInstanceOf(TapstateException.class);
                assertThatThrownBy(() -> recovery.consume(consumed, () -> {})).isInstanceOf(TapstateException.class);
                assertThat(recovery.read(CHAIN)).contains(consumed);
                assertThat(offsets.find(address).first()).isEqualTo(cursor);
                return;
            }
            try (var threads = Executors.newFixedThreadPool(2)) {
                var outcomes = threads.invokeAll(List.<java.util.concurrent.Callable<Boolean>>of(
                        () -> { try { recovery.consume(attached, () -> {}); return true; } catch (TapstateException lost) { return false; } },
                        () -> { try { recovery.revoke(attached, () -> {}); return true; } catch (TapstateException lost) { return false; } }));
                assertThat(outcomes.stream().filter(result -> { try { return result.get(); } catch (Exception failure) { throw new AssertionError(failure); } }).count()).isEqualTo(1);
            }
            var current = recovery.read(CHAIN).orElseThrow();
            assertThat(current.phase()).isIn(SrsKeyMoveRecovery.Phase.CONSUMED, SrsKeyMoveRecovery.Phase.REVOKED);
            assertThat(current.reservation()).isEqualTo(request);
            assertThat(SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(f.database()).find().first()).isEqualTo(cursor);
        });
    }

    @ParameterizedTest @ValueSource(strings = {"cluster", "binding"})
    void pendingFullOriginCannotReferToAnotherConfigurationScope(String coordinate) {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS));
            f.chains().checkpoint(CHAIN, 0, checkpoint(1, SourceOrder.SNAPSHOT_SEQ, "old-cut", Map.of(ORDERS, -1L)), f.fence()).orElseThrow();
            f.chains().openEpoch(CHAIN, 1, f.fence()).orElseThrow();
            f.models().publish(model(ORDERS, 2, 0, 0), f.fence());
            var wrong = new PipelineIntentScope(coordinate.equals("cluster") ? "different" : SCOPE.clusterId(),
                    coordinate.equals("binding") ? 2 : SCOPE.bindingVersion(), SCOPE.cacheIncarnation(), "pipeline-a", 2);
            var pending = new SrsFreshFull(new SrsFreshFullOrigin("operation", wrong, "preparation", "a".repeat(64), "source"),
                    2, Map.of(ORDERS, key(ORDERS, 2, 0)));
            var request = MongoSrsSourceRequests.stored(new SourceResumeOverride("fixed-cut", 1, java.time.Instant.EPOCH), pending);
            SystemCollections.SRS_CHAINS.on(f.database()).updateOne(new Document("_id", CHAIN),
                    new Document("$set", new Document("resumeOverride", request)));
            Document before = root(f);
            assertThatThrownBy(() -> f.chains().load(CHAIN)).satisfies(MongoSrsChainStoreIT::unreadable);
            assertThat(root(f)).isEqualTo(before);
        });
    }

    @Test
    void pendingFreshFullStillRequiresEveryFixedModelBeforeAnyRealBatch() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS, QUIET));
            f.chains().checkpoint(CHAIN, 0, checkpoint(1, SourceOrder.SNAPSHOT_SEQ, "old-cut",
                    Map.of(ORDERS, -1L, QUIET, -1L)), f.fence()).orElseThrow();
            f.chains().openEpoch(CHAIN, 1, f.fence()).orElseThrow();
            f.models().publish(model(ORDERS, 2, 0, 0), f.fence());
            f.models().publish(model(QUIET, 2, 0, 0), f.fence());
            var pending = new SrsFreshFull(new SrsFreshFullOrigin("full-operation",
                    new PipelineIntentScope(SCOPE.clusterId(), SCOPE.bindingVersion(), SCOPE.cacheIncarnation(), "pipeline-a", 2),
                    "preparation", "a".repeat(64), "source"), 2,
                    Map.of(ORDERS, key(ORDERS, 2, 0), QUIET, key(QUIET, 2, 0)));
            var request = MongoSrsSourceRequests.stored(new SourceResumeOverride("fixed-full-cut", 1, java.time.Instant.EPOCH), pending);
            SystemCollections.SRS_CHAINS.on(f.database()).updateOne(new Document("_id", CHAIN),
                    new Document("$set", new Document("resumeOverride", request)));
            assertThat(f.chains().load(CHAIN).orElseThrow().pendingFreshFull()).isEqualTo(pending);
            SystemCollections.SRS_MODELS.on(f.database()).deleteOne(new Document("_id", MongoSrsModelStore.key(key(QUIET, 2, 0))));
            Document before = root(f);
            assertThatThrownBy(() -> f.chains().load(CHAIN))
                    .satisfies(failure -> code(failure, IoError.SRS_MODEL_UNAVAILABLE));
            assertThat(root(f)).isEqualTo(before);
        });
    }

    @Test
    void aRestrictedCheckpointSurvivesRestartAndCannotBeDowngradedByTheNextWriter() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS));
            var initial = checkpoint(1, SourceOrder.SNAPSHOT_SEQ, "current-cut", Map.of(ORDERS, -1L));
            var restricted = new SrsCaptureCheckpoint(initial.position(), initial.tables(), true);
            var saved = f.chains().checkpoint(CHAIN, 0, restricted, f.fence()).orElseThrow();
            assertThat(root(f).get("checkpoint", Document.class).keySet())
                    .containsExactlyInAnyOrder("epoch", "sequence", "token", "tables", "positionEditsRestricted", "contentHash");
            try (var other = MongoClients.create(MONGO.getReplicaSetUrl())) {
                assertThat(new MongoSrsChainStore(other, other.getDatabase(f.database().getName()), SCOPE).load(CHAIN)).contains(saved);
            }
            var next = checkpoint(1, 1, "next-real-cut", Map.of(ORDERS, -1L));
            Document before = root(f);
            assertThatThrownBy(() -> f.chains().checkpoint(CHAIN, 1, next, f.fence())).satisfies(MongoSrsChainStoreIT::unproven);
            assertThat(root(f)).isEqualTo(before);
            assertThat(f.chains().checkpoint(CHAIN, 1, new SrsCaptureCheckpoint(next.position(), next.tables(), true), f.fence())
                    .orElseThrow().checkpoint().positionEditsRestricted()).isTrue();
        });
    }

    @Test
    void aWideCurrentCheckpointReadsItsModelClosureInBatchesWithinTheOriginalTransaction() {
        withBusiness(f -> {
            var tables = java.util.stream.IntStream.range(0, 12).mapToObj(i -> "table-" + i)
                    .collect(java.util.stream.Collectors.toSet());
            prepare(f, tables);
            var baseline = checkpoint(1, SourceOrder.SNAPSHOT_SEQ, "wide-baseline", tables.stream()
                    .collect(java.util.stream.Collectors.toMap(table -> table, table -> -1L)));
            var saved = f.chains().checkpoint(CHAIN, 0, baseline, f.fence()).orElseThrow();
            var reads = new java.util.concurrent.atomic.AtomicInteger();
            var transactions = new java.util.HashSet<String>();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if (!event.getDatabaseName().equals(f.database().getName()) || !event.getCommandName().equals("find")) return;
                    reads.incrementAndGet();
                    assertThat(event.getCommand().containsKey("txnNumber")).isTrue();
                    transactions.add(event.getCommand().get("txnNumber").toString());
                }
            };
            try (var observed = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(listener).build())) {
                assertThat(new MongoSrsChainStore(observed, observed.getDatabase(f.database().getName()), SCOPE).load(CHAIN)).contains(saved);
                assertThat(transactions).hasSize(1);
                assertThat(reads.get()).as("one closure proof must not reread every table through each reference layer").isLessThanOrEqualTo(12);
            }
        });
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void aCurrentCheckpointDoesNotRepeatItsDependencyReadsForRetainedCaptureEpochs(int epochs) {
        withBusiness(f -> {
            var tables = Set.of("one", "two", "three", "four");
            var saved = prepareRetainedEpochs(f, tables, epochs);
            var commands = new java.util.ArrayList<String>();
            var transactions = new java.util.HashSet<String>();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if (!event.getDatabaseName().equals(f.database().getName()) || !event.getCommandName().equals("find")) return;
                    commands.add(event.getCommand().getString("find").getValue());
                    assertThat(event.getCommand().containsKey("txnNumber")).isTrue();
                    transactions.add(event.getCommand().get("txnNumber").toString());
                }
            };
            try (var observed = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(listener).build())) {
                assertThat(new MongoSrsChainStore(observed, observed.getDatabase(f.database().getName()), SCOPE).load(CHAIN)).contains(saved);
                assertThat(transactions).hasSize(1);
                assertThat(commands).as("retained epochs must not replay the same root, identity, context and bounds reads through each layer")
                        .hasSizeLessThanOrEqualTo(24);
            }
        });
    }

    @Test
    void aHistoricalCheckpointStillRequiresTheExactBsonAnchorAfterAnEarlierRead() {
        withBusiness(f -> {
            var saved = prepareRetainedEpochs(f, Set.of("one", "two", "three", "four"), 3);
            assertThat(f.chains().load(CHAIN)).contains(saved);
            var root = root(f);
            var head = root.getList("modelContextHeads", Document.class).getFirst();
            var original = head.get("contextId", Document.class);
            var reordered = new Document("captureContext", original.get("captureContext"))
                    .append("table", original.get("table")).append("chain", original.get("chain"));
            assertThat(reordered).isEqualTo(original);
            assertThat(reordered.toJson()).isNotEqualTo(original.toJson());
            head.put("contextId", reordered);
            SystemCollections.SRS_CHAINS.on(f.database()).replaceOne(new Document("_id", CHAIN), root);
            var originalClaim = claim(f);
            assertThatThrownBy(() -> f.chains().load(CHAIN))
                    .satisfies(failure -> code(failure, IoError.SRS_MODEL_UNAVAILABLE));
            assertThat(root(f)).isEqualTo(root);
            assertThat(claim(f)).isEqualTo(originalClaim);
        });
    }

    @Test
    void aSnapshotModelProofAlsoReusesItsDependenciesWhenRingsHaveHistory() {
        withBusiness(f -> {
            var saved=prepareRetainedEpochs(f,Set.of("one","two","three","four"),3);
            var keys=saved.checkpoint().tables().values().stream().map(SrsTableCheckpoint::model).collect(java.util.stream.Collectors.toSet());
            assertThat(keys).hasSize(4);
            var reads=new java.util.concurrent.atomic.AtomicInteger();
            var transactions=new java.util.HashSet<String>();
            var listener=new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if (!event.getDatabaseName().equals(f.database().getName()) || !event.getCommandName().equals("find")) return;
                    reads.incrementAndGet();
                    assertThat(event.getCommand().containsKey("txnNumber")).isTrue();
                    transactions.add(event.getCommand().get("txnNumber").toString());
                }
            };
            try (var observed=MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(listener).build());
                 var session=observed.startSession()) {
                var models=new MongoSrsModelStore(observed,observed.getDatabase(f.database().getName()),SCOPE);
                session.withTransaction(() -> {
                    models.requireSnapshotReferences(session,keys); return null;
                },com.mongodb.TransactionOptions.builder().readConcern(com.mongodb.ReadConcern.SNAPSHOT)
                        .writeConcern(com.mongodb.WriteConcern.MAJORITY).build());
                assertThat(transactions).hasSize(1);
                assertThat(reads.get()).isPositive().isLessThanOrEqualTo(16);
            }
            assertThat(root(f).get("checkpointRevision")).isEqualTo(saved.checkpointRevision());
        });
    }

    @Test
    void aSourceCheckpointKeepsExactModelsForQuietTablesAndSurvivesANewCaptureEpoch() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS, QUIET));
            var baseline = checkpoint(1, SourceOrder.SNAPSHOT_SEQ, "opaque-anchor", Map.of(ORDERS, -1L, QUIET, -1L));
            assertThat(f.chains().checkpoint(CHAIN, 0, baseline, f.fence()).orElseThrow().checkpointRevision()).isOne();
            f.log().store(ring(ORDERS), 0, event(0, 1, f.fence()));
            var batch = checkpoint(1, 400, "opaque-batch", Map.of(ORDERS, 0L, QUIET, -1L));
            SrsChainState saved = f.chains().checkpoint(CHAIN, 1, batch, f.fence()).orElseThrow();
            assertThat(saved.checkpoint()).isEqualTo(batch);
            try (var other = MongoClients.create(MONGO.getReplicaSetUrl())) {
                assertThat(new MongoSrsChainStore(other, other.getDatabase(f.database().getName()), SCOPE).load(CHAIN)).contains(saved);
            }
            assertThat(f.chains().openEpoch(CHAIN, 1, f.fence())).hasValue(2);
            assertThat(f.chains().openEpoch(CHAIN, 1, f.fence())).hasValue(2);
            assertThat(f.chains().load(CHAIN).orElseThrow().checkpoint()).isEqualTo(batch);
            f.models().publish(model(ORDERS, 2, 0, 1), f.fence()); f.models().publish(model(QUIET, 2, 0, 0), f.fence());
            var serving = f.chains().publishServingTablesAndGet(CHAIN, 2, Set.of(ORDERS, QUIET), f.fence()).orElseThrow();
            assertThat(f.chains().load(CHAIN)).contains(serving);
            var next = checkpoint(2, SourceOrder.SNAPSHOT_SEQ, "opaque-batch", Map.of(ORDERS, 0L, QUIET, -1L));
            assertThat(f.chains().checkpoint(CHAIN, 2, next, f.fence()).orElseThrow().checkpoint()).isEqualTo(next);
            assertThat(SystemCollections.SRS_CHAINS.on(f.database()).find().first().keySet())
                    .doesNotContain("schemaHistory", "consumerOffsets");
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"model", "control", "bounds", "event", "malformed-bounds"})
    void aBatchedClosureStillRequiresEveryTablesExactRecoveryFacts(String loss) {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS, QUIET));
            f.log().store(ring(ORDERS), 0, event(0, 1, f.fence()));
            f.log().store(ring(QUIET), 0, event(0, 1, f.fence()));
            var saved = checkpoint(1, 1, "both-landed", Map.of(ORDERS, 0L, QUIET, 0L));
            f.chains().checkpoint(CHAIN, 0, saved, f.fence()).orElseThrow();
            // One legitimately trimmed table must not excuse the other table's untrimmed frontier.
            f.log().trim(ring(ORDERS), 0, f.fence());
            switch (loss) {
                case "model" -> SystemCollections.SRS_MODELS.on(f.database()).deleteOne(new Document("_id", MongoSrsModelStore.key(key(QUIET, 1, 0))));
                case "control" -> SystemCollections.SRS_MODEL_CONTEXTS.on(f.database()).deleteOne(new Document("_id", MongoSrsModelContexts.contextId(key(QUIET, 1, 0))));
                case "bounds" -> SystemCollections.SRS_LOG_BOUNDS.on(f.database()).deleteOne(new Document("_id", MongoSrsLogStore.boundsId(ring(QUIET))));
                case "event" -> SystemCollections.SRS_EVENTS.on(f.database()).deleteMany(MongoSrsLogStore.ringRange(ring(QUIET), 0));
                case "malformed-bounds" -> SystemCollections.SRS_LOG_BOUNDS.on(f.database()).updateOne(new Document("_id", MongoSrsLogStore.boundsId(ring(QUIET))),
                        new Document("$set", new Document("trimmedThrough", 1L)));
                default -> throw new AssertionError(loss);
            }
            var expected = switch (loss) {
                case "model", "control" -> IoError.SRS_MODEL_UNAVAILABLE;
                case "bounds" -> IoError.SRS_EVENT_MODEL_UNAVAILABLE;
                case "event" -> IoError.SRS_CHECKPOINT_UNPROVEN;
                default -> IoError.DOCUMENT_UNREADABLE;
            };
            Document before = root(f); Document originalClaim = claim(f);
            assertThatThrownBy(() -> f.chains().load(CHAIN)).satisfies(failure -> code(failure, expected));
            assertThatThrownBy(() -> f.chains().checkpoint(CHAIN, 1,
                    checkpoint(1, 2, "cannot-advance", Map.of(ORDERS, 0L, QUIET, 0L)), f.fence()))
                    .satisfies(failure -> code(failure, expected));
            assertThat(root(f)).isEqualTo(before); assertThat(claim(f)).isEqualTo(originalClaim);
        });
    }

    @Test
    void combinedEpochOpeningKeepsWidenedRequestsAndRejectsTheOldClaim() {
        withBusiness(f -> {
            assertThat(f.chains().prepare(CHAIN, "retention", f.fence()).epoch()).isZero();
            f.chains().requestTables(CHAIN, Set.of(QUIET), f.fence());
            var opened = f.chains().openServingEpoch(CHAIN, 0, Set.of(ORDERS), f.fence()).orElseThrow();
            assertThat(opened.epoch()).isOne();
            assertThat(opened.requestedTables()).containsExactlyInAnyOrder(ORDERS, QUIET);
            assertThat(opened.servingTables()).isEqualTo(opened.requestedTables());
            assertThat(f.chains().openServingEpoch(CHAIN, 0, Set.of(ORDERS), f.fence())).contains(opened);
            assertThat(f.chains().openServingEpoch(CHAIN, 0, Set.of("new-table"), f.fence())).isEmpty();
            assertThatThrownBy(() -> f.chains().openServingEpoch(CHAIN, 1, Set.of(ORDERS), f.fence()))
                    .satisfies(MongoSrsChainStoreIT::unproven);
            var stale = f.fence();
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(
                    new Document("_id", MongoWorkloadClaimStore.id(stale.key())),
                    new Document("$inc", new Document("claimGeneration", 1L)));
            assertThatThrownBy(() -> f.chains().openServingEpoch(CHAIN, 0, Set.of(ORDERS), stale))
                    .satisfies(failure -> code(failure, IoError.WORKLOAD_CLAIM_FENCED));
            assertThat(f.chains().load(CHAIN)).contains(opened);
        });
    }

    @Test
    void firstStartupEpochRequiresTheCurrentCaptureClaimAndConsumerRevision() {
        withBusiness(f -> {
            var unopened = f.chains().prepare(CHAIN, "retention", f.fence());
            var claims = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()));
            assertThat(claims.release(f.claim())).isTrue();
            var replacement = claims.acquire(f.claim().key(), new WorkloadOwner("node-b", "boot-b"),
                    2, Duration.ofSeconds(30)).claim();
            var current = WorkloadClaimFence.from(replacement);
            SystemCollections.SRS_CHAINS.on(f.database()).updateOne(new Document("_id", CHAIN),
                    new Document("$inc", new Document("consumerRevision", 1L)));
            var before = root(f);
            var tables = Set.of(ORDERS);
            assertThatThrownBy(() -> f.chains().openServingEpochForStartup(CHAIN, 0,
                    unopened.consumerRevision() + 1, tables, f.fence()))
                    .satisfies(failure -> code(failure, IoError.WORKLOAD_CLAIM_FENCED));
            assertThat(f.chains().openServingEpochForStartup(CHAIN, 0, unopened.consumerRevision(), tables, current)).isEmpty();
            assertThat(root(f)).isEqualTo(before);
            var opened = f.chains().openServingEpochForStartup(CHAIN, 0, unopened.consumerRevision() + 1, tables, current)
                    .orElseThrow();
            assertThat(opened.epoch()).isOne();
            assertThat(opened.servingTables()).containsExactly(ORDERS);
            assertThat(opened.checkpoint()).isNull();
        });
    }

    @Test
    void startupEpochBatchesCheckpointProofAndFencesConsumedTopologyRevision() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS));
            var saved = checkpoint(1, SourceOrder.SNAPSHOT_SEQ, "startup-cut", Map.of(ORDERS, -1L));
            f.chains().checkpoint(CHAIN, 0, saved, f.fence()).orElseThrow();
            var original = root(f);
            long previousConsumerRevision = original.getLong("consumerRevision");
            SystemCollections.SRS_CHAINS.on(f.database()).updateOne(new Document("_id", CHAIN),
                    new Document("$inc", new Document("consumerRevision", 1L)));
            var current = root(f);
            assertThat(f.chains().openServingEpochForStartup(CHAIN, 1, previousConsumerRevision, Set.of(ORDERS), f.fence()))
                    .isEmpty();
            assertThat(root(f)).isEqualTo(current);
            var commands = new ArrayList<String>();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    commands.add(event.getCommandName());
                }
            };
            try (var observed = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                    .addCommandListener(listener).build())) {
                var chains = new MongoSrsChainStore(observed, observed.getDatabase(f.database().getName()), SCOPE, () -> {}, () -> {});
                var opened = chains.openServingEpochForStartup(CHAIN, 1, previousConsumerRevision + 1, Set.of(ORDERS), f.fence()).orElseThrow();
                assertThat(opened.epoch()).isEqualTo(2);
                assertThat(opened.checkpoint()).isEqualTo(saved);
                assertThat(opened.servingTables()).containsExactly(ORDERS);
                assertThat(commands).containsExactly("aggregate", "update", "aggregate", "update", "commitTransaction");
                System.out.println("CAPTURE62_OPEN_SERVING_EPOCH " + commands);
            }
        });
    }

    @Test
    void wideningTheRequestStopsAnOldNarrowCallbackFromCertifyingASourcePosition() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS));
            assertThat(f.chains().requestTables(CHAIN, Set.of(QUIET), f.fence()).requestedTables()).containsExactlyInAnyOrder(ORDERS, QUIET);
            Document before = root(f); Document claim = claim(f);
            assertThatThrownBy(() -> f.chains().checkpoint(CHAIN, 0,
                    checkpoint(1, 1, "cannot-cover-quiet", Map.of(ORDERS, -1L)), f.fence())).satisfies(MongoSrsChainStoreIT::unproven);
            assertThat(root(f)).isEqualTo(before); assertThat(claim(f)).isEqualTo(claim);
            assertThat(f.chains().publishServingTables(CHAIN, 1, Set.of(ORDERS, QUIET), f.fence())).isFalse();
            assertThat(f.chains().openEpoch(CHAIN, 1, f.fence())).hasValue(2);
            assertThat(f.chains().publishServingTablesAndGet(CHAIN, 2, Set.of(ORDERS), f.fence())).isEmpty();
            var stale = f.fence();
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(
                    new Document("_id", MongoWorkloadClaimStore.id(stale.key())),
                    new Document("$inc", new Document("claimGeneration", 1L)));
            var held = root(f);
            assertThatThrownBy(() -> f.chains().publishServingTablesAndGet(CHAIN, 2, Set.of(ORDERS, QUIET), stale))
                    .satisfies(failure -> code(failure, IoError.WORKLOAD_CLAIM_FENCED));
            assertThat(root(f)).isEqualTo(held);
        });
    }

    @Test
    void checkpointCasRetainsTheOriginalExpectedRevisionAcrossIndependentClients() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS)); f.log().store(ring(ORDERS), 0, event(0, 1, f.fence()));
            var a = checkpoint(1, 1, "position-a", Map.of(ORDERS, 0L));
            var b = checkpoint(1, 2, "position-b", Map.of(ORDERS, 0L));
            try (var other = MongoClients.create(MONGO.getReplicaSetUrl()); var executor = Executors.newFixedThreadPool(2)) {
                var second = new MongoSrsChainStore(other, other.getDatabase(f.database().getName()), SCOPE);
                var start = new CountDownLatch(1);
                var firstWrite = executor.submit(() -> { start.await(); return f.chains().checkpoint(CHAIN, 0, a, f.fence()).isPresent(); });
                var secondWrite = executor.submit(() -> { start.await(); return second.checkpoint(CHAIN, 0, b, f.fence()).isPresent(); });
                start.countDown();
                assertThat(List.of(firstWrite.get(15, TimeUnit.SECONDS), secondWrite.get(15, TimeUnit.SECONDS))).containsExactlyInAnyOrder(true, false);
            }
            SrsChainState winner = f.chains().load(CHAIN).orElseThrow();
            assertThat(winner.checkpointRevision()).isOne();
            assertThat(f.chains().checkpoint(CHAIN, 0, winner.checkpoint(), f.fence())).contains(winner);
            var after = checkpoint(1, 3, "later", Map.of(ORDERS, 0L));
            assertThat(f.chains().checkpoint(CHAIN, 1, after, f.fence())).isPresent();
            assertThat(f.chains().checkpoint(CHAIN, 0, winner.checkpoint(), f.fence())).isEmpty();
            assertThat(f.chains().load(CHAIN).orElseThrow().checkpoint()).isEqualTo(after);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"model", "control", "bounds", "root"})
    void knownFactLossDoesNotAdvanceOrRecreateTheSourceCheckpoint(String loss) {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS));
            var table = switch (loss) {
                case "model" -> SystemCollections.SRS_MODELS;
                case "control" -> SystemCollections.SRS_MODEL_CONTEXTS;
                case "bounds" -> SystemCollections.SRS_LOG_BOUNDS;
                default -> SystemCollections.SRS_CHAINS;
            };
            table.on(f.database()).deleteMany(new Document()); Document before = root(f); Document claim = claim(f);
            assertThatThrownBy(() -> f.chains().checkpoint(CHAIN, 0,
                    checkpoint(1, 1, "must-not-save", Map.of(ORDERS, -1L)), f.fence())).isInstanceOf(TapstateException.class);
            assertThat(root(f)).isEqualTo(before); assertThat(claim(f)).isEqualTo(claim);
            if (loss.equals("root")) {
                assertThatThrownBy(() -> f.chains().prepare(CHAIN, "retention", f.fence())).satisfies(MongoSrsChainStoreIT::unproven);
                assertThatThrownBy(() -> f.chains().load(CHAIN)).satisfies(MongoSrsChainStoreIT::unproven);
                assertThat(root(f)).isNull();
            }
        });
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false","false,true","true,false","true,true"})
    void totalChainFactLossCannotRecreateItsKnownBirthUnderTheOriginalOrNextClaim(boolean used,boolean takeover) {
        withBusiness(f -> {
            if(used) { prepare(f,Set.of(ORDERS)); f.log().store(ring(ORDERS),0,event(0,1,f.fence())); }
            else f.chains().prepare(CHAIN,"retention",f.fence());
            var identity = SystemCollections.CACHE_IDENTITY.on(f.database()).find().first();
            for(var table : List.of(SystemCollections.SRS_CHAINS,SystemCollections.SRS_MODELS,SystemCollections.SRS_MODEL_CONTEXTS,
                    SystemCollections.SRS_EVENTS,SystemCollections.SRS_LOG_BOUNDS,SystemCollections.SRS_CONSUMERS,SystemCollections.CACHE_SRS_CONSUMER_OFFSETS))
                table.on(f.database()).deleteMany(new Document());
            var original = f.fence();
            if(takeover) {
                var store = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()));
                assertThat(store.release(f.claim())).isTrue();
                original = WorkloadClaimFence.from(store.acquire(f.claim().key(),new WorkloadOwner("node-b","boot-b"),2,Duration.ofSeconds(30)).claim());
            }
            var command = original; Document before = claim(f);
            assertThat(before.getLong("fencedChainWrites")).isPositive();
            assertThatThrownBy(() -> f.chains().prepare(CHAIN,"retention",command)).satisfies(MongoSrsChainStoreIT::unproven);
            assertThat(root(f)).isNull(); assertThat(claim(f)).isEqualTo(before);
            assertThat(SystemCollections.CACHE_IDENTITY.on(f.database()).find().first()).isEqualTo(identity);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"future", "gap", "old-model", "other-context"})
    void aClaimCannotCertifyAnUnprovenPerTableFrontier(String damage) {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS)); f.log().store(ring(ORDERS), 0, event(0, 1, f.fence()));
            SrsCaptureCheckpoint attempted;
            switch (damage) {
                case "future" -> attempted = checkpoint(1, 1, "not-persisted", Map.of(ORDERS, 5L));
                case "gap" -> { f.log().store(ring(ORDERS), 2, event(0, 1, f.fence())); attempted = checkpoint(1, 1, "gap", Map.of(ORDERS, 1L)); }
                case "old-model" -> {
                    f.models().publish(model(ORDERS, 1, 1, 1), f.fence()); f.log().store(ring(ORDERS), 1, event(1, 1, f.fence()));
                    attempted = checkpoint(1, 1, "wrong-model", Map.of(ORDERS, 1L));
                }
                default -> attempted = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "wrong-context"),
                        Map.of(ORDERS, new SrsTableCheckpoint(key(ORDERS, 2, 0), 0)));
            }
            Document before = root(f); Document claim = claim(f);
            assertThatThrownBy(() -> f.chains().checkpoint(CHAIN, 0, attempted, f.fence())).isInstanceOf(TapstateException.class);
            assertThat(root(f)).isEqualTo(before); assertThat(claim(f)).isEqualTo(claim);
        });
    }

    @Test
    void aRetiredClaimOrAnotherCaptureCannotModifyTheChain() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS)); Document before = root(f);
            var claims = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()));
            var other = claims.acquire(new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.CAPTURE, "capture-b"),
                    new WorkloadOwner("node-b", "boot-b"), 1, Duration.ofSeconds(30)).claim();
            assertThatThrownBy(() -> f.chains().requestTables(CHAIN, Set.of(QUIET), WorkloadClaimFence.from(other))).satisfies(MongoSrsChainStoreIT::fenced);
            assertThat(claims.release(f.claim())).isTrue();
            assertThatThrownBy(() -> f.chains().checkpoint(CHAIN, 0,
                    checkpoint(1, 1, "late", Map.of(ORDERS, -1L)), f.fence())).satisfies(MongoSrsChainStoreIT::fenced);
            assertThat(root(f)).isEqualTo(before);
        });
    }

    @Test
    void losingTheOriginalCallbackGuardRollsBackTheCheckpointAndClaimProof() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS)); Document before = root(f); Document claim = claim(f);
            try (var witness = new MongoCommandWitness(MONGO.getReplicaSetUrl(),f.database().getName(),"update","srs_chains")) {
                var guarded = new MongoSrsChainStore(witness.client,witness.database,SCOPE).guardedBy(witness::refuseAfterCommand);
                assertThatThrownBy(() -> guarded.checkpoint(CHAIN, 0, checkpoint(1, 1, "must-rollback", Map.of(ORDERS, -1L)), f.fence()))
                        .satisfies(failure -> code(failure,IoError.CACHE_BUSINESS_FENCED));
                witness.requireCommand();
            }
            assertThat(root(f)).isEqualTo(before); assertThat(claim(f)).isEqualTo(claim);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"checkpoint", "checkpointAt", "quiet-entry", "revision-double", "fence-double", "heads", "epoch-missing"})
    void corruptedControlOrCheckpointClosureIsNotInterpretedAsAnEmptyHistory(String damage) {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS, QUIET));
            f.chains().checkpoint(CHAIN, 0, checkpoint(1, 1, "saved", Map.of(ORDERS, -1L, QUIET, -1L)), f.fence()).orElseThrow();
            Document change = switch (damage) {
                case "checkpoint", "checkpointAt" -> new Document("$unset", new Document(damage, ""));
                case "quiet-entry" -> new Document("$pull", new Document("checkpoint.tables", new Document("table", QUIET)));
                case "revision-double" -> new Document("$set", new Document("checkpointRevision", 1.5D));
                case "fence-double" -> new Document("$set", new Document("captureFence.claimGeneration", 1.5D));
                case "heads" -> new Document("$set", new Document("modelContextHeads", List.of("raw-secret-sentinel")));
                default -> new Document("$unset", new Document("epoch", ""));
            };
            SystemCollections.SRS_CHAINS.on(f.database()).updateOne(new Document(), change); Document before = root(f);
            assertThatThrownBy(() -> f.chains().load(CHAIN)).satisfies(MongoSrsChainStoreIT::unreadable);
            assertThat(root(f)).isEqualTo(before);
        });
    }

    @Test
    void aCheckpointMayUseAnIntactOlderModelWithoutDecodingAnUnreferencedHeadPayload() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS)); f.log().store(ring(ORDERS), 0, event(0, 1, f.fence()));
            var checkpoint = checkpoint(1, 1, "captured-before-ddl", Map.of(ORDERS, 0L));
            f.models().publish(model(ORDERS, 1, 1, 10), f.fence());
            SystemCollections.SRS_MODELS.on(f.database()).deleteOne(new Document("_id.modelVersion", 1L));
            assertThat(f.chains().checkpoint(CHAIN, 0, checkpoint, f.fence()).orElseThrow().checkpoint()).isEqualTo(checkpoint);
            assertThat(f.chains().load(CHAIN).orElseThrow().checkpoint()).isEqualTo(checkpoint);
        });
    }

    @Test
    void sourceOrderAndEachTableFrontierRemainMonotonicAndCountersDoNotOverflow() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS)); f.log().storeAll(ring(ORDERS), 0, List.of(event(0, 1, f.fence()), event(0, 1, f.fence())));
            f.chains().checkpoint(CHAIN, 0, checkpoint(1, 10, "latest", Map.of(ORDERS, 1L)), f.fence()).orElseThrow();
            assertThatThrownBy(() -> f.chains().checkpoint(CHAIN, 1, checkpoint(1, 9, "rewind-order", Map.of(ORDERS, 1L)), f.fence()))
                    .satisfies(MongoSrsChainStoreIT::unproven);
            assertThatThrownBy(() -> f.chains().checkpoint(CHAIN, 1, checkpoint(1, 11, "rewind-table", Map.of(ORDERS, 0L)), f.fence()))
                    .satisfies(MongoSrsChainStoreIT::unproven);
            SystemCollections.SRS_CHAINS.on(f.database()).updateOne(new Document(), new Document("$set", new Document("modelWriteFence", Long.MAX_VALUE - 1)));
            Document before = root(f);
            assertThatThrownBy(() -> f.chains().checkpoint(CHAIN, 1, checkpoint(1, 11, "overflow", Map.of(ORDERS, 1L)), f.fence()))
                    .satisfies(MongoSrsChainStoreIT::unproven);
            assertThat(root(f)).isEqualTo(before); assertThat(f.chains().load(CHAIN)).isPresent();
        });
    }

    @Test
    void losingAnUntrimmedCommittedFrontierCannotBeReturnedAsAResumableCheckpoint() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS)); f.log().store(ring(ORDERS), 0, event(0, 1, f.fence()));
            f.chains().checkpoint(CHAIN, 0, checkpoint(1, 1, "saved", Map.of(ORDERS, 0L)), f.fence()).orElseThrow();
            SystemCollections.SRS_EVENTS.on(f.database()).deleteMany(new Document()); Document before = root(f); Document claim = claim(f);
            assertThatThrownBy(() -> f.chains().load(CHAIN)).satisfies(MongoSrsChainStoreIT::unproven);
            assertThatThrownBy(() -> f.chains().openEpoch(CHAIN, 1, f.fence())).satisfies(MongoSrsChainStoreIT::unproven);
            assertThat(root(f)).isEqualTo(before); assertThat(claim(f)).isEqualTo(claim);
        });
    }

    @Test
    void aLegitimatelyTrimmedFrontierStillUsesItsSavedExactModel() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS)); f.log().store(ring(ORDERS), 0, event(0, 1, f.fence()));
            var saved = f.chains().checkpoint(CHAIN, 0, checkpoint(1, 1, "saved", Map.of(ORDERS, 0L)), f.fence()).orElseThrow();
            f.log().trim(ring(ORDERS), 0, f.fence());
            assertThat(f.chains().load(CHAIN)).contains(saved);
            assertThat(f.chains().openEpoch(CHAIN, 1, f.fence())).hasValue(2);
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aPositiveNewModelBaselineStillRequiresItsUntrimmedPredecessorEvent(boolean lost) {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS)); f.log().store(ring(ORDERS), 2, event(0, 1, f.fence()));
            f.models().publish(model(ORDERS, 1, 1, 3), f.fence());
            if (lost) SystemCollections.SRS_EVENTS.on(f.database()).deleteMany(new Document());
            var baseline = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 1), "ddl-baseline"),
                    Map.of(ORDERS, new SrsTableCheckpoint(key(ORDERS, 1, 1), 2)));
            if (lost) assertThatThrownBy(() -> f.chains().checkpoint(CHAIN, 0, baseline, f.fence())).satisfies(MongoSrsChainStoreIT::unproven);
            else assertThat(f.chains().checkpoint(CHAIN, 0, baseline, f.fence()).orElseThrow().checkpoint()).isEqualTo(baseline);
        });
    }

    @Test
    void aSavedSourceOrderCannotAdoptAModelFromAnotherCaptureEpoch() {
        withBusiness(f -> {
            prepare(f, Set.of(ORDERS)); f.log().store(ring(ORDERS), 0, event(0, 1, f.fence()));
            f.chains().checkpoint(CHAIN, 0, checkpoint(1, 1, "saved", Map.of(ORDERS, 0L)), f.fence()).orElseThrow();
            f.chains().openEpoch(CHAIN, 1, f.fence()).orElseThrow(); f.models().publish(model(ORDERS, 2, 0, 1), f.fence());
            Document checkpoint = root(f).get("checkpoint", Document.class);
            checkpoint.getList("tables", Document.class).getFirst().put("model", MongoSrsModelStore.key(key(ORDERS, 2, 0)));
            checkpoint.remove("contentHash"); checkpoint.put("contentHash", io.tapstate.core.model.canonical.CanonicalHash.ofText(checkpoint.toJson()));
            SystemCollections.SRS_CHAINS.on(f.database()).updateOne(new Document(), new Document("$set", new Document("checkpoint", checkpoint)));
            Document before = root(f);
            assertThatThrownBy(() -> f.chains().load(CHAIN)).satisfies(MongoSrsChainStoreIT::unproven);
            assertThat(root(f)).isEqualTo(before);
        });
    }

    private static void prepare(Fixture f, Set<String> tables) {
        assertThat(f.chains().prepare(CHAIN, "retention", f.fence()).epoch()).isZero();
        f.chains().requestTables(CHAIN, tables, f.fence());
        assertThat(f.chains().openEpoch(CHAIN, 0, f.fence())).hasValue(1);
        for (String table : tables) f.models().publish(model(table, 1, 0, 0), f.fence());
        assertThat(f.chains().publishServingTables(CHAIN, 1, tables, f.fence())).isTrue();
    }
    private static SrsCaptureCheckpoint checkpoint(long epoch, long order, String token, Map<String, Long> frontiers) {
        var tables = new HashMap<String, SrsTableCheckpoint>();
        frontiers.forEach((table, sequence) -> tables.put(table, new SrsTableCheckpoint(key(table, epoch, 0), sequence)));
        return new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(epoch, order), token), tables);
    }
    private static SrsChainState prepareRetainedEpochs(Fixture f, Set<String> tables, int epochs) {
        prepare(f, tables);
        SrsChainState saved = null;
        for (int epoch = 1; epoch <= epochs; epoch++) {
            if (epoch > 1) {
                assertThat(f.chains().openEpoch(CHAIN, epoch - 1, f.fence())).hasValue(epoch);
                for (String table : tables) f.models().publish(model(table, epoch, 0, 0), f.fence());
                assertThat(f.chains().publishServingTables(CHAIN, epoch, tables, f.fence())).isTrue();
            }
            var checkpoint = checkpoint(epoch, SourceOrder.SNAPSHOT_SEQ, "retained-" + epoch,
                    tables.stream().collect(java.util.stream.Collectors.toMap(table -> table, table -> -1L)));
            saved = f.chains().checkpoint(CHAIN, epoch - 1, checkpoint, f.fence()).orElseThrow();
        }
        return saved;
    }
    private static SrsModelKey key(String table, long epoch, long version) { return new SrsModelKey(CHAIN, table, SCOPE.cacheIncarnation(), epoch, version); }
    private static SrsModel model(String table, long epoch, long version, long first) {
        return new SrsModel(key(table, epoch, version), ring(table), new SourceTable(table,
                List.of(new SourceField("id-v" + version, "integer")), List.of("id-v" + version), List.of()), first);
    }
    private static SrsLogRecord event(long version, long epoch, WorkloadClaimFence fence) {
        return new SrsLogRecord("opaque-event", Op.INSERT, 1, null, Map.of("id", 1), version, fence, epoch);
    }
    private static String ring(String table) { return "srs." + CHAIN + "." + table; }
    private static Document root(Fixture f) { return SystemCollections.SRS_CHAINS.on(f.database()).find().first(); }
    private static Document claim(Fixture f) { return SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).find().first(); }
    private static void unproven(Throwable failure) { code(failure, IoError.SRS_CHECKPOINT_UNPROVEN); }
    private static void fenced(Throwable failure) { code(failure, IoError.WORKLOAD_CLAIM_FENCED); }
    private static void unreadable(Throwable failure) { code(failure, IoError.DOCUMENT_UNREADABLE); }
    private static void code(Throwable failure, IoError expected) {
        assertThat(failure).isInstanceOfSatisfying(TapstateException.class, error -> {
            assertThat(error.code()).isEqualTo(expected); assertThat(error.getCause()).isNull();
            assertThat(error.getMessage()).doesNotContain("raw-secret-sentinel");
        });
    }
    private static void withBusiness(Scenario scenario) {
        try (var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var database = client.getDatabase("srs_chain_" + UUID.randomUUID().toString().replace("-", ""));
            try {
                try (var session = client.startSession()) {
                    for (var table : List.of(SystemCollections.CACHE_IDENTITY, SystemCollections.CACHE_SCHEMA_MIGRATIONS, SystemCollections.SRS_CHAINS,
                            SystemCollections.SRS_MODELS, SystemCollections.SRS_MODEL_CONTEXTS, SystemCollections.SRS_EVENTS, SystemCollections.SRS_LOG_BOUNDS,
                            SystemCollections.SRS_CONSUMERS,SystemCollections.CACHE_SRS_CONSUMER_OFFSETS,SystemCollections.CACHE_WORKLOAD_CLAIMS)) {
                        table.prepareCollectionOn(database, session);
                        for (var index : table.indexes()) IndexEnsure.createInTransaction(session, table.on(database), index);
                    }
                }
                SystemCollections.CACHE_IDENTITY.on(database).insertOne(new Document("_id", "cluster").append("clusterId", SCOPE.clusterId())
                        .append("layoutId", MongoConfigurationDomain.LAYOUT).append("bindingVersion", 1L).append("cacheIncarnation", SCOPE.cacheIncarnation())
                        .append("businessPhase", "READY").append("businessPreparationId", "business-a").append("authGeneration", 1L));
                SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(database).insertOne(new Document("_id", "business").append("installedVersion", 1)
                        .append("phase", "READY").append("epoch", 1L).append("operationId", "business-a"));
                var claim = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)).acquire(
                        new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.CAPTURE, "capture-a"), new WorkloadOwner("node-a", "boot-a"),
                        1, Duration.ofSeconds(30)).claim();
                CaptureHistoryFixture.shared(database,SCOPE,WorkloadClaimFence.from(claim),CHAIN,"retention");
                var models = new MongoSrsModelStore(client, database, SCOPE);
                var log = new MongoSrsLogStore(client, SystemCollections.SRS_EVENTS.on(database), SystemCollections.SRS_LOG_BOUNDS.on(database),
                        SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database), models);
                scenario.run(new Fixture(client, database, new MongoSrsChainStore(client, database, SCOPE), models, log, claim));
            } catch (Exception failure) { throw new AssertionError(failure); }
            finally { database.drop(); }
        }
    }
    private record Fixture(MongoClient client, MongoDatabase database, MongoSrsChainStore chains, MongoSrsModelStore models,
                           MongoSrsLogStore log, WorkloadClaim claim) {
        WorkloadClaimFence fence() { return WorkloadClaimFence.from(claim); }
    }
    @FunctionalInterface private interface Scenario { void run(Fixture fixture) throws Exception; }
}
