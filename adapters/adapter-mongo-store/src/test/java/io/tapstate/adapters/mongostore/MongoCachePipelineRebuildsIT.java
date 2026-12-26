package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.Observation;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.OnFullLoad;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.*;

/** Real independent CONFIG and CACHE clients retain original history through one controlled replacement. */
@RequiresDocker
class MongoCachePipelineRebuildsIT {
    @Container private static final MongoDBContainer CONFIG = mongo();
    @Container private static final MongoDBContainer CACHE = mongo();
    private static final Runnable ACTIVE = () -> {};
    private static final Duration TTL = Duration.ofMinutes(2);
    private static final Instant AT = Instant.parse("2026-10-19T03:00:00Z");
    private static final WorkloadOwner OWNER = new WorkloadOwner("node-a", "boot-a");
    private static MongoDBContainer mongo() { return new MongoDBContainer(DockerImageName.parse("mongo:7.0")); }

    @Test void oneFreshFullTransactionPublishesBothModelsAndTheExactPinFloorsAndPendingRequest() {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f);
            var floors = new java.util.TreeMap<String, Long>();
            for (String table : java.util.Set.of("orders", "quiet")) floors.put(table,
                    SystemCollections.SRS_LOG_BOUNDS.on(f.cache).find(new Document("_id", MongoSrsLogStore.boundsId(shared.ring(table))))
                            .first().getLong("largestSequence"));
            var inspection = shared.consumers.inspectFreshFull(shared.full, shared.run, 0, f.node, shared.capture);
            assertThat(inspection.originalChain().servingTables()).isEmpty();
            var actual = Map.of("orders", table("orders", true), "quiet", table("quiet", false));
            var receipt = inspection.publish(2, "fixed-new-cut", actual, AT);
            assertThat(receipt.chain().checkpoint()).isEqualTo(shared.checkpoint);
            assertThat(receipt.chain().checkpointRevision()).isOne();
            assertThat(receipt.chain().servingTables()).containsExactlyInAnyOrder("orders", "quiet");
            assertThat(receipt.chain().pendingFreshFull().origin()).isEqualTo(shared.full.origin("input"));
            assertThat(receipt.chain().resumeOverride().token()).isEqualTo("fixed-new-cut");
            assertThat(receipt.progress().snapshot().sourcePosition()).isEqualTo("fixed-new-cut");
            assertThat(receipt.progress().snapshot().models()).hasSize(2);
            assertThat(receipt.progress().ringDoneThrough()).isEqualTo(floors);
            assertThat(receipt.progress().cursor().perTableSeq()).isEqualTo(floors);
            assertThat(receipt.progress().cursor().sinkAcked()).isNull();
            assertThat(receipt.progress().cursor().snapshotCompletedTables()).isEmpty();
            assertThat(receipt.progress().writerRun()).isNull();
            for (var entry : receipt.progress().snapshot().models().entrySet()) {
                var model = shared.models.load(entry.getValue()).orElseThrow();
                assertThat(model.table()).isEqualTo(actual.get(entry.getKey()));
                assertThat(model.ddlSequence()).isEqualTo(floors.get(entry.getKey()) + 1);
                var prior = new SrsModelKey(shared.chain, entry.getKey(), f.business.cacheIncarnation(), 1, 0);
                assertThat(SystemCollections.SRS_MODEL_CONTEXTS.on(f.cache).find(new Document("_id", MongoSrsModelContexts.contextId(prior))).first()
                        .get("nextContext", Document.class)).isEqualTo(MongoSrsModelContexts.contextId(entry.getValue()));
            }
            assertThat(SystemCollections.SRS_CHAINS.on(f.cache).find(new Document("_id", shared.chain)).first()
                    .getList("modelContextHeads", Document.class)).hasSize(2);
        });
    }

    @Test void anUnissuedFullObjectIsRejectedBeforeAnyOfItsAccessorsOrAnyCacheWrite() {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f); var calls = new AtomicInteger(); var before = f.snapshot();
            CompletedPipelineFull fake = new CompletedPipelineFull() {
                public String operationId() { calls.incrementAndGet(); return shared.full.operationId(); }
                public PipelineIntentScope targetScope() { calls.incrementAndGet(); return shared.full.targetScope(); }
                public String preparationId() { calls.incrementAndGet(); return shared.full.preparationId(); }
                public String confirmationHash() { calls.incrementAndGet(); return shared.full.confirmationHash(); }
                public Map<String, String> sourceHashes() { calls.incrementAndGet(); return shared.full.sourceHashes(); }
                public void requireCurrent() { calls.incrementAndGet(); }
            };
            assertCode(() -> shared.consumers.inspectFreshFull(fake, shared.run, 0, f.node, shared.capture), IoError.PIPELINE_INTENT_FENCED);
            assertThat(calls).hasValue(0); assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void matchingDirectChannelsCannotSubstituteForTheOriginalCompleteCacheInputs() {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f); var inputs = f.sharedInputs(shared.run.scope());
            var changed = new PipelinePreparationInputs(inputs.pipelineHash(), Map.of("input", "f".repeat(64)),
                    inputs.selectedTables(), inputs.directChannels());
            assertThat(changed.sameRecovery(inputs)).isTrue();
            f.claims().updateOne(new Document("_id", MongoWorkloadClaimStore.id(shared.run.originalClaim().key())),
                    new Document("$set", new Document("pipelineSources", MongoPipelineSourcePreparations.encode(changed))));
            var before = f.snapshot();
            assertCode(() -> shared.consumers.inspectFreshFull(shared.full, shared.run, 0, f.node, shared.capture), IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void anActuallyCommittedPublicationWithALostReplyReturnsOnlyItsOriginalReceiptOnRetry() {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f); var armed = new java.util.concurrent.atomic.AtomicBoolean();
            var lost = new AtomicInteger();
            MongoClient uncertain = (MongoClient) java.lang.reflect.Proxy.newProxyInstance(MongoClient.class.getClassLoader(),
                    new Class<?>[]{MongoClient.class}, (proxy, method, args) -> {
                        var result = invokeActual(method, f.cacheClient, args);
                        if (!method.getName().equals("startSession")) return result;
                        var session = (com.mongodb.client.ClientSession) result;
                        return java.lang.reflect.Proxy.newProxyInstance(com.mongodb.client.ClientSession.class.getClassLoader(),
                                new Class<?>[]{com.mongodb.client.ClientSession.class}, (wrapped, operation, parameters) -> {
                                    var value = invokeActual(operation, session, parameters);
                                    if (operation.getName().equals("withTransaction") && armed.compareAndSet(true, false)) {
                                        lost.incrementAndGet();
                                        // The real server commit is complete before the adapter loses its result.
                                        throw new com.mongodb.MongoException(91, "publication commit response unavailable");
                                    }
                                    return value;
                                });
                    });
            var store = new MongoSrsConsumerStore(uncertain, f.cache, f.business);
            var frozen = store.inspectFreshFull(shared.full, shared.run, 0, f.node, shared.capture);
            var actual = Map.of("orders", table("orders", true), "quiet", table("quiet", false));
            armed.set(true);
            assertCode(() -> frozen.publish(2, "fixed-new-cut", actual, AT), IoError.STORE_UNAVAILABLE);
            assertThat(lost).hasValue(1);
            assertThat(frozen.publicationExcluded()).isFalse();
            var pending = shared.chains.load(shared.chain).orElseThrow();
            var progress = shared.consumers.progress(shared.run.context()).orElseThrow();
            assertThat(pending.pendingFreshFull()).isNotNull(); assertThat(progress.snapshot()).isNotNull();
            var before = f.snapshot();
            var recovered = frozen.publish(2, "fixed-new-cut", actual, AT.plusSeconds(2));
            assertThat(recovered).isEqualTo(new SrsFreshFullReceipt(pending, progress));
            var expected = new java.util.TreeMap<>(before);
            expected.put(SystemCollections.CACHE_WORKLOAD_CLAIMS.name(), before.get(SystemCollections.CACHE_WORKLOAD_CLAIMS.name()).stream().map(row -> {
                var next = new Document(row);
                String counter = switch (row.getString("resourceType")) {
                    case "NODE_SESSION" -> "fencedPreparationWrites";
                    case "PIPELINE_ACTUATION" -> "fencedConsumerWrites";
                    case "CAPTURE" -> "fencedChainWrites";
                    default -> throw new AssertionError(row.getString("resourceType"));
                };
                next.put(counter, next.getLong(counter) + 1); return next;
            }).toList());
            expected.put(SystemCollections.CACHE_PIPELINE_STATE.name(), before.get(SystemCollections.CACHE_PIPELINE_STATE.name()).stream().map(row -> {
                var next = new Document(row); next.put("runtimeWriteFence", next.getLong("runtimeWriteFence") + 1); return next;
            }).toList());
            expected.put(SystemCollections.CACHE_IDENTITY.name(), before.get(SystemCollections.CACHE_IDENTITY.name()).stream().map(row -> {
                var next = new Document(row); next.put("claimAdmissionFence", next.getLong("claimAdmissionFence") + 1); return next;
            }).toList());
            // Revalidation writes only these five existing fence counters; every business fact stays exact.
            assertThat(f.snapshot()).isEqualTo(expected);
            assertCode(() -> frozen.publish(2, "another-cut", actual, AT), IoError.SRS_FULL_PREPARATION_UNPROVEN);
            assertThat(f.snapshot()).isEqualTo(expected);
        });
    }

    private static Object invokeActual(java.lang.reflect.Method method, Object target, Object[] arguments) throws Throwable {
        try { return method.invoke(target, arguments); }
        catch (java.lang.reflect.InvocationTargetException failed) { throw failed.getCause(); }
    }

    @ParameterizedTest @ValueSource(strings = {"model", "context", "bounds", "partial-new-epoch", "capture-identity"})
    void anIncompleteOrConflictingChainCannotBeReseededByTheFull(String damage) {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f);
            var old = new SrsModelKey(shared.chain, "quiet", f.business.cacheIncarnation(), 1, 0);
            switch (damage) {
                case "model" -> SystemCollections.SRS_MODELS.on(f.cache).deleteOne(new Document("_id", MongoSrsModelStore.key(old)));
                case "context" -> SystemCollections.SRS_MODEL_CONTEXTS.on(f.cache).deleteOne(new Document("_id", MongoSrsModelContexts.contextId(old)));
                case "bounds" -> SystemCollections.SRS_LOG_BOUNDS.on(f.cache).deleteOne(new Document("_id", MongoSrsLogStore.boundsId(shared.ring("quiet"))));
                case "partial-new-epoch" -> shared.models.publish(new SrsModel(new SrsModelKey(shared.chain, "orders", f.business.cacheIncarnation(), 2, 0),
                        shared.ring("orders"), table("orders", false), 1), shared.capture);
                case "capture-identity" -> f.claims().updateOne(new Document("_id", MongoWorkloadClaimStore.id(shared.capture.key())),
                        new Document("$set", new Document("capturePreparation.sourceIdentityHash", "mc-" + "f".repeat(64))));
                default -> throw new AssertionError(damage);
            }
            var before = f.snapshot();
            assertThatThrownBy(() -> shared.consumers.inspectFreshFull(shared.full, shared.run, 0, f.node, shared.capture))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    private static WorkloadClaimFence prepareOther(Fixture f) {
        f.initialSharedSource("other");
        var other = new PipelineIntentScope(f.business.clusterId(), f.business.bindingVersion(), f.business.cacheIncarnation(), "other", 1);
        MongoPreparedPipelineHistoryFixture.seed(f.cacheClient, f.cache, other);
        var fence = f.advance("other");
        assertThat(f.configuration.capturePreparations().issueFirstCreate(new CapturePreparationRequest(other, fence, f.node, "input", f.sharedInputs(other))))
                .isInstanceOf(CaptureCreationResult.AlreadyIssued.class);
        return fence;
    }

    private static void attachOther(SharedFull shared, WorkloadClaimFence fence) {
        shared.consumers.attach(new SrsConsumerContext(new SrsConsumerKey(shared.chain, "other", "input"), 1),
                0, java.util.Set.of("orders", "quiet"), fence).orElseThrow();
    }

    @Test void losingAuthorizationAtTheFinalPublicationGuardRollsBackTheLiveChange() {
        var actual = Map.of("orders", table("orders", true), "quiet", table("quiet", false));
        // Measure the final activity check on an equivalent successful transaction.
        var checks = new AtomicInteger();
        withFixture(true, f -> {
            var shared = preparedSharedFull(f, true);
            var live = shared.chains.load(shared.chain).orElseThrow();
            var frozen = shared.consumers.guardedBy(checks::incrementAndGet)
                    .inspectLiveFreshFull(shared.full, shared.run, 0, f.node, shared.capture, live);
            checks.set(0);
            frozen.publish(2, "new-cut", actual, AT);
        });
        assertThat(checks.get()).isPositive();
        withFixture(true, f -> {
            var shared = preparedSharedFull(f, true);
            var live = shared.chains.load(shared.chain).orElseThrow();
            var remaining = new AtomicInteger();
            var frozen = shared.consumers.guardedBy(() -> {
                if (remaining.decrementAndGet() == 0)
                    throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            }).inspectLiveFreshFull(shared.full, shared.run, 0, f.node, shared.capture, live);
            var before = f.snapshot();
            remaining.set(checks.get());
            assertCode(() -> frozen.publish(2, "new-cut", actual, AT), IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(frozen.publicationExcluded()).isTrue();
            assertCanCheckpoint(shared, live);
        });
    }

    @Test void aStopAfterLiveInspectionLeavesTheSourceFreeToCheckpoint() {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f, true);
            var live = shared.chains.load(shared.chain).orElseThrow();
            var frozen = shared.consumers.inspectLiveFreshFull(shared.full, shared.run, 0, f.node, shared.capture, live);
            var intent = f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(shared.run.scope(), intent.intentRevision(),
                    new DesiredState("flow", PipelineState.STOPPED, intent.desired().revision(), false))).isTrue();
            var before = f.snapshot();
            assertCode(() -> frozen.publish(2, "new-cut", Map.of("orders", table("orders", true),
                    "quiet", table("quiet", false)), AT), IoError.PIPELINE_INTENT_FENCED);
            assertThat(frozen.publicationExcluded()).isTrue();
            assertThat(f.snapshot()).isEqualTo(before);
            assertCanCheckpoint(shared, live);
        });
    }

    private static void assertCanCheckpoint(SharedFull shared, SrsChainState live) {
        var next = new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(
                new io.tapstate.core.event.SourceOrder(1, 2), "still-live"), live.checkpoint().tables());
        var saved = shared.chains.checkpoint(shared.chain, live.checkpointRevision(), next, shared.capture).orElseThrow();
        assertThat(saved.epoch()).isEqualTo(live.epoch());
        assertThat(saved.checkpoint()).isEqualTo(next);
    }

    @Test void anAppendBeforeTheFlushIsIncludedInTheReplacementFloor() {
        verifyLiveProgress(false);
    }

    @Test void anExclusiveReplacementRetainsTheLatestLiveCheckpoint() {
        verifyLiveProgress(true);
    }

    private void verifyLiveProgress(boolean flush) {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f, true);
            var live = shared.chains.load(shared.chain).orElseThrow();
            var frozen = shared.consumers.inspectLiveFreshFull(shared.full, shared.run, 0, f.node, shared.capture, live);
            var log = new MongoSrsLogStore(f.cacheClient, SystemCollections.SRS_EVENTS.on(f.cache),
                    SystemCollections.SRS_LOG_BOUNDS.on(f.cache), SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache), shared.models);
            log.store(shared.ring("orders"), 1, new SrsLogRecord("next", io.tapstate.core.event.Op.UPDATE,
                    2, null, Map.of("id", 1), 0, shared.capture, 1));
            var tables = new java.util.TreeMap<>(live.checkpoint().tables());
            tables.put("orders", new SrsTableCheckpoint(tables.get("orders").model(), 1));
            var advanced = new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(
                    new io.tapstate.core.event.SourceOrder(1, 2), "next"), tables);
            if (flush) shared.chains.checkpoint(shared.chain, live.checkpointRevision(), advanced, shared.capture).orElseThrow();

            var receipt = frozen.publish(2, "new-cut", Map.of("orders", table("orders", true),
                    "quiet", table("quiet", false)), AT);
            assertThat(shared.chains.load(shared.chain)).contains(receipt.chain());
            assertThat(receipt.chain().epoch()).isEqualTo(2);
            assertThat(receipt.chain().checkpoint()).isEqualTo(flush ? advanced : live.checkpoint());
            assertThat(receipt.chain().resumeOverride().token()).isEqualTo("new-cut");
            assertThat(receipt.progress().ringDoneThrough()).isEqualTo(Map.of("orders", 1L, "quiet", 0L));
        });
    }

    @Test void anotherReaderCanWinTheRaceInsideTheEpochPublicationTransaction() {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f, true);
            var live = shared.chains.load(shared.chain).orElseThrow();
            var peer = prepareOther(f);
            var armed = new java.util.concurrent.atomic.AtomicBoolean();
            var commits = new AtomicInteger();
            var race = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if (!event.getDatabaseName().equals(f.cache.getName()) || !event.getCommandName().equals("update")
                            || !event.getCommand().getString("update").getValue().equals(SystemCollections.SRS_CHAINS.collectionName())
                            || !armed.compareAndSet(true, false)) return;
                    // A separate client commits after the eligibility read and before the root replacement.
                    attachOther(shared, peer);
                    commits.incrementAndGet();
                }
            };
            try (var observed = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(CACHE.getReplicaSetUrl())).addCommandListener(race).build())) {
                var store = new MongoSrsConsumerStore(observed, observed.getDatabase(f.cache.getName()), f.business);
                var frozen = store.inspectLiveFreshFull(shared.full, shared.run, 0, f.node, shared.capture, live);
                armed.set(true);
                assertCode(() -> frozen.publish(2, "new-cut", Map.of("orders", table("orders", true),
                        "quiet", table("quiet", false)), AT), IoError.SRS_FULL_PREPARATION_UNPROVEN);
                assertThat(frozen.publicationExcluded()).isTrue();
                assertThat(commits).hasValue(1);
                var after = shared.chains.load(shared.chain).orElseThrow();
                assertThat(after.consumerCount()).isEqualTo(2);
                assertThat(after.epoch()).isEqualTo(live.epoch());
                assertThat(after.checkpoint()).isEqualTo(live.checkpoint());
                assertThat(after.pendingFreshFull()).isNull();
                assertThat(shared.consumers.progress(shared.run.context()).orElseThrow().snapshot()).isNull();
            }
        });
    }

    @Test void aNewReaderKeepsTheLiveEpochAndItsOriginalModels() {
        verifyLiveDependency(true);
    }

    @Test void aReplicaReservationKeepsTheLiveEpochAndItsOriginalModels() {
        verifyLiveDependency(false);
    }

    private void verifyLiveDependency(boolean reader) {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f, true);
            var live = shared.chains.load(shared.chain).orElseThrow();
            var frozen = shared.consumers.inspectLiveFreshFull(shared.full, shared.run, 0, f.node, shared.capture, live);
            assertThat(shared.chains.load(shared.chain)).contains(live);
            if (reader) {
                attachOther(shared, prepareOther(f));
                assertThat(shared.consumers.attached(shared.chain).consumers()).hasSize(2);
            } else {
                var replicas = new MongoSrsReplicaControlStore(f.cacheClient, f.cache, f.business, ACTIVE);
                var id = new SrsReplicaId(f.business, "input", live.captureId(), "", "", "orders");
                var reserved = replicas.reserveFirst(id, 1);
                assertThat(replicas.load(id)).contains(reserved);
            }
            var current = shared.chains.load(shared.chain).orElseThrow();
            var before = f.snapshot();
            assertCode(() -> frozen.publish(2, "new-cut", Map.of("orders", table("orders", true),
                    "quiet", table("quiet", false)), AT), IoError.SRS_FULL_PREPARATION_UNPROVEN);
            assertCode(() -> shared.consumers.inspectLiveFreshFull(shared.full, shared.run, 0, f.node, shared.capture,
                    current), IoError.SRS_FULL_PREPARATION_UNPROVEN);
            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(shared.chains.load(shared.chain)).contains(current);
            assertThat(current.epoch()).isOne();
            assertThat(current.checkpoint()).isEqualTo(shared.checkpoint);
        });
    }

    @Test void aNewStoppedUnleasedConsumerInvalidatesTheFrozenPublicationAndStillCountsForInspection() {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f);
            var frozen = shared.consumers.inspectFreshFull(shared.full, shared.run, 0, f.node, shared.capture);
            var fence = prepareOther(f);
            attachOther(shared, fence);
            var intent = f.configuration.intents().load("other").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(intent.scope(), intent.intentRevision(),
                    new DesiredState("other", PipelineState.STOPPED, intent.desired().revision(), false))).isTrue();
            var claims = f.domain.workloadClaims(f.business);
            assertThat(claims.release(claims.read(fence.key()).orElseThrow().claim())).isTrue();
            var before = f.snapshot();
            assertCode(() -> frozen.publish(2, "fixed-new-cut", Map.of("orders", table("orders", true), "quiet", table("quiet", false)), AT),
                    IoError.SRS_FULL_PREPARATION_UNPROVEN);
            assertCode(() -> shared.consumers.inspectFreshFull(shared.full, shared.run, 0, f.node, shared.capture), IoError.SRS_FULL_PREPARATION_UNPROVEN);
            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(shared.consumers.attached(shared.chain).consumers()).hasSize(2);
        });
    }

    @Test void aSecondTableStorageFailureRollsBackTheFirstActualModelInsertAndBothHeads() {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f); var inserted = new AtomicInteger();
            var refused = new AtomicInteger();
            var requests = java.util.concurrent.ConcurrentHashMap.<Integer>newKeySet();
            var witness = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if (event.getDatabaseName().equals(f.cache.getName()) && event.getCommandName().equals("insert")
                            && event.getCommand().getString("insert").getValue().equals(SystemCollections.SRS_MODELS.collectionName())) {
                        var row = event.getCommand().getArray("documents").get(0).asDocument();
                        if (row.getDocument("_id").getDocument("captureContext").getNumber("epoch").longValue() == 2) requests.add(event.getRequestId());
                    }
                }
                @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event) {
                    if (!requests.remove(event.getRequestId())) return;
                    var response = event.getResponse();
                    inserted.addAndGet(response.getNumber("n").intValue());
                    if (response.containsKey("writeErrors")) refused.addAndGet(response.getArray("writeErrors").size());
                }
            };
            try (var observed = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(CACHE.getReplicaSetUrl())).addCommandListener(witness).build())) {
                var store = new MongoSrsConsumerStore(observed, observed.getDatabase(f.cache.getName()), f.business);
                var frozen = store.inspectFreshFull(shared.full, shared.run, 0, f.node, shared.capture);
                f.cache.runCommand(new Document("collMod", "srs_models")
                        .append("validator", new Document("$nor", List.of(new Document("_id.table", "quiet")
                                .append("_id.captureContext.epoch", 2L)))));
                var before = f.snapshot();
                assertCode(() -> frozen.publish(2, "fixed-new-cut", Map.of("orders", table("orders", true), "quiet", table("quiet", false)), AT), IoError.STORE_UNAVAILABLE);
                assertThat(frozen.publicationExcluded()).isTrue();
                assertThat(inserted).hasValue(1);
                assertThat(refused).hasValue(1);
                assertThat(f.snapshot()).isEqualTo(before);
            }
        });
    }

    @Test void pendingPublicationRetriesKeepTheirValuesAndOnlyARealCompleteBatchConsumesTheRequest() {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f);
            var frozen = shared.consumers.inspectFreshFull(shared.full, shared.run, 0, f.node, shared.capture);
            var actual = Map.of("orders", table("orders", true), "quiet", table("quiet", false));
            var published = frozen.publish(2, "fixed-new-cut", actual, AT);
            assertThat(frozen.publish(2, "fixed-new-cut", actual, AT.plusSeconds(1))).isEqualTo(published);
            var before = f.snapshot();
            assertCode(() -> frozen.publish(2, "different-cut", actual, AT), IoError.SRS_FULL_PREPARATION_UNPROVEN);
            assertThat(f.snapshot()).isEqualTo(before);
            var initial = new java.util.TreeMap<String, SrsTableCheckpoint>();
            published.progress().snapshot().models().forEach((name, key) -> initial.put(name,
                    new SrsTableCheckpoint(key, published.progress().ringDoneThrough().get(name))));
            var onStart = new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(
                    new io.tapstate.core.event.SourceOrder(2, io.tapstate.core.event.SourceOrder.SNAPSHOT_SEQ), "fixed-new-cut"), initial, true);
            assertCode(() -> shared.chains.checkpoint(shared.chain, 1, onStart, shared.capture), IoError.SRS_CHECKPOINT_UNPROVEN);
            assertThat(f.snapshot()).isEqualTo(before);
            var log = new MongoSrsLogStore(f.cacheClient, SystemCollections.SRS_EVENTS.on(f.cache), SystemCollections.SRS_LOG_BOUNDS.on(f.cache),
                    SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache), shared.models);
            log.store(shared.ring("orders"), 1, new SrsLogRecord("actual-batch", io.tapstate.core.event.Op.UPDATE, 2, null,
                    Map.of("id", 1, "note", "live"), 0, shared.capture, 2));
            var complete = new java.util.TreeMap<>(initial);
            complete.put("orders", new SrsTableCheckpoint(published.progress().snapshot().models().get("orders"), 1));
            var batch = new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(new io.tapstate.core.event.SourceOrder(2, 1), "actual-batch"), complete, true);
            var saved = shared.chains.checkpoint(shared.chain, 1, batch, shared.capture).orElseThrow();
            assertThat(saved.pendingFreshFull()).isNull(); assertThat(saved.resumeOverride()).isNull();
            assertThat(saved.checkpoint()).isEqualTo(batch); assertThat(saved.checkpoint().positionEditsRestricted()).isTrue();
            assertCode(() -> frozen.publish(2, "fixed-new-cut", actual, AT), IoError.SRS_FULL_PREPARATION_UNPROVEN);
            shared.chains.openEpoch(shared.chain, 2, shared.capture).orElseThrow();
            assertCode(() -> shared.consumers.inspectFreshFull(shared.full, shared.run,
                    published.progress().revision(), f.node, shared.capture), IoError.SRS_FULL_PREPARATION_UNPROVEN);
        });
    }

    @ParameterizedTest @ValueSource(strings = {"ordinary-pin", "pending-full", "consumed-full"})
    void aPinnedFullCannotDiscardItsOriginalBindingThroughOrdinaryDetach(String phase) {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f);
            if (phase.equals("ordinary-pin")) {
                var refs = new java.util.TreeMap<String, SrsModelKey>();
                for (String name : List.of("orders", "quiet")) {
                    var key = new SrsModelKey(shared.chain, name, f.business.cacheIncarnation(), 2, 0);
                    shared.models.publish(new SrsModel(key, shared.ring(name), table(name, false), 1), shared.capture);
                    refs.put(name, key);
                }
                assertThat(shared.chains.publishServingTables(shared.chain, 2, refs.keySet(), shared.capture)).isTrue();
                assertThat(shared.consumers.pinSnapshot(shared.run.context(), shared.run.membershipRevision(), 0,
                        new SrsSnapshotPin(2, "ordinary-cut", refs), shared.run.originalClaim())).isTrue();
                assertThat(shared.chains.load(shared.chain).orElseThrow().checkpoint().positionEditsRestricted()).isFalse();
            } else {
                var frozen = shared.consumers.inspectFreshFull(shared.full, shared.run, 0, f.node, shared.capture);
                var published = frozen.publish(2, "fixed-new-cut", Map.of("orders", table("orders", true), "quiet", table("quiet", false)), AT);
                if (phase.equals("consumed-full")) {
                    var log = new MongoSrsLogStore(f.cacheClient, SystemCollections.SRS_EVENTS.on(f.cache), SystemCollections.SRS_LOG_BOUNDS.on(f.cache),
                            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache), shared.models);
                    log.store(shared.ring("orders"), 1, new SrsLogRecord("actual-batch", io.tapstate.core.event.Op.UPDATE, 2, null,
                            Map.of("id", 1, "note", "live"), 0, shared.capture, 2));
                    var frontiers = new java.util.TreeMap<String, SrsTableCheckpoint>();
                    published.progress().snapshot().models().forEach((name, key) -> frontiers.put(name,
                            new SrsTableCheckpoint(key, name.equals("orders") ? 1 : published.progress().ringDoneThrough().get(name))));
                    var checkpoint = new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(
                            new io.tapstate.core.event.SourceOrder(2, 1), "actual-batch"), frontiers, true);
                    var current = shared.chains.checkpoint(shared.chain, 1, checkpoint, shared.capture).orElseThrow();
                    assertThat(current.pendingFreshFull()).isNull();
                    assertThat(current.checkpoint().positionEditsRestricted()).isTrue();
                }
            }
            var before = f.snapshot();
            assertCode(() -> shared.consumers.detach(shared.run.context(), shared.run.membershipRevision(), shared.run.originalClaim()),
                    IoError.SRS_FULL_PREPARATION_UNPROVEN);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void ordinaryDetachKeepsThePendingFullPinWhenTheClaimCarriesAnEarlierMarker() {
        withFixture(true, f -> {
            var intents = f.configuration.intents();
            var initial = intents.load("flow").orElseThrow();
            var pipelineHash = f.sharedInputs(initial.scope()).pipelineHash();
            assertThat(intents.compareAndSet(initial.scope(), initial.intentRevision(),
                    new DesiredState("flow", PipelineState.STOPPED, pipelineHash, true))).isTrue();
            var gen2 = new PipelineIntentScope(f.business.clusterId(), f.business.bindingVersion(),
                    f.business.cacheIncarnation(), "flow", 2);
            var original = new PipelineRebuildRequest("first-clear", intents.load("flow").orElseThrow(),
                    f.advance("flow"), f.state().getLong("epoch"), f.sharedInputs(gen2));
            var first = f.configuration.rebuilds().begin(original);
            f.configuration.rebuilds().complete(f.rebuilds().prepare(first, f.node, TTL, AT));
            var earlier = f.claim().get("pipelineRebuild", Document.class);

            var shared = preparedSharedFull(f);
            var full = shared.consumers.inspectFreshFull(shared.full, shared.run, 0, f.node, shared.capture);
            var pinned = full.publish(2, "fixed-new-cut", Map.of("orders", table("orders", true), "quiet", table("quiet", false)), AT);
            var filter = new Document("_id", MongoWorkloadClaimStore.id(shared.run.originalClaim().key()));
            assertThat(f.claims().updateOne(filter, new Document("$set", new Document("pipelineRebuild", earlier)))
                    .getModifiedCount()).isEqualTo(1);

            var before = f.snapshot();
            assertCode(() -> shared.consumers.detach(shared.run.context(), shared.run.membershipRevision(), shared.run.originalClaim()),
                    IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(shared.consumers.progress(shared.run.context())).contains(pinned.progress());
            assertThat(shared.chains.load(shared.chain).orElseThrow().pendingFreshFull()).isEqualTo(pinned.chain().pendingFreshFull());
        });
    }

    private static SourceTable table(String name, boolean changed) {
        var fields = new ArrayList<SourceField>(); fields.add(new SourceField("id", "integer"));
        if (changed) fields.add(new SourceField("note", "string"));
        return new SourceTable(name, fields, List.of("id"), List.of());
    }

    @Test void theActualPendingBsonBudgetRefusesBeforeAnyModelOrCursorPublication() {
        withFixture(true,f -> {
            var shared=preparedSharedFull(f);var frozen=shared.consumers.inspectFreshFull(shared.full,shared.run,0,f.node,shared.capture);
            var before=f.snapshot();var mapping=f.mapping();long version=f.version();
            assertCode(() -> frozen.publish(2,"x".repeat(SrsFreshFull.MAX_ENCODED_REQUEST_BYTES),
                    Map.of("orders",table("orders",true),"quiet",table("quiet",false)),AT),IoError.SRS_FULL_PREPARATION_CAPACITY);
            assertThat(frozen.publicationExcluded()).isTrue();
            assertThat(f.snapshot()).isEqualTo(before);assertThat(f.mapping()).isEqualTo(mapping);assertThat(f.version()).isEqualTo(version);
        });
    }

    @Test void aPendingFullKeepsItsLogFloorWhenTheCurrentConsumerConfirmsNewerTokenlessRows() {
        withFixture(true,f -> {
            var shared=preparedSharedFull(f);var frozen=shared.consumers.inspectFreshFull(shared.full,shared.run,0,f.node,shared.capture);
            var published=frozen.publish(2,"fixed-new-cut",Map.of("orders",table("orders",true),"quiet",table("quiet",false)),AT);
            var log=new MongoSrsLogStore(f.cacheClient,SystemCollections.SRS_EVENTS.on(f.cache),SystemCollections.SRS_LOG_BOUNDS.on(f.cache),
                    SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache),shared.models);
            for(long sequence=1;sequence<=2;sequence++)log.store(shared.ring("orders"),sequence,
                    new SrsLogRecord(null,io.tapstate.core.event.Op.INSERT,sequence,null,Map.of("id",sequence,"note","live"),0,shared.capture,2));
            assertThat(shared.consumers.advanceReadSequence(shared.run.context(),shared.run.membershipRevision(),"orders",2,shared.run.originalClaim())).isTrue();
            assertThat(shared.consumers.beginWriterRun(shared.run.context(),shared.run.membershipRevision(),"current-writers",
                    Map.of("orders",List.of("sink"),"quiet",List.of("sink")),shared.run.originalClaim())).isTrue();
            assertThat(shared.consumers.advanceWriter(shared.run.context(),shared.run.membershipRevision(),"current-writers","orders","sink",
                    new WriterProgress(new io.tapstate.core.event.SourceOrder(2,2),null),shared.run.originalClaim())).isTrue();
            assertThat(shared.consumers.progress(shared.run.context()).orElseThrow().ringDoneThrough()).containsEntry("orders",2L);
            assertThat(shared.chains.load(shared.chain).orElseThrow().checkpoint()).isEqualTo(shared.checkpoint);
            log.trim(shared.ring("orders"),2,shared.capture);
            assertThat(log.bounds(shared.ring("orders")).trimmedThrough()).isEqualTo(0);
            assertThat(log.load(shared.ring("orders"),1)).isPresent();assertThat(log.load(shared.ring("orders"),2)).isPresent();
            assertThat(shared.chains.load(shared.chain).orElseThrow().pendingFreshFull()).isEqualTo(published.chain().pendingFreshFull());
            var tables=new java.util.TreeMap<String,SrsTableCheckpoint>();
            published.progress().snapshot().models().forEach((name,key) -> tables.put(name,
                    new SrsTableCheckpoint(key,name.equals("orders")?2:published.progress().ringDoneThrough().get(name))));
            var complete=new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(new io.tapstate.core.event.SourceOrder(2,1),"actual-complete-batch"),tables,true);
            assertThat(shared.chains.checkpoint(shared.chain,1,complete,shared.capture).orElseThrow().pendingFreshFull()).isNull();
            log.trim(shared.ring("orders"),2,shared.capture);
            assertThat(log.bounds(shared.ring("orders")).trimmedThrough()).isEqualTo(2);
            assertThat(log.load(shared.ring("orders"),1)).isEmpty();assertThat(log.load(shared.ring("orders"),2)).isEmpty();
        });
    }

    @Test void keepingStopCanRetainOnlyTheOriginalUnpublishedSharedPin() {
        withFixture(true, f -> {
            var shared = preparedSharedFull(f);
            var claim = shared.run.originalClaim();
            var member = shared.consumers.find(shared.run.context().key()).orElseThrow();
            String captureId = shared.capture.key().resourceId();
            assertThat(shared.consumers.retainsUnpublishedSnapshot(member, captureId, claim)).isFalse();

            var frozen = shared.consumers.inspectFreshFull(shared.full, shared.run, 0, f.node, shared.capture);
            frozen.publish(2, "fixed-new-cut", Map.of("orders", table("orders", true), "quiet", table("quiet", false)), AT);
            var pinned = shared.consumers.progress(member.context()).orElseThrow();
            assertThat(pinned.snapshot()).isNotNull();
            assertThat(shared.consumers.retainsUnpublishedSnapshot(member, captureId, claim)).isTrue();
            assertCode(() -> shared.consumers.retainsUnpublishedSnapshot(member, "another-capture", claim),
                    IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(shared.consumers.progress(member.context())).contains(pinned);

            assertThat(shared.consumers.beginWriterRun(member.context(), member.revision(), "writer-run",
                    Map.of("orders", List.of("sink"), "quiet", List.of("sink")), claim)).isTrue();
            assertCode(() -> shared.consumers.retainsUnpublishedSnapshot(member, captureId, claim),
                    IoError.SRS_FULL_PREPARATION_UNPROVEN);
        });
    }

    @Test void anExplicitSuccessorFullCanRetireTheProtectedPinWithoutReauthorizingTheOldFull() {
        withFixture(true,f -> {
            var shared=preparedSharedFull(f);var frozen=shared.consumers.inspectFreshFull(shared.full,shared.run,0,f.node,shared.capture);
            var published=frozen.publish(2,"fixed-new-cut",Map.of("orders",table("orders",true),"quiet",table("quiet",false)),AT);
            var current=f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(shared.run.scope(),current.intentRevision(),
                    new DesiredState("flow",PipelineState.STOPPED,current.desired().revision(),true))).isTrue();
            var next=new PipelineIntentScope(f.business.clusterId(),f.business.bindingVersion(),f.business.cacheIncarnation(),"flow",3);
            var request=new PipelineRebuildRequest("next-explicit-full",f.configuration.intents().load("flow").orElseThrow(),
                    shared.run.originalClaim(),f.state().getLong("epoch"),f.sharedInputs(next));
            var original=f.configuration.rebuilds().begin(request);
            assertCode(shared.full::requireCurrent,IoError.PIPELINE_INTENT_FENCED);
            var member=shared.consumers.find(shared.run.context().key()).orElseThrow();
            var detached=shared.consumers.detachForRebuild(original,member,f.node).orElseThrow();
            assertThat(detached.detached()).isTrue();assertThat(shared.consumers.progress(shared.run.context())).isEmpty();
            var prepared=f.configuration.rebuilds().complete(f.rebuilds().prepare(original,f.node,TTL,AT));
            assertThat(prepared.scope()).isEqualTo(next);
            assertThat(f.configuration.rebuilds().completedFull(next,request.inputs(),Map.of())).isPresent();
            assertThat(shared.chains.load(shared.chain).orElseThrow().pendingFreshFull()).isEqualTo(published.chain().pendingFreshFull());
        });
    }

    @Test void deletingTheOriginBeforeARealBatchKeepsPendingModelsThroughGcAndAnotherConsumersOwnPreparation() {
        withFixture(true,f -> {
            var shared=preparedSharedFull(f);var frozen=shared.consumers.inspectFreshFull(shared.full,shared.run,0,f.node,shared.capture);
            var actual=Map.of("orders",table("orders",true),"quiet",table("quiet",false));
            var published=frozen.publish(2,"fixed-new-cut",actual,AT);var pin=published.progress().snapshot();
            var originalCache=new PipelineRetirementRequest.CacheOriginal(shared.run.originalClaim(),f.state().getLong("epoch"));
            var definition=f.configuration.artifacts().get("flow").orElseThrow();
            var retirement=f.configuration.retirements().begin(new PipelineRetirementRequest("delete-pending-origin",shared.run.scope(),
                    CanonicalHash.of(definition),java.util.Optional.of(originalCache)));
            shared.consumers.detachForRetirement(retirement,shared.consumers.find(shared.run.context().key()).orElseThrow(),
                    f.node,java.util.Optional.of(originalCache)).orElseThrow();
            for(var notes:f.configuration.requiredNotes().retirements(shared.run.scope(),retirement.request().operationId())) {
                assertThat(notes.origin()).isEmpty();notes.completeAfterVerifiedRelease();
            }
            f.configuration.retirements().complete(f.domain.pipelineRetirements(f.business,ACTIVE).retire(retirement,f.node));
            assertThat(f.configuration.artifacts().get("flow")).isEmpty();assertThat(shared.consumers.progress(shared.run.context())).isEmpty();
            assertCode(shared.full::requireCurrent,IoError.PIPELINE_INTENT_FENCED);
            assertThat(shared.chains.openEpoch(shared.chain,2,shared.capture)).hasValue(3);
            for(String name:List.of("orders","quiet"))shared.models.publishInitial(
                    new SrsModelKey(shared.chain,name,f.business.cacheIncarnation(),3,0),shared.ring(name),actual.get(name),shared.capture);
            var log=new MongoSrsLogStore(f.cacheClient,SystemCollections.SRS_EVENTS.on(f.cache),SystemCollections.SRS_LOG_BOUNDS.on(f.cache),
                    SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache),shared.models);
            for(String name:List.of("orders","quiet"))log.trim(shared.ring(name),0,shared.capture);
            assertThat(shared.models.reclaim(shared.chain,shared.capture)).isZero();
            pin.models().values().forEach(key -> assertThat(shared.models.load(key)).isPresent());
            var pending=shared.chains.load(shared.chain).orElseThrow();
            assertThat(pending.checkpoint()).isEqualTo(shared.checkpoint);assertThat(pending.pendingFreshFull()).isEqualTo(published.chain().pendingFreshFull());
            assertThat(pending.consumerCount()).isZero();
            f.initialSharedSource("other");var otherClaim=f.advance("other");
            var other=new PipelineIntentScope(f.business.clusterId(),f.business.bindingVersion(),f.business.cacheIncarnation(),"other",1);
            assertThat(f.configuration.capturePreparations().issueFirstCreate(new CapturePreparationRequest(other,otherClaim,f.node,"input",f.sharedInputs(other))))
                    .isInstanceOf(CaptureCreationResult.AlreadyIssued.class);
            var context=new SrsConsumerContext(new SrsConsumerKey(shared.chain,"other","input"),1);
            var member=shared.consumers.attach(context,0,pin.models().keySet(),otherClaim).orElseThrow();
            assertThat(shared.consumers.startReadingAfter(context,member.revision(),0,published.progress().ringDoneThrough(),otherClaim)).isTrue();
            var before=f.snapshot();
            assertCode(() -> shared.consumers.pinSnapshot(context,member.revision(),1,pin,shared.run.originalClaim()),IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(shared.consumers.pinSnapshot(context,member.revision(),1,pin,otherClaim)).isTrue();
            assertThat(shared.consumers.progress(context).orElseThrow().snapshot()).isEqualTo(pin);
            assertThat(shared.chains.load(shared.chain).orElseThrow().pendingFreshFull()).isEqualTo(pending.pendingFreshFull());
        });
    }

    /** Real CONFIG/CACHE grants and fences; source tokens are synthetic, without a connector invocation. */
    @ParameterizedTest @ValueSource(strings={"CANCELLED","RETIRED"})
    void quarantinedSharedPayloadsCannotBeReadOrMutatedThroughAnIntactSiblingTable(String phase) {
        withFixture(true,f -> {
            var shared=preparedSharedFull(f);
            quarantine(f,shared,phase);
            assertThat(SystemCollections.SRS_MODELS.on(f.cache).deleteMany(new Document("_id.chain",shared.chain).append("_id.table","orders")).getDeletedCount()).isEqualTo(1);
            assertThat(SystemCollections.SRS_EVENTS.on(f.cache).deleteMany(MongoSrsLogStore.ringRange(shared.ring("orders"),Long.MAX_VALUE)).getDeletedCount()).isEqualTo(1);
            var quiet=shared.checkpoint.tables().get("quiet").model();
            var log=new MongoSrsLogStore(f.cacheClient,SystemCollections.SRS_EVENTS.on(f.cache),SystemCollections.SRS_LOG_BOUNDS.on(f.cache),
                    SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache),shared.models);
            var resources=java.util.List.of(SystemCollections.SRS_CHAINS,SystemCollections.SRS_MODELS,SystemCollections.SRS_MODEL_CONTEXTS,
                    SystemCollections.SRS_CONSUMERS,SystemCollections.CACHE_SRS_CONSUMER_OFFSETS,SystemCollections.SRS_EVENTS,SystemCollections.SRS_LOG_BOUNDS);
            var snapshot=resources.stream().map(resource -> resource.on(f.cache).find().into(new java.util.ArrayList<>())).toList();
            assertCode(() -> shared.models.requireEvent(shared.checkpoint.tables().get("orders").model(),shared.ring("orders"),0,shared.capture),
                    IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertCode(() -> shared.models.load(quiet),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertCode(() -> shared.chains.load(shared.chain),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertCode(() -> shared.consumers.attached(shared.chain),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertCode(() -> log.load(shared.ring("quiet"),0),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertCode(() -> shared.chains.openEpoch(shared.chain,2,shared.capture),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertCode(() -> log.trim(shared.ring("quiet"),0,shared.capture),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            var retained=shared.consumers.forPipeline(shared.run.scope());
            assertThat(retained).hasSize(1);assertThat(retained.getFirst().detached()).isEqualTo(phase.equals("RETIRED"));
            try(var session=f.cacheClient.startSession()) {
                session.withTransaction(() -> {
                    shared.consumers.requireDetachedPipeline(session,new PipelineIntentScope(f.business.clusterId(),f.business.bindingVersion(),
                            f.business.cacheIncarnation(),"unrelated",1));return null;
                });
            }
            if(phase.equals("RETIRED"))try(var session=f.cacheClient.startSession()) {
                session.withTransaction(() -> {shared.consumers.requireDetachedPipeline(session,shared.run.scope());return null;});
            }
            else assertCode(() -> {
                try(var session=f.cacheClient.startSession()) {
                    session.withTransaction(() -> {shared.consumers.requireDetachedPipeline(session,shared.run.scope());return null;});
                }
            },IoError.PIPELINE_STATE_REBUILD_REQUIRED);
            assertThat(resources.stream().map(resource -> resource.on(f.cache).find().into(new java.util.ArrayList<>())).toList()).isEqualTo(snapshot);
        });
    }

    @ParameterizedTest @ValueSource(strings={"digest","missing-relation","unexpected-cursor","root"})
    void anUnreadableQuarantineReceiptCannotProvePipelineAbsenceOrRetirement(String damage) {
        withFixture(true,f -> {
            var shared=preparedSharedFull(f);var filter=new MongoSrsConsumerRecords(f.business).chain(shared.chain);
            var oldCursor=SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(f.cache).find(filter).first();
            var held=quarantine(f,shared,"RETIRED");
            SystemCollections.SRS_MODELS.on(f.cache).deleteMany(new Document("_id.chain",shared.chain).append("_id.table","orders"));
            var altered=new Document(held);
            switch(damage) {
                case "digest" -> altered.put("recoveryControl",new Document(held.get("recoveryControl",Document.class)).append("controlHash","f".repeat(64)));
                case "missing-relation" -> {
                    assertThat(SystemCollections.SRS_CONSUMERS.on(f.cache).deleteMany(filter).getDeletedCount()).isEqualTo(1);
                    altered.put("consumerRevision",0L);
                }
                case "unexpected-cursor" -> SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(f.cache).insertOne(oldCursor);
                case "root" -> altered.put("epoch",held.getLong("epoch")+1);
                default -> throw new AssertionError(damage);
            }
            assertThat(SystemCollections.SRS_CHAINS.on(f.cache).replaceOne(held,altered).getMatchedCount()).isEqualTo(1);
            var before=f.snapshot();
            assertThatThrownBy(() -> shared.consumers.forPipeline(shared.run.scope())).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> {
                try(var session=f.cacheClient.startSession()) {
                    session.withTransaction(() -> {
                        shared.consumers.requireDetachedPipeline(session,new PipelineIntentScope(f.business.clusterId(),f.business.bindingVersion(),
                                f.business.cacheIncarnation(),"unrelated",1));return null;
                    });
                }
            }).isInstanceOf(TapstateException.class);
            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(SystemCollections.SRS_CHAINS.on(f.cache).find(new Document("_id",shared.chain)).first()).isEqualTo(altered);
        });
    }

    private static Document quarantine(Fixture f,SharedFull shared,String phase) {
    if(phase.equals("RETIRED"))assertThat(shared.consumers.detach(shared.run.context(),shared.run.membershipRevision(),
            shared.run.originalClaim()).orElseThrow().detached()).isTrue();
    var chainRows=SystemCollections.SRS_CHAINS.on(f.cache);var before=chainRows.find(new Document("_id",shared.chain)).first();
    var filter=new MongoSrsConsumerRecords(f.business).chain(shared.chain);
    var memberships=SystemCollections.SRS_CONSUMERS.on(f.cache).find(filter).into(new java.util.ArrayList<>());
    var cursors=SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(f.cache).find(filter).into(new java.util.ArrayList<>());
    var birth=f.configuration.capturePreparations().read(f.business,shared.capture.key().resourceId()).orElseThrow();
    String operation=java.util.UUID.randomUUID().toString();
    var held=MongoSrsRecoveryControls.candidate(before,operation,"c".repeat(64),MongoCapturePreparationFacts.replacementChain(birth,operation),
            MongoSrsRecoveryControls.Phase.valueOf(phase),memberships,cursors);
    assertThat(chainRows.replaceOne(before,held).getMatchedCount()).isEqualTo(1);
        return held;
    }

    @Test void aSharedLossScopeGateRejectsOrdinaryStartWithoutChangingItsGenerationOrPrivateFacts() {
        withFixture(f -> {
            var original=f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(f.scope,original.intentRevision(),
                    new DesiredState("flow",PipelineState.STOPPED,original.desired().revision(),false))).isTrue();
            var marker=new Document("formatVersion",1).append("operationId",java.util.UUID.randomUUID().toString())
                    .append("originalScope",MongoPipelinePreparationFacts.scope(f.scope));
            SystemCollections.OPERATOR_GENERATIONS.on(f.config).updateOne(new Document("_id","flow"),
                    new Document("$set",new Document("sharedRecovery",marker)));
            var stopped=f.configuration.intents().load("flow").orElseThrow();
            var before=f.snapshot();var mapping=f.mapping();long version=f.version();
            assertCode(() -> f.configuration.intents().compareAndSet(f.scope,stopped.intentRevision(),
                    new DesiredState("flow",PipelineState.RUNNING,stopped.desired().revision(),false)),IoError.PIPELINE_STATE_REBUILD_REQUIRED);
            assertThat(f.configuration.intents().load("flow")).contains(stopped);
            assertThat(f.mapping()).isEqualTo(mapping);assertThat(f.snapshot()).isEqualTo(before);assertThat(f.version()).isEqualTo(version);
        });
    }

    @Test void reservedSharedRecoveryBlocksFullAndRetirementEvenAfterTheSourceReferenceWasRemoved() {
        withFixture(f -> {
            var intent = f.configuration.intents().load("flow").orElseThrow();
            var marker = seedSharedGate(f, f.scope, MongoCapturePreparationFacts.RecoveryPhase.RESERVED);
            assertThat(f.configuration.intents().compareAndSet(f.scope, intent.intentRevision(),
                    new DesiredState("flow", PipelineState.STOPPED, intent.desired().revision(), false))).isTrue();
            var stopping = f.configuration.intents().loadForActuation("flow").orElseThrow();
            assertThat(stopping.scope()).isEqualTo(f.scope);
            assertThat(stopping.desired().targetState()).isEqualTo(PipelineState.STOPPED);
            assertThat(stopping.desired().purgeState()).isFalse();
            assertThat(f.mapping().get("sharedRecovery")).isEqualTo(marker);
        });
        withFixture(f -> {
            var intent=f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(f.scope,intent.intentRevision(),
                    new DesiredState("flow",PipelineState.STOPPED,intent.desired().revision(),true))).isTrue();
            var marker=seedSharedGate(f,f.scope,MongoCapturePreparationFacts.RecoveryPhase.RESERVED);
            var before=f.snapshot();var mapping=f.mapping();long version=f.version();
            assertThat(f.configuration.intents().loadForActuation("flow")).isEmpty();
            assertCode(() -> f.pending(0),IoError.PIPELINE_STATE_REBUILD_REQUIRED);
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();
            var original=f.domain.workloadClaims(f.business).readPipeline(f.scope).orElseThrow().claim();
            var deletion=new PipelineRetirementRequest("delete-while-reserved",f.scope,CanonicalHash.of(pipeline),
                    java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(WorkloadClaimFence.from(original),0)));
            assertCode(() -> f.configuration.retirements().begin(deletion),IoError.PIPELINE_STATE_REBUILD_REQUIRED);
            assertThat(f.snapshot()).isEqualTo(before);assertThat(f.mapping()).isEqualTo(mapping);assertThat(f.version()).isEqualTo(version);
            var stopped=f.configuration.intents().load("flow").orElseThrow();
            assertCode(() -> f.configuration.intents().compareAndSet(f.scope, stopped.intentRevision(),
                    new DesiredState("flow", PipelineState.STOPPED, stopped.desired().revision(), false)),
                    IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
            assertThat(f.configuration.intents().load("flow")).contains(stopped);
            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(f.mapping()).isEqualTo(mapping);
            assertThat(f.mapping().get("sharedRecovery")).isEqualTo(marker);
            assertThat(f.version()).isEqualTo(version);
            assertThat(f.configuration.intents().loadForActuation("flow")).isEmpty();
        });
    }

    @Test void readySharedRecoveryAllowsOnlyAnExplicitClearingStopAndItsCarriedStart() {
        withFixture(f -> {
            var intent=f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(f.scope,intent.intentRevision(),
                    new DesiredState("flow",PipelineState.STOPPED,intent.desired().revision(),false))).isTrue();
            var marker=seedSharedGate(f,f.scope,MongoCapturePreparationFacts.RecoveryPhase.READY);
            var stopped=f.configuration.intents().load("flow").orElseThrow();
            var mapping = f.mapping();
            var before = f.snapshot();
            assertCode(() -> f.configuration.intents().compareAndSet(f.scope, stopped.intentRevision(),
                    new DesiredState("flow", PipelineState.RUNNING, stopped.desired().revision(), true)),
                    IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.configuration.intents().load("flow")).contains(stopped);
            assertThat(f.mapping()).isEqualTo(mapping);
            assertThat(f.snapshot()).isEqualTo(before);
            assertCode(() -> f.configuration.intents().compareAndSet(f.scope, stopped.intentRevision(),
                    new DesiredState("flow", PipelineState.RUNNING, stopped.desired().revision(), false,
                            stopped.desired().assemblyRevision(), true, f.state().getLong("epoch"))),
                    IoError.PIPELINE_STATE_REBUILD_REQUIRED);
            assertThat(f.configuration.intents().load("flow")).contains(stopped);
            assertThat(f.mapping()).isEqualTo(mapping);
            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(f.configuration.intents().compareAndSet(f.scope,stopped.intentRevision(),
                    new DesiredState("flow",PipelineState.STOPPED,stopped.desired().revision(),true))).isTrue();
            var clearing=f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(f.scope,clearing.intentRevision(),
                    new DesiredState("flow", PipelineState.RUNNING, clearing.desired().revision(), true,
                            clearing.desired().assemblyRevision(), true, f.state().getLong("epoch")))).isTrue();
            assertThat(f.configuration.intents().loadForActuation("flow").orElseThrow().desired().purgeState()).isTrue();
            SystemCollections.PIPELINE_INTENTS.on(f.config).updateOne(new Document("_id","flow"),
                    new Document("$set",new Document("purgeState",false)));
            assertThat(f.configuration.intents().loadForActuation("flow")).isEmpty();
            assertThat(f.mapping().get("sharedRecovery")).isEqualTo(marker);assertThat(f.mapping().getLong("stateGeneration")).isEqualTo(1);
        });
    }

    @Test void firstSelectionAfterAnInferredKeyResetRequiresEveryTargetToClear() {
        withFixture(f -> {
            var original = f.domain.sinkPreparations(f.scope, f.advance("flow"), ACTIVE);
            var inferred = target(f.scope, "orders", OnFullLoad.APPEND, true, List.of());
            original.prepareTargets(List.of(inferred));
            original.complete(original.begin(inferred), new SinkPreparationStore.Result(false));

            var reset = resetMatchingTargets(f);
            var scope = reset.preparation().request().targetScope();
            var store = f.domain.sinkPreparations(scope, reset.claim(), ACTIVE);
            assertThat(store.requiresFullReplacement()).isFalse();
            var selected = target(scope, "orders", OnFullLoad.CLEAR, true, List.of("number"));
            var append = target(scope, "returns", OnFullLoad.APPEND, true, List.of());
            var cdc = target(scope, "orders", OnFullLoad.CLEAR, false, List.of("number"));
            var before = f.snapshot();
            assertCode(() -> store.prepareTargets(List.of(append, selected)), IoError.SYNC_MATCH_CHANGE_UNVERIFIED);
            assertCode(() -> store.prepareTargets(List.of(cdc), List.of()), IoError.SYNC_MATCH_CHANGE_UNVERIFIED);
            assertThat(f.snapshot()).isEqualTo(before);

            var clear = target(scope, "returns", OnFullLoad.CLEAR, true, List.of());
            store.prepareTargets(List.of(selected, clear));
            assertThat(store.load(selected).phase()).isEqualTo(SinkPreparationStore.Phase.PREPARING);
        });
    }

    @Test void droppingMatchFieldsRequiresACompletedReplacementEvenAcrossRepeatedResets() {
        withFixture(f -> {
            var original = f.domain.sinkPreparations(f.scope, f.advance("flow"), ACTIVE);
            var selected = target(f.scope, "orders", OnFullLoad.APPEND, true, List.of("number"));
            original.prepareTargets(List.of(selected));
            original.complete(original.begin(selected), new SinkPreparationStore.Result(false));
            resetMatchingTargets(f);
            var interrupted = resetMatchingTargets(f);
            var scope = interrupted.preparation().request().targetScope();
            var store = f.domain.sinkPreparations(scope, interrupted.claim(), ACTIVE);
            var orders = target(scope, "orders", OnFullLoad.CLEAR, true, List.of());
            var returns = target(scope, "returns", OnFullLoad.CLEAR, true, List.of());
            var before = f.snapshot();
            for (var unsafe : List.of(target(scope, "returns", OnFullLoad.APPEND, true, List.of()),
                    target(scope, "returns", OnFullLoad.CLEAR, false, List.of()))) {
                assertCode(() -> store.prepareTargets(List.of(orders, unsafe)), IoError.SYNC_MATCH_CHANGE_UNVERIFIED);
                assertThat(f.snapshot()).isEqualTo(before);
            }
            store.prepareTargets(List.of(orders, returns));
            store.complete(store.begin(orders), new SinkPreparationStore.Result(false));
            store.begin(returns);

            var retry = resetMatchingTargets(f);
            var next = retry.preparation().request().targetScope();
            var replacement = f.domain.sinkPreparations(next, retry.claim(), ACTIVE);
            var keep = target(next, "orders", OnFullLoad.APPEND, true, List.of());
            assertCode(() -> replacement.prepareTargets(List.of(keep)), IoError.SYNC_MATCH_CHANGE_UNVERIFIED);
            var clear = target(next, "orders", OnFullLoad.CLEAR, true, List.of());
            replacement.prepareTargets(List.of(clear));
            replacement.complete(replacement.begin(clear), new SinkPreparationStore.Result(false));

            var settled = resetMatchingTargets(f);
            var last = settled.preparation().request().targetScope();
            f.domain.sinkPreparations(last, settled.claim(), ACTIVE)
                    .prepareTargets(List.of(target(last, "orders", OnFullLoad.APPEND, true, List.of())));
        });
    }

    private static SinkPreparationStore.Input target(PipelineIntentScope scope, String table, OnFullLoad policy,
            boolean fullLoad, List<String> matchFields) {
        var key = new SinkPreparationStore.Key(scope, PipelineNode.Purpose.SYNC, "sink", table);
        return new SinkPreparationStore.Input(key, "a".repeat(64), policy, fullLoad, matchFields,
                matchFields.isEmpty() ? null : "c".repeat(64));
    }

    private static PipelineRebuildReceipt resetMatchingTargets(Fixture f) {
        var current = f.configuration.intents().load("flow").orElseThrow();
        assertThat(f.configuration.intents().compareAndSet(current.scope(), current.intentRevision(),
                new DesiredState("flow", PipelineState.STOPPED, current.desired().revision(), true))).isTrue();
        var pending = f.pending(f.state().getLong("epoch"));
        var receipt = f.rebuilds().prepare(pending, f.node, TTL, AT);
        var recovered = f.rebuilds().prepare(pending, f.node, TTL, AT);
        assertThat(recovered.claim()).isEqualTo(receipt.claim());
        f.configuration.rebuilds().complete(recovered);
        return recovered;
    }

    @Test void onlyTheWinningClearFullConsumesItsOldGateAndAReplyReplayCannotClearANewerGate() {
        withFixture(f -> {
            var first=modelFullRequest(f);var pending=f.configuration.rebuilds().begin(first);
            var receipt=f.rebuilds().prepare(pending,f.node,TTL,AT);var prepared=f.configuration.rebuilds().complete(receipt);
            var full=f.configuration.rebuilds().completedFull(prepared.scope(),first.inputs(),first.dependencyHashes()).orElseThrow();
            var marker=seedSharedGate(f,prepared.scope(),MongoCapturePreparationFacts.RecoveryPhase.READY);
            assertThat(f.configuration.rebuilds().completedFull(prepared.scope(),first.inputs(),first.dependencyHashes())).isEmpty();
            assertThatThrownBy(full::requireCurrent).isInstanceOf(TapstateException.class);
            assertThat(f.configuration.rebuilds().complete(receipt)).isEqualTo(prepared);
            assertThat(f.mapping().get("sharedRecovery")).isEqualTo(marker);
            var intent=f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(prepared.scope(),intent.intentRevision(),
                    new DesiredState("flow",PipelineState.STOPPED,intent.desired().revision(),true))).isTrue();
            var clearing=f.configuration.intents().load("flow").orElseThrow();
            var claim=f.domain.workloadClaims(f.business).readPipeline(prepared.scope()).orElseThrow().claim();
            var second=new PipelineRebuildRequest("clear-after-shared-loss",clearing,WorkloadClaimFence.from(claim),
                    f.state().getLong("epoch"),first.inputs(),first.dependencyHashes());
            var next=f.configuration.rebuilds().begin(second);var nextReceipt=f.rebuilds().prepare(next,f.node,TTL,AT);
            var result=f.configuration.rebuilds().complete(nextReceipt);
            assertThat(result.stateGeneration()).isEqualTo(3);assertThat(f.mapping()).doesNotContainKey("sharedRecovery");
            var newer=seedSharedGate(f,result.scope(),MongoCapturePreparationFacts.RecoveryPhase.RESERVED);
            assertThat(f.configuration.rebuilds().complete(nextReceipt)).isEqualTo(result);
            assertThat(f.mapping().get("sharedRecovery")).isEqualTo(newer);
        });
    }

    @ParameterizedTest @ValueSource(strings={"null","extra","version","type","generation","business","operation"})
    void anUnreadableSharedScopeGateNeverBecomesAnUngatedPipeline(String damage) {
        withFixture(f -> {
            var marker=seedSharedGate(f,f.scope,MongoCapturePreparationFacts.RecoveryPhase.READY);
            Object altered=new Document(marker);
            switch(damage) {
                case "null" -> altered=null;
                case "extra" -> ((Document)altered).put("extra",true);
                case "version" -> ((Document)altered).put("formatVersion",2);
                case "type" -> ((Document)altered).put("formatVersion",1L);
                case "generation" -> ((Document)altered).put("originalScope",MongoPipelinePreparationFacts.scope(new PipelineIntentScope(
                        f.scope.clusterId(),f.scope.bindingVersion(),f.scope.cacheIncarnation(),"flow",2)));
                case "business" -> ((Document)altered).put("originalScope",MongoPipelinePreparationFacts.scope(new PipelineIntentScope(
                        "other-cluster",f.scope.bindingVersion(),f.scope.cacheIncarnation(),"flow",1)));
                case "operation" -> ((Document)altered).put("operationId","unknown");
                default -> throw new AssertionError(damage);
            }
            SystemCollections.OPERATOR_GENERATIONS.on(f.config).updateOne(new Document("_id","flow"),new Document("$set",new Document("sharedRecovery",altered)));
            var before=f.mapping();var cache=f.snapshot();long version=f.version();
            assertCode(() -> f.configuration.pipelineStates().read("flow"),IoError.DOCUMENT_UNREADABLE);
            assertCode(() -> f.configuration.intents().loadForActuation("flow"),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.mapping()).isEqualTo(before);assertThat(f.snapshot()).isEqualTo(cache);assertThat(f.version()).isEqualTo(version);
        });
    }

    @ParameterizedTest @ValueSource(strings={"missing","duplicate","scope","reserved"})
    void sharedReadinessNeedsOneExactMatchingConfigurationMapping(String damage) {
        withFixture(f -> {
            var intent=f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(f.scope,intent.intentRevision(),
                    new DesiredState("flow",PipelineState.STOPPED,intent.desired().revision(),false))).isTrue();
            var marker=seedSharedGate(f,f.scope,MongoCapturePreparationFacts.RecoveryPhase.READY);
            var table=SystemCollections.CAPTURE_PREPARATIONS.on(f.config);
            var row=table.find(new Document("currentRecovery.operationId",marker.getString("operationId"))).first();
            switch(damage) {
                case "missing" -> table.deleteOne(row);
                case "duplicate" -> table.insertOne(new Document(row).append("_id",new Document("duplicate",true)));
                case "reserved" -> table.updateOne(row,new Document("$set",new Document("currentRecovery.phase","RESERVED")));
                case "scope" -> {
                    var original=MongoCapturePreparationFacts.recovery(row).orElseThrow().previous().birth();
                    var other=new CapturePreparation(new CacheBusinessScope(f.business.clusterId(),f.business.bindingVersion(),"another-cache"),
                            original.mode(),original.chainId(),original.captureId(),original.sourceIdentityHash(),original.preparationId());
                    String operation=marker.getString("operationId");
                    var replacement=new CapturePreparation(other.scope(),other.mode(),MongoCapturePreparationFacts.replacementChain(other,operation),
                            other.captureId(),other.sourceIdentityHash(),operation,other.canonicalChainId(),other.birthPreparationId());
                    table.deleteOne(row);table.insertOne(MongoCapturePreparationFacts.configurationRow(new MongoCapturePreparationFacts.Recovery(other,replacement,
                            "d".repeat(64),MongoCapturePreparationFacts.RecoveryPhase.READY)));
                }
                default -> throw new AssertionError(damage);
            }
            var stopped=f.configuration.intents().load("flow").orElseThrow();var before=f.mapping();long version=f.version();
            var expected=damage.equals("reserved")?IoError.PIPELINE_STATE_REBUILD_REQUIRED:IoError.DOCUMENT_UNREADABLE;
            assertCode(() -> f.configuration.intents().compareAndSet(f.scope,stopped.intentRevision(),
                    new DesiredState("flow",PipelineState.STOPPED,stopped.desired().revision(),true)),expected);
            assertThat(f.mapping()).isEqualTo(before);assertThat(f.version()).isEqualTo(version);
            assertThat(f.configuration.intents().load("flow")).contains(stopped);
        });
    }

    @Test void verifiedDeletionRecreateRemovesOnlyTheRetiredScopeGateAndOldRepliesKeepTheNewGate() {
        withFixture(f -> {
            seedSharedGate(f,f.scope,MongoCapturePreparationFacts.RecoveryPhase.READY);
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();
            var claim=f.domain.workloadClaims(f.business).readPipeline(f.scope).orElseThrow().claim();
            var deletion=new PipelineRetirementRequest("delete-shared-gated-scope",f.scope,CanonicalHash.of(pipeline),
                    java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(WorkloadClaimFence.from(claim),0)));
            var pending=f.configuration.retirements().begin(deletion);
            var receipt=f.domain.pipelineRetirements(f.business,ACTIVE).retire(pending,f.node);
            var retired=f.configuration.retirements().complete(receipt);
            assertThat(f.mapping()).containsKey("sharedRecovery");
            assertThat(f.configuration.artifacts().create(pipeline)).isEqualTo(ArtifactMutation.CREATED);
            assertThat(f.mapping()).doesNotContainKey("sharedRecovery");
            var next=new PipelineIntentScope(f.scope.clusterId(),f.scope.bindingVersion(),f.scope.cacheIncarnation(),"flow",2);
            var first=((FirstPipelineCreationResult.Issued)f.configuration.preparations().issueFirstCreate(next,f.node)).creation();
            var cache=f.domain.pipelinePreparations(f.business,ACTIVE);var reservation=cache.reserveFirst(first,TTL);
            f.configuration.preparations().complete(cache.seed(reservation,f.configuration.preparations(),AT));
            var tombstone=f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(next,tombstone.intentRevision(),
                    new DesiredState("flow",PipelineState.STOPPED,CanonicalHash.of(pipeline),false))).isTrue();
            var newGate=seedSharedGate(f,next,MongoCapturePreparationFacts.RecoveryPhase.RESERVED);
            assertThat(f.configuration.retirements().complete(receipt)).isEqualTo(retired);
            assertThat(f.mapping().get("sharedRecovery")).isEqualTo(newGate);
            assertThat(f.configuration.pipelineStates().read("flow").orElseThrow().stateGeneration()).isEqualTo(2);
        });
    }

    /** Seeds only CONFIG readiness controls; it neither executes a joint recovery nor creates its CACHE authority. */
    private static Document seedSharedGate(Fixture f,PipelineIntentScope scope,MongoCapturePreparationFacts.RecoveryPhase phase) {
        var settings=Map.<String,Object>of("uri","mongodb://former-input.invalid/db");
        String canonical=io.tapstate.core.model.canonical.SourceCaptureIdentity.resolve("mongodb",settings,null);
        String capture=io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(canonical);
        var table=SystemCollections.CAPTURE_PREPARATIONS.on(f.config);
        var old=table.find(new Document("_id",MongoCapturePreparationFacts.id(f.business,capture))).first();
        var previous=old==null?new CapturePreparation(f.business,CapturePreparation.Mode.SHARED_SRS,canonical,capture,
                io.tapstate.core.model.canonical.SourceCaptureIdentity.physical("mongodb",settings),java.util.UUID.randomUUID().toString()):MongoCapturePreparationFacts.decode(old);
        String operation=java.util.UUID.randomUUID().toString();
        var replacement=new CapturePreparation(f.business,CapturePreparation.Mode.SHARED_SRS,MongoCapturePreparationFacts.replacementChain(previous,operation),
                capture,previous.sourceIdentityHash(),operation,previous.canonicalChainId(),previous.birthPreparationId());
        var row=MongoCapturePreparationFacts.configurationRow(new MongoCapturePreparationFacts.Recovery(previous,replacement,"d".repeat(64),phase));
        if(old==null)table.insertOne(row);else assertThat(table.replaceOne(old,row).getMatchedCount()).isEqualTo(1);
        var marker=MongoPipelineSharedRecoveryFacts.encode(new MongoPipelineSharedRecoveryFacts.Pending(operation,scope));
        assertThat(SystemCollections.OPERATOR_GENERATIONS.on(f.config).updateOne(new Document("_id",scope.pipelineId()),
                new Document("$set",new Document("sharedRecovery",marker))).getMatchedCount()).isEqualTo(1);
        return marker;
    }

    private static SharedFull preparedSharedFull(Fixture f) {
        return preparedSharedFull(f, false);
    }

    private static SharedFull preparedSharedFull(Fixture f, boolean keepLive) {
        var originalScope = f.configuration.intents().load("flow").orElseThrow().scope();
        var inputs = f.sharedInputs(originalScope);
        var claims = f.domain.workloadClaims(f.business);
        var originalOwner = claims.acquirePipeline(originalScope, OWNER, 1, TTL).claim();
        var originalClaim = WorkloadClaimFence.from(claims.advanceExecution(originalOwner, 1, java.util.Set.of(OWNER.nodeId())).orElseThrow());
        var request = new CapturePreparationRequest(originalScope, originalClaim, f.node, "input", inputs);
        var creation = ((CaptureCreationResult.Issued) f.configuration.capturePreparations().issueFirstCreate(request)).creation();
        f.domain.capturePreparations(f.business, ACTIVE).createFirst(creation);
        String chain = creation.preparation().chainId();
        var capture = WorkloadClaimFence.from(claims.acquire(new WorkloadClaimKey(f.scope.clusterId(), WorkloadClaimType.CAPTURE,
                creation.preparation().captureId()), OWNER, 1, TTL).claim());
        var chains = new MongoSrsChainStore(f.cacheClient, f.cache, f.business);
        var models = new MongoSrsModelStore(f.cacheClient, f.cache, f.business);
        var consumers = new MongoSrsConsumerStore(f.cacheClient, f.cache, f.business);
        var log = new MongoSrsLogStore(f.cacheClient, SystemCollections.SRS_EVENTS.on(f.cache), SystemCollections.SRS_LOG_BOUNDS.on(f.cache),
                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache), models);
        chains.requestTables(chain, java.util.Set.of("orders", "quiet"), capture);
        assertThat(chains.openEpoch(chain, 0, capture)).hasValue(1);
        var oldModels = new java.util.TreeMap<String, SrsModelKey>();
        var frontiers = new java.util.TreeMap<String, SrsTableCheckpoint>();
        for (String name : java.util.Set.of("orders", "quiet")) {
            var key = new SrsModelKey(chain, name, f.business.cacheIncarnation(), 1, 0); String ring = "srs." + chain + "." + name;
            models.publish(new SrsModel(key, ring, table(name, false), 0), capture);
            log.store(ring, 0, new SrsLogRecord("old-cut", io.tapstate.core.event.Op.INSERT, 1, null, Map.of("id", 1), 0, capture, 1));
            oldModels.put(name, key); frontiers.put(name, new SrsTableCheckpoint(key, 0));
        }
        assertThat(chains.publishServingTables(chain, 1, oldModels.keySet(), capture)).isTrue();
        var checkpoint = new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(new io.tapstate.core.event.SourceOrder(1, 1), "old-cut"), frontiers);
        chains.checkpoint(chain, 0, checkpoint, capture).orElseThrow();
        var oldContext = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), originalScope.stateGeneration());
        var member = consumers.attach(oldContext, 0, oldModels.keySet(), originalClaim).orElseThrow();
        consumers.pinSnapshot(oldContext, member.revision(), 0, new SrsSnapshotPin(1, "old-cut", oldModels), originalClaim);
        var intent = f.configuration.intents().load("flow").orElseThrow();
        assertThat(f.configuration.intents().compareAndSet(originalScope, intent.intentRevision(),
                new DesiredState("flow", PipelineState.STOPPED, inputs.pipelineHash(), true))).isTrue();
        var target = new PipelineIntentScope(originalScope.clusterId(), originalScope.bindingVersion(),
                originalScope.cacheIncarnation(), "flow", originalScope.stateGeneration() + 1);
        var targetInputs = f.sharedInputs(target);
        var fullRequest = new PipelineRebuildRequest("shared-explicit-full", f.configuration.intents().load("flow").orElseThrow(),
                originalClaim, f.state().getLong("epoch"), targetInputs);
        var pending = f.configuration.rebuilds().begin(fullRequest);
        var detached = consumers.detachForRebuild(pending, member, f.node).orElseThrow();
        var receipt = f.rebuilds().prepare(pending, f.node, TTL, AT);
        var prepared = f.configuration.rebuilds().complete(receipt);
        var stopped = f.configuration.intents().load("flow").orElseThrow();
        assertThat(f.configuration.intents().compareAndSet(target, stopped.intentRevision(),
                new DesiredState("flow", PipelineState.RUNNING, targetInputs.pipelineHash(), false))).isTrue();
        var owned = claims.acquirePipeline(target, OWNER, 1, TTL).claim();
        var running = WorkloadClaimFence.from(claims.advanceExecution(owned, 1, java.util.Set.of(OWNER.nodeId())).orElseThrow());
        var context = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), target.stateGeneration());
        var current = consumers.attach(context, detached.revision(), oldModels.keySet(), running).orElseThrow();
        if (!keepLive) assertThat(chains.openEpoch(chain, 1, capture)).hasValue(2);
        var full = f.configuration.rebuilds().completedFull(prepared.scope(), targetInputs, Map.of()).orElseThrow();
        return new SharedFull(chain, capture, full, SrsConsumerRun.of(target, current), checkpoint, chains, models, consumers);
    }

    private record SharedFull(String chain, WorkloadClaimFence capture, CompletedPipelineFull full, SrsConsumerRun run,
                              SrsCaptureCheckpoint checkpoint, MongoSrsChainStore chains, MongoSrsModelStore models,
                              MongoSrsConsumerStore consumers) {
        String ring(String table) { return "srs." + chain + "." + table; }
    }

    @Test void aCompletedExplicitFullCanBeReadWithItsOriginalInputsAfterAControllerRestart() {
        withFixture(f -> {
            var request = modelFullRequest(f);
            assertThat(f.configuration.pipelineDisplayHeaders(List.of("flow"), true).get("flow").completedStopClear()).isFalse();
            var pending = f.configuration.rebuilds().begin(request);
            assertThat(f.configuration.pipelineDisplayHeaders(List.of("flow"), true)).doesNotContainKey("flow");
            String digest = CanonicalHash.ofText(io.tapstate.core.common.JsonWriter.write(
                    new Document("targetInputs", MongoPipelineSourcePreparations.encode(request.inputs()))
                            .append("dependencyHashes", new java.util.TreeMap<>(request.dependencyHashes()))));
            var beginning = f.mapping().get("stateRebuild", Document.class);
            assertThat(beginning).containsEntry("formatVersion", 2).containsEntry("inputClosureHash", digest);
            var receipt = f.rebuilds().prepare(pending, f.node, TTL, AT);
            var prepared = f.configuration.rebuilds().complete(receipt);
            var settings = new MongoConnectionSettings(CONFIG.getReplicaSetUrl(f.config.getName()), null, Duration.ofSeconds(5));
            try (var reopened = MongoConfigurationDomain.open(settings, f.scope.clusterId())) {
                var header = reopened.pipelineDisplayHeaders(List.of("flow"), true).get("flow");
                assertThat(header.desired().orElseThrow().purgeState()).isFalse();
                assertThat(header.completedStopClear()).isTrue();
                var proof = reopened.rebuilds().completedFull(prepared.scope(), request.inputs(), request.dependencyHashes());
                assertThat(proof).isPresent();
                assertThat(proof.orElseThrow().targetScope()).isEqualTo(prepared.scope());
                assertThat(proof.orElseThrow().operationId()).isEqualTo(request.operationId());
                assertThat(proof.orElseThrow().preparationId()).isEqualTo(pending.preparationId());
                assertThat(proof.orElseThrow().confirmationHash()).isEqualTo(pending.confirmationHash());
                assertThat(proof.orElseThrow().sourceHashes()).isEqualTo(request.inputs().sourceHashes());
                proof.orElseThrow().requireCurrent();
                var intent = reopened.intents().load("flow").orElseThrow();
                assertThat(reopened.intents().compareAndSet(prepared.scope(), intent.intentRevision(),
                        new DesiredState("flow", PipelineState.RUNNING, request.inputs().pipelineHash(), false))).isTrue();
                assertCode(proof.orElseThrow()::requireCurrent, IoError.PIPELINE_INTENT_FENCED);
                reopened.rebuilds().completedFull(prepared.scope(), request.inputs(), request.dependencyHashes()).orElseThrow().requireCurrent();
                assertThat(f.mapping().get("stateRebuild", Document.class).get("inputClosureHash")).isEqualTo(digest);
                var running = reopened.intents().load("flow").orElseThrow();
                assertThat(reopened.intents().compareAndSet(prepared.scope(), running.intentRevision(),
                        new DesiredState("flow", PipelineState.STOPPED, request.inputs().pipelineHash(), false))).isTrue();
                assertThat(reopened.pipelineDisplayHeaders(List.of("flow"), true).get("flow").completedStopClear()).isFalse();
            }
            long version = f.version();
            f.domain.close();
            assertThat(f.configuration.rebuilds().complete(receipt)).isEqualTo(prepared);
            assertThat(f.version()).isEqualTo(version);
        });
    }

    @ParameterizedTest @ValueSource(strings = {"input", "target", "reusable_view", "reusable_serve"})
    void theOriginalFullCannotAuthorizeAnUpdatedCurrentDependencyClosure(String changed) {
        withFixture(f -> {
            var request = modelFullRequest(f);
            var pending = f.configuration.rebuilds().begin(request);
            var prepared = f.configuration.rebuilds().complete(f.rebuilds().prepare(pending, f.node, TTL, AT));
            var held = f.configuration.rebuilds().completedFull(prepared.scope(), request.inputs(), request.dependencyHashes()).orElseThrow();
            if (changed.equals("input") || changed.equals("target")) {
                var source = (SourceResource) f.configuration.artifacts().get(changed).orElseThrow();
                f.configuration.artifacts().save(new SourceResource(source.id(), source.metadata(), source.connector(),
                        Map.of("uri", "mongodb://changed.invalid/changed"), source.mode(), source.tables(), source.srs(), source.experimental()));
            } else if (changed.equals("reusable_view")) {
                f.configuration.artifacts().save(new io.tapstate.core.model.ViewResource(changed, null, "alternate_id", null, null));
            } else {
                f.configuration.artifacts().save(new io.tapstate.core.model.ServeResource(changed, null,
                        List.of(new io.tapstate.core.model.SyncElement("changed_sink", "target", null, null, null)), null, null, null));
            }
            var currentSource = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            var pipeline = (io.tapstate.core.model.PipelineResource) f.configuration.artifacts().get("flow").orElseThrow();
            var inputs = PipelinePreparationInputs.of(prepared.scope(), pipeline, Map.of(currentSource.id(), currentSource),
                    request.inputs().selectedTables());
            var dependencies = new java.util.HashMap<String, String>();
            for (String id : request.dependencyHashes().keySet()) dependencies.put(id, CanonicalHash.of(f.configuration.artifacts().get(id).orElseThrow()));
            var before = f.mapping(); var cache = f.snapshot(); long version = f.version();
            assertCode(held::requireCurrent, IoError.PIPELINE_INTENT_FENCED);
            assertCode(() -> f.configuration.rebuilds().completedFull(prepared.scope(), inputs, dependencies), IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.mapping()).isEqualTo(before); assertThat(f.snapshot()).isEqualTo(cache); assertThat(f.version()).isEqualTo(version);
        });
    }

    @Test void aLegacyPendingFullRetainsItsOriginalShapeAcrossReopenCompletionAndLostReply() {
        withFixture(f -> {
            var request = modelFullRequest(f);
            f.configuration.rebuilds().begin(request);
            var legacy = new Document(f.mapping().get("stateRebuild", Document.class));
            legacy.put("formatVersion", 1); legacy.remove("inputClosureHash");
            SystemCollections.OPERATOR_GENERATIONS.on(f.config).updateOne(new Document("_id", "flow"),
                    new Document("$set", new Document("stateRebuild", legacy)));
            var settings = new MongoConnectionSettings(CONFIG.getReplicaSetUrl(f.config.getName()), null, Duration.ofSeconds(5));
            PipelinePreparation prepared;
            PipelineRebuildReceipt completedReceipt;
            try (var reopened = MongoConfigurationDomain.open(settings, f.scope.clusterId())) {
                var restored = reopened.rebuilds().pending("flow", request.inputs(), request.dependencyHashes()).orElseThrow();
                var receipt = f.rebuilds().prepare(restored, f.node, TTL, AT);
                completedReceipt = receipt;
                prepared = reopened.rebuilds().complete(receipt);
                assertThat(f.mapping().get("stateRebuild", Document.class)).containsEntry("formatVersion", 1).doesNotContainKey("inputClosureHash");
                assertThat(reopened.rebuilds().completedFull(prepared.scope(), request.inputs(), request.dependencyHashes())).isEmpty();
            }
            var before = f.mapping(); long version = f.version(); f.domain.close();
            assertThat(f.configuration.rebuilds().completed(request)).contains(prepared);
            assertThat(f.configuration.rebuilds().completed(request)).contains(prepared);
            assertThat(f.mapping()).isEqualTo(before); assertThat(f.version()).isEqualTo(version);
            var intent = f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(prepared.scope(), intent.intentRevision(),
                    new DesiredState("flow", PipelineState.STOPPED, request.inputs().pipelineHash(), true))).isTrue();
            var next = new PipelineRebuildRequest("new-explicit-full", f.configuration.intents().load("flow").orElseThrow(),
                    completedReceipt.claim(), completedReceipt.checkpointEpoch(),
                    request.inputs(), request.dependencyHashes());
            f.configuration.rebuilds().begin(next);
            assertThat(f.mapping().get("stateRebuild", Document.class)).containsEntry("formatVersion", 2).containsKey("inputClosureHash");
        });
    }

    @ParameterizedTest @ValueSource(strings = {"missing", "extra", "type", "hash", "version", "legacy-with-hash"})
    void aMalformedVersionTwoFullCannotBeDowngradedOrRepaired(String damage) {
        withFixture(f -> {
            var request = modelFullRequest(f);
            var pending = f.configuration.rebuilds().begin(request);
            var prepared = f.configuration.rebuilds().complete(f.rebuilds().prepare(pending, f.node, TTL, AT));
            var altered = new Document(f.mapping().get("stateRebuild", Document.class));
            switch (damage) {
                case "missing" -> altered.remove("inputClosureHash");
                case "extra" -> altered.put("unknown", true);
                case "type" -> altered.put("inputClosureHash", 7L);
                case "hash" -> altered.put("inputClosureHash", "f".repeat(64));
                case "version" -> altered.put("formatVersion", 3);
                case "legacy-with-hash" -> altered.put("formatVersion", 1);
                default -> throw new AssertionError(damage);
            }
            SystemCollections.OPERATOR_GENERATIONS.on(f.config).updateOne(new Document("_id", "flow"),
                    new Document("$set", new Document("stateRebuild", altered)));
            var before = f.mapping(); var cache = f.snapshot(); long version = f.version();
            var expected = damage.equals("hash") ? IoError.PIPELINE_INTENT_FENCED : IoError.DOCUMENT_UNREADABLE;
            assertCode(() -> f.configuration.rebuilds().completedFull(prepared.scope(), request.inputs(), request.dependencyHashes()), expected);
            assertThat(f.mapping()).isEqualTo(before); assertThat(f.snapshot()).isEqualTo(cache); assertThat(f.version()).isEqualTo(version);
        });
    }

    private static PipelineRebuildRequest modelFullRequest(Fixture f) {
        var source = new SourceResource("input", null, "mongodb", Map.of("uri", "mongodb://input.invalid/db"),
                io.tapstate.core.model.SourceMode.CDC, List.of(io.tapstate.core.model.TableRef.literal("orders")), null, null);
        var target = new SourceResource("target", null, "mongodb", Map.of("uri", "mongodb://target.invalid/db"), null, null, null, null);
        var view = new io.tapstate.core.model.ViewResource("reusable_view", null, "id", null, null);
        var serve = new io.tapstate.core.model.ServeResource("reusable_serve", null,
                List.of(new io.tapstate.core.model.SyncElement("sink", target.id(), null, null, null)), null, null, null);
        var pipeline = new io.tapstate.core.model.PipelineResource("flow", null,
                List.of(io.tapstate.core.model.SourceRef.spec(source.id(), true)), null,
                new io.tapstate.core.model.ViewBlock.Use("materialized", view.id(), io.tapstate.core.model.FromRef.literal("orders")),
                new io.tapstate.core.model.ServeBlock.Use(null, serve.id(), io.tapstate.core.model.FromRef.literal("materialized")), null, null);
        f.configuration.artifacts().saveAll(List.of(source, target, view, serve, pipeline));
        var old = f.configuration.intents().load("flow").orElseThrow();
        assertThat(f.configuration.intents().compareAndSet(f.scope, old.intentRevision(),
                new DesiredState("flow", PipelineState.STOPPED, CanonicalHash.of(pipeline), true))).isTrue();
        var current = f.configuration.intents().load("flow").orElseThrow();
        var successor = new PipelineIntentScope(f.scope.clusterId(), f.scope.bindingVersion(), f.scope.cacheIncarnation(), "flow", 2);
        var inputs = PipelinePreparationInputs.of(successor, pipeline, Map.of(source.id(), source),
                Map.of(source.id(), java.util.Set.of("orders")));
        var claim = WorkloadClaimFence.from(f.domain.workloadClaims(f.business).readPipeline(f.scope).orElseThrow().claim());
        return new PipelineRebuildRequest("model-full-original", current, claim, 0, inputs,
                Map.of(target.id(), CanonicalHash.of(target), view.id(), CanonicalHash.of(view), serve.id(), CanonicalHash.of(serve)));
    }

    @Test void aPurgeWithPinnedModelsCanThenDeleteItsSuccessorWithoutTouchingAnotherPipeline() {
        withFixture(f -> {
            var mappings = f.configuration.pipelineStates();
            assertThat(mappings.logWindow("flow")).contains(new PipelineStateMappings.LogWindow(1, 1));
            var originalClaim = f.advance("flow");
            var models = f.domain.pipelineDerivedSchemas(f.scope, originalClaim, ACTIVE);
            models.record("flow", "source.orders", Map.of("id", "bigint"), "statement", "sources", "derivation");
            models.pin("flow", "source.orders", 0);
            f.initial("other");
            var otherScope = new PipelineIntentScope(f.scope.clusterId(), 1, f.scope.cacheIncarnation(), "other", 1);
            f.domain.pipelineDerivedSchemas(otherScope, f.advance("other"), ACTIVE)
                    .record("other", "source.orders", Map.of("id", "bigint"), "statement", "sources", "derivation");
            var rows = SystemCollections.CACHE_DERIVED_SCHEMAS.on(f.cache);
            var other = rows.find(new Document("_id", "other.source.orders")).first();
            assertThat(other).isNotNull();
            var intent = f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(f.scope, intent.intentRevision(),
                    new DesiredState("flow", PipelineState.STOPPED, intent.desired().revision(), true))).isTrue();
            var pending = f.pending(0);
            assertThat(mappings.logWindow("flow")).contains(new PipelineStateMappings.LogWindow(1, 1));
            var receipt = f.rebuilds().prepare(pending, f.node, TTL, AT);
            var prepared = f.configuration.rebuilds().complete(receipt);
            assertThat(mappings.logWindow("flow")).contains(new PipelineStateMappings.LogWindow(1, 2));
            var pipeline = f.configuration.artifacts().get("flow").orElseThrow();
            var deletion = f.configuration.retirements().begin(new PipelineRetirementRequest("delete-after-purge", prepared.scope(),
                    CanonicalHash.of(pipeline), java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(receipt.claim(), receipt.checkpointEpoch()))));

            assertThat(mappings.logWindow("flow")).isEmpty();
            var retired = f.domain.pipelineRetirements(f.business, ACTIVE).retire(deletion, f.node);
            f.configuration.retirements().complete(retired);

            assertThat(f.configuration.artifacts().get("flow")).isEmpty();
            assertThat(mappings.logWindow("flow")).isEmpty();
            assertThat(rows.find(new Document("_id", "flow.source.orders")).first()).isNull();
            assertThat(rows.find(new Document("_id", "other.source.orders")).first()).isEqualTo(other);
            assertThat(f.configuration.artifacts().create(pipeline)).isEqualTo(ArtifactMutation.CREATED);
            assertThat(mappings.logWindow("flow")).contains(new PipelineStateMappings.LogWindow(3, 3));
            assertThat(mappings.logWindow("other")).contains(new PipelineStateMappings.LogWindow(1, 1));
        });
    }

    @Test void anUnreadableOriginalModelPreventsPurgeFromPublishingASuccessor() {
        withFixture(f -> {
            var models = f.domain.pipelineDerivedSchemas(f.scope, f.advance("flow"), ACTIVE);
            models.record("flow", "source.orders", Map.of("id", "bigint"), "statement", "sources", "derivation");
            SystemCollections.CACHE_DERIVED_SCHEMAS.on(f.cache).updateOne(new Document("_id", "flow.source.orders"),
                    new Document("$set", new Document("pin", 4L)));
            var pending = f.pending(0);
            var before = f.snapshot();
            var mapping = f.mapping();

            assertCode(() -> f.rebuilds().prepare(pending, f.node, TTL, AT), IoError.DOCUMENT_UNREADABLE);

            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(f.mapping()).isEqualTo(mapping);
        });
    }

    @Test void aLateOldModelCannotBeAcceptedByTheOriginalRebuildRetry() {
        withFixture(f -> {
            var models = f.domain.pipelineDerivedSchemas(f.scope, f.advance("flow"), ACTIVE);
            models.record("flow", "source.orders", Map.of("id", "bigint"), "statement", "sources", "derivation");
            var rows = SystemCollections.CACHE_DERIVED_SCHEMAS.on(f.cache);
            var previous = rows.find(new Document("_id", "flow.source.orders")).first();
            var pending = f.pending(0);
            f.rebuilds().prepare(pending, f.node, TTL, AT);
            assertThat(rows.find(new Document("_id", "flow.source.orders")).first()).isNull();
            rows.insertOne(previous);
            var before = f.snapshot();

            assertCode(() -> f.rebuilds().prepare(pending, f.node, TTL, AT), IoError.DOCUMENT_UNREADABLE);

            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void completedDeletionReusesTheSameIdWithoutResettingClaimOrCheckpointHistory() {
        withFixture(f -> {
            var running=f.advance("flow");var sourceScope=RequiredNoteOwner.forNode(1,new io.tapstate.core.model.PipelineNode("flow","source"),io.tapstate.core.model.PipelineNode.Purpose.CAPTURE,1);
            var token=f.configuration.requiredNotes().initialize(sourceScope);
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();
            var request=new PipelineRetirementRequest("delete-original",f.scope,CanonicalHash.of(pipeline),java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(running,0)));
            var pending=f.configuration.retirements().begin(request);assertThat(pending.privateScopesCount()).isOne();
            assertThat(f.configuration.artifacts().create(pipeline)).isEqualTo(ArtifactMutation.ALREADY_EXISTS);
            var receipt=f.domain.pipelineRetirements(f.business,ACTIVE).retire(pending,f.node);
            assertCode(() -> f.configuration.retirements().complete(receipt),IoError.NOTE_SCOPE_UNAVAILABLE);
            var notes=f.configuration.requiredNotes().retirements(f.scope,request.operationId());assertThat(notes).hasSize(1);
            assertThat(notes.getFirst().origin()).isEmpty();notes.getFirst().completeAfterVerifiedRelease();
            var result=f.configuration.retirements().complete(receipt);assertThat(result.cache()).isPresent();
            assertThat(f.configuration.artifacts().get("flow")).isEmpty();assertThat(f.configuration.pipelineStates().read("flow").orElseThrow().phase()).isEqualTo(PipelineStateMapping.Phase.RETIRED);
            long retiredGeneration=f.claim().getLong("claimGeneration"),retiredEpoch=f.state().getLong("epoch");
            assertThat(retiredGeneration).isEqualTo(running.claimGeneration()+1);assertThat(retiredEpoch).isOne();
            f.configuration.artifacts().create(pipeline);var scope=new PipelineIntentScope(f.scope.clusterId(),1,f.scope.cacheIncarnation(),"flow",2);
            var tombstone=f.configuration.intents().load("flow").orElseThrow();assertThat(tombstone.scope()).isEqualTo(scope);assertThat(tombstone.deleted()).isTrue();
            var authority=((FirstPipelineCreationResult.Issued)f.configuration.preparations().issueFirstCreate(scope,f.node)).creation();
            var reservation=f.domain.pipelinePreparations(f.business,ACTIVE).reserveFirst(authority,TTL);
            assertThat(reservation.claim().claimGeneration()).isEqualTo(retiredGeneration+1);assertThat(reservation.claim().executionGeneration()).isEqualTo(running.executionGeneration());
            var prepared=f.domain.pipelinePreparations(f.business,ACTIVE).seed(reservation,f.configuration.preparations(),AT);f.configuration.preparations().complete(prepared);
            assertThat(f.state().getLong("epoch")).isEqualTo(retiredEpoch+1);assertThat(f.state().get("scope")).isEqualTo(MongoPipelinePreparationFacts.scope(scope));
            assertThat(f.configuration.retirements().complete(receipt)).isEqualTo(result);assertThat(f.configuration.artifacts().get("flow")).contains(pipeline);
            assertCode(() -> f.configuration.requiredNotes().read(token,"late"),IoError.NOTE_SCOPE_UNAVAILABLE);
        });
    }

    @Test void clearingRebuildAfterDeleteAndRecreateSucceedsWithoutStaleRebuildMarker() {
        withFixture(f -> {
            // Generation 1 -> 2: first rebuild writes pipelineRebuild onto workload_claims.
            var firstRebuild = f.pending(0);
            var firstReceipt = f.rebuilds().prepare(firstRebuild, f.node, TTL, AT);
            f.configuration.rebuilds().complete(firstReceipt);
            assertThat(f.claim()).containsKey("pipelineRebuild");
            var gen2Scope = firstRebuild.request().targetScope();
            var gen2Acquired = f.domain.workloadClaims(f.business).acquirePipeline(gen2Scope, OWNER, 1, TTL).claim();
            var gen2Claim = f.domain.workloadClaims(f.business).advanceExecution(
                    gen2Acquired, 1, java.util.Set.of(OWNER.nodeId())).orElseThrow();

            // Delete (retire) generation 2.
            var pipeline = f.configuration.artifacts().get("flow").orElseThrow();
            var deleteReq = new PipelineRetirementRequest("delete-after-rebuild", gen2Scope, CanonicalHash.of(pipeline),
                    java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(
                            WorkloadClaimFence.from(gen2Claim), f.state().getLong("epoch"))));
            var pendingDelete = f.configuration.retirements().begin(deleteReq);
            var retiredReceipt = f.domain.pipelineRetirements(f.business, ACTIVE).retire(pendingDelete, f.node);
            f.configuration.retirements().complete(retiredReceipt);

            // Recreate with the same pipeline ID (generation 3).
            f.configuration.artifacts().create(pipeline);
            var gen3Scope = new PipelineIntentScope(f.scope.clusterId(), 1, f.scope.cacheIncarnation(), "flow", 3);
            var authority = ((FirstPipelineCreationResult.Issued)
                    f.configuration.preparations().issueFirstCreate(gen3Scope, f.node)).creation();
            var reservation = f.domain.pipelinePreparations(f.business, ACTIVE).reserveFirst(authority, TTL);
            var prepared = f.domain.pipelinePreparations(f.business, ACTIVE).seed(reservation, f.configuration.preparations(), AT);
            f.configuration.preparations().complete(prepared);

            // Start and then perform a clearing stop rebuild (generation 3 -> 4).
            var tombstone = f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(gen3Scope, tombstone.intentRevision(),
                    new DesiredState("flow", PipelineState.STOPPED, CanonicalHash.of(pipeline), true))).isTrue();
            var secondRebuild = f.pending(f.state().getLong("epoch"));
            assertThat(f.claim()).doesNotContainKey("pipelineRebuild");
            var secondReceipt = f.rebuilds().prepare(secondRebuild, f.node, TTL, AT);
            var completed = f.configuration.rebuilds().complete(secondReceipt);
            assertThat(completed.scope().stateGeneration()).isEqualTo(4);
            assertThat(f.claim().get("pipelineRebuild", Document.class).getString("preparationId"))
                    .isEqualTo(secondRebuild.preparationId());
        });
    }

    @Test void clearingRebuildRecoversLegacyPreRetirementRebuildMarkerAndRejectsCorruption() {
        withFixture(f -> {
            // Generation 1 -> 2: capture the valid gen-2 pipelineRebuild marker.
            var firstRebuild = f.pending(0);
            var firstReceipt = f.rebuilds().prepare(firstRebuild, f.node, TTL, AT);
            f.configuration.rebuilds().complete(firstReceipt);
            Document legacyMarker = f.claim().get("pipelineRebuild", Document.class);
            var gen2Scope = firstRebuild.request().targetScope();
            var gen2Acquired = f.domain.workloadClaims(f.business).acquirePipeline(gen2Scope, OWNER, 1, TTL).claim();
            var gen2Claim = f.domain.workloadClaims(f.business).advanceExecution(
                    gen2Acquired, 1, java.util.Set.of(OWNER.nodeId())).orElseThrow();

            // Delete gen 2 and recreate as gen 3.
            var pipeline = f.configuration.artifacts().get("flow").orElseThrow();
            var deleteReq = new PipelineRetirementRequest("delete-legacy", gen2Scope, CanonicalHash.of(pipeline),
                    java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(
                            WorkloadClaimFence.from(gen2Claim), f.state().getLong("epoch"))));
            var pendingDelete = f.configuration.retirements().begin(deleteReq);
            var retiredReceipt = f.domain.pipelineRetirements(f.business, ACTIVE).retire(pendingDelete, f.node);
            f.configuration.retirements().complete(retiredReceipt);

            f.configuration.artifacts().create(pipeline);
            var gen3Scope = new PipelineIntentScope(f.scope.clusterId(), 1, f.scope.cacheIncarnation(), "flow", 3);
            var authority = ((FirstPipelineCreationResult.Issued)
                    f.configuration.preparations().issueFirstCreate(gen3Scope, f.node)).creation();
            var reservation = f.domain.pipelinePreparations(f.business, ACTIVE).reserveFirst(authority, TTL);
            var prepared = f.domain.pipelinePreparations(f.business, ACTIVE).seed(reservation, f.configuration.preparations(), AT);
            f.configuration.preparations().complete(prepared);

            var tombstone = f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(gen3Scope, tombstone.intentRevision(),
                    new DesiredState("flow", PipelineState.STOPPED, CanonicalHash.of(pipeline), true))).isTrue();
            var secondRebuild = f.pending(f.state().getLong("epoch"));

            // Corrupted pre-retirement markers must still be rejected with DOCUMENT_UNREADABLE.
            Document badPrep = new Document(legacyMarker).append("preparationId", java.util.UUID.randomUUID().toString());
            f.claims().updateOne(new Document("_id.resourceId", "flow"), new Document("$set", new Document("pipelineRebuild", badPrep)));
            assertCode(() -> f.rebuilds().prepare(secondRebuild, f.node, TTL, AT), IoError.DOCUMENT_UNREADABLE);

            Document badExtra = new Document(legacyMarker).append("unexpected", true);
            f.claims().updateOne(new Document("_id.resourceId", "flow"), new Document("$set", new Document("pipelineRebuild", badExtra)));
            assertCode(() -> f.rebuilds().prepare(secondRebuild, f.node, TTL, AT), IoError.DOCUMENT_UNREADABLE);

            // Re-inject the exact genuine pre-retirement legacy marker written before deletion.
            f.claims().updateOne(new Document("_id.resourceId", "flow"), new Document("$set", new Document("pipelineRebuild", legacyMarker)));
            var secondReceipt = f.rebuilds().prepare(secondRebuild, f.node, TTL, AT);
            var completed = f.configuration.rebuilds().complete(secondReceipt);
            assertThat(completed.scope().stateGeneration()).isEqualTo(4);
            assertThat(f.claim().get("pipelineRebuild", Document.class).getString("preparationId"))
                    .isEqualTo(secondRebuild.preparationId());
        });
    }

    @Test void clearingRebuildIgnoresAnEarlierGenerationMarkerOnANeverDeletedPipeline() {
        withFixture(f -> {
            var third = neverDeletedGenerationWithEarlierMarker(f, true, (marker, update) -> { });
            assertThat(third.request().intent().desired().purgeState()).isTrue();
            assertThat(f.claim()).doesNotContainKey("pipelineRetirement");
            assertThat(f.mapping()).containsEntry("phase", "REBUILDING")
                    .containsEntry("operationId", third.request().operationId())
                    .containsEntry("stateGeneration", 3L);
            assertThat(f.mapping().get("stateRebuild", Document.class)).containsEntry("formatVersion", 2);
            assertThat(f.rebuilds().originalDirectSources(third, f.node)).isEmpty();

            var completed = f.configuration.rebuilds().complete(f.rebuilds().prepare(third, f.node, TTL, AT));
            assertThat(completed.scope().stateGeneration()).isEqualTo(4);
            var replaced = f.claim().get("pipelineRebuild", Document.class);
            assertThat(replaced.getString("preparationId")).isEqualTo(third.preparationId());
            assertThat(MongoPipelinePreparationFacts.scope(replaced.get("targetScope", Document.class)).stateGeneration()).isEqualTo(4);
        });
    }

    @Test void nonClearingRebuildRejectsAnEarlierGenerationMarkerWithoutRetirement() {
        withFixture(f -> {
            var third = neverDeletedGenerationWithEarlierMarker(f, false, (marker, update) -> { });
            assertThat(third.request().intent().desired().purgeState()).isFalse();
            assertThat(f.claim()).doesNotContainKey("pipelineRetirement");
            assertThat(f.mapping().get("stateRebuild", Document.class)).containsEntry("formatVersion", 1);
            var before = f.snapshot();
            assertThatThrownBy(() -> f.rebuilds().originalDirectSources(third, f.node))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsEntry("id", "flow").containsEntry("field", "pipeline-rebuild");
                    });
            assertThatThrownBy(() -> f.rebuilds().prepare(third, f.node, TTL, AT))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsEntry("id", "flow").containsEntry("field", "pipeline-rebuild");
                    });
            assertThat(f.snapshot()).isEqualTo(before);
            f.configuration.rebuilds().requirePending(third);
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"checkpointEpoch", "runtimeWriteFence", "claimGeneration", "pipelineRetirement"})
    void clearingRebuildRejectsAnEarlierGenerationMarkerThatDoesNotPrecedeTheLiveRow(String damage) {
        withFixture(f -> {
            var third = neverDeletedGenerationWithEarlierMarker(f, true, (marker, update) -> {
                switch (damage) {
                    case "checkpointEpoch" -> marker.put("checkpointEpoch", f.state().getLong("epoch"));
                    case "runtimeWriteFence" -> marker.put("runtimeWriteFence", f.state().getLong("runtimeWriteFence"));
                    case "claimGeneration" -> marker.put("claim", new Document(marker.get("claim", Document.class))
                            .append("claimGeneration", f.claim().getLong("claimGeneration")));
                    default -> update.append("pipelineRetirement", null);
                }
            });
            assertThat(third.request().intent().desired().purgeState()).isTrue();
            var before = f.snapshot();
            assertCode(() -> f.rebuilds().prepare(third, f.node, TTL, AT), IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(before);
            f.configuration.rebuilds().requirePending(third);
        });
    }

    private static void requestClearingStop(Fixture f) {
        var current = f.configuration.intents().load("flow").orElseThrow();
        var clearing = new DesiredState("flow", PipelineState.STOPPED, current.desired().revision(), true);
        assertThat(f.configuration.intents().compareAndSet(current.scope(), current.intentRevision(), clearing)).isTrue();
    }

    /**
     * Completes two clearing replacements (1 -> 2 -> 3) without deleting the pipeline, registers a third
     * with the requested clearing intent, and restores the marker left by the first replacement onto the
     * generation 3 claim row.
     */
    private static PipelineRebuildPreparation neverDeletedGenerationWithEarlierMarker(Fixture f, boolean thirdClearing,
            java.util.function.BiConsumer<Document, Document> damage) {
        requestClearingStop(f);
        var first = f.pending(0);
        assertThat(first.request().intent().desired().purgeState()).isTrue();
        f.configuration.rebuilds().complete(f.rebuilds().prepare(first, f.node, TTL, AT));
        var earlier = new Document(f.claim().get("pipelineRebuild", Document.class));
        requestClearingStop(f);
        var second = f.pending(f.state().getLong("epoch"));
        assertThat(second.request().intent().desired().purgeState()).isTrue();
        f.configuration.rebuilds().complete(f.rebuilds().prepare(second, f.node, TTL, AT));
        if (thirdClearing) {
            requestClearingStop(f);
        }
        var third = f.pending(f.state().getLong("epoch"));
        assertThat(third.request().intent().desired().purgeState()).isEqualTo(thirdClearing);
        var update = new Document();
        damage.accept(earlier, update);
        f.claims().updateOne(new Document("_id.resourceId", "flow"), new Document("$set", update.append("pipelineRebuild", earlier)));
        return third;
    }
    @Test void currentConnectorVersionsReuseOneFullBindingAuditInTheirReadSnapshot() {
        withFixture(f -> {
            var intents = f.configuration.intents();
            var bindings = intents.connectorBindings();
            var original = intents.load("flow").orElseThrow();
            var active = bindings.seed(original, List.of());
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                assertThat(bindings.loadCurrent("flow")).contains(active);
                var receipt = diagnostics.snapshot();
                assertThat(receipt).containsEntry("complete", true);
                assertThat(((Number) ((Map<?, ?>) receipt.get("mongo")).get("started")).intValue())
                        .as("one bounded intent, mapping and full-authority read plus the collection-local collision check")
                        .isEqualTo(2);
            }
            var globals = SystemCollections.PDK_NOTE_SCOPES.on(f.config);
            var globalId = new Document("_id", new Document("bindingVersion", f.scope.bindingVersion())
                    .append("namespace", "pdk.global-state"));
            var global = globals.find(globalId).first();
            globals.updateOne(globalId, new Document("$set", new Document("ownerKind", "PIPELINE")));
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                assertThat(bindings.loadCurrent("missing-pipeline")).isEmpty();
                assertThat(((Number) ((Map<?, ?>) diagnostics.snapshot().get("mongo")).get("started")).intValue())
                        .as("an absent intent does not perform a binding audit").isOne();
            }
            assertCode(() -> bindings.loadCurrent("flow"), IoError.DOCUMENT_UNREADABLE);
            var table = SystemCollections.PIPELINE_INTENTS.on(f.config);
            var key = new Document("_id", "flow");
            var saved = table.find(key).first();
            table.updateOne(key, new Document("$set", new Document("formatVersion", 2)));
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                assertCode(() -> bindings.loadCurrent("flow"), IoError.DOCUMENT_UNREADABLE);
                assertThat(((Number) ((Map<?, ?>) diagnostics.snapshot().get("mongo")).get("started")).intValue())
                        .as("malformed intent validation precedes the full binding audit").isOne();
            }
            table.replaceOne(key, saved);
            globals.replaceOne(globalId, global);
            assertThat(bindings.loadCurrent("flow")).contains(active);
        });
    }

    @Test void currentConnectorVersionsKeepOneSnapshotWhenTheMappingChangesDuringTheRead() {
        withFixture(f -> {
            var intents = f.configuration.intents();
            var active = intents.connectorBindings().seed(intents.load("flow").orElseThrow(), List.of());
            var saved = f.mapping();
            var changed = new java.util.concurrent.atomic.AtomicBoolean();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event) {
                    if (event.getCommandName().equals("aggregate") && changed.compareAndSet(false, true)) {
                        SystemCollections.OPERATOR_GENERATIONS.on(f.config).updateOne(new Document("_id", "flow"),
                                new Document("$set", new Document("stateGeneration", f.scope.stateGeneration() + 1))
                                        .append("$unset", new Document("connectorBindings", "")));
                    }
                }
            };
            try (var observed = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(CONFIG.getReplicaSetUrl()))
                    .addCommandListener(listener).build())) {
                var db = observed.getDatabase(f.config.getName());
                db.runCommand(new Document("ping", 1));
                var bindings = connectorIntentStore(observed, db).connectorBindings();
                assertThat(bindings.loadCurrent("flow")).contains(active);
                assertThat(changed).isTrue();
                assertCode(() -> bindings.loadCurrent("flow"), IoError.PIPELINE_INTENT_FENCED);
            } finally {
                SystemCollections.OPERATOR_GENERATIONS.on(f.config).replaceOne(new Document("_id", "flow"), saved);
            }
        });
    }

    @Test void currentConnectorVersionsRetainCollatedAliasesAndDamagedForeignMappings() {
        withFixture(f -> {
            var intents = f.configuration.intents();
            var bindings = intents.connectorBindings();
            var active = bindings.seed(intents.load("flow").orElseThrow(), List.of());
            var table = SystemCollections.PIPELINE_INTENTS.on(f.config);
            var saved = table.find(new Document("_id", "flow")).first();
            table.drop();
            var collation = com.mongodb.client.model.Collation.builder().locale("en")
                    .collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build();
            f.config.createCollection(SystemCollections.PIPELINE_INTENTS.collectionName(),
                    new com.mongodb.client.model.CreateCollectionOptions().collation(collation));
            table.insertOne(saved);
            assertThat(bindings.loadCurrent("flow")).contains(active);
            assertThat(bindings.loadCurrent("FLOW")).contains(active);
            table.drop();
            f.config.createCollection(SystemCollections.PIPELINE_INTENTS.collectionName());
            table.insertOne(saved);
            var mappings = SystemCollections.OPERATOR_GENERATIONS.on(f.config);
            var mapping = f.mapping();
            mappings.drop();
            f.config.createCollection(SystemCollections.OPERATOR_GENERATIONS.collectionName(),
                    new com.mongodb.client.model.CreateCollectionOptions().collation(collation));
            mappings.insertOne(new Document(mapping).append("_id", "FLOW"));
            assertCode(() -> bindings.loadCurrent("flow"), IoError.DOCUMENT_UNREADABLE);
        });
    }

    @Test void currentConnectorVersionsRetainLargeIntentAndLegacyWireFallbacks() {
        withFixture(f -> {
            var intents = f.configuration.intents();
            var active = intents.connectorBindings().seed(intents.load("flow").orElseThrow(), List.of());
            var table = SystemCollections.PIPELINE_INTENTS.on(f.config);
            var saved = table.find(new Document("_id", "flow")).first();
            table.updateOne(new Document("_id", "flow"), new Document("$set", new Document("revision", "r".repeat(70 * 1024))));
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                assertThat(intents.connectorBindings().loadCurrent("flow")).contains(active);
                assertThat(((Number) ((Map<?, ?>) diagnostics.snapshot().get("mongo")).get("started")).intValue())
                        .as("an oversized intent keeps the original reads after the bounded attempt").isEqualTo(5);
            }
            table.replaceOne(new Document("_id", "flow"), saved);
            try (var observed = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(CONFIG.getReplicaSetUrl()))
                    .addCommandListener(MongoCommandObservation.LISTENER).build())) {
                var db = observed.getDatabase(f.config.getName());
                db.runCommand(new Document("ping", 1));
                MongoClient legacy = (MongoClient) java.lang.reflect.Proxy.newProxyInstance(MongoClient.class.getClassLoader(),
                        new Class<?>[]{MongoClient.class}, (proxy, method, arguments) -> {
                            if (method.getName().equals("getClusterDescription"))
                                return new com.mongodb.connection.ClusterDescription(com.mongodb.connection.ClusterConnectionMode.SINGLE,
                                        com.mongodb.connection.ClusterType.UNKNOWN, List.of());
                            return invokeActual(method, observed, arguments);
                        });
                var bindings = connectorIntentStore(legacy, db).connectorBindings();
                try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                    assertThat(bindings.loadCurrent("flow")).contains(active);
                    var groups = (List<?>) diagnostics.snapshot().get("mongo_groups");
                    assertThat(groups.stream().map(Map.class::cast).filter(group -> "commitTransaction".equals(group.get("command")))
                            .mapToLong(group -> ((Number) group.get("started")).longValue()).sum()).isOne();
                    assertThat(groups.stream().map(Map.class::cast).filter(group -> "aggregate".equals(group.get("command")))
                            .mapToLong(group -> ((Number) group.get("started")).longValue()).sum()).isZero();
                }
            }
        });
    }

    private static MongoPipelineIntentStore connectorIntentStore(MongoClient client, MongoDatabase database) {
        var material = SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material");
        var cipher = SourceConfigCipherProvider.fixed(new SourceConfigCipher(java.util.Base64.getUrlDecoder().decode(material)));
        return new MongoPipelineIntentStore(client, database, "cluster-a", new MongoStorageBindingStore(client, database, cipher));
    }

    @Test void connectorVersionsRemainReadableDuringRetirement() {
        withFixture(f -> {
            var pipeline = f.configuration.artifacts().get("flow").orElseThrow();
            var intents = f.configuration.intents();
            var desired = new io.tapstate.core.lifecycle.DesiredState("flow",
                    io.tapstate.core.lifecycle.PipelineState.STOPPED, CanonicalHash.of(pipeline), false);
            long revision = intents.load("flow").orElseThrow().intentRevision();
            assertThat(intents.compareAndSet(f.scope, revision, desired)).isTrue();
            var request = new PipelineRetirementRequest("delete-while-observing", f.scope,
                    CanonicalHash.of(pipeline), java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(f.advance("flow"), 0)));
            var pending = f.configuration.retirements().begin(request);

            var bindings = intents.connectorBindings();
            assertThat(bindings.loadCurrent("flow")).isEmpty();
            var mappings = SystemCollections.OPERATOR_GENERATIONS.on(f.config);
            var key = new Document("_id", "flow");
            var retiring = f.mapping();
            mappings.updateOne(key, new Document("$set", new Document("operationId", "different-retirement")));
            assertCode(() -> bindings.loadCurrent("flow"), IoError.PIPELINE_INTENT_FENCED);
            mappings.replaceOne(key, retiring);
            mappings.updateOne(key, new Document("$set", new Document("connectorBindings", "damaged")));
            assertCode(() -> bindings.loadCurrent("flow"), IoError.DOCUMENT_UNREADABLE);
            mappings.updateOne(key, new Document("$unset", new Document("connectorBindings", "")));
            assertCode(() -> intents.compareAndSet(f.scope, revision + 1, desired), IoError.PIPELINE_INTENT_FENCED);

            f.configuration.retirements().complete(f.domain.pipelineRetirements(f.business, ACTIVE).retire(pending, f.node));
            assertThat(bindings.loadCurrent("flow")).isEmpty();
        });
    }

    @Test void connectorVersionsRemainReadableDuringRebuildAndRejectDamagedWitnesses() {
        withFixture(f -> {
            var intents = f.configuration.intents();
            var bindings = intents.connectorBindings();
            assertThat(bindings.loadCurrent("missing-pipeline")).isEmpty();
            var original = intents.load("flow").orElseThrow();
            var active = bindings.seed(original, List.of());
            assertThat(bindings.loadCurrent("flow")).contains(active);
            assertThat(bindings.loadAll()).containsEntry("flow", active);

            var pending = f.pending(0);
            var request = pending.request();
            assertThat(bindings.loadCurrent("flow")).isEmpty();
            assertThat(f.configuration.rebuilds().pending("flow", request.inputs(), request.dependencyHashes()))
                    .hasValueSatisfying(value -> assertThat(value.preparationId()).isEqualTo(pending.preparationId()));

            var table = SystemCollections.OPERATOR_GENERATIONS.on(f.config);
            var key = new Document("_id", "flow");
            var rebuilding = f.mapping();
            var annex = rebuilding.get("stateRebuild", Document.class);
            var claim = annex.get("originalClaim", Document.class);
            var badScope = MongoPipelinePreparationFacts.scope(request.targetScope());
            var badTarget = MongoPipelinePreparationFacts.scope(request.originalScope());
            var changes = Map.<String, Object>ofEntries(
                    Map.entry("operationId", "different-rebuild"),
                    Map.entry("intentRevision", original.intentRevision() + 1),
                    Map.entry("originalScope", badScope),
                    Map.entry("targetScope", badTarget),
                    Map.entry("confirmationHash", "invalid"),
                    Map.entry("originalStateEpoch", -1L),
                    Map.entry("preparationId", "invalid"),
                    Map.entry("previousPreparationId", UUID.randomUUID().toString()),
                    Map.entry("formatVersion", 3),
                    Map.entry("inputClosureHash", "invalid"),
                    Map.entry("originalClaim", new Document(claim).append("clusterId", "other-cluster")));
            for (var change : changes.entrySet()) {
                var damaged = new Document(annex).append(change.getKey(), change.getValue());
                table.updateOne(key, new Document("$set", new Document("stateRebuild", damaged)));
                assertThatThrownBy(() -> bindings.loadCurrent("flow"))
                        .as("invalid rebuild witness field %s", change.getKey())
                        .isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            }
            for (String field : List.of("claimGeneration", "executionGeneration", "topologyRevision")) {
                var damagedClaim = new Document(claim).append(field, "invalid");
                var damaged = new Document(annex).append("originalClaim", damagedClaim);
                table.updateOne(key, new Document("$set", new Document("stateRebuild", damaged)));
                assertCode(() -> bindings.loadCurrent("flow"), IoError.DOCUMENT_UNREADABLE);
            }
            table.updateOne(key, new Document("$unset", new Document("stateRebuild", "")));
            assertCode(() -> bindings.loadCurrent("flow"), IoError.DOCUMENT_UNREADABLE);
            table.replaceOne(key, rebuilding);
            table.updateOne(key, new Document("$set", new Document("stateGeneration", f.scope.stateGeneration() + 1))
                    .append("$unset", new Document("connectorBindings", "")));
            assertCode(() -> bindings.loadCurrent("flow"), IoError.PIPELINE_INTENT_FENCED);
            table.replaceOne(key, rebuilding);
            table.updateOne(key, new Document("$set", new Document("phase", "RETIRED")));
            assertCode(() -> bindings.loadCurrent("flow"), IoError.PIPELINE_INTENT_FENCED);
            table.replaceOne(key, rebuilding);
            assertThat(bindings.loadCurrent("flow")).isEmpty();
        });
    }

    @Test void deletionWaitsForRecoveryOfACompletedStopWithARetainedPermit() {
        withFixture(f -> {
            var id = f.scope.pipelineId();
            var pipeline = f.configuration.artifacts().get(id).orElseThrow();
            var hash = CanonicalHash.of(pipeline);
            var claim = f.advance(id);
            var states = f.domain.pipelineStates(f.scope, claim, ACTIVE);
            var stops = (StateStore.StopReservations) states;
            assertThat(states.compareAndSwap(id, 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);

            var intents = f.configuration.intents();
            var running = intents.loadForActuation(id).orElseThrow();
            assertThat(intents.compareAndSet(f.scope, running.intentRevision(),
                    new DesiredState(id, PipelineState.STOPPED, hash, false))).isTrue();
            var stopping = intents.loadForActuation(id).orElseThrow();
            var beforeStop = stops.readStop(id);
            var permit = new StopReservation.StopPermit(stopping.intentRevision(), beforeStop.checkpoint().epoch() + 1, UUID.randomUUID());
            var reservation = new StopReservation(permit, new StopReservation.Subject(123L, f.scope, claim), null, false);
            assertThat(stops.reserveStop(id, beforeStop, reservation)).isInstanceOf(CasOutcome.Applied.class);
            assertThat(intents.acquireStopCompletion(stopping, permit)).isTrue();
            var settled = stops.completeStop(id, permit, AT);
            assertThat(settled).isInstanceOf(CasOutcome.Applied.class);
            var committed = stops.readStop(id);
            assertThat(committed.checkpoint().stateJson()).isEqualTo("STOPPED");
            assertThat(committed.reservation().completed()).isTrue();

            var request = new PipelineRetirementRequest("delete-after-stop-recovery", f.scope, hash,
                    java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(claim, committed.checkpoint().epoch())));
            var retirements = f.configuration.retirements();
            assertCode(() -> retirements.begin(request), IoError.PIPELINE_INTENT_FENCED);
            assertCode(() -> retirements.begin(request, stopping), IoError.PIPELINE_INTENT_FENCED);
            assertThat(retirements.pending(f.scope, request.operationId())).isEmpty();
            assertThat(stops.readStop(id)).isEqualTo(committed);

            var recovered = intents.loadForActuation(id).orElseThrow();
            assertThat(recovered).isEqualTo(stopping);
            assertThat(intents.stopCompletionPermit(recovered)).contains(permit);
            assertThat(stops.completeStop(id, permit, AT.plusSeconds(1))).isEqualTo(settled);
            intents.releaseStopCompletion(recovered, permit);
            assertThat(stops.retireStop(id, committed.reservation())).isTrue();

            var pending = retirements.begin(request);
            var receipt = f.domain.pipelineRetirements(f.business, ACTIVE).retire(pending, f.node);
            assertThat(retirements.complete(receipt).cache()).isPresent();
            assertThat(f.configuration.artifacts().get(id)).isEmpty();
            assertThat(f.configuration.pipelineStates().read(id).orElseThrow().phase()).isEqualTo(PipelineStateMapping.Phase.RETIRED);
        });
    }

    @Test void deletionClearsOnlyTheRetiringGenerationOfConfigurationDeadLetters() {
        withFixture(f -> {
            var deadLetters = SystemCollections.CONFIG_NEST_DEAD_LETTERS.on(f.config);
            var original = deadLetterKey(f.scope, "nest-a", "");
            var siblingPath = deadLetterKey(f.scope, "nest-b", "child");
            var nextScope = new PipelineIntentScope(f.scope.clusterId(), f.scope.bindingVersion(),
                    f.scope.cacheIncarnation(), "flow", f.scope.stateGeneration() + 1);
            var otherGeneration = deadLetterKey(nextScope, "nest-a", "");
            var otherPipeline = new Document(original).append("pipelineId", "other");
            var otherBinding = new Document(original).append("bindingVersion", f.scope.bindingVersion() + 1);
            var otherCluster = new Document(original).append("clusterId", "other-cluster");
            var retained = List.of(otherGeneration, otherPipeline, otherBinding, otherCluster);
            var all = new ArrayList<>(retained);
            all.addAll(List.of(original, siblingPath));
            deadLetters.insertMany(all.stream().map(id -> new Document("_id", id)).toList());

            var pipeline = f.configuration.artifacts().get("flow").orElseThrow();
            var request = new PipelineRetirementRequest("delete-original-dead-letters", f.scope,
                    CanonicalHash.of(pipeline), java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(f.advance("flow"), 0)));
            var pending = f.configuration.retirements().begin(request);
            var receipt = f.domain.pipelineRetirements(f.business, ACTIVE).retire(pending, f.node);
            assertThat(deadLetters.countDocuments()).isEqualTo(all.size());
            var completed = f.configuration.retirements().complete(receipt);
            assertThat(deadLetters.find().map(row -> row.get("_id", Document.class)).into(new ArrayList<>()))
                    .containsExactlyInAnyOrderElementsOf(retained);

            assertThat(f.configuration.artifacts().create(pipeline)).isEqualTo(ArtifactMutation.CREATED);
            assertThat(f.configuration.pipelineStates().read("flow").orElseThrow().stateGeneration())
                    .isEqualTo(nextScope.stateGeneration());
            assertThat(f.configuration.retirements().complete(receipt)).isEqualTo(completed);
            assertThat(deadLetters.find().map(row -> row.get("_id", Document.class)).into(new ArrayList<>()))
                    .containsExactlyInAnyOrderElementsOf(retained);
        });
    }

    private static Document deadLetterKey(PipelineIntentScope scope, String step, String path) {
        return new Document("clusterId", scope.clusterId()).append("bindingVersion", scope.bindingVersion())
                .append("pipelineId", scope.pipelineId()).append("stepId", step).append("pathId", path)
                .append("stateGeneration", scope.stateGeneration()).append("namespace", step + ":" + path)
                .append("element", "child");
    }

    @Test void aNeverPreparedDefinitionHasAnExplicitEmptyHistoryRetirement() {
        withFixture(f -> {
            var pipeline=new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: unused\nsource: []\n");f.configuration.artifacts().create(pipeline);
            var scope=new PipelineIntentScope(f.business.clusterId(),1,f.business.cacheIncarnation(),"unused",1);
            var request=new PipelineRetirementRequest("delete-unused",scope,CanonicalHash.of(pipeline),java.util.Optional.empty());
            var pending=f.configuration.retirements().begin(request);var receipt=f.domain.pipelineRetirements(f.business,ACTIVE).retire(pending,f.node);
            assertThat(receipt.retiredState()).isEmpty();f.configuration.retirements().complete(receipt);
            f.configuration.artifacts().create(pipeline);var next=new PipelineIntentScope(f.business.clusterId(),1,f.business.cacheIncarnation(),"unused",2);
            var authority=((FirstPipelineCreationResult.Issued)f.configuration.preparations().issueFirstCreate(next,f.node)).creation();
            var reserved=f.domain.pipelinePreparations(f.business,ACTIVE).reserveFirst(authority,TTL);
            f.configuration.preparations().complete(f.domain.pipelinePreparations(f.business,ACTIVE).seed(reserved,f.configuration.preparations(),AT));
            assertThat(reserved.claim().claimGeneration()).isOne();assertThat(reserved.claim().executionGeneration()).isZero();
        });
    }

    @Test void aCompletedRetirementCannotDropItsKnownCacheResultBeforeRecreation() {
        withFixture(f -> {
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();
            var request=new PipelineRetirementRequest("delete-damaged-result",f.scope,CanonicalHash.of(pipeline),java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(f.advance("flow"),0)));
            var pending=f.configuration.retirements().begin(request);f.configuration.retirements().complete(f.domain.pipelineRetirements(f.business,ACTIVE).retire(pending,f.node));
            SystemCollections.OPERATOR_GENERATIONS.on(f.config).updateOne(new Document("_id","flow"),new Document("$set",new Document("retirement.cacheResult",null)));
            var before=f.mapping();long version=f.version();
            assertCode(() -> f.configuration.artifacts().create(pipeline),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.mapping()).isEqualTo(before);assertThat(f.version()).isEqualTo(version);assertThat(f.configuration.artifacts().get("flow")).isEmpty();
        });
    }

    @Test void anUnpreparedDeletionPreservesUnexpectedCacheHistoryAndRefusesCompletion() {
        withFixture(f -> {
            var pipeline=new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: unused\nsource: []\n");
            f.configuration.artifacts().create(pipeline);
            var scope=new PipelineIntentScope(f.business.clusterId(),1,f.business.cacheIncarnation(),"unused",1);
            var request=new PipelineRetirementRequest("delete-unknown-history",scope,CanonicalHash.of(pipeline),java.util.Optional.empty());
            var pending=f.configuration.retirements().begin(request);
            f.states().insertOne(new Document("_id","unused").append("retainedEvidence","unknown-history"));
            var before=f.snapshot();

            assertCode(() -> f.domain.pipelineRetirements(f.business,ACTIVE).retire(pending,f.node),IoError.PIPELINE_STATE_REBUILD_REQUIRED);

            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(f.configuration.artifacts().get("unused")).contains(pipeline);
            assertThat(f.configuration.retirements().completed("unused",request.operationId())).isEmpty();
            assertThat(f.configuration.pipelineStates().read("unused").orElseThrow().phase()).isEqualTo(PipelineStateMapping.Phase.RETIRING);
        });
    }

    @Test void disabledValidationAllowsLongIdUnpreparedRetirementAndDraftTombstoneSkipsKeyWriteFence() {
        withFixture(f -> {
            String longId = "p".repeat(513);
            var pipeline = new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: " + longId + "\nsource: []\n");
            f.configuration.artifacts().create(pipeline);
            var scope = new PipelineIntentScope(f.business.clusterId(), 1, f.business.cacheIncarnation(), longId, 1);
            var request = new PipelineRetirementRequest("delete-long-unprepared", scope,
                    CanonicalHash.of(pipeline), java.util.Optional.empty());
            var pending = f.configuration.retirements().begin(request);
            assertThat(f.configuration.retireValidation(pending, null, null, ACTIVE)).isTrue();
            var receipt = f.domain.pipelineRetirements(f.business, ACTIVE).retire(pending, f.node);
            assertThat(receipt.retiredState()).isEmpty();
            f.configuration.retirements().complete(receipt);
            assertThat(f.configuration.artifacts().get(longId)).isEmpty();

            var now = java.time.Instant.parse("2026-04-01T00:00:00Z");
            var draft = new PipelineDraft("draft_tombstone", 1, 1, PipelineDraft.Mode.DAG, "draft_tombstone", "",
                    new PipelineDraft.Graph(List.of(), List.of(), new PipelineDraft.Viewport(0, 0, 1)),
                    null, null, null, null, now, now, "author");
            assertThat(f.configuration.drafts().create(draft)).isEqualTo(PipelineDraftMutation.CREATED);
            long fenceBefore = SystemCollections.CLUSTER_KEYS.on(f.config).find().first().getLong("sourceWriteFence");
            assertThat(f.configuration.drafts().delete("draft_tombstone", 1)).isEqualTo(PipelineDraftMutation.DELETED);
            assertThat(SystemCollections.CLUSTER_KEYS.on(f.config).find().first().getLong("sourceWriteFence"))
                    .isEqualTo(fenceBefore);
        });
    }

    @Test void retirementResumesAcrossIndependentClientsWithoutReissuingOrAdvancingItsResult() {
        withFixture(f -> {
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();
            var request=new PipelineRetirementRequest("delete-reopen",f.scope,CanonicalHash.of(pipeline),java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(f.advance("flow"),0)));
            var pending=f.configuration.retirements().begin(request);
            var receipt=f.domain.pipelineRetirements(f.business,ACTIVE).retire(pending,f.node);var beforeClaim=f.claim();var beforeState=f.state();
            try(var reopened=MongoConfigurationDomain.open(new MongoConnectionSettings(CONFIG.getReplicaSetUrl(f.config.getName()),null,Duration.ofSeconds(5)),"cluster-a");
                var other=MongoCacheDomain.connect(f.connection,Duration.ofSeconds(5),"deletion-resume")) {
                var retained=reopened.retirements().pending(f.scope,request.operationId()).orElseThrow();
                var again=other.pipelineRetirements(f.business,ACTIVE).retire(retained,f.node);
                assertThat(again.retiredState()).isEqualTo(receipt.retiredState());assertThat(f.claim()).isEqualTo(beforeClaim);assertThat(f.state()).isEqualTo(beforeState);
                var result=reopened.retirements().complete(again);long version=f.version();
                assertThat(f.configuration.retirements().complete(receipt)).isEqualTo(result);
                assertThat(reopened.retirements().completed("flow",request.operationId())).contains(result);assertThat(f.version()).isEqualTo(version);
            }
        });
    }
    @Test void aLostPrivateScopeCannotBeReinterpretedAsTheRemainingCompleteSet() {
        withFixture(f -> {
            var notes = f.configuration.requiredNotes();
            var capture = notes.initialize(RequiredNoteOwner.forNode(f.scope.bindingVersion(),
                    new PipelineNode("flow", "one"), PipelineNode.Purpose.CAPTURE, f.scope.stateGeneration()));
            var sync = notes.initialize(RequiredNoteOwner.forNode(f.scope.bindingVersion(),
                    new PipelineNode("flow", "two"), PipelineNode.Purpose.SYNC, f.scope.stateGeneration()));
            var pipeline = f.configuration.artifacts().get("flow").orElseThrow();
            var request = new PipelineRetirementRequest("delete-missing-note", f.scope, CanonicalHash.of(pipeline),
                    java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(f.advance("flow"), 0)));
            var pending = f.configuration.retirements().begin(request);
            assertThat(pending.privateScopesCount()).isEqualTo(2);
            // SHA-256 of [[1,"pdk.state.flow.capture.one",1],[1,"pdk.state.flow.sync.two",1]].
            assertThat(pending.privateScopesHash())
                    .isEqualTo("4aefb4a5d1037642c0aa22cf3f80591c5be333acd425d47dfe2cb7f8386d4fc7");
            var receipt = f.domain.pipelineRetirements(f.business, ACTIVE).retire(pending, f.node);

            var released = notes.retirements(f.scope, request.operationId()).stream()
                    .filter(token -> token.scope().equals(capture)).findFirst().orElseThrow()
                    .completeAfterVerifiedRelease();
            var retained = notes.retirements(f.scope, request.operationId());
            assertThat(retained).extracting(RequiredNoteRetirement::scope, RequiredNoteRetirement::completed)
                    .containsExactlyInAnyOrder(tuple(capture, true), tuple(sync, false));

            var table = SystemCollections.PDK_NOTE_SCOPES.on(f.config);
            var missingScope = new Document("_id", new Document("bindingVersion", sync.owner().bindingVersion())
                    .append("namespace", sync.owner().namespace()))
                    .append("ownerKind", sync.owner().kind().name())
                    .append("ownerId", sync.owner().ownerId())
                    .append("generation", sync.generation());
            var releasedScope = new Document("_id", new Document("bindingVersion", released.owner().bindingVersion())
                    .append("namespace", released.owner().namespace()))
                    .append("generation", released.generation())
                    .append("lastRetirement.operationId", request.operationId());
            assertThat(table.deleteOne(missingScope).getDeletedCount()).isOne();
            assertThat(table.countDocuments(releasedScope)).isOne();

            assertCode(() -> f.configuration.retirements().pending(f.scope,request.operationId()),IoError.DOCUMENT_UNREADABLE);
            assertCode(() -> f.configuration.retirements().complete(receipt),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.configuration.artifacts().get("flow")).contains(pipeline);
        });
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void missingKnownRetiredHistoryNeverBecomesANewClaim(boolean loseCheckpoint) {
        withFixture(f -> {
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();
            var request=new PipelineRetirementRequest("delete-known",f.scope,CanonicalHash.of(pipeline),java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(f.advance("flow"),0)));
            var pending=f.configuration.retirements().begin(request);f.configuration.retirements().complete(f.domain.pipelineRetirements(f.business,ACTIVE).retire(pending,f.node));
            f.configuration.artifacts().create(pipeline);var scope=new PipelineIntentScope(f.scope.clusterId(),1,f.scope.cacheIncarnation(),"flow",2);
            var creation=((FirstPipelineCreationResult.Issued)f.configuration.preparations().issueFirstCreate(scope,f.node)).creation();
            if(loseCheckpoint)f.states().deleteOne(new Document("_id","flow"));else f.claims().deleteOne(new Document("_id.resourceId","flow"));
            var before=f.snapshot();assertThatThrownBy(() -> f.domain.pipelinePreparations(f.business,ACTIVE).reserveFirst(creation,TTL)).isInstanceOf(TapstateException.class);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }
    @Test void concurrentRecreationPublishesOneGenerationAndPreservesUnusedPredecessorHistory() {
        withFixture(f -> {
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();
            var request=new PipelineRetirementRequest("delete-first",f.scope,CanonicalHash.of(pipeline),java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(f.advance("flow"),0)));
            var pending=f.configuration.retirements().begin(request);var first=f.configuration.retirements().complete(f.domain.pipelineRetirements(f.business,ACTIVE).retire(pending,f.node));
            try(var reopened=MongoConfigurationDomain.open(new MongoConnectionSettings(CONFIG.getReplicaSetUrl(f.config.getName()),null,Duration.ofSeconds(5)),"cluster-a");var workers=Executors.newFixedThreadPool(2)) {
                var start=new CountDownLatch(1);
                var a=workers.submit(() -> {start.await();return f.configuration.artifacts().create(pipeline);});
                var b=workers.submit(() -> {start.await();return reopened.artifacts().create(pipeline);});start.countDown();
                assertThat(List.of(a.get(30,TimeUnit.SECONDS),b.get(30,TimeUnit.SECONDS))).containsExactlyInAnyOrder(ArtifactMutation.CREATED,ArtifactMutation.ALREADY_EXISTS);
            }
            var secondScope=new PipelineIntentScope(f.scope.clusterId(),1,f.scope.cacheIncarnation(),"flow",2);
            var secondRequest=new PipelineRetirementRequest("delete-unused-recreation",secondScope,CanonicalHash.of(pipeline),java.util.Optional.empty());
            var second=f.configuration.retirements().begin(secondRequest);var result=f.configuration.retirements().complete(f.domain.pipelineRetirements(f.business,ACTIVE).retire(second,f.node));
            assertThat(result.cache()).isEqualTo(first.cache());
            f.configuration.artifacts().create(pipeline);var thirdScope=new PipelineIntentScope(f.scope.clusterId(),1,f.scope.cacheIncarnation(),"flow",3);
            var authority=((FirstPipelineCreationResult.Issued)f.configuration.preparations().issueFirstCreate(thirdScope,f.node)).creation();
            var reserved=f.domain.pipelinePreparations(f.business,ACTIVE).reserveFirst(authority,TTL);
            assertThat(reserved.claim().claimGeneration()).isEqualTo(first.cache().orElseThrow().claim().claimGeneration()+1);
            f.configuration.preparations().complete(f.domain.pipelinePreparations(f.business,ACTIVE).seed(reserved,f.configuration.preparations(),AT));
            assertThat(f.state().getLong("epoch")).isEqualTo(first.cache().orElseThrow().epoch()+1);
        });
    }
    @Test void sameScopeExecutionChangeRequiresAFreshFixedIsolationCandidate() {
        withFixture(f -> {
            MongoPreparedPipelineHistoryFixture.seed(f.cacheClient, f.cache, f.scope);
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();var original=f.advance("flow");
            var request=new PipelineRetirementRequest("delete-inflight-start",f.scope,CanonicalHash.of(pipeline),java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(original,0)));
            var pending=f.configuration.retirements().begin(request);
            var store=f.domain.workloadClaims(f.business);assertThat(store.release(store.readPipeline(f.scope).orElseThrow().claim())).isTrue();
            var candidate=WorkloadClaimFence.from(store.acquirePipeline(f.scope,OWNER,0,TTL).claim());
            assertThat(candidate.topologyRevision()).isZero();
            assertThat(candidate.claimGeneration()).isGreaterThan(original.claimGeneration());
            assertThatThrownBy(() -> f.domain.pipelineRetirements(f.business,ACTIVE).retire(pending,f.node)).isInstanceOf(TapstateException.class);
            var isolated=java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(candidate,0));
            var receipt=f.domain.pipelineRetirements(f.business,ACTIVE).retire(pending,f.node,isolated);
            assertThat(receipt.retiredState().orElseThrow().claim().claimGeneration()).isEqualTo(candidate.claimGeneration()+1);
            f.configuration.retirements().complete(receipt);
        });
    }

    @Test void reopenedCleanupUsesOnlyTheFrozenDeletedScopeAfterItsReplacementIsRunning() {
        withFixture(f -> {
            var running=f.advance("flow");var old=new OperatorPlacement(f.scope,f.cache.getName(),OperatorPlacement.Resource.JOIN_FACTS,"join","fact","facts");
            var writer=f.domain.operatorState(old,running,ACTIVE);writer.save(old.mapName(),"old",MongoJoinStateFixture.fact(1));
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();
            var request=new PipelineRetirementRequest("delete-and-clean-later",f.scope,CanonicalHash.of(pipeline),java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(running,0)));
            var pending=f.configuration.retirements().begin(request);f.configuration.retirements().complete(f.domain.pipelineRetirements(f.business,ACTIVE).retire(pending,f.node));
            f.configuration.artifacts().create(pipeline);var scope=new PipelineIntentScope(f.scope.clusterId(),1,f.scope.cacheIncarnation(),"flow",2);
            var creation=((FirstPipelineCreationResult.Issued)f.configuration.preparations().issueFirstCreate(scope,f.node)).creation();
            var reservation=f.domain.pipelinePreparations(f.business,ACTIVE).reserveFirst(creation,TTL);
            f.configuration.preparations().complete(f.domain.pipelinePreparations(f.business,ACTIVE).seed(reservation,f.configuration.preparations(),AT));
            var store=f.domain.workloadClaims(f.business);var current=store.advanceExecution(store.acquirePipeline(scope,OWNER,1,TTL).claim(),1,java.util.Set.of(OWNER.nodeId())).orElseThrow();
            var replacement=new OperatorPlacement(scope,f.cache.getName(),OperatorPlacement.Resource.JOIN_FACTS,"join","fact","facts");
            f.domain.operatorState(replacement,WorkloadClaimFence.from(current),ACTIVE).save(replacement.mapName(),"keep",MongoJoinStateFixture.fact(2));
            try(var reopened=MongoCacheDomain.connect(f.connection,Duration.ofSeconds(5),"old-payload-retry")) {
                var cleanup=reopened.retiredPipelinePayloads(f.business,ACTIVE);var original=cleanup.find(f.scope).orElseThrow();
                assertThat(cleanup.list("flow",0,128)).containsExactly(original);
                var fake=new RetiredPipelinePayloads.Original(original.scope(),original.operationId(),original.preparationId(),"0".repeat(64));
                assertThatThrownBy(() -> cleanup.reclaim(fake,f.node)).isInstanceOf(TapstateException.class);
                assertThat(cleanup.reclaim(original,f.node)).isGreaterThan(0);assertThat(cleanup.reclaim(original,f.node)).isZero();
                assertThat(cleanup.find(f.scope)).contains(original);assertThat(cleanup.list("flow",1,128)).isEmpty();
            }
            assertThat(f.domain.operatorState(replacement).load(replacement.mapName(),"keep")).contains(MongoJoinStateFixture.fact(2));
            // Under a standing lease the late write is refused by the claim compare-and-set; if the fixture outlived
            // the lease, the proof refuses it instead. Either refusal ends the lease, and the next attempt fails
            // closed at the proof on the replaced scope.
            assertLateWriteRefused(() -> writer.save(old.mapName(),"late",MongoJoinStateFixture.fact(3)));
            assertCode(() -> writer.save(old.mapName(),"late",MongoJoinStateFixture.fact(3)),IoError.CACHE_BUSINESS_FENCED);
            assertThat(f.claim().getLong("executionGeneration")).isEqualTo(2);
        });
    }

    @Test void originalPrivateRetirementTokensSurviveReopenAndCompletedOnesDoNotReleaseTwice() {
        withFixture(f -> {
            var notes=f.configuration.requiredNotes();
            var a=notes.initialize(RequiredNoteOwner.forNode(1,new io.tapstate.core.model.PipelineNode("flow","same"),io.tapstate.core.model.PipelineNode.Purpose.CAPTURE,1));
            var b=notes.initialize(RequiredNoteOwner.forNode(1,new io.tapstate.core.model.PipelineNode("flow","same"),io.tapstate.core.model.PipelineNode.Purpose.SYNC,1));
            var origin=new RequiredNoteOrigin("original","a".repeat(64),new byte[]{1});notes.prepareOrigin(a,origin);notes.prepareOrigin(b,origin);
            notes.compareAndSet(a,"slot",0,new byte[]{1},false);notes.compareAndSet(b,"slot",0,new byte[]{2},false);
            assertCode(() -> notes.retirements(f.scope,"operation"),IoError.NOTE_SCOPE_UNAVAILABLE);
            var pending=f.pending(0);var operation=pending.request().operationId();
            assertThat(notes.privateContexts(f.scope,operation)).hasSize(2).allSatisfy(context -> {assertThat(context.origin()).contains(origin);assertThat(context.completed()).isFalse();});
            var tokens=notes.retirements(f.scope,operation);assertThat(tokens).hasSize(2).allSatisfy(token -> assertThat(token.completed()).isFalse());
            var selected=tokens.stream().filter(token -> token.scope().equals(a)).findFirst().orElseThrow();selected.completeAfterVerifiedRelease();
            try(var reopened=MongoConfigurationDomain.open(new MongoConnectionSettings(CONFIG.getReplicaSetUrl(f.config.getName()),null,Duration.ofSeconds(5)),"cluster-a")) {
                assertThat(reopened.requiredNotes().privateContexts(f.scope,operation).stream().filter(RequiredNoteContext::completed)).hasSize(1);
                var retry=reopened.requiredNotes().retirements(f.scope,operation);assertThat(retry).hasSize(2);
                assertThat(retry.stream().filter(RequiredNoteRetirement::completed)).singleElement().satisfies(token -> assertThat(token.scope()).isEqualTo(a));
                var owed=retry.stream().filter(token -> !token.completed()).findFirst().orElseThrow();
                assertThat(owed.scope()).isEqualTo(b);assertThat(owed.origin()).contains(origin);
                assertThat(owed.notes().read(b,"slot").bytes()).containsExactly(2);owed.completeAfterVerifiedRelease();
                assertThat(reopened.requiredNotes().retirements(f.scope,operation)).allSatisfy(token -> assertThat(token.completed()).isTrue());
                assertCode(() -> reopened.requiredNotes().retirements(f.scope,"different-operation"),IoError.NOTE_SCOPE_UNAVAILABLE);
            }
        });
    }
    @Test void retirementRejectsCorruptPersistentNamespaceWithoutLeakingAnUncodedFailure() {
        withFixture(f -> {
            var pending=f.pending(0);var table=SystemCollections.PDK_NOTE_SCOPES.on(f.config);
            table.insertOne(new Document("_id",new Document("bindingVersion",1L).append("namespace","foreign-persistent-namespace"))
                    .append("ownerKind","PIPELINE").append("ownerId","flow").append("generation",1L).append("writeFence",0L)
                    .append("originGeneration",0L).append("outgoingCarries",0L).append("incomingCarries",0L));
            long before=table.countDocuments();assertCode(() -> f.configuration.requiredNotes().retirements(f.scope,pending.request().operationId()),IoError.NOTE_SCOPE_UNAVAILABLE);
            assertThat(table.countDocuments()).isEqualTo(before);
        });
    }
    @Test void anOriginalPendingRebuildDetachesOnlyItsConsumerAfterItsBusinessLeaseExpires() {
        withFixture(f -> {
            var original=f.advance("flow");f.initial("independent");var other=f.advance("independent");
            var raw=new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache));
            var capture=WorkloadClaimFence.from(raw.acquire(new WorkloadClaimKey("cluster-a",WorkloadClaimType.CAPTURE,"shared"),OWNER,1,TTL).claim());
            CaptureHistoryFixture.shared(f.cache,f.business,capture,"shared-chain",null);var stores=f.domain.srs(f.business,ACTIVE);stores.chains().prepare("shared-chain",null,capture);
            var a=stores.consumers().attach(new SrsConsumerContext(new SrsConsumerKey("shared-chain","flow","source"),1),0,java.util.Set.of("orders"),original).orElseThrow();
            var b=stores.consumers().attach(new SrsConsumerContext(new SrsConsumerKey("shared-chain","independent","source"),1),0,java.util.Set.of("orders"),other).orElseThrow();
            var progress=stores.consumers().progress(b.context()).orElseThrow();var pending=f.pending(0);
            f.claims().updateOne(new Document("_id.resourceId","flow"),new Document("$set",new Document("leaseUntil",new java.util.Date(0))));
            assertThat(stores.consumers().detachForRebuild(pending,a,f.node)).hasValueSatisfying(value -> assertThat(value.detached()).isTrue());
            assertThat(stores.consumers().progress(b.context())).contains(progress);assertThat(stores.consumers().attached("shared-chain").consumers()).containsExactly(b);
            f.configuration.rebuilds().complete(f.rebuilds().prepare(pending,f.node,TTL,AT));
        });
    }
    @Test void aReopenedControllerLoadsOnlyTheOriginalPendingOperationAndCleansWithItsOwnNode() {
        withFixture(f -> {
            var pending=f.pending(0);var receipt=f.rebuilds().prepare(pending,f.node,TTL,AT);
            f.claims().updateMany(new Document(),new Document("$set",new Document("leaseUntil",new java.util.Date(0))));
            var replacement=new WorkloadOwner("replacement","replacement-boot");
            var current=WorkloadClaimFence.from(f.domain.workloadClaims(f.business).acquire(new WorkloadClaimKey("cluster-a",WorkloadClaimType.NODE_SESSION,replacement.nodeId()),replacement,0,TTL).claim());
            try(var reopened=MongoConfigurationDomain.open(new MongoConnectionSettings(CONFIG.getReplicaSetUrl(f.config.getName()),null,Duration.ofSeconds(5)),"cluster-a")) {
                var retained=reopened.rebuilds().pending("flow",pending.request().inputs(),Map.of()).orElseThrow();
                assertThat(retained.request()).isEqualTo(pending.request());assertThat(retained.preparationId()).isEqualTo(pending.preparationId());
                var resumed=f.rebuilds().prepare(retained,current,TTL,AT);assertThat(resumed.claim()).isEqualTo(receipt.claim());
                while(f.rebuilds().reclaim(resumed,current)>0){}
                assertThat(reopened.rebuilds().complete(resumed).scope()).isEqualTo(pending.request().targetScope());
                assertThat(reopened.rebuilds().pending("flow",pending.request().inputs(),Map.of())).isEmpty();
            }
        });
    }
    @Test void retiredPayloadCleanupDoesNotRequireAStillRunningSuccessorBusinessLease() {
        withFixture(f -> {
            var fence=f.advance("flow");var location=new OperatorPlacement(f.scope,f.cache.getName(),OperatorPlacement.Resource.JOIN_FACTS,"join","fact","facts");
            f.domain.operatorState(location,fence,ACTIVE).save(location.mapName(),"old",MongoJoinStateFixture.fact(1));
            var pending=f.pending(0);var receipt=f.rebuilds().prepare(pending,f.node,TTL,AT);
            f.claims().updateOne(new Document("_id.resourceId","flow"),new Document("$set",new Document("leaseUntil",new java.util.Date(0))));
            assertThat(f.rebuilds().reclaim(receipt)).isGreaterThan(0);
            assertThat(SystemCollections.CACHE_JOIN_FACTS.on(f.cache).countDocuments()).isZero();
            assertThat(f.configuration.rebuilds().complete(receipt).scope()).isEqualTo(pending.request().targetScope());
        });
    }
    @Test void clearingStateKeepsOriginalRateSamplesUntilLogicalDeletionAndNeverDeletesFutureScopes() {
        withFixture(f -> {
            var fence = f.advance("flow");
            f.domain.pipelineRateHistory(f.scope, fence, ACTIVE).append(new io.tapstate.core.lifecycle.RateSample(
                    "flow", java.time.Instant.now(), Map.of("records.out", 1L), Map.of(), null));
            var rows = SystemCollections.CACHE_PIPELINE_RATE_HISTORY.on(f.cache);
            var saved = rows.find().first();
            var pending = f.pending(0);
            var receipt = f.rebuilds().prepare(pending, f.node, TTL, AT);
            while (f.rebuilds().reclaim(receipt) > 0) { }
            assertThat(rows.find().first()).isEqualTo(saved);
            f.configuration.rebuilds().complete(receipt);
            var scope = pending.request().targetScope();
            var definition = f.configuration.artifacts().get("flow").orElseThrow();
            var deletion = f.configuration.retirements().begin(new PipelineRetirementRequest("delete-retained-history", scope,
                    CanonicalHash.of(definition), java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(
                            receipt.claim(), receipt.checkpointEpoch()))));
            f.configuration.retirements().complete(f.domain.pipelineRetirements(f.business, ACTIVE).retire(deletion, f.node));
            var future = new PipelineIntentScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation(), "flow", scope.stateGeneration() + 1);
            var neighbor = new PipelineIntentScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation(), "independent", 1);
            var futureRow = new Document(saved).append("_id", new org.bson.types.ObjectId())
                    .append("scope", MongoPipelinePreparationFacts.scope(future));
            var neighborRow = new Document(saved).append("_id", new org.bson.types.ObjectId()).append("pipelineId", "independent")
                    .append("scope", MongoPipelinePreparationFacts.scope(neighbor));
            rows.insertMany(List.of(futureRow, neighborRow));
            var cleanup = f.domain.retiredPipelinePayloads(f.business, ACTIVE);
            var originals = cleanup.list("flow", 0, 128);
            assertThat(originals).extracting(RetiredPipelinePayloads.Original::scope).containsExactly(f.scope, scope);
            for (var original : originals) while (cleanup.reclaim(original, f.node) > 0) { }
            assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(futureRow, neighborRow);
            for (var original : originals) assertThat(cleanup.reclaim(original, f.node)).isZero();
        });
    }

    @Test void retiredPayloadReclamationIsBoundedAndKeepsOtherScopesAndBirthHistory() {
        withFixture(f -> {
            var fence=f.advance("flow");
            var location=new OperatorPlacement(f.scope,f.cache.getName(),OperatorPlacement.Resource.JOIN_FACTS,"join","fact","facts");
            var writer=f.domain.operatorState(location,fence,ACTIVE);var values=new java.util.HashMap<String,byte[]>();
            for(int i=0;i<300;i++)values.put("key-"+i,MongoJoinStateFixture.fact(1));values.forEach((key,value) -> writer.save(location.mapName(),key,value));
            f.initial("independent");var otherScope=new PipelineIntentScope(f.scope.clusterId(),f.scope.bindingVersion(),f.scope.cacheIncarnation(),"independent",1);
            var other=f.advance("independent");
            var neighbor=new OperatorPlacement(otherScope,f.cache.getName(),OperatorPlacement.Resource.JOIN_FACTS,"join","fact","facts");
            f.domain.operatorState(neighbor,other,ACTIVE).save(neighbor.mapName(),"keep",MongoJoinStateFixture.fact(9));
            var pending=f.pending(0);var receipt=f.rebuilds().prepare(pending,f.node,TTL,AT);
            long first=f.rebuilds().reclaim(receipt);assertThat(first).isEqualTo(256);
            assertThat(SystemCollections.CACHE_JOIN_FACTS.on(f.cache).countDocuments()).isEqualTo(45);
            assertThat(f.rebuilds().reclaim(receipt)).isGreaterThanOrEqualTo(44).isLessThanOrEqualTo(256);
            assertThat(f.rebuilds().reclaim(receipt)).isZero();
            assertThat(SystemCollections.CACHE_JOIN_FACTS.on(f.cache).countDocuments()).isOne();
            assertThat(f.domain.operatorState(neighbor).load(neighbor.mapName(),"keep")).contains(MongoJoinStateFixture.fact(9));
            try(var session=f.cacheClient.startSession()){session.withTransaction(() -> {MongoOperatorInventory.requireRetired(session,f.cache,pending);return null;});}
            // Under a standing lease the late write is refused by the claim compare-and-set; if the fixture outlived
            // the lease, the proof refuses it instead. Either refusal ends the lease, and the next attempt fails
            // closed at the proof on the replaced scope.
            assertLateWriteRefused(() -> writer.save(location.mapName(),"late",MongoJoinStateFixture.fact(3)));
            assertCode(() -> writer.save(location.mapName(),"late",MongoJoinStateFixture.fact(3)),IoError.CACHE_BUSINESS_FENCED);
            f.configuration.rebuilds().complete(receipt);assertThat(f.rebuilds().reclaim(receipt)).isZero();
            var claims=f.domain.workloadClaims(f.business);
            claims.advanceExecution(claims.readPipeline(pending.request().targetScope()).orElseThrow().claim(),1,java.util.Set.of(OWNER.nodeId())).orElseThrow();
            assertThat(f.rebuilds().reclaim(receipt)).isZero();
        });
    }

    @Test void successorHasItsOwnPreparedSnapshotOrderBeforeAValidNewGenerationCanStart() {
        withFixture(f -> {
            var pending=f.pending(0); f.rebuilds().prepare(pending,f.node,TTL,AT);
            var scope=pending.request().targetScope(); var encoded=MongoPipelinePreparationFacts.scope(scope);
            assertThat(SystemCollections.CACHE_SNAPSHOT_ORDERS.on(f.cache).find(new Document("_id",encoded)).first()).isNotNull();
            f.domain.pipelinePreparations(f.business,ACTIVE).verifySources(scope,pending.request().inputs());
            try(var session=f.cacheClient.startSession()) {
                session.withTransaction(() -> { MongoSnapshotStateStore.verifyInitial(session,f.cache,scope);return null; });
            }
            var beforeOrders=SystemCollections.CACHE_SNAPSHOT_ORDERS.on(f.cache).find().sort(new Document("_id",1)).into(new ArrayList<>());
            var beforeCounts=SystemCollections.CACHE_SNAPSHOT_COUNTS.on(f.cache).find().into(new ArrayList<>());
            var beforeState=f.state(); var beforeClaim=f.claim(); var again=f.rebuilds().prepare(pending,f.node,TTL,AT);
            assertThat(again.preparation().request().targetScope()).isEqualTo(scope);
            assertThat(SystemCollections.CACHE_SNAPSHOT_ORDERS.on(f.cache).find().sort(new Document("_id",1)).into(new ArrayList<>())).isEqualTo(beforeOrders);
            assertThat(SystemCollections.CACHE_SNAPSHOT_COUNTS.on(f.cache).find().into(new ArrayList<>())).isEqualTo(beforeCounts);
            assertThat(f.state()).isEqualTo(beforeState); assertThat(f.claim()).isEqualTo(beforeClaim);
        });
    }

    @Test void receiptReplayRefusesLostSnapshotOrderOrUnexpectedMeasurementsWithoutRepair() {
        withFixture(f -> {
            var pending=f.pending(0); f.rebuilds().prepare(pending,f.node,TTL,AT);
            var encoded=MongoPipelinePreparationFacts.scope(pending.request().targetScope());
            var orders=SystemCollections.CACHE_SNAPSHOT_ORDERS.on(f.cache); var initial=orders.find(new Document("_id",encoded)).first();
            orders.deleteOne(new Document("_id",encoded)); var before=f.snapshot();
            assertCode(() -> f.rebuilds().prepare(pending,f.node,TTL,AT),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(before);
            orders.insertOne(initial);
            SystemCollections.CACHE_SNAPSHOT_COUNTS.on(f.cache).insertOne(new Document("_id",new Document("scope",encoded)).append("unknown",true)); before=f.snapshot();
            assertCode(() -> f.rebuilds().prepare(pending,f.node,TTL,AT),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void successorRetainsExecutionHistoryAndPipelineTopologyWithAZeroTopologyNode() {
        withFixture(f -> {
            var old = f.claim();
            f.claims().updateOne(new Document("_id",old.get("_id")), new Document("$set", new Document("executionGeneration",4L)
                    .append("topologyRevision",7L).append("contextExecutionGeneration",4L).append("executionClaimGeneration",1L)
                    .append("executionNodeIds",List.of("node-a","node-b")).append("failureClaimGeneration",1L).append("failureAfterMemberLoss",true)));
            f.states().updateOne(new Document("_id","flow"),new Document("$set",new Document("epoch",9L).append("runtimeWriteFence",11L).append("stateJson","RUNNING")));
            var original = f.pending(9);
            var placement = new OperatorPlacement(f.scope,f.cache.getName(),OperatorPlacement.Resource.JOIN_FACTS,"join","fact","facts");
            var writer = f.domain.operatorState(placement,original.request().originalClaim(),ACTIVE);
            writer.save(placement.mapName(),"original",MongoJoinStateFixture.fact(1));
            var before = f.claim(); var oldState = f.state();
            var running = new Observation("flow", PipelineState.RUNNING, Map.of(), Map.of(), Map.of(), null, AT, List.of());
            var observations = f.domain.pipelineObservations(f.scope, original.request().originalClaim(), ACTIVE);
            observations.save(running, 9);
            assertThat(observations.read("flow")).contains(running);
            f.initial("independent"); var b = f.claims().find(new Document("_id.resourceId","independent")).first();
            var receipt = f.rebuilds().prepare(original,f.node,TTL,AT);
            assertThat(receipt.claim().claimGeneration()).isEqualTo(original.request().originalClaim().claimGeneration()+1);
            assertThat(receipt.claim().executionGeneration()).isEqualTo(4);
            assertThat(receipt.claim().topologyRevision()).isEqualTo(7);
            assertThat(receipt.issuerNode().topologyRevision()).isZero();
            for (String field : List.of("executionGeneration","contextExecutionGeneration","executionClaimGeneration","executionNodeIds","failureClaimGeneration","failureAfterMemberLoss","topologyRevision"))
                assertThat(f.claim().get(field)).as(field).isEqualTo(before.get(field));
            assertThat(f.state()).containsEntry("scope",MongoPipelinePreparationFacts.scope(original.request().targetScope()))
                    .containsEntry("epoch",10L).containsEntry("runtimeWriteFence",oldState.getLong("runtimeWriteFence")+1).containsEntry("stateJson","STOPPED");
            assertThat(f.claims().find(new Document("_id.resourceId","independent")).first()).isEqualTo(b);
            observations.save(running, 9);
            assertThat(f.domain.pipelineObservations(original.request().targetScope()).read("flow")).isEmpty();
            assertThat(f.configuration.intents().loadForActuation("flow")).isEmpty();
            try (var session=f.cacheClient.startSession()) {
                session.withTransaction(() -> { assertThat(MongoOperatorInventory.requireRetired(session,f.cache,original).getList("placements",Document.class)).hasSize(1); return null; });
            }
            assertThat(SystemCollections.CACHE_JOIN_FACTS.on(f.cache).countDocuments()).isEqualTo(1);
            // Under a standing lease the late write is refused by the claim compare-and-set; if the fixture outlived
            // the lease, the proof refuses it instead. Either refusal ends the lease, and the next attempt fails
            // closed at the proof on the replaced scope.
            assertLateWriteRefused(() -> writer.save(placement.mapName(),"late",MongoJoinStateFixture.fact(3)));
            assertCode(() -> writer.save(placement.mapName(),"late",MongoJoinStateFixture.fact(3)),IoError.CACHE_BUSINESS_FENCED);
            var again=f.rebuilds().prepare(original,f.node,TTL,AT.plusSeconds(1));
            assertThat(again.claim()).isEqualTo(receipt.claim()); assertThat(again.checkpointEpoch()).isEqualTo(receipt.checkpointEpoch());
        });
    }

    @Test void concurrentIndependentCacheClientsPublishOneSuccessorAndReplayItsOriginalReceipt() {
        withFixture(f -> {
            var pending=f.pending(0); var start=new CountDownLatch(1);
            try (var other=MongoCacheDomain.connect(f.connection,Duration.ofSeconds(5),"second-rebuild");var workers=Executors.newFixedThreadPool(2)) {
                var a=workers.submit(() -> { start.await(); return f.rebuilds().prepare(pending,f.node,TTL,AT); });
                var b=workers.submit(() -> { start.await(); return other.pipelineRebuilds(f.business,ACTIVE).prepare(pending,f.node,TTL,AT); });
                start.countDown(); var first=a.get(30,TimeUnit.SECONDS); var second=b.get(30,TimeUnit.SECONDS);
                assertThat(first.claim()).isEqualTo(second.claim()); assertThat(first.claim().claimGeneration()).isEqualTo(2);
                assertThat(first.checkpointEpoch()).isEqualTo(1); assertThat(second.checkpointEpoch()).isEqualTo(1);
                assertThat(SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.cache).countDocuments()).isEqualTo(2);
            }
        });
    }

    @Test void missingOriginalClaimOrCheckpointCannotBecomeFirstCreation() {
        withFixture(f -> {
            var pending=f.pending(0); var original=f.claim();
            f.claims().deleteOne(new Document("_id",original.get("_id"))); var before=f.snapshot();
            assertCode(() -> f.rebuilds().prepare(pending,f.node,TTL,AT),IoError.PIPELINE_STATE_REBUILD_REQUIRED); assertThat(f.snapshot()).isEqualTo(before);
            f.claims().insertOne(original); f.states().deleteOne(new Document("_id","flow")); before=f.snapshot();
            assertCode(() -> f.rebuilds().prepare(pending,f.node,TTL,AT),IoError.DOCUMENT_UNREADABLE); assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void unknownSuccessorResourcesNeverGetAdoptedOrDeleted() {
        withFixture(f -> {
            var pending=f.pending(0); var scope=MongoPipelinePreparationFacts.scope(pending.request().targetScope());
            var fixtures=List.of(
                    Map.entry(SystemCollections.CACHE_NEST_STATE,new Document("placement",new Document("scope",scope))),
                    Map.entry(SystemCollections.CACHE_JOIN_FACTS,new Document("placement",new Document("scope",scope))),
                    Map.entry(SystemCollections.CACHE_JOIN_DIMENSIONS,new Document("placement",new Document("scope",scope))),
                    Map.entry(SystemCollections.CACHE_JOIN_INDEXES,new Document("placement",new Document("scope",scope))),
                    Map.entry(SystemCollections.CACHE_JOIN_WRITERS,new Document("placement",new Document("scope",scope))),
                    Map.entry(SystemCollections.CACHE_NEST_SHAPES,new Document("scope",scope)),Map.entry(SystemCollections.CACHE_OPERATOR_CLEANUP,scope),
                    Map.entry(SystemCollections.DIRECT_CHANNEL_OFFSETS,new Document("scope",scope)),Map.entry(SystemCollections.DIRECT_BATCHES,new Document("channel",new Document("scope",scope))),
                    Map.entry(SystemCollections.CACHE_SNAPSHOT_ORDERS,scope),Map.entry(SystemCollections.CACHE_SNAPSHOT_COUNTS,new Document("scope",scope)));
            for (var fixture:fixtures) {
                var table=fixture.getKey().on(f.cache); table.insertOne(new Document("_id",fixture.getValue()).append("unknown",true));var before=f.snapshot();
                assertCode(() -> f.rebuilds().prepare(pending,f.node,TTL,AT),IoError.PIPELINE_STATE_REBUILD_REQUIRED); assertThat(f.snapshot()).as(fixture.getKey().name()).isEqualTo(before);
                table.deleteOne(new Document("_id",fixture.getValue()));
            }
            for (var table:List.of(SystemCollections.CACHE_DERIVED_SCHEMAS,SystemCollections.CACHE_PIPELINE_RATE_HISTORY)) {
                table.on(f.cache).insertOne(new Document("_id","unknown").append("scope",scope));var before=f.snapshot();
                assertCode(() -> f.rebuilds().prepare(pending,f.node,TTL,AT),IoError.PIPELINE_STATE_REBUILD_REQUIRED);assertThat(f.snapshot()).isEqualTo(before);
                table.on(f.cache).deleteOne(new Document("_id","unknown"));
            }
        });
    }

    @Test void changedClaimFencesTheTransitionAndAnotherObservationCannotBlockIt() {
        withFixture(f -> {
            var pending=f.pending(0); var row=f.claim();
            f.claims().updateOne(new Document("_id",row.get("_id")),new Document("$inc",new Document("claimGeneration",1L)));var before=f.snapshot();
            assertCode(() -> f.rebuilds().prepare(pending,f.node,TTL,AT),IoError.WORKLOAD_CLAIM_FENCED);assertThat(f.snapshot()).isEqualTo(before);
            f.claims().replaceOne(new Document("_id",row.get("_id")),row);
            var target = pending.request().targetScope();
            var running = new Observation("flow", PipelineState.RUNNING, Map.of(), Map.of(), Map.of(), null, AT, List.of());
            f.domain.pipelineObservations(target, pending.request().originalClaim(), ACTIVE).save(running, 1);
            assertThat(SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.cache).countDocuments()).isOne();
            var receipt = f.rebuilds().prepare(pending,f.node,TTL,AT);
            assertThat(receipt.claim().claimGeneration()).isEqualTo(pending.request().originalClaim().claimGeneration()+1);
            assertThat(f.state()).containsEntry("scope",MongoPipelinePreparationFacts.scope(target)).containsEntry("stateJson","STOPPED");
            assertThat(f.domain.pipelineObservations(target).read("flow")).isEmpty();
        });
    }

    @Test void corruptOriginalInventoryAndDamagedReplayAreNeverRepaired() {
        withFixture(f -> {
            var pending=f.pending(0); var table=SystemCollections.CACHE_OPERATOR_CLEANUP.on(f.cache);var old=table.find().first();
            table.updateOne(new Document("_id",old.get("_id")),new Document("$set",new Document("revision",1L)));var before=f.snapshot();
            assertCode(() -> f.rebuilds().prepare(pending,f.node,TTL,AT),IoError.DOCUMENT_UNREADABLE);assertThat(f.snapshot()).isEqualTo(before);
            table.replaceOne(new Document("_id",old.get("_id")),old); f.rebuilds().prepare(pending,f.node,TTL,AT);
            table.updateOne(new Document("_id",old.get("_id")),new Document("$set",new Document("retirement.contentHash","0".repeat(64))));before=f.snapshot();
            assertCode(() -> f.rebuilds().prepare(pending,f.node,TTL,AT),IoError.DOCUMENT_UNREADABLE);assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void replayRejectsAnIssuerNodeWhoseCanonicalResourceDoesNotBelongToItsOwner() {
        withFixture(f -> {
            var pending=f.pending(0); f.rebuilds().prepare(pending,f.node,TTL,AT);
            f.claims().updateOne(new Document("_id.resourceId","flow"),new Document("$set",new Document("pipelineRebuild.issuerNode.resourceId","another-node")));
            var before=f.snapshot();
            assertCode(() -> f.rebuilds().prepare(pending,f.node,TTL,AT),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void completionPublishesOneSuccessorAndConsumesOnlyTheConfirmedOneShotFlags() {
        withFixture(f -> {
            for (Long stamp : java.util.Arrays.asList(null,0L)) {
                var current=f.configuration.intents().load("flow").orElseThrow();
                var desired=new DesiredState("flow",PipelineState.RUNNING,current.desired().revision(),true,"assembly",true,stamp);
                assertThat(f.configuration.intents().compareAndSet(current.scope(),current.intentRevision(),desired)).isTrue();
                var pending=f.pending(f.state().getLong("epoch")); var receipt=f.rebuilds().prepare(pending,f.node,TTL,AT);
                long version=f.version();var completed=f.configuration.rebuilds().complete(receipt);
                assertThat(completed.scope()).isEqualTo(pending.request().targetScope());assertThat(completed.phase()).isEqualTo(PipelinePreparation.Phase.COMPLETE);
                var after=f.configuration.intents().loadForActuation("flow").orElseThrow();
                assertThat(after.scope()).isEqualTo(completed.scope());assertThat(after.intentRevision()).isEqualTo(pending.request().intent().intentRevision()+1);
                assertThat(after.desired()).isEqualTo(new DesiredState("flow",PipelineState.RUNNING,desired.revision(),false,"assembly",false,null));
                assertThat(f.version()).isEqualTo(version+1);
                assertThat(f.configuration.rebuilds().complete(receipt)).isEqualTo(completed);assertThat(f.version()).isEqualTo(version+1);
            }
        });
    }

    @Test void committedResultSurvivesLostResponseProcessReopenAndCacheProgressWithoutRepublishing() {
        withFixture(f -> {
            var pending=f.pending(0);var receipt=f.rebuilds().prepare(pending,f.node,TTL,AT);var complete=f.configuration.rebuilds().complete(receipt);long version=f.version();
            f.states().updateOne(new Document("_id","flow"),new Document("$inc",new Document("epoch",1L).append("runtimeWriteFence",1L)));
            try(var reopened=MongoConfigurationDomain.open(new MongoConnectionSettings(CONFIG.getReplicaSetUrl(f.config.getName()),null,Duration.ofSeconds(5)),"cluster-a")) {
                assertThat(reopened.rebuilds().completed(pending.request())).contains(complete);assertThat(f.version()).isEqualTo(version);
            }
            f.domain.close();assertThat(f.configuration.rebuilds().complete(receipt)).isEqualTo(complete);assertThat(f.version()).isEqualTo(version);
        });
    }

    @Test void staleCacheReceiptCannotPublishAndMissingDirectStructureIsNotRecreated() {
        withFixture(f -> {
            var pending=f.pending(0);var receipt=f.rebuilds().prepare(pending,f.node,TTL,AT);var before=f.mapping();long version=f.version();
            f.states().updateOne(new Document("_id","flow"),new Document("$inc",new Document("runtimeWriteFence",1L)));
            assertCode(() -> f.configuration.rebuilds().complete(receipt),IoError.PIPELINE_STATE_REBUILD_REQUIRED);assertThat(f.mapping()).isEqualTo(before);assertThat(f.version()).isEqualTo(version);
            f.states().updateOne(new Document("_id","flow"),new Document("$inc",new Document("runtimeWriteFence",-1L)));
            SystemCollections.DIRECT_BATCHES.on(f.cache).drop();
            assertCode(() -> f.configuration.rebuilds().complete(receipt),IoError.DOCUMENT_UNREADABLE);assertThat(f.mapping()).isEqualTo(before);assertThat(f.version()).isEqualTo(version);
            assertThat(f.cache.listCollectionNames().into(new ArrayList<>())).doesNotContain(SystemCollections.DIRECT_BATCHES.collectionName());
        });
    }

    @Test void lossAfterTheActualConfigPublishWriteRollsBackMappingIntentAndVersion() {
        withFixture(f -> {
            var pending=f.pending(0);
            try(var witness=new MongoCommandWitness(CONFIG.getReplicaSetUrl(),f.config.getName(),"update","operator_generations")) {
                var material=SystemCollections.CLUSTER_KEYS.on(f.config).find().first().getString("material");
                var cipher=SourceConfigCipherProvider.fixed(new SourceConfigCipher(java.util.Base64.getUrlDecoder().decode(material)));
                var bindings=new MongoStorageBindingStore(witness.client,witness.database,cipher);
                var artifacts=new MongoConfigurationArtifactStore(witness.client,witness.database,cipher);
                var store=new MongoPipelineStateRebuilds(witness.client,witness.database,"cluster-a",bindings,artifacts,witness::refuseAfterCommand);
                var resumed=store.begin(pending.request());var receipt=f.rebuilds().prepare(resumed,f.node,TTL,AT);
                long version=f.version();var mapping=f.mapping();var intent=f.configuration.intents().load("flow");
                assertCode(() -> store.complete(receipt),IoError.CACHE_BUSINESS_FENCED);witness.requireCommand();
                assertThat(f.version()).isEqualTo(version);assertThat(f.mapping()).isEqualTo(mapping);assertThat(f.configuration.intents().load("flow")).isEqualTo(intent);
            }
        });
    }

    @Test void completionRejectsUnknownTargetBytesThatAppearedAfterPreparation() {
        withFixture(f -> {
            var pending=f.pending(0);var receipt=f.rebuilds().prepare(pending,f.node,TTL,AT);var before=f.mapping();long version=f.version();
            SystemCollections.CACHE_JOIN_FACTS.on(f.cache).insertOne(new Document("_id",new Document("placement",new Document("scope",MongoPipelinePreparationFacts.scope(pending.request().targetScope())))).append("untracked",true));
            assertCode(() -> f.configuration.rebuilds().complete(receipt),IoError.PIPELINE_STATE_REBUILD_REQUIRED);
            assertThat(f.mapping()).isEqualTo(before);assertThat(f.version()).isEqualTo(version);
        });
    }

    @Test void authoringRetriesAfterAConcurrentClearingStopAndPreservesItsPinnedInputs() {
        withFixture(f -> {
            f.advance("flow");
            var original = f.configuration.artifacts().get("flow").orElseThrow();
            var replacement = new DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    metadata: {description: edit during clearing}
                    source: []
                    """);
            var held = f.configuration.intents().load("flow").orElseThrow();
            var clear = new DesiredState("flow", PipelineState.STOPPED, CanonicalHash.of(original), true);
            var writes = new AtomicInteger();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    var name = event.getCommandName();
                    if ((!name.equals("findAndModify") && !name.equals("update"))
                            || !event.getCommand().getString(name).getValue().equals("configuration_version")) return;
                    if (writes.incrementAndGet() == 1) {
                        assertThat(f.configuration.intents().compareAndSetClearingStop(f.scope, held.intentRevision(), clear))
                                .isEqualTo(PipelineIntentStore.ClearingStopWrite.SAVED);
                    }
                }
            };
            long before = f.version();
            var material = SystemCollections.CLUSTER_KEYS.on(f.config).find().first().getString("material");
            var cipher = new SourceConfigCipher(java.util.Base64.getUrlDecoder().decode(material));
            try (var observed = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(CONFIG.getReplicaSetUrl()))
                    .addCommandListener(listener).build())) {
                var artifacts = new MongoConfigurationArtifactStore(observed, observed.getDatabase(f.config.getName()), cipher);
                assertCode(() -> artifacts.replace("flow", CanonicalHash.of(original), replacement),
                        IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
            }
            assertThat(writes.get()).isGreaterThanOrEqualTo(2);
            assertThat(f.configuration.artifacts().get("flow")).contains(original);
            assertThat(f.configuration.intents().load("flow").orElseThrow().desired()).isEqualTo(clear);
            assertThat(f.version()).isEqualTo(before + 1);
        });
    }

    @Test void clearingPinsAuthoringDependenciesThroughRegistrationAndCompletion() {
        withFixture(f -> {
            f.advance("flow");
            var request = modelFullRequest(f);
            var artifacts = f.configuration.artifacts();
            var target = (SourceResource) artifacts.get("target").orElseThrow();
            var replacement = new SourceResource("target", null, "mongodb", Map.of("uri", "mongodb://changed.invalid/db"),
                    null, null, null, null);
            var view = artifacts.get("reusable_view").orElseThrow();
            var nextView = new io.tapstate.core.model.ViewResource("reusable_view", null, "order_id", null, null);
            var unrelated = new io.tapstate.core.model.ViewResource("independent_view", null, "id", null, null);

            assertThat(artifacts.replace(view.id(), CanonicalHash.of(view), view)).isEqualTo(ArtifactMutation.REPLACED);
            long before = f.version();
            assertThatThrownBy(() -> artifacts.writeAll(List.of(ArtifactWrite.createOnly(unrelated),
                    ArtifactWrite.replaceOnly(replacement, CanonicalHash.of(target)))))
                    .isInstanceOfSatisfying(TapstateException.class, e -> {
                        assertThat(e.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
                        assertThat(e.args()).containsEntry("pipeline", "flow").containsEntry("id", "target");
                    });
            assertThat(f.version()).isEqualTo(before);
            assertThat(artifacts.get("target")).contains(target);
            assertThat(artifacts.get(unrelated.id())).isEmpty();
            assertThat(artifacts.create(unrelated)).isEqualTo(ArtifactMutation.CREATED);

            var pending = f.configuration.rebuilds().begin(request);
            long registered = f.version();
            assertThat(f.configuration.intents().compareAndSetClearingStop(request.originalScope(),
                    request.intent().intentRevision(), request.intent().desired()))
                    .isEqualTo(PipelineIntentStore.ClearingStopWrite.SAVED);
            assertThat(f.version()).isEqualTo(registered);
            assertCode(() -> artifacts.replace(view.id(), CanonicalHash.of(view), nextView),
                    IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
            assertThat(artifacts.get(view.id())).contains(view);
            var receipt = f.rebuilds().prepare(pending, f.node, TTL, AT);
            assertThat(f.configuration.rebuilds().complete(receipt).scope()).isEqualTo(request.targetScope());
            assertThat(artifacts.replace(view.id(), CanonicalHash.of(view), nextView)).isEqualTo(ArtifactMutation.REPLACED);
        });
    }

    @Test void aDriftedClearCannotRestoreUnprovenInputsOrBlockOtherWrites() {
        withFixture(f -> {
            var rows = SystemCollections.PIPELINES.on(f.config);
            var key = new Document("_id", "flow");
            var drifted = rows.find(key).first();
            assertThat(drifted).isNotNull();
            String driftedHash = drifted.getString("contentHash");
            f.advance("flow");
            var request = modelFullRequest(f);
            var artifacts = f.configuration.artifacts();
            var accepted = artifacts.get("flow").orElseThrow();
            var view = artifacts.get("reusable_view").orElseThrow();
            var editedView = new io.tapstate.core.model.ViewResource(view.id(), null, "order_id", null, null);
            var differentPipeline = new DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    metadata: {description: Another definition}
                    source: []
                    """);
            assertThat(driftedHash).isNotEqualTo(request.intent().desired().revision());
            // An older writer could leave this previously published row behind after accepting the clear.
            assertThat(rows.replaceOne(key, drifted).getModifiedCount()).isOne();
            long before = f.version();

            assertCode(() -> artifacts.delete("flow", driftedHash), IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
            assertCode(() -> artifacts.replace("flow", driftedHash, differentPipeline),
                    IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
            assertThat(f.version()).isEqualTo(before);
            assertThat(rows.find(key).first()).isEqualTo(drifted);
            assertThat(artifacts.get(view.id())).contains(view);

            assertThat(artifacts.replace(view.id(), CanonicalHash.of(view), editedView)).isEqualTo(ArtifactMutation.REPLACED);
            assertCode(() -> artifacts.replace("flow", driftedHash, accepted), IoError.PIPELINE_CLEAR_UNPROVEN);
            assertCode(() -> artifacts.writeAll(List.of(ArtifactWrite.replaceOnly(accepted, driftedHash),
                    ArtifactWrite.replaceOnly(view, CanonicalHash.of(editedView)))), IoError.PIPELINE_CLEAR_UNPROVEN);
            var independent = new io.tapstate.core.model.ViewResource("independent_view", null, "id", null, null);
            assertThat(artifacts.create(independent)).isEqualTo(ArtifactMutation.CREATED);
            assertThat(rows.find(key).first()).isEqualTo(drifted);
            assertThat(artifacts.get(view.id())).contains(editedView);
            assertThat(f.version()).isEqualTo(before + 2);
            assertThat(f.configuration.intents().load("flow")).contains(request.intent());
        });
    }

    @Test void rebuildAdmissionWaitsForTheStopCompletionPermit() {
        withFixture(f -> {
            f.advance("flow");
            var request = modelFullRequest(f);
            var intents = f.configuration.intents();
            var permit = new io.tapstate.spi.store.StopReservation.StopPermit(request.intent().intentRevision(),
                    request.originalStateEpoch() + 1, UUID.randomUUID());
            assertThat(intents.acquireStopCompletion(request.intent(), permit)).isTrue();
            var mapping = f.mapping();
            long version = f.version();
            assertCode(() -> f.configuration.rebuilds().begin(request), IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.mapping()).isEqualTo(mapping);
            assertThat(f.version()).isEqualTo(version);

            intents.releaseStopCompletion(request.intent(), permit);
            f.configuration.rebuilds().begin(request);
            assertThat(f.mapping().getString("phase")).isEqualTo("REBUILDING");
            assertCode(() -> intents.acquireStopCompletion(request.intent(), permit), IoError.PIPELINE_INTENT_FENCED);
        });
    }

    @Test void aPendingClearCanRestoreAMissingDependencyWithoutChangingValidOnes() {
        withFixture(f -> {
            f.advance("flow");
            var request = modelFullRequest(f);
            var artifacts = f.configuration.artifacts();
            var view = artifacts.get("reusable_view").orElseThrow();
            var target = artifacts.get("target").orElseThrow();
            var editedTarget = new SourceResource("target", null, "mongodb", Map.of("uri", "mongodb://changed.invalid/db"),
                    null, null, null, null);
            var wrongKind = new DslParser().parse("""
                    version: tapstate/v1
                    kind: transform
                    id: reusable_view
                    type: map
                    fields: { id: false }
                    """);

            var key = new Document("_id", view.id());
            assertThat(SystemCollections.VIEW_DEFINITIONS.on(f.config).deleteOne(key).getDeletedCount()).isOne();
            long before = f.version();
            var mapping = f.mapping();
            assertCode(() -> f.configuration.rebuilds().begin(request), IoError.PIPELINE_INTENT_FENCED);
            assertCode(() -> artifacts.create(wrongKind), IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
            assertThatThrownBy(() -> artifacts.writeAll(List.of(ArtifactWrite.createOnly(view),
                    ArtifactWrite.replaceOnly(editedTarget, CanonicalHash.of(target)))))
                    .isInstanceOfSatisfying(TapstateException.class, e -> {
                        assertThat(e.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
                        assertThat(e.args()).containsEntry("pipeline", "flow").containsEntry("id", "target");
                    });
            assertThat(f.version()).isEqualTo(before);
            assertThat(f.mapping()).isEqualTo(mapping);
            assertThat(artifacts.get(view.id())).isEmpty();
            assertThat(artifacts.get(target.id())).contains(target);

            assertThat(artifacts.create(view)).isEqualTo(ArtifactMutation.CREATED);
            assertThat(f.configuration.intents().load("flow")).contains(request.intent());
            var pending = f.configuration.rebuilds().begin(request);
            assertThat(pending.request()).isEqualTo(request);
        });
    }

    @Test void rebuildClaimsTheRevisionBeforeAlertWritesCanInvalidateInputValidation() {
        withFixture(f -> {
            var request = f.request(0);
            var writes = new AtomicInteger();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    var name = event.getCommandName();
                    if (!name.equals("findAndModify") && !name.equals("update")) return;
                    if (!event.getCommand().getString(name).getValue().equals("configuration_version")) return;
                    if (writes.incrementAndGet() == 1) {
                        // An independent writer commits just before the rebuild sends its first version write.
                        f.config.getCollection("configuration_version").updateOne(new Document("_id", "configuration"),
                                new Document("$inc", new Document("alertWriteFence", 1L)));
                    }
                }
            };
            try (var client = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(CONFIG.getReplicaSetUrl()))
                    .addCommandListener(listener).build())) {
                var store = observedRebuilds(f, client);
                long before = f.version();
                var first = store.begin(request);
                assertThat(store.begin(request).preparationId()).isEqualTo(first.preparationId());
                assertThat(writes).hasValue(1);
                assertThat(f.version()).isEqualTo(before + 1);
            }
        });
    }

    @Test void aRacingBeginRollsBackItsProvisionalRevisionAndReturnsTheWinner() {
        withFixture(f -> {
            var request = f.request(0);
            var winner = new java.util.concurrent.atomic.AtomicReference<PipelineRebuildPreparation>();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if (event.getCommandName().equals("findAndModify") && winner.get() == null) {
                        // Commit through a separate client between replay detection and the reservation.
                        winner.set(f.configuration.rebuilds().begin(request));
                    }
                }
            };
            try (var client = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(CONFIG.getReplicaSetUrl()))
                    .addCommandListener(listener).build())) {
                var before = f.version();
                var replay = observedRebuilds(f, client).begin(request);
                assertThat(winner.get()).isNotNull();
                assertThat(replay.preparationId()).isEqualTo(winner.get().preparationId());
                assertThat(f.version()).isEqualTo(before + 1);
            }
        });
    }

    private static MongoPipelineStateRebuilds observedRebuilds(Fixture f, MongoClient client) {
        var db = client.getDatabase(f.config.getName());
        var material = SystemCollections.CLUSTER_KEYS.on(f.config).find().first().getString("material");
        var cipher = SourceConfigCipherProvider.fixed(new SourceConfigCipher(java.util.Base64.getUrlDecoder().decode(material)));
        return new MongoPipelineStateRebuilds(client, db, "cluster-a", new MongoStorageBindingStore(client, db, cipher),
                new MongoConfigurationArtifactStore(client, db, cipher), ACTIVE);
    }

    private static MongoPipelineRetirements observedRetirements(Fixture f, MongoClient client) {
        var db = client.getDatabase(f.config.getName());
        var material = SystemCollections.CLUSTER_KEYS.on(f.config).find().first().getString("material");
        var cipher = SourceConfigCipherProvider.fixed(new SourceConfigCipher(java.util.Base64.getUrlDecoder().decode(material)));
        return new MongoPipelineRetirements(client, db, "cluster-a", new MongoStorageBindingStore(client, db, cipher),
                new MongoConfigurationArtifactStore(client, db, cipher), new MongoRequiredNoteStore(client, db, cipher), ACTIVE);
    }

    @Test void retirementClaimsTheRevisionBeforeAlertWritesCanInvalidateValidation() {
        withFixture(f -> {
            var notes = f.configuration.requiredNotes();
            notes.initialize(RequiredNoteOwner.forNode(1, new io.tapstate.core.model.PipelineNode("flow", "one"),
                    io.tapstate.core.model.PipelineNode.Purpose.CAPTURE, 1));
            notes.initialize(RequiredNoteOwner.forNode(1, new io.tapstate.core.model.PipelineNode("flow", "two"),
                    io.tapstate.core.model.PipelineNode.Purpose.SYNC, 1));
            var pipeline = f.configuration.artifacts().get("flow").orElseThrow();
            var request = new PipelineRetirementRequest("delete-under-alert-contention", f.scope,
                    CanonicalHash.of(pipeline), java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(f.advance("flow"), 0)));
            var phase = new java.util.concurrent.atomic.AtomicReference<>("begin");
            var beginWrites = new AtomicInteger();
            var completeWrites = new AtomicInteger();
            var versionFailures = new AtomicInteger();
            var completeScopeScans = new AtomicInteger();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    var name = event.getCommandName();
                    if ("complete".equals(phase.get()) && name.equals("find")
                            && event.getCommand().getString("find").getValue().equals("pdk_note_scopes")
                            && event.getCommand().getDocument("filter", new org.bson.BsonDocument()).containsKey("ownerKind")) {
                        completeScopeScans.incrementAndGet();
                    }
                    if (!name.equals("findAndModify") && !name.equals("update")) return;
                    if (!event.getCommand().getString(name).getValue().equals("configuration_version")) return;
                    int count = "begin".equals(phase.get())
                            ? beginWrites.incrementAndGet() : completeWrites.incrementAndGet();
                    if (count == 1) {
                        // An independent alert writer commits just before retirement sends its first version write.
                        f.config.getCollection("configuration_version").updateOne(new Document("_id", "configuration"),
                                new Document("$inc", new Document("alertWriteFence", 1L)));
                    }
                }
                @Override public void commandFailed(com.mongodb.event.CommandFailedEvent event) {
                    var name = event.getCommandName();
                    if (name.equals("findAndModify") || name.equals("update")) {
                        versionFailures.incrementAndGet();
                    }
                }
            };
            try (var client = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(CONFIG.getReplicaSetUrl()))
                    .addCommandListener(listener).build())) {
                var store = observedRetirements(f, client);
                long before = f.version();
                var pending = store.begin(request);
                assertThat(store.begin(request)).isEqualTo(pending);
                assertThat(beginWrites).hasValue(1);
                assertThat(versionFailures).hasValue(0);
                assertThat(f.version()).isEqualTo(before + 1);

                var receipt = f.domain.pipelineRetirements(f.business, ACTIVE).retire(pending, f.node);
                for (var token : notes.retirements(f.scope, request.operationId())) {
                    token.completeAfterVerifiedRelease();
                }

                phase.set("complete");
                var completed = store.complete(receipt);
                assertThat(store.complete(receipt)).isEqualTo(completed);
                assertThat(completeWrites).hasValue(1);
                assertThat(versionFailures).hasValue(0);
                // Complete scans pipeline note scopes once instead of repeating retirementScopes in the same snapshot.
                assertThat(completeScopeScans).hasValue(1);
                assertThat(f.version()).isEqualTo(before + 2);
                assertThat(f.configuration.artifacts().get("flow")).isEmpty();
            }
        });
    }

    @Test void aRacingRetirementBeginOrCompleteRollsBackItsProvisionalRevisionAndReturnsTheWinner() {
        withFixture(f -> {
            var notes = f.configuration.requiredNotes();
            notes.initialize(RequiredNoteOwner.forNode(1, new io.tapstate.core.model.PipelineNode("flow", "one"),
                    io.tapstate.core.model.PipelineNode.Purpose.CAPTURE, 1));
            var pipeline = f.configuration.artifacts().get("flow").orElseThrow();
            var request = new PipelineRetirementRequest("delete-race", f.scope,
                    CanonicalHash.of(pipeline), java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(f.advance("flow"), 0)));

            var badHash = new PipelineRetirementRequest("delete-bad-hash", f.scope,
                    "0".repeat(64), request.cache());
            long versionBeforeRefusal = f.version();
            assertCode(() -> f.configuration.retirements().begin(badHash), IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.version()).isEqualTo(versionBeforeRefusal);

            SystemCollections.CONFIGURATION_VERSION.on(f.config).updateOne(new Document("_id", "configuration"),
                    new Document("$set", new Document("revision", Long.MAX_VALUE - 2)));
            assertCode(() -> f.configuration.retirements().begin(request), IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.version()).isEqualTo(Long.MAX_VALUE - 2);
            SystemCollections.CONFIGURATION_VERSION.on(f.config).updateOne(new Document("_id", "configuration"),
                    new Document("$set", new Document("revision", versionBeforeRefusal)));

            var beginWinner = new java.util.concurrent.atomic.AtomicReference<PipelineRetirementPreparation>();
            var beginListener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if (event.getCommandName().equals("findAndModify") && beginWinner.get() == null) {
                        beginWinner.set(f.configuration.retirements().begin(request));
                    }
                }
            };
            try (var client = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(CONFIG.getReplicaSetUrl()))
                    .addCommandListener(beginListener).build())) {
                long before = f.version();
                var replay = observedRetirements(f, client).begin(request);
                assertThat(beginWinner.get()).isNotNull();
                assertThat(replay.request()).isEqualTo(beginWinner.get().request());
                assertThat(f.version()).isEqualTo(before + 1);
            }
            var pending = beginWinner.get();

            var receipt = f.domain.pipelineRetirements(f.business, ACTIVE).retire(pending, f.node);
            // Completing before private notes are released must fail and roll back the provisional revision.
            long beforeNoteRefusal = f.version();
            assertCode(() -> f.configuration.retirements().complete(receipt), IoError.NOTE_SCOPE_UNAVAILABLE);
            assertThat(f.version()).isEqualTo(beforeNoteRefusal);

            for (var token : notes.retirements(f.scope, request.operationId())) {
                token.completeAfterVerifiedRelease();
            }

            long versionBeforeCompleteSaturation = f.version();
            SystemCollections.CONFIGURATION_VERSION.on(f.config).updateOne(new Document("_id", "configuration"),
                    new Document("$set", new Document("revision", Long.MAX_VALUE - 1)));
            assertCode(() -> f.configuration.retirements().complete(receipt), IoError.DOCUMENT_UNREADABLE);
            assertThat(f.version()).isEqualTo(Long.MAX_VALUE - 1);
            assertThat(f.configuration.artifacts().get("flow")).isPresent();
            SystemCollections.CONFIGURATION_VERSION.on(f.config).updateOne(new Document("_id", "configuration"),
                    new Document("$set", new Document("revision", versionBeforeCompleteSaturation)));

            var completeWinner = new java.util.concurrent.atomic.AtomicReference<PipelineRetirementResult>();
            var completeListener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if (event.getCommandName().equals("findAndModify") && completeWinner.get() == null) {
                        completeWinner.set(f.configuration.retirements().complete(receipt));
                    }
                }
            };
            try (var client = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(CONFIG.getReplicaSetUrl()))
                    .addCommandListener(completeListener).build())) {
                var observed = observedRetirements(f, client);
                var observedPending = observed.pending(f.scope, request.operationId()).orElseThrow();
                var observedReceipt = f.domain.pipelineRetirements(f.business, ACTIVE).retire(observedPending, f.node);
                long before = f.version();
                var replay = observed.complete(observedReceipt);
                assertThat(completeWinner.get()).isNotNull();
                assertThat(replay).isEqualTo(completeWinner.get());
                assertThat(f.version()).isEqualTo(before + 1);
            }
        });
    }

    @Test void retiringPipelineDisplayHeadersPreserveIntentWithoutOpeningCache() {
        withFixture(f -> {
            f.initial("active");
            var pipeline = f.configuration.artifacts().get("flow").orElseThrow();
            var intent = f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(f.scope, intent.intentRevision(),
                    new DesiredState("flow", PipelineState.STOPPED, CanonicalHash.of(pipeline), false))).isTrue();
            var request = new PipelineRetirementRequest("delete-display", f.scope,
                    CanonicalHash.of(pipeline), java.util.Optional.of(new PipelineRetirementRequest.CacheOriginal(f.advance("flow"), 0)));
            assertThat(f.configuration.pipelineDeletionSnapshot("missing-pipeline", true)).isNull();
            var activeSnap = f.configuration.pipelineDeletionSnapshot("flow", true);
            assertThat(activeSnap).isNotNull();
            assertThat(activeSnap.mapping().phase()).isEqualTo(PipelineStateMapping.Phase.ACTIVE);
            assertThat(activeSnap.preparation().phase()).isEqualTo(PipelinePreparation.Phase.COMPLETE);
            assertThat(activeSnap.intent()).isPresent();
            assertThat(activeSnap.artifact()).contains(pipeline);
            assertThat(f.configuration.pipelineDeletionSnapshot("flow", false).artifact()).isEmpty();
            f.configuration.retirements().begin(request);
            var retiringSnap = f.configuration.pipelineDeletionSnapshot("flow", true);
            assertThat(retiringSnap).isNotNull();
            assertThat(retiringSnap.mapping().phase()).isEqualTo(PipelineStateMapping.Phase.RETIRING);
            assertThat(retiringSnap.artifact()).contains(pipeline);

            var solo = f.configuration.pipelineDisplayHeadersBeforeCache(List.of("flow"), f.business);
            assertThat(solo).containsKey("flow");
            assertThat(solo.get("flow").mapping().phase()).isEqualTo(PipelineStateMapping.Phase.RETIRING);
            assertThat(solo.get("flow").desired()).contains(new DesiredState("flow", PipelineState.STOPPED, CanonicalHash.of(pipeline), false));

            var page = List.of("active", "flow");
            var before = f.configuration.pipelineDisplayHeadersBeforeCache(page, f.business);
            assertThat(before).containsKeys("active", "flow");
            assertThat(before.get("flow").mapping().phase()).isEqualTo(PipelineStateMapping.Phase.RETIRING);
            var after = f.configuration.pipelineDisplayHeadersAfterCache(page, List.of("active"), before);
            assertThat(after).containsKeys("active", "flow");
            assertThat(after.get("flow").mapping().phase()).isEqualTo(PipelineStateMapping.Phase.RETIRING);
            assertThat(after.get("flow").desired()).contains(new DesiredState("flow", PipelineState.STOPPED, CanonicalHash.of(pipeline), false));
        });
    }

    @Test void cacheRebuildAndRetirementClaimIdentityBeforeAuthWritesAndKeepCatalogOutsideTransactions() {
        withFixture(f -> {
            var pending = f.pending(0);
            var inTransaction = new java.util.concurrent.atomic.AtomicBoolean();
            var injectAuthWrite = new java.util.concurrent.atomic.AtomicBoolean(true);
            var identityWrites = new AtomicInteger();
            var identityFailures = new AtomicInteger();
            var inTxCatalog = new AtomicInteger();
            var cacheListener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    var name = event.getCommandName();
                    var cmd = event.getCommand();
                    if (cmd.getBoolean("startTransaction", org.bson.BsonBoolean.FALSE).getValue()) {
                        inTransaction.set(true);
                    }
                    if ((name.equals("listCollections") || name.equals("listIndexes")) && inTransaction.get()) {
                        inTxCatalog.incrementAndGet();
                    }
                    if ((name.equals("findAndModify") || name.equals("update"))
                            && cmd.getString(name).getValue().equals("cache_identity")) {
                        int count = identityWrites.incrementAndGet();
                        if (count == 1 && injectAuthWrite.compareAndSet(true, false)) {
                            // Simulate an independent Cloud auth_verify advancing authWriteFence on cache_identity.
                            f.cache.getCollection("cache_identity").updateOne(new Document("_id", "cluster"),
                                    new Document("$inc", new Document("authWriteFence", 1L)));
                        }
                    }
                }
                @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event) {
                    var name = event.getCommandName();
                    if (name.equals("commitTransaction") || name.equals("abortTransaction")) {
                        inTransaction.set(false);
                    }
                }
                @Override public void commandFailed(com.mongodb.event.CommandFailedEvent event) {
                    var name = event.getCommandName();
                    if (name.equals("commitTransaction") || name.equals("abortTransaction")) {
                        inTransaction.set(false);
                    }
                    if (name.equals("findAndModify") || name.equals("update")) {
                        identityFailures.incrementAndGet();
                    }
                }
            };
            try (var observedCache = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(CACHE.getReplicaSetUrl()))
                    .addCommandListener(cacheListener).build())) {
                var observedDb = observedCache.getDatabase(f.cache.getName());
                var rebuilds = new MongoCachePipelineRebuilds(observedCache, observedDb, f.business, ACTIVE,
                        MongoRateHistoryStore.DEFAULT_RETENTION);
                long fenceBeforePrepare = cacheClaimAdmissionFence(f);
                var receipt = rebuilds.prepare(pending, f.node, TTL, AT);
                assertCacheIdentityAndCatalogCounts(f, identityWrites, identityFailures, inTxCatalog, 1, fenceBeforePrepare + 1);

                // Replaying an already-prepared rebuild neither writes cache_identity nor runs in-tx catalog calls.
                identityWrites.set(0);
                var replayed = rebuilds.prepare(pending, f.node, TTL, AT.plusSeconds(1));
                assertThat(replayed.claim()).isEqualTo(receipt.claim());
                assertCacheIdentityAndCatalogCounts(f, identityWrites, identityFailures, inTxCatalog, 0, fenceBeforePrepare + 1);

                // Completing the rebuild reserves CONFIG revision before alert writes and keeps CACHE receipt check read-only.
                verifyConfigRebuildCompletion(f, pending, rebuilds, identityWrites, inTxCatalog);

                // Now retire generation 2 under concurrent authWriteFence contention on cache_identity.
                var pipeline = f.configuration.artifacts().get("flow").orElseThrow();
                var targetScope = pending.request().targetScope();
                var currentIntent = f.configuration.intents().load("flow").orElseThrow();
                assertThat(f.configuration.intents().compareAndSet(targetScope, currentIntent.intentRevision(),
                        new DesiredState("flow", PipelineState.STOPPED, CanonicalHash.of(pipeline), false))).isTrue();
                var deleteRequest = new PipelineRetirementRequest("delete-under-auth-contention", targetScope,
                        CanonicalHash.of(pipeline), java.util.Optional.of(
                                new PipelineRetirementRequest.CacheOriginal(receipt.claim(), receipt.checkpointEpoch())));
                var deletePending = f.configuration.retirements().begin(deleteRequest);
                var retirements = new MongoCachePipelineRetirements(observedCache, observedDb, f.business, ACTIVE);

                // Read-only completed() before retire must never write cache_identity or run in-tx catalog calls.
                identityWrites.set(0);
                identityFailures.set(0);
                inTxCatalog.set(0);
                assertThat(retirements.completed(deletePending, f.node)).isEmpty();
                assertCacheIdentityAndCatalogCounts(f, identityWrites, identityFailures, inTxCatalog, 0, fenceBeforePrepare + 1);

                // Actual retire() acquires cache_identity atomically on first command without WriteConflict or in-tx catalog I/O.
                injectAuthWrite.set(true);
                long fenceBeforeRetire = cacheClaimAdmissionFence(f);
                var deleteReceipt = retirements.retire(deletePending, f.node);
                assertCacheIdentityAndCatalogCounts(f, identityWrites, identityFailures, inTxCatalog, 1, fenceBeforeRetire + 1);

                // Post-retire completed() and requireCurrentReceipt() must never write cache_identity or run in-tx catalog calls.
                identityWrites.set(0);
                identityFailures.set(0);
                inTxCatalog.set(0);
                assertThat(retirements.completed(deletePending, f.node)).isPresent();
                MongoCachePipelineRetirements.requireCurrentReceipt(deleteReceipt, f.node);
                MongoCachePipelineRetirements.requireCurrentReceipt(deleteReceipt);
                assertCacheIdentityAndCatalogCounts(f, identityWrites, identityFailures, inTxCatalog, 0, fenceBeforeRetire + 1);
            }
        });
    }

    private void assertCacheIdentityAndCatalogCounts(Fixture f, AtomicInteger identityWrites,
            AtomicInteger identityFailures, AtomicInteger inTxCatalog, int expectedWrites, long expectedFence) {
        assertThat(identityWrites).hasValue(expectedWrites);
        assertThat(identityFailures).hasValue(0);
        assertThat(inTxCatalog).hasValue(0);
        assertThat(cacheClaimAdmissionFence(f)).isEqualTo(expectedFence);
    }

    private void verifyConfigRebuildCompletion(Fixture f, PipelineRebuildPreparation pending,
            MongoCachePipelineRebuilds rebuilds, AtomicInteger identityWrites, AtomicInteger inTxCatalog) {
        var configWrites = new AtomicInteger();
        var configFailures = new AtomicInteger();
        var configListener = new com.mongodb.event.CommandListener() {
            @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                var name = event.getCommandName();
                if ((name.equals("findAndModify") || name.equals("update"))
                        && event.getCommand().getString(name).getValue().equals("configuration_version")
                        && configWrites.incrementAndGet() == 1) {
                    f.config.getCollection("configuration_version").updateOne(new Document("_id", "configuration"),
                            new Document("$inc", new Document("alertWriteFence", 1L)));
                }
            }
            @Override public void commandFailed(com.mongodb.event.CommandFailedEvent event) {
                var name = event.getCommandName();
                if (name.equals("findAndModify") || name.equals("update")) {
                    configFailures.incrementAndGet();
                }
            }
        };
        try (var observedConfig = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                .applyConnectionString(new com.mongodb.ConnectionString(CONFIG.getReplicaSetUrl()))
                .addCommandListener(configListener).build())) {
            var configRebuilds = observedRebuilds(f, observedConfig);
            var observedPending = configRebuilds.pending("flow", pending.request().inputs(),
                    pending.request().dependencyHashes()).orElseThrow();
            var observedReceipt = rebuilds.prepare(observedPending, f.node, TTL, AT);
            long versionBefore = f.version();
            var completedRebuild = configRebuilds.complete(observedReceipt);
            assertThat(completedRebuild.scope()).isEqualTo(pending.request().targetScope());
            assertThat(configRebuilds.complete(observedReceipt)).isEqualTo(completedRebuild);
            assertThat(configWrites).hasValue(1);
            assertThat(configFailures).hasValue(0);
            assertThat(f.version()).isEqualTo(versionBefore + 1);
            assertThat(identityWrites).hasValue(0);
            assertThat(inTxCatalog).hasValue(0);
        }
    }

    @Test void racingCacheRebuildAndRefusalRollBackProvisionalClaimAdmissionFence() {
        withFixture(f -> {
            var pending = f.pending(0);
            long beforeSaturation = cacheClaimAdmissionFence(f);
            SystemCollections.CACHE_IDENTITY.on(f.cache).updateOne(new Document("_id", "cluster"),
                    new Document("$set", new Document("claimAdmissionFence", Long.MAX_VALUE - 1)));
            assertCode(() -> f.rebuilds().prepare(pending, f.node, TTL, AT), IoError.CACHE_BUSINESS_FENCED);
            assertThat(cacheClaimAdmissionFence(f)).isEqualTo(Long.MAX_VALUE - 1);
            SystemCollections.CACHE_IDENTITY.on(f.cache).updateOne(new Document("_id", "cluster"),
                    new Document("$set", new Document("claimAdmissionFence", beforeSaturation)));

            var winner = new java.util.concurrent.atomic.AtomicReference<PipelineRebuildReceipt>();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if (event.getCommandName().equals("findAndModify")
                            && event.getCommand().getString("findAndModify").getValue().equals("cache_identity")
                            && winner.get() == null) {
                        winner.set(f.rebuilds().prepare(pending, f.node, TTL, AT));
                    }
                }
            };
            try (var observedCache = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(CACHE.getReplicaSetUrl()))
                    .addCommandListener(listener).build())) {
                var rebuilds = new MongoCachePipelineRebuilds(observedCache, observedCache.getDatabase(f.cache.getName()),
                        f.business, ACTIVE, MongoRateHistoryStore.DEFAULT_RETENTION);
                long before = cacheClaimAdmissionFence(f);
                var replay = rebuilds.prepare(pending, f.node, TTL, AT);
                assertThat(winner.get()).isNotNull();
                assertThat(replay.claim()).isEqualTo(winner.get().claim());
                assertThat(cacheClaimAdmissionFence(f)).isEqualTo(before + 1);
            }
        });
    }

    private static long cacheClaimAdmissionFence(Fixture f) {
        return SystemCollections.CACHE_IDENTITY.on(f.cache).find(new Document("_id", "cluster")).first()
                .getLong("claimAdmissionFence");
    }

    @Test void saturationAtBeginReservesBothOriginalMappingWrites() {
        withFixture(f -> {
            SystemCollections.OPERATOR_GENERATIONS.on(f.config).updateOne(new Document("_id","flow"),new Document("$set",new Document("noteWriteFence",Long.MAX_VALUE-2)));
            var before=f.mapping();long version=f.version();var request=f.request(0);
            assertCode(() -> f.configuration.rebuilds().begin(request),IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.mapping()).isEqualTo(before);assertThat(f.version()).isEqualTo(version);
        });
    }
    @Test void saturationAtBeginReservesTheCompletionIntentIncrement() {
        withFixture(f -> {
            SystemCollections.PIPELINE_INTENTS.on(f.config).updateOne(new Document("_id","flow"),new Document("$set",new Document("intentRevision",Long.MAX_VALUE-1)));
            var before=f.mapping();long version=f.version();var request=f.request(0);
            assertCode(() -> f.configuration.rebuilds().begin(request),IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.mapping()).isEqualTo(before);assertThat(f.version()).isEqualTo(version);
        });
    }
    @Test void saturationAtBeginReservesTwoConfigurationVersionAdvances() {
        withFixture(f -> {
            SystemCollections.CONFIGURATION_VERSION.on(f.config).updateOne(new Document("_id","configuration"),new Document("$set",new Document("revision",Long.MAX_VALUE-2)));
            var before=f.mapping();long version=f.version();var request=f.request(0);
            assertCode(() -> f.configuration.rebuilds().begin(request),IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.mapping()).isEqualTo(before);assertThat(f.version()).isEqualTo(version);
        });
    }
    @Test void saturationNeverPublishesAnUnreadableConfigurationVersion() {
        withFixture(f -> {
            SystemCollections.CONFIGURATION_VERSION.on(f.config).updateOne(new Document("_id","configuration"),new Document("$set",new Document("revision",Long.MAX_VALUE-1)));
            var source=new SourceResource("unrelated",null,"mongodb",Map.of("uri","mongodb://other.invalid/db"),null,null,null,null);
            assertCode(() -> f.configuration.artifacts().create(source),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.configuration.artifacts().get(source.id())).isEmpty();assertThat(f.version()).isEqualTo(Long.MAX_VALUE-1);
        });
    }

    @Test void nonemptyDirectSourceInputsAreSeededOnlyInTheConfirmedSuccessor() {
        withFixture(f -> {
            var source=new SourceResource("input",null,"mongodb",Map.of("uri","mongodb://input.invalid/db","password","secret-sentinel"),io.tapstate.core.model.SourceMode.CDC,
                    List.of(io.tapstate.core.model.TableRef.literal("orders")),null,null);
            var pipeline=new io.tapstate.core.model.PipelineResource("flow",null,List.of(io.tapstate.core.model.SourceRef.spec(source.id(),false)),null,null,null,null,null);
            f.configuration.artifacts().saveAll(List.of(source,pipeline));var held=f.configuration.intents().load("flow").orElseThrow();
            f.configuration.intents().compareAndSet(f.scope,held.intentRevision(),new DesiredState("flow",PipelineState.RUNNING,CanonicalHash.of(pipeline),false));
            var current=f.configuration.intents().load("flow").orElseThrow();
            var target=new PipelineIntentScope(f.scope.clusterId(),f.scope.bindingVersion(),f.scope.cacheIncarnation(),"flow",2);
            var inputs=PipelinePreparationInputs.of(target,pipeline,Map.of(source.id(),source),Map.of(source.id(),java.util.Set.of("orders")));
            var claim=f.domain.workloadClaims(f.business).readPipeline(f.scope).orElseThrow().claim();
            var request=new PipelineRebuildRequest("direct-rebuild",current,WorkloadClaimFence.from(claim),0,inputs);
            var pending=f.configuration.rebuilds().begin(request);var receipt=f.rebuilds().prepare(pending,f.node,TTL,AT);
            assertThat(inputs.directChannels()).hasSize(1);
            assertThat(SystemCollections.DIRECT_CHANNEL_OFFSETS.on(f.cache).find().first())
                    .containsEntry("_id",MongoDirectChannelRecords.id(inputs.directChannels().getFirst().context()));
            assertThat(SystemCollections.DIRECT_CHANNEL_OFFSETS.on(f.cache).find().first().toJson()).doesNotContain("secret-sentinel","input.invalid");
            assertThat(f.configuration.rebuilds().complete(receipt).scope()).isEqualTo(request.targetScope());
            f.domain.pipelinePreparations(f.business,ACTIVE).verifySources(request.targetScope(),inputs);
        });
    }

    @Test void rebuildingADetachesOnlyAAndAllowsBToKeepAdvancingItsSharedConsumer() {
        withFixture(f -> {
            f.initial("independent");var aFence=f.advance("flow");var bFence=f.advance("independent");
            var initial=CaptureHistoryFixture.expired(f.cache,f.business,"capture","shared",OWNER,1,TTL);
            CaptureHistoryFixture.shared(f.cache,f.business,initial,"shared","retention");
            var capture=WorkloadClaimFence.from(f.domain.workloadClaims(f.business).acquire(new WorkloadClaimKey(f.scope.clusterId(),WorkloadClaimType.CAPTURE,"capture"),OWNER,1,TTL).claim());
            var srs=f.domain.srs(f.business,ACTIVE);srs.chains().prepare("shared","retention",capture);
            var a=new SrsConsumerContext(new SrsConsumerKey("shared","flow","input"),1);var b=new SrsConsumerContext(new SrsConsumerKey("shared","independent","input"),1);
            srs.consumers().attach(a,0,java.util.Set.of("orders"),aFence).orElseThrow();srs.consumers().attach(b,0,java.util.Set.of("orders"),bFence).orElseThrow();
            var pending=f.pending(0);var before=f.snapshot();
            assertCode(() -> f.rebuilds().prepare(pending,f.node,TTL,AT),IoError.PIPELINE_STATE_REBUILD_REQUIRED);assertThat(f.snapshot()).isEqualTo(before);
            srs.consumers().detach(a,1,aFence).orElseThrow();var receipt=f.rebuilds().prepare(pending,f.node,TTL,AT);
            assertThat(srs.consumers().startReadingAfter(b,1,0,"orders",0,bFence)).isTrue();
            assertThat(srs.consumers().advanceReadSequence(b,1,"orders",12,bFence)).isTrue();var bProgress=srs.consumers().progress(b);
            var chain=SystemCollections.SRS_CHAINS.on(f.cache).find(new Document("_id","shared")).first();
            f.configuration.rebuilds().complete(receipt);
            assertThat(srs.consumers().progress(b)).isEqualTo(bProgress);assertThat(SystemCollections.SRS_CHAINS.on(f.cache).find(new Document("_id","shared")).first()).isEqualTo(chain);
            assertThat(chain).containsEntry("consumerCount",1L);assertThat(srs.consumers().attached("shared").consumers()).hasSize(1);
        });
    }

    @Test void lossAfterTheActualCacheCheckpointWriteRollsBackTheWholeReplacement() {
        withFixture(f -> {
            var models = f.domain.pipelineDerivedSchemas(f.scope, f.advance("flow"), ACTIVE);
            models.record("flow", "source.orders", Map.of("id", "bigint"), "statement", "sources", "derivation");
            models.pin("flow", "source.orders", 0);
            var pending=f.pending(0);var before=f.snapshot();
            try(var witness=new MongoCommandWitness(CACHE.getReplicaSetUrl(),f.cache.getName(),"update","pipeline_state")) {
                var store=new MongoCachePipelineRebuilds(witness.client,witness.database,f.business,witness::refuseAfterCommand,MongoRateHistoryStore.DEFAULT_RETENTION);
                assertCode(() -> store.prepare(pending,f.node,TTL,AT),IoError.CACHE_BUSINESS_FENCED);witness.requireCommand();
            }
            assertThat(f.snapshot()).isEqualTo(before);f.configuration.rebuilds().requirePending(pending);
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"pipelineRebuild","pipelineRebuild.issuerNode.resourceId","pipelineRebuild.unexpected","pipelineRebuild.checkpointEpoch","pipelineRebuild.runtimeWriteFence"})
    void anotherFullRejectsDamagedPreviousTransitionFacts(String path) {
        withFixture(f -> {
            var first=f.pending(0);f.configuration.rebuilds().complete(f.rebuilds().prepare(first,f.node,TTL,AT));
            var next=f.pending(1);
            f.claims().updateOne(new Document("_id.resourceId","flow"),new Document("$set",new Document(path,path.endsWith("checkpointEpoch")||path.endsWith("runtimeWriteFence") ? 100L : "damaged")));
            var before=f.snapshot();
            assertCode(() -> f.rebuilds().prepare(next,f.node,TTL,AT),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void anotherFullPreservesTheCurrentTopologyAfterALegalClaimAcquire() {
        withFixture(f -> {
            f.domain.workloadClaims(f.business).acquirePipeline(f.scope,OWNER,7,TTL);
            var first=f.pending(0);f.configuration.rebuilds().complete(f.rebuilds().prepare(first,f.node,TTL,AT));
            var acquired=f.domain.workloadClaims(f.business).acquirePipeline(first.request().targetScope(),OWNER,0,TTL);
            assertThat(acquired.acquired()).isTrue();assertThat(acquired.claim().topologyRevision()).isZero();
            var next=f.pending(1);var receipt=f.rebuilds().prepare(next,f.node,TTL,AT);
            assertThat(receipt.claim().topologyRevision()).isZero();assertThat(receipt.claim().claimGeneration()).isEqualTo(acquired.claim().claimGeneration()+1);
        });
    }

    @Test void fabricatedPreparationIsRefusedBeforeAnyAccessorRuns() {
        withFixture(f -> {
            var calls=new AtomicInteger(); PipelineRebuildPreparation fake=new PipelineRebuildPreparation() {
                public PipelineRebuildRequest request(){calls.incrementAndGet();return null;}
                public String preparationId(){calls.incrementAndGet();return null;}
                public String previousPreparationId(){calls.incrementAndGet();return null;}
                public String confirmationHash(){calls.incrementAndGet();return null;}
            };
            var before=f.snapshot();assertCode(() -> f.rebuilds().prepare(fake,f.node,TTL,AT),IoError.PIPELINE_INTENT_FENCED);
            assertThat(calls).hasValue(0);assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    /** A late write from the replaced generation, refused at the claim compare-and-set or, once its lease ran out, at the proof. */
    private static void assertLateWriteRefused(Runnable action) {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(TapstateException.class,
                e -> assertThat(e.code()).isIn(IoError.WORKLOAD_CLAIM_FENCED,IoError.CACHE_BUSINESS_FENCED));
    }
    private static void assertCode(Runnable action,io.tapstate.core.common.TapstateErrorCode expected) {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(TapstateException.class,e -> assertThat(e.code()).isEqualTo(expected));
    }
    @ParameterizedTest @org.junit.jupiter.params.provider.CsvSource({"false,false","false,true","true,false","true,true"})
    void originalDirectEvidenceDoesNotAdoptSuccessorReadMode(boolean wasDirect,boolean successorDirect) {
        withFixture(f -> {
            var source=new SourceResource("input",null,"postgres",Map.of("host","input.invalid"),
                    io.tapstate.core.model.SourceMode.CDC,List.of(io.tapstate.core.model.TableRef.literal("orders")),null,null);
            var oldSettings=new io.tapstate.core.model.Settings(null,null,null,null,
                    wasDirect?io.tapstate.core.model.ReadMode.SNAPSHOT_AND_CDC:io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY,null);
            var oldPipeline=new io.tapstate.core.model.PipelineResource("private",null,
                    List.of(io.tapstate.core.model.SourceRef.spec("input",false)),null,null,null,oldSettings,null);
            f.configuration.artifacts().saveAll(List.of(source,oldPipeline));
            var old=new PipelineIntentScope(f.scope.clusterId(),f.scope.bindingVersion(),f.scope.cacheIncarnation(),"private",1);
            var selected=Map.of("input",java.util.Set.of("orders"));
            var initial=PipelinePreparationInputs.of(old,oldPipeline,Map.of("input",source),selected);
            f.configuration.intents().compareAndSet(old,0,new DesiredState("private",PipelineState.RUNNING,CanonicalHash.of(oldPipeline),false));
            var creation=((FirstPipelineCreationResult.Issued)f.configuration.preparations().issueFirstCreate(old,f.node,initial)).creation();
            var prep=f.domain.pipelinePreparations(f.business,ACTIVE);
            f.configuration.preparations().complete(prep.seed(prep.reserveFirst(creation,TTL),f.configuration.preparations(),AT));
            var pipeline=new io.tapstate.core.model.PipelineResource("private",null,oldPipeline.sources(),null,null,null,
                    new io.tapstate.core.model.Settings(null,null,null,null,successorDirect?io.tapstate.core.model.ReadMode.SNAPSHOT_AND_CDC:io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY,null),null);
            f.configuration.artifacts().saveAll(List.of(pipeline));
            var before=f.configuration.intents().load("private").orElseThrow();
            f.configuration.intents().compareAndSet(old,before.intentRevision(),new DesiredState("private",PipelineState.RUNNING,CanonicalHash.of(pipeline),true,null,true,0L));
            var intent=f.configuration.intents().load("private").orElseThrow();
            var target=new PipelineIntentScope(old.clusterId(),old.bindingVersion(),old.cacheIncarnation(),old.pipelineId(),2);
            var next=PipelinePreparationInputs.of(target,pipeline,Map.of("input",source),selected);
            assertThat(next.directChannels()).hasSize(successorDirect?1:0);
            var claim=f.domain.workloadClaims(f.business).read(new WorkloadClaimKey(old.clusterId(),WorkloadClaimType.PIPELINE_ACTUATION,"private")).orElseThrow().claim();
            var pending=f.configuration.rebuilds().begin(new PipelineRebuildRequest("read-mode-change",intent,WorkloadClaimFence.from(claim),0,next));
            var expected=wasDirect?java.util.Set.of("input"):java.util.Set.<String>of();
            assertThat(f.rebuilds().originalDirectSources(pending,f.node)).isEqualTo(expected);
            var receipt=f.rebuilds().prepare(pending,f.node,TTL,AT);
            assertThat(f.rebuilds().originalDirectSources(pending,f.node)).isEqualTo(expected);
            assertThat(SystemCollections.DIRECT_CHANNEL_OFFSETS.on(f.cache).countDocuments(new Document("_id.scope",MongoPipelinePreparationFacts.scope(target)))).isEqualTo(successorDirect?1L:0L);
            f.configuration.rebuilds().complete(receipt);
        });
    }

    @Test void clearingStopRebuildCarriesLastIncrementalEventAndRetirementReclaimsIt() {
        withFixture(f -> {
            Instant t1 = Instant.parse("2026-12-14T10:00:00Z");
            Instant t2 = Instant.parse("2026-12-14T10:05:00Z");
            var watermark = io.tapstate.core.lifecycle.LastIncrementalEvent.of(Map.of("src_a", t1, "src_b", t2));
            f.states().updateOne(new Document("_id", "flow"),
                    new Document("$set", new Document("stateJson", "STOPPED")));
            long initialEpoch = f.state().getLong("epoch");
            var initialClaim = WorkloadClaimFence.from(f.domain.workloadClaims(f.business).readPipeline(f.scope).orElseThrow().claim());
            var gen1Obs = f.domain.pipelineObservations(f.scope, initialClaim, ACTIVE);
            gen1Obs.save(new Observation("flow", PipelineState.STOPPED, Map.of(), Map.of(), Map.of(), null,
                    AT, List.of(), null, watermark), initialEpoch);
            assertThat(gen1Obs.read("flow").orElseThrow().lastIncrementalEvent()).isEqualTo(watermark);

            // Clearing stop rebuild transitions gen 1 -> gen 2 and reaps gen 1 observations; watermark must survive.
            var pending = f.pending(initialEpoch);
            var receipt = f.rebuilds().prepare(pending, f.node, TTL, AT.plusSeconds(5));
            f.configuration.rebuilds().complete(receipt);

            var nextScope = new PipelineIntentScope(f.scope.clusterId(), f.scope.bindingVersion(),
                    f.scope.cacheIncarnation(), "flow", f.scope.stateGeneration() + 1);
            var gen2Obs = f.domain.pipelineObservations(nextScope);
            var afterClear = gen2Obs.read("flow").orElseThrow();
            assertThat(afterClear.state()).isEqualTo(PipelineState.STOPPED);
            assertThat(afterClear.lastIncrementalEvent()).isEqualTo(watermark);
            assertThat(gen2Obs.latestIncrementalEvent("flow")).contains(watermark);

            // Pipeline deletion/retirement must reclaim the observation and its lastIncrementalEvent.
            var pipeline = f.configuration.artifacts().get("flow").orElseThrow();
            var claim = f.domain.workloadClaims(f.business).readPipeline(nextScope).orElseThrow().claim();
            var originalCache = new PipelineRetirementRequest.CacheOriginal(
                    WorkloadClaimFence.from(claim), f.state().getLong("epoch"));
            var retirement = f.configuration.retirements().begin(new PipelineRetirementRequest(
                    "delete-after-clear", nextScope, CanonicalHash.of(pipeline), java.util.Optional.of(originalCache)));
            f.configuration.retirements().complete(f.domain.pipelineRetirements(f.business, ACTIVE).retire(retirement, f.node));

            assertThat(f.configuration.artifacts().get("flow")).isEmpty();
            assertThat(SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.cache)
                    .countDocuments(new Document("pipelineId", "flow"))).isZero();
        });
    }

    private static void withFixture(Scenario scenario) { withFixture(false, scenario); }
    private static void withFixture(boolean shared, Scenario scenario) {
        withFixture(CONFIG::getReplicaSetUrl, CACHE::getReplicaSetUrl, shared, scenario);
    }

    static void withFixture(Function<String, String> configUri, Function<String, String> cacheUri, boolean shared, Scenario scenario) {
        String suffix=UUID.randomUUID().toString().replace("-","");String configName="rebuild_cfg_"+suffix,cacheName="rebuild_cache_"+suffix;
        try(var configClient=MongoClients.create(configUri.apply(configName));var cacheClient=MongoClients.create(cacheUri.apply(cacheName))) {
            var cfg=configClient.getDatabase(configName);var cache=cacheClient.getDatabase(cacheName);
            var settings=new MongoConnectionSettings(configUri.apply(configName),null,Duration.ofSeconds(5));
            var connection=new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,cacheUri.apply(cacheName),cacheName,null);
            try(var configuration=MongoConfigurationBootstrap.prepare(settings,"cluster-a","installation-a","setup-a",1);
                var domain=MongoCacheDomain.connect(connection,Duration.ofSeconds(5),"rebuild-test")) {
                var master=new SourceResource(StorageBinding.defaultSourceId(StorageBinding.Mode.OP),null,"mongodb",Map.of("uri","mongodb://master.invalid/master"),null,null,null,null);
                configuration.bindings().commit(new StorageSetupScope("cluster-a","installation-a","setup-a",1),StorageBinding.Mode.OP,connection,master);
                var business=configuration.bindings().cachePreparation().orElseThrow().businessScope();
                domain.prepareAuth(new CacheAuthScope(business.clusterId(),business.bindingVersion(),StorageBinding.Mode.OP,business.cacheIncarnation(),1),"auth-a",ACTIVE);
                try(var session=cacheClient.startSession()) {
                    session.startTransaction(TransactionOptions.builder().readConcern(ReadConcern.LOCAL).build());
                    new MongoCacheMetadataStructure(cache,MongoRateHistoryStore.DEFAULT_RETENTION).prepareBusinessInTransaction(session,ACTIVE);session.commitTransaction();
                }
                SystemCollections.CACHE_IDENTITY.on(cache).updateOne(new Document("_id","cluster"),new Document("$set",new Document("businessPhase","READY").append("businessPreparationId","business-a").append("claimAdmissionFence",0L)));
                SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(cache).insertOne(new Document("_id","business").append("installedVersion",1).append("phase","READY").append("epoch",1L).append("operationId","business-a"));
                var node=WorkloadClaimFence.from(domain.workloadClaims(business).acquire(new WorkloadClaimKey("cluster-a",WorkloadClaimType.NODE_SESSION,OWNER.nodeId()),OWNER,0,TTL).claim());
                var scope=new PipelineIntentScope(business.clusterId(),business.bindingVersion(),business.cacheIncarnation(),"flow",1);
                var fixture=new Fixture(configuration,cfg,cacheClient,cache,domain,connection,business,scope,node);
                if (shared) fixture.initialSharedSource(); else fixture.initial("flow");
                scenario.run(fixture);
            } finally {cfg.drop();cache.drop();}
        } catch(RuntimeException|Error failure){throw failure;}catch(Exception failure){throw new AssertionError(failure);}
    }
    record Fixture(MongoConfigurationDomain configuration,MongoDatabase config,MongoClient cacheClient,MongoDatabase cache,MongoCacheDomain domain,
            StorageBinding.Connection connection,CacheBusinessScope business,PipelineIntentScope scope,WorkloadClaimFence node) {
        void initialSharedSource() { initialSharedSource("flow"); }
        void initialSharedSource(String id) {
            var source = new SourceResource("input", null, "mongodb", Map.of("uri", "mongodb://input.invalid/db"),
                    io.tapstate.core.model.SourceMode.CDC, List.of(io.tapstate.core.model.TableRef.literal("orders"),
                    io.tapstate.core.model.TableRef.literal("quiet")), null, null);
            var pipeline = new io.tapstate.core.model.PipelineResource(id, null,
                    List.of(io.tapstate.core.model.SourceRef.spec("input", true)), null, null, null, null, null);
            configuration.artifacts().saveAll(List.of(source, pipeline));
            var initial = new PipelineIntentScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation(), id, 1);
            configuration.intents().compareAndSet(initial, 0, new DesiredState(id, PipelineState.RUNNING, CanonicalHash.of(pipeline), false));
            var creation = ((FirstPipelineCreationResult.Issued) configuration.preparations().issueFirstCreate(initial, node, sharedInputs(initial))).creation();
            var cache = domain.pipelinePreparations(business, ACTIVE);
            configuration.preparations().complete(cache.seed(cache.reserveFirst(creation, TTL), configuration.preparations(), AT));
        }
        PipelinePreparationInputs sharedInputs(PipelineIntentScope original) {
            var source = (SourceResource) configuration.artifacts().get("input").orElseThrow();
            var pipeline = (io.tapstate.core.model.PipelineResource) configuration.artifacts().get(original.pipelineId()).orElseThrow();
            return PipelinePreparationInputs.of(original, pipeline, Map.of(source.id(), source),
                    Map.of(source.id(), java.util.Set.of("orders", "quiet")));
        }
        void initial(String id) {
            var pipeline=new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: "+id+"\nsource: []\n");configuration.artifacts().create(pipeline);
            var initialScope=new PipelineIntentScope(scope.clusterId(),scope.bindingVersion(),scope.cacheIncarnation(),id,1);
            configuration.intents().compareAndSet(initialScope,0,new DesiredState(id,PipelineState.RUNNING,CanonicalHash.of(pipeline),false));
            var creation=((FirstPipelineCreationResult.Issued)configuration.preparations().issueFirstCreate(initialScope,node)).creation();
            var reservation=domain.pipelinePreparations(business,ACTIVE).reserveFirst(creation,TTL);
            configuration.preparations().complete(domain.pipelinePreparations(business,ACTIVE).seed(reservation,configuration.preparations(),AT));
        }
        PipelineRebuildPreparation pending(long epoch) { return configuration.rebuilds().begin(request(epoch)); }
        PipelineRebuildRequest request(long epoch) {
            var pipeline=(io.tapstate.core.model.PipelineResource)configuration.artifacts().get("flow").orElseThrow();
            var current=configuration.intents().load("flow").orElseThrow();
            var target=new PipelineIntentScope(scope.clusterId(),scope.bindingVersion(),scope.cacheIncarnation(),scope.pipelineId(),current.scope().stateGeneration()+1);
            var claim=domain.workloadClaims(business).read(new WorkloadClaimKey(scope.clusterId(),WorkloadClaimType.PIPELINE_ACTUATION,scope.pipelineId())).orElseThrow().claim();
            return new PipelineRebuildRequest("original-rebuild-"+current.scope().stateGeneration(),current,WorkloadClaimFence.from(claim),epoch,
                    PipelinePreparationInputs.of(target,pipeline,Map.of(),Map.of()));
        }
        long version(){return SystemCollections.CONFIGURATION_VERSION.on(config).find().first().getLong("revision");}
        Document mapping(){return SystemCollections.OPERATOR_GENERATIONS.on(config).find(new Document("_id","flow")).first();}
        WorkloadClaimFence advance(String id){
            var scope=new PipelineIntentScope(business.clusterId(),business.bindingVersion(),business.cacheIncarnation(),id,1);
            var store=domain.workloadClaims(business);var original=store.acquirePipeline(scope,OWNER,1,TTL).claim();
            return WorkloadClaimFence.from(store.advanceExecution(original,1,java.util.Set.of(OWNER.nodeId())).orElseThrow());
        }
        PipelineCacheRebuilds rebuilds(){return domain.pipelineRebuilds(business,ACTIVE);}
        com.mongodb.client.MongoCollection<Document> claims(){return SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache);}
        com.mongodb.client.MongoCollection<Document> states(){return SystemCollections.CACHE_PIPELINE_STATE.on(cache);}
        Document claim(){return claims().find(new Document("_id.resourceId","flow")).first();}
        Document state(){return states().find(new Document("_id","flow")).first();}
        Map<String,List<Document>> snapshot(){var result=new java.util.TreeMap<String,List<Document>>();for(var table:SystemCollections.values())if(table.database()==SystemCollections.Database.CACHE&&table!=SystemCollections.CACHE_CONNECTOR_ARTIFACTS)
            result.put(table.name(),table.on(cache).find().sort(new Document("_id",1)).into(new ArrayList<>()));return result;}
    }
    @FunctionalInterface interface Scenario{void run(Fixture fixture)throws Exception;}
}
