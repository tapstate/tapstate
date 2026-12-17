package io.tapstate.adapters.mongostore;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import com.mongodb.event.CommandFailedEvent;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Fixed-scope transactions over explicit test business facts, not production business preparation. */
@RequiresDocker
class MongoCacheWorkloadClaimStoreIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");
    private static final CacheAuthScope AUTH = new CacheAuthScope("cluster-a", 1, StorageBinding.Mode.OP, "incarnation-a", 1);
    private static final CacheBusinessScope SCOPE = new CacheBusinessScope("cluster-a", 1, "incarnation-a");
    private static final PipelineIntentScope PIPELINE = new PipelineIntentScope("cluster-a", 1, "incarnation-a", "orders", 1);
    private static final WorkloadClaimKey KEY = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "orders");
    private static final WorkloadOwner OWNER = new WorkloadOwner("node-a", "boot-a");
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Runnable ACTIVE = () -> {};

    @Test void aRenewalUsesOneJoinedProofAfterTheOriginalClaimWrite() {
        withBusiness(f -> {
            var original = f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var commands = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (event.getCommand().containsKey("autocommit")) commands.add(event.getCommandName());
                }
            };
            try (var observed = client(listener)) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                var operations = new MongoClaimOperations(observed);
                try {
                    var store = new MongoCacheWorkloadClaimStore(observed, observed.getDatabase(f.database().getName()),
                            SCOPE, ACTIVE, null, operations);
                    var confirmed = store.withRenewalDeadline(deadline(), ACTIVE, () -> store.renew(original, TTL)).orElseThrow();
                    assertThat(WorkloadClaimFence.from(confirmed)).isEqualTo(WorkloadClaimFence.from(original));
                    assertThat(confirmed.leaseUntil()).isAfter(original.leaseUntil());
                    assertThat(f.domain().workloadClaims(SCOPE).readPipeline(PIPELINE).orElseThrow().claim()).isEqualTo(confirmed);
                    System.out.printf("PIPELINE_RENEWAL_COMMANDS count=%d commands=%s%n", commands.size(), commands);
                    assertThat(commands).containsExactly("findAndModify", "aggregate", "commitTransaction");
                } finally {
                    operations.await(deadline());
                    operations.closeIfIdle();
                }
            }
        });
    }

    @Test void onlyNodeRenewalAndConfirmationUseTheDedicatedClient() {
        withBusiness(f -> {
            var ordinary = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var node = new java.util.concurrent.CopyOnWriteArrayList<String>();
            try (var businessClient = client(recording(ordinary)); var maintenanceClient = client(recording(node))) {
                maintenanceClient.getDatabase("admin").runCommand(new Document("ping", 1));
                node.clear();
                var ops = new MongoClaimOperations(businessClient);
                var store = new MongoCacheWorkloadClaimStore(businessClient, businessClient.getDatabase(f.database().getName()),
                        SCOPE, ACTIVE, null, ops, () -> maintenanceClient);
                var key = new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.NODE_SESSION, OWNER.nodeId());
                var initial = store.acquire(key, OWNER, 1, TTL).claim();
                assertThat(ordinary).isNotEmpty();
                assertThat(node).isEmpty();
                ordinary.clear();
                var renewed = store.withNodeSessionDeadline(key, deadline(), ACTIVE,
                        () -> store.renew(initial, TTL)).orElseThrow();
                assertThat(WorkloadClaimFence.from(renewed)).isEqualTo(WorkloadClaimFence.from(initial));
                assertThat(node).contains("findAndModify", "commitTransaction");
                node.clear();
                assertThat(store.confirmNodeSession(key, deadline(), ACTIVE).orElseThrow().claim()).isEqualTo(renewed);
                assertThat(node).containsExactly("aggregate");
                assertThat(ordinary).isEmpty();
                node.clear();
                assertThat(store.release(renewed)).isTrue();
                assertThat(ordinary).isNotEmpty();
                assertThat(node).isEmpty();
                store.awaitQuiescence(deadline());
                ops.closeIfIdle();
            }
        });
    }

    private static CommandListener recording(List<String> commands) {
        return new CommandListener() {
            @Override public void commandStarted(CommandStartedEvent event) { commands.add(event.getCommandName()); }
        };
    }

    @org.junit.jupiter.api.RepeatedTest(3)
    void executionAdmissionKeepsItsFirstWriteAheadOfRenewalInterleavings() {
        withBusiness(f -> {
            var domainClaims = f.domain().workloadClaims(SCOPE);
            var original = domainClaims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var expected = new java.util.concurrent.atomic.AtomicReference<>(original);
            var compete = new AtomicBoolean();
            var competingWrites = new AtomicInteger();
            var writeConflicts = new AtomicInteger();
            var competingRenewal = new java.util.concurrent.atomic.AtomicReference<io.tapstate.spi.store.WorkloadClaim>();
            var competingFailure = new java.util.concurrent.atomic.AtomicReference<RuntimeException>();
            var firstTransactionCommand = new java.util.concurrent.atomic.AtomicReference<String>();
            var commands = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    commands.add(event.getCommandName());
                    if (event.getCommand().containsKey("startTransaction")) firstTransactionCommand.compareAndSet(null, event.getCommandName());
                    if (compete.get() && event.getCommandName().equals("findAndModify")
                            && competingWrites.incrementAndGet() <= 2) {
                        try { competingRenewal.set(domainClaims.renew(expected.get(), TTL).orElseThrow()); }
                        catch (RuntimeException failure) { competingFailure.set(failure); }
                    }
                }
                @Override public void commandFailed(CommandFailedEvent event) {
                    if (event.getThrowable() instanceof com.mongodb.MongoCommandException error && error.getCode() == 112)
                        writeConflicts.incrementAndGet();
                }
            };
            String name = "execution-conflict-" + UUID.randomUUID();
            try (var observed = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl()))
                    .applicationName(name).addCommandListener(listener).build())) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                var ownership = new MongoClaimOperations(observed);
                var claims = new MongoCacheWorkloadClaimStore(observed,
                        observed.getDatabase(f.database().getName()), SCOPE, ACTIVE, null, ownership);
                failCommand(f, new Document("failCommands", List.of("find", "aggregate", "listCollections",
                        "listIndexes", "findAndModify", "update", "commitTransaction"))
                        .append("appName", name).append("blockConnection", true).append("blockTimeMS", 350), "alwaysOn");
                try {
                    long baseline = System.nanoTime();
                    var advanced = claims.withDeadline(baseline + Duration.ofSeconds(10).toNanos(), ACTIVE,
                            () -> claims.advanceExecution(expected.get(), 1, Set.of(OWNER.nodeId()))).orElseThrow();
                    assertThat(advanced.executionGeneration()).isEqualTo(original.executionGeneration() + 1);
                    expected.set(advanced);
                    commands.clear();firstTransactionCommand.set(null);compete.set(true);
                    long started = System.nanoTime();
                    var result = new java.util.concurrent.atomic.AtomicReference<io.tapstate.spi.store.WorkloadClaim>();
                    org.assertj.core.api.Assertions.assertThatCode(() -> result.set(claims.withDeadline(
                            started + Duration.ofSeconds(10).toNanos(), ACTIVE,
                            () -> claims.advanceExecution(expected.get(), 1, Set.of(OWNER.nodeId()))).orElseThrow()))
                            .as("renewals committed before the first claim write do not invalidate admission")
                            .doesNotThrowAnyException();
                    claims.awaitQuiescence(deadline());
                    assertThat(competingFailure.get()).isNull();
                    assertThat(competingRenewal.get()).isNotNull();
                    assertThat(WorkloadClaimFence.from(competingRenewal.get())).isEqualTo(WorkloadClaimFence.from(advanced));
                    assertThat(competingRenewal.get().leaseUntil()).isAfter(advanced.leaseUntil());
                    assertThat(firstTransactionCommand.get()).isEqualTo("findAndModify");
                    assertThat(result.get().leaseUntil()).isEqualTo(competingRenewal.get().leaseUntil());
                    assertThat(writeConflicts).hasValue(0);
                    assertThat(competingWrites).hasValue(1);
                    assertThat(result.get().executionGeneration()).isEqualTo(advanced.executionGeneration() + 1);
                    assertThat(domainClaims.read(KEY).orElseThrow().claim()).isEqualTo(result.get());
                    assertThat(commands).filteredOn(command -> command.equals("commitTransaction")).hasSize(1);
                    assertThat(commands).doesNotContain("abortTransaction");
                } finally {
                    failCommand(f, new Document(), "off");
                    claims.awaitQuiescence(deadline());ownership.closeIfIdle();
                }
            }
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"context", "members", "failure", "lease"})
    void executionAdmissionRejectsMalformedPreimagesWithoutRepairingThem(String damage) {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var acquired = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var run = claims.advanceExecution(acquired, 1, Set.of(OWNER.nodeId())).orElseThrow();
            Document mutation = switch (damage) {
                case "context" -> new Document("contextExecutionGeneration", 1.25d);
                case "members" -> new Document("executionNodeIds", List.of(OWNER.nodeId(), OWNER.nodeId()));
                case "failure" -> new Document("failureAfterMemberLoss", "invalid");
                case "lease" -> new Document("leaseUntil", new org.bson.types.MaxKey());
                default -> throw new AssertionError(damage);
            };
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)),
                    new Document("$set", mutation));
            var before = snapshot(f.database());
            assertThatThrownBy(() -> claims.advanceExecution(run, 1, Set.of(OWNER.nodeId())))
                    .isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing-checkpoint", "epoch", "fence", "scope", "view", "retired", "schema", "prepared"})
    void executionAdmissionRollsBackItsFirstWriteWhenRetainedFactsRefuse(String damage) {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var original = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var state = SystemCollections.CACHE_PIPELINE_STATE.on(f.database());
            switch (damage) {
                case "missing-checkpoint" -> state.deleteMany(new Document());
                case "epoch" -> state.updateOne(new Document(), new Document("$set", new Document("epoch", -1L)));
                case "fence" -> state.updateOne(new Document(), new Document("$set", new Document("runtimeWriteFence", "invalid")));
                case "scope" -> state.updateOne(new Document(), new Document("$set", new Document("scope", header(
                        new PipelineIntentScope(SCOPE.clusterId(), 2, SCOPE.cacheIncarnation(), PIPELINE.pipelineId(), 1)))));
                case "view" -> {
                    state.drop();f.database().createView(state.getNamespace().getCollectionName(), "unrelated_fixture", List.of());
                }
                case "retired" -> SystemCollections.CACHE_IDENTITY.on(f.database()).updateOne(new Document(),
                        new Document("$set", new Document("businessPhase", "RETIRED")));
                case "schema" -> SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(f.database()).deleteOne(new Document("_id", "business"));
                case "prepared" -> SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document(),
                        new Document("$set", new Document("pipelinePreparation.phase", "PREPARING")));
                default -> throw new AssertionError(damage);
            }
            var before = snapshot(f.database());
            assertThatThrownBy(() -> claims.advanceExecution(original, 1, Set.of(OWNER.nodeId()))).isInstanceOf(TapstateException.class);
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"expired", "replacement", "topology"})
    void executionAdmissionCannotAdoptAnExpiredOrDifferentOriginal(String loss) {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var original = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            if (loss.equals("expired")) SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document(),
                    new Document("$set", new Document("leaseUntil", new java.util.Date(0))));
            if (loss.equals("replacement")) {
                assertThat(claims.release(original)).isTrue();
                assertThat(claims.acquirePipeline(PIPELINE, new WorkloadOwner("node-b", "replacement"), 1, TTL).acquired()).isTrue();
            }
            var before = snapshot(f.database());
            assertThat(claims.advanceExecution(original, loss.equals("topology") ? 2 : 1, Set.of(OWNER.nodeId()))).isEmpty();
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @org.junit.jupiter.api.RepeatedTest(3)
    void anActiveTimedOutRenewalRefusesAnotherAttemptBeforeItQueues() {
        withBusiness(f -> {
            var original = f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var block = new AtomicBoolean(true);
            var nextEntered = new AtomicBoolean();
            var commands = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    commands.add(event.getCommandName());
                    if (event.getCommandName().equals("findAndModify")
                            && Thread.currentThread().getName().equals("mongo-pipeline-renewal-io")
                            && block.compareAndSet(true, false)) {
                        entered.countDown();
                        await(release);
                    }
                }
            };
            try (var observed = client(listener); var callers = Executors.newSingleThreadExecutor()) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                var ownership = new MongoClaimOperations(observed);
                var claims = new MongoCacheWorkloadClaimStore(observed,
                        observed.getDatabase(f.database().getName()), SCOPE, ACTIVE, null, ownership);
                var timedOut = callers.submit(() -> claims.withRenewalDeadline(
                        System.nanoTime()+Duration.ofMillis(400).toNanos(), ACTIVE,
                        () -> claims.renew(original, TTL)));
                try {
                    assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
                    assertThatThrownBy(() -> timedOut.get(2, TimeUnit.SECONDS))
                            .hasCauseInstanceOf(TapstateException.class);
                    assertThat(claims.withDeadline(deadline(), () -> claims.readPipeline(PIPELINE))
                            .orElseThrow().claim()).isEqualTo(original);
                    int before = commands.size();
                    long started = System.nanoTime();
                    var failure = org.assertj.core.api.Assertions.catchThrowable(() -> claims.withRenewalDeadline(
                            started+Duration.ofSeconds(2).toNanos(), ACTIVE, () -> {
                                nextEntered.set(true);
                                return claims.renew(original, TTL);
                            }));
                    long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-started);
                    System.out.printf("RENEWAL_BUSY elapsed_ms=%d next_entered=%b commands=%d error=%s%n",
                            elapsed, nextEntered.get(), commands.size()-before, failure.getClass().getSimpleName());
                    assertThat(nextEntered).isFalse();
                    assertThat(commands).hasSize(before);
                    assertThat(failure).isInstanceOfSatisfying(io.tapstate.spi.store.WorkloadClaimRenewalException.class,
                            ex -> assertThat(ex.reason()).isEqualTo(io.tapstate.spi.store.WorkloadClaimRenewalException.Reason.NOT_STARTED));
                    assertThat(elapsed).isLessThan(500);
                } finally {
                    release.countDown();
                    claims.awaitQuiescence(deadline());
                }
                assertThat(f.domain().workloadClaims(SCOPE).readPipeline(PIPELINE).orElseThrow().claim())
                        .isEqualTo(original);
                var renewed = claims.withRenewalDeadline(deadline(), ACTIVE, () -> claims.renew(original, TTL)).orElseThrow();
                assertThat(WorkloadClaimFence.from(renewed)).isEqualTo(WorkloadClaimFence.from(original));
                assertThat(renewed.leaseUntil()).isAfter(original.leaseUntil());
                claims.awaitQuiescence(deadline());
                ownership.closeIfIdle();
            }
        });
    }

    @Test void anotherPipelineRenewsWhileATimedOutWorkerStillOwnsItsOriginalClaim() {
        withBusiness(f -> {
            var scopeB = new PipelineIntentScope("cluster-a", 1, "incarnation-a", "independent", 1);
            var keyB = new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "independent");
            var table = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database());
            var raw = new MongoWorkloadClaimStore(table);
            var unused = raw.acquire(keyB, OWNER, 1, TTL).claim();
            raw.release(unused);
            table.updateOne(new Document("_id", MongoWorkloadClaimStore.id(keyB)), new Document("$set",
                    new Document("pipelineScope", header(scopeB)).append("pipelinePreparation",
                            MongoCachePipelinePreparations.marker(UUID.randomUUID().toString(),
                                    io.tapstate.spi.store.PipelineCachePreparations.Phase.PREPARED))));
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).insertOne(new Document("_id", "independent")
                    .append("scope", header(scopeB)).append("stateJson", "NEW").append("epoch", 0L)
                    .append("touchMillis", 0L).append("runtimeWriteFence", 1L));
            var authority = f.domain().workloadClaims(SCOPE);
            var a = authority.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var b = authority.acquirePipeline(scopeB, OWNER, 1, TTL).claim();
            assertThat(a.key()).isNotEqualTo(b.key());
            var sending = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var lockOnce = new AtomicBoolean(true);
            var nextRan = new AtomicBoolean();
            var commands = new AtomicInteger();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (!Thread.currentThread().getName().equals("mongo-pipeline-renewal-io")) return;
                    commands.incrementAndGet();
                    if (event.getCommandName().equals("findAndModify") && lockOnce.compareAndSet(true, false)) {
                        sending.countDown();
                        await(release);
                    }
                }
            };
            try (var probe = client(listener); var caller = Executors.newSingleThreadExecutor()) {
                probe.getDatabase("admin").runCommand(new Document("ping", 1));
                var operations = new MongoClaimOperations(probe);
                var claims = new MongoCacheWorkloadClaimStore(probe, probe.getDatabase(f.database().getName()),
                        SCOPE, ACTIVE, null, operations);
                var first = caller.submit(() -> claims.withRenewalDeadline(a.key(),
                        System.nanoTime() + Duration.ofMillis(550).toNanos(), ACTIVE, () -> claims.renew(a, TTL)));
                int before;
                try {
                    assertThat(sending.await(2, TimeUnit.SECONDS)).isTrue();
                    assertThatThrownBy(() -> first.get(2, TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class);
                    assertThat(authority.readPipeline(scopeB).orElseThrow().leased()).isTrue();
                    before = commands.get();
                    assertThatThrownBy(() -> claims.withRenewalDeadline(a.key(), deadline(), ACTIVE, () -> {
                        nextRan.set(true); return claims.renew(a, TTL);
                    })).isInstanceOfSatisfying(io.tapstate.spi.store.WorkloadClaimRenewalException.class,
                            failure -> assertThat(failure.reason()).isEqualTo(io.tapstate.spi.store.WorkloadClaimRenewalException.Reason.NOT_STARTED));
                    assertThat(nextRan).isFalse();
                    assertThat(commands).hasValue(before);
                    var renewedB = claims.withRenewalDeadline(b.key(), deadline(), ACTIVE, () -> claims.renew(b, TTL)).orElseThrow();
                    assertThat(WorkloadClaimFence.from(renewedB)).isEqualTo(WorkloadClaimFence.from(b));
                    assertThat(renewedB.leaseUntil()).isAfter(b.leaseUntil());
                    assertThat(release.getCount()).isOne();
                    assertThat(authority.readPipeline(scopeB).orElseThrow().claim()).isEqualTo(renewedB);
                } finally {
                    release.countDown();
                    claims.awaitQuiescence(deadline());
                }
                claims.awaitQuiescence(deadline());
                operations.closeIfIdle();
                System.out.println("CROSS_PIPELINE_RENEWAL different_key_renewed=true same_key_duplicate_commands=0");
            }
        });
    }

    @Test void renewalAdmissionReleasesItsSlotAfterAnExpiredDeadlineOrGuardFailure() {
        withBusiness(f -> {
            var original = f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var commands = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var callback = new AtomicInteger();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    commands.add(event.getCommandName());
                }
            };
            try (var observed = client(listener)) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                commands.clear();
                var ownership = new MongoClaimOperations(observed);
                var claims = new MongoCacheWorkloadClaimStore(observed,
                        observed.getDatabase(f.database().getName()), SCOPE, ACTIVE, null, ownership);
                assertThatThrownBy(() -> claims.withRenewalDeadline(System.nanoTime()-1, ACTIVE,
                        callback::incrementAndGet)).isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
                assertThatThrownBy(() -> claims.withRenewalDeadline(deadline(), () -> {
                    throw MongoCacheWorkloadClaimStore.claimFenced();
                }, callback::incrementAndGet)).isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
                claims.awaitQuiescence(deadline());
                assertThat(callback).hasValue(0);
                assertThat(commands).isEmpty();
                var renewed = claims.withRenewalDeadline(deadline(), ACTIVE, () -> claims.renew(original, TTL)).orElseThrow();
                assertThat(WorkloadClaimFence.from(renewed)).isEqualTo(WorkloadClaimFence.from(original));
                assertThat(renewed.leaseUntil()).isAfter(original.leaseUntil());
                claims.awaitQuiescence(deadline());
                ownership.closeIfIdle();
                int before = commands.size();
                assertThatThrownBy(() -> claims.withRenewalDeadline(deadline(), ACTIVE,
                        callback::incrementAndGet)).isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
                assertThat(callback).hasValue(0);
                assertThat(commands).hasSize(before);
            }
        });
    }

    @Test void renewalCannotRepairAnArrayContainingALeaseDate() {
        withBusiness(f -> {
            var store = f.domain().workloadClaims(SCOPE);
            var claim = store.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var table = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database());
            var filter = new Document("_id", MongoWorkloadClaimStore.id(claim.key()));
            var invalid = List.of(java.util.Date.from(claim.leaseUntil()));
            table.updateOne(filter, new Document("$set", new Document("leaseUntil", invalid)));
            assertThatThrownBy(() -> store.renew(claim, TTL)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(table.find(filter).first().get("leaseUntil")).isEqualTo(invalid);
        });
    }

    @Test void aPipelineProofReadsItsDependentFactsInOneSnapshot() {
        withBusiness(f -> {
            var expected = f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var commands = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    var target = event.getCommand().get(event.getCommandName());
                    commands.add(event.getCommandName() + ":" + (target != null && target.isString() ? target.asString().getValue() : "-"));
                    if (event.getCommandName().equals("aggregate")) {
                        assertThat(event.getCommand().getDocument("readConcern").getString("level").getValue()).isEqualTo("snapshot");
                        assertThat(event.getCommand().containsKey("txnNumber")).isFalse();
                    }
                }
            };
            try (var observed = client(listener)) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                commands.clear();
                var claims = new MongoCacheWorkloadClaimStore(observed, observed.getDatabase(f.database().getName()), SCOPE, ACTIVE);
                assertThat(claims.readPipeline(PIPELINE).orElseThrow().claim()).isEqualTo(expected);
                assertThat(commands).containsExactly("aggregate:cache_identity");
            }
        });
    }

    @Test void anInvalidBusinessIdentityRefusesBeforeReadingTheSchemaView() {
        withBusiness(f -> {
            SystemCollections.CACHE_IDENTITY.on(f.database()).updateOne(new Document("_id", "cluster"),
                    new Document("$set", new Document("businessPhase", "RETIRED")));
            String schema = SystemCollections.CACHE_SCHEMA_MIGRATIONS.collectionName();
            SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(f.database()).drop();
            f.database().getCollection("unreadable_schema_fixture").insertOne(new Document("_id", "business"));
            f.database().createView(schema, "unreadable_schema_fixture", List.of(
                    new Document("$set", new Document("installedVersion",
                            new Document("$divide", List.of(1, 0))))));
            try (var observed = client(new CommandListener() {})) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                var claims = new MongoCacheWorkloadClaimStore(observed, observed.getDatabase(f.database().getName()), SCOPE, ACTIVE);
                assertThatThrownBy(() -> claims.readPipeline(PIPELINE)).satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            }
        });
    }

    @Test void oversizedCheckpointsFallBackAndCollatedCheckpointsUseExactProof() {
        withBusiness(f -> {
            var claim = f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var joinReads = new AtomicInteger();
            var snapshots = new AtomicInteger();
            var scalarReads = new AtomicInteger();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    var name = event.getCommandName();
                    var command = event.getCommand();
                    if ("aggregate".equals(name) && "schema_migrations".equals(command.getString(name).getValue()))
                        joinReads.incrementAndGet();
                    if ("aggregate".equals(name) && "cache_identity".equals(command.getString(name).getValue()))
                        snapshots.incrementAndGet();
                    if ("find".equals(name) && "pipeline_state".equals(command.getString(name).getValue()))
                        scalarReads.incrementAndGet();
                }
            };
            var state = SystemCollections.CACHE_PIPELINE_STATE.on(f.database());
            var original = state.find(new Document("_id", "orders")).first();
            try (var observed = client(listener)) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                var claims = new MongoCacheWorkloadClaimStore(observed, observed.getDatabase(f.database().getName()), SCOPE, ACTIVE);
                state.updateOne(new Document("_id", "orders"), new Document("$set", new Document("pad", "x".repeat(70 * 1024))));
                assertThat(claims.readPipeline(PIPELINE).orElseThrow().claim()).isEqualTo(claim);
                assertThat(joinReads).hasValue(1);
                assertThat(scalarReads).hasValue(1);

                state.drop();
                f.database().createCollection(state.getNamespace().getCollectionName(),
                        new com.mongodb.client.model.CreateCollectionOptions().collation(com.mongodb.client.model.Collation.builder()
                                .locale("en").collationStrength(com.mongodb.client.model.CollationStrength.PRIMARY).build()));
                state.insertOne(original);
                assertThat(claims.readPipeline(PIPELINE).orElseThrow().claim()).isEqualTo(claim);
                assertThat(snapshots).hasValue(2);
                assertThat(joinReads).hasValue(1);
                assertThat(scalarReads).hasValue(1);

                state.deleteOne(new Document("_id", "orders"));
                state.insertOne(new Document(original).append("_id", "ORDERS"));
                assertThatThrownBy(() -> claims.readPipeline(PIPELINE)).isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            }
        });
    }

    @Test void simultaneousDeadlineProofReadsKeepIndependentMongoSessionsAndCallerGuards() {
        withBusiness(f -> {
            var expected = WorkloadClaimFence.from(f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL).claim());
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var selected = new AtomicBoolean();
            var sessions = new java.util.concurrent.ConcurrentHashMap<Long, String>();
            var guards = new java.util.concurrent.ConcurrentHashMap<Long, AtomicInteger>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (!event.getCommandName().equals("aggregate")
                            || !event.getCommand().getString("aggregate").getValue().equals(SystemCollections.CACHE_IDENTITY.collectionName())) return;
                    sessions.put(Thread.currentThread().threadId(), event.getCommand().getDocument("lsid").toJson());
                    if (selected.compareAndSet(false, true)) { entered.countDown(); await(release); }
                }
            };
            try (var observed = client(listener); var callers = Executors.newFixedThreadPool(2)) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                var claims = new MongoCacheWorkloadClaimStore(observed, observed.getDatabase(f.database().getName()), SCOPE, ACTIVE);
                java.util.function.Supplier<WorkloadClaimFence> read = () -> {
                    var checks = new AtomicInteger();
                    var ioThread = new java.util.concurrent.atomic.AtomicReference<Thread>();
                    return claims.withDeadline(deadline(), () -> {
                        var thread = Thread.currentThread();
                        var original = ioThread.get();
                        if (original == null) ioThread.compareAndSet(null, thread);
                        assertThat(thread).isSameAs(ioThread.get());
                        guards.putIfAbsent(thread.threadId(), checks);
                        checks.incrementAndGet();
                    }, () -> WorkloadClaimFence.from(claims.readPipeline(PIPELINE).orElseThrow().claim()));
                };
                var blocked = callers.submit(read::get);
                try {
                    assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                    assertThat(callers.submit(read::get).get(3, TimeUnit.SECONDS)).isEqualTo(expected);
                    assertThat(release.getCount()).isEqualTo(1);
                    assertThat(sessions.values()).hasSize(2).doesNotHaveDuplicates();
                    assertThat(guards.values()).hasSize(2).allSatisfy(value -> assertThat(value.get()).isPositive());
                } finally { release.countDown(); }
                assertThat(blocked.get(3, TimeUnit.SECONDS)).isEqualTo(expected);
                claims.awaitQuiescence(deadline());
            } finally { release.countDown(); }
        });
    }

    @Test void validationTenureUsesIndependentNativeClientsWithoutReleasingThePipeline() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var production = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            try (var session = f.admin().startSession()) {
                SystemCollections.VALIDATION_RUNS.prepareCollectionOn(f.database(), session);
                session.withTransaction(() -> {
                    var original = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).find(session,
                            new Document("_id", MongoWorkloadClaimStore.id(KEY))).first();
                    MongoValidationControlStore.prepareInTransaction(session, f.database(), PIPELINE,
                            original.get("pipelinePreparation", Document.class).getString("preparationId"), true);
                    return null;
                });
            }
            var key = io.tapstate.spi.store.ValidationClaims.key(SCOPE.clusterId(), PIPELINE.pipelineId());
            var granted = claims.acquire(key, OWNER, 1, TTL).claim();
            var first = claims.advanceExecution(granted, 1, Set.of(OWNER.nodeId())).orElseThrow();
            var firstOwner = io.tapstate.spi.store.ValidationClaims.owner(PIPELINE.pipelineId(), first);
            try (var second = MongoCacheDomain.connect(f.binding(), Duration.ofSeconds(5), "validation-second-client")) {
                var competing = second.workloadClaims(SCOPE);
                assertThat(competing.read(key).orElseThrow().claim()).isEqualTo(first);
                var nextNode = new WorkloadOwner("node-b", "boot-b");
                assertThat(competing.acquire(key, nextNode, 1, TTL).claim().owner()).isEqualTo(OWNER);
                assertThat(claims.release(first)).isTrue();
                var replacement = competing.acquire(key, nextNode, 1, TTL).claim();
                var next = competing.advanceExecution(replacement, 1, Set.of(nextNode.nodeId())).orElseThrow();
                var nextOwner = io.tapstate.spi.store.ValidationClaims.owner(PIPELINE.pipelineId(), next);
                assertThat(nextOwner.claimGeneration()).isGreaterThan(firstOwner.claimGeneration());
                assertThat(nextOwner.executionGeneration()).isGreaterThan(firstOwner.executionGeneration());
                assertThat(claims.renew(first, TTL)).isEmpty(); assertThat(claims.release(first)).isFalse();
                assertThat(competing.read(key).orElseThrow().claim()).isEqualTo(next);
                assertThat(claims.readPipeline(PIPELINE).orElseThrow().claim()).isEqualTo(production);
            }
        });
    }

    @Test void renewalDoesNotMistakeAnOldSnapshotForAnExpiredSameTenure() {
        withBusiness(f -> {
            String name = "held-renewal-" + UUID.randomUUID();
            try (var observed = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl()))
                    .applicationName(name).build());
                    var workers = Executors.newSingleThreadExecutor()) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                var store = new MongoCacheWorkloadClaimStore(observed,
                        observed.getDatabase(f.database().getName()), SCOPE, ACTIVE);
                var claims = f.domain().workloadClaims(SCOPE);
                var original = claims.acquirePipeline(PIPELINE, OWNER, 1, Duration.ofSeconds(2)).claim();
                var admin = f.admin().getDatabase("admin");
                long count = ((Number) admin.runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", 1))
                        .append("data", new Document("failCommands", List.of("findAndModify"))
                                .append("appName", name).append("blockConnection", true)
                                .append("blockTimeMS", 4000))).get("count")).longValue();
                try {
                    var pending = workers.submit(() -> store.renew(original, TTL));
                    admin.runCommand(new Document("waitForFailPoint", "failCommand")
                            .append("timesEntered", count + 1).append("maxTimeMS", 2000));
                    var extended = claims.renew(original, TTL).orElseThrow();
                    assertThat(extended.leaseUntil()).isAfter(original.leaseUntil());
                    var result = pending.get(10, TimeUnit.SECONDS);
                    assertThat(result).as("the same tenure was renewed before its original lease expired").isPresent();
                    var renewed = result.orElseThrow();
                    assertThat(renewed.claimGeneration()).isEqualTo(original.claimGeneration());
                    assertThat(renewed.executionGeneration()).isEqualTo(original.executionGeneration());
                    assertThat(renewed.owner()).isEqualTo(original.owner());
                    assertThat(claimScope(f.database())).isEqualTo(header(PIPELINE));
                } finally {
                    admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                }
            }
        });
    }

    @Test void anExpiredNewLeaseCannotSkipTheMatchedTenuresMissingCheckpoint() {
        withBusiness(f -> {
            String name = "held-renewal-proof-" + UUID.randomUUID();
            try (var observed = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl()))
                    .applicationName(name).build())) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                var original = f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
                SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).deleteOne(new Document("_id", "orders"));
                var before = snapshot(f.database());
                var admin = f.admin().getDatabase("admin");
                admin.runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", 1))
                        .append("data", new Document("failCommands", List.of("find"))
                                .append("namespace", f.database().getName() + ".workload_claims")
                                .append("appName", name).append("blockConnection", true).append("blockTimeMS", 2000)));
                try {
                    var store = new MongoCacheWorkloadClaimStore(observed, observed.getDatabase(f.database().getName()), SCOPE, ACTIVE);
                    assertThatThrownBy(() -> store.renew(original, Duration.ofMillis(250)))
                            .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
                    assertThat(snapshot(f.database())).isEqualTo(before);
                } finally {
                    admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                }
            }
        });
    }

    @Test void renewalRollsBackWhenTheBusinessSchemaProofIsMissing() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var original = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(f.database()).deleteMany(new Document());
            var before = snapshot(f.database());
            assertThatThrownBy(() -> claims.renew(original, TTL))
                    .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void renewalCannotRepairACorruptLeaseThatItsAtomicPredicateWouldMatch() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var original = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document(),
                    new Document("$set", new Document("leaseUntil", new org.bson.types.MaxKey())));
            var before = snapshot(f.database());
            assertThatThrownBy(() -> claims.renew(original, TTL))
                    .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void lostCaptureHistoryCannotBeReissuedAsTheSameOriginalFence() {
        withBusiness(f -> {
            var claims=f.domain().workloadClaims(SCOPE);
            var capture=new WorkloadClaimKey(SCOPE.clusterId(),WorkloadClaimType.CAPTURE,"original-tail");
            CaptureHistoryFixture.expired(f.database(),SCOPE,capture.resourceId(),"fixture-chain",OWNER,1,TTL);
            var original=claims.acquire(capture,OWNER,1,TTL).claim();
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).deleteOne(new Document("_id",MongoWorkloadClaimStore.id(capture)));
            assertThatThrownBy(() -> claims.acquire(capture,OWNER,1,TTL)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.CAPTURE_STATE_REBUILD_REQUIRED));
            assertThat(claims.read(capture)).isEmpty();
        });
    }

    @Test void normalTransitionsKeepOneAdmissionAndIgnoreIndependentAuthenticationReset() {
        withBusiness(f -> {
            MongoPreparedPipelineHistoryFixture.seed(f.admin(), f.database(), PIPELINE);
            var claims = f.domain().workloadClaims(SCOPE);
            var original = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var run = claims.advanceExecution(original, 1, Set.of("node-a")).orElseThrow();
            var renewed = claims.renew(run, TTL).orElseThrow();
            var failed = claims.recordExecutionFailure(renewed, false).orElseThrow();
            assertThat(claims.read(KEY).orElseThrow().claim()).isEqualTo(failed);
            assertThat(claims.readAll(List.of(KEY))).containsKey(KEY);
            assertThat(identity(f.database()).getLong("claimAdmissionFence")).isEqualTo(1);
            f.domain().advanceAuthGeneration(AUTH, 2, "auth-reset", ACTIVE);
            assertThat(claims.read(KEY).orElseThrow().claim()).isEqualTo(failed);
            assertThat(claims.release(failed)).isTrue();
            var next = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            assertThat(next.claimGeneration()).isEqualTo(original.claimGeneration() + 1);
            assertThat(next.executionGeneration()).isEqualTo(run.executionGeneration());
            assertThat(claims.release(failed)).isFalse();
            assertThatThrownBy(() -> claims.acquire(new WorkloadClaimKey("another", WorkloadClaimType.CAPTURE, "tail"), OWNER, 1, TTL))
                    .satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThat(identity(f.database()).getLong("claimAdmissionFence")).isEqualTo(2);
        });
    }

    @Test void separateClientsRacingAnExpiredPreparedKeyCommitOneTenureWithoutPoisoningTheRefusal() {
        withBusiness(f -> {
            try (var second = MongoCacheDomain.connect(f.binding(), Duration.ofSeconds(5), "claims-second");
                 var workers = Executors.newFixedThreadPool(2)) {
                var one = f.domain().workloadClaims(SCOPE); var two = second.workloadClaims(SCOPE);
                var absent = new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.CAPTURE, "unclaimed-tail");
                CaptureHistoryFixture.expired(f.database(),SCOPE,absent.resourceId(),"fixture-chain",OWNER,1,TTL);
                var start = new CountDownLatch(1);
                var a = workers.submit(() -> { start.await(); return one.acquire(absent, OWNER, 1, TTL); });
                var b = workers.submit(() -> { start.await(); return two.acquire(absent, new WorkloadOwner("node-b", "boot-b"), 1, TTL); });
                start.countDown();
                var results = List.of(a.get(15, TimeUnit.SECONDS), b.get(15, TimeUnit.SECONDS));
                assertThat(results).filteredOn(io.tapstate.spi.store.WorkloadClaimAttempt::acquired).hasSize(1);
                assertThat(results.getFirst().claim()).isEqualTo(results.getLast().claim());
                assertThat(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).countDocuments()).isEqualTo(2);
                assertThat(identity(f.database()).getLong("claimAdmissionFence")).isEqualTo(2);
            }
        });
    }

    @Test void retirementExpiresEveryOriginalClaimPreservesHistoryAndLeavesAuthenticationReady() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var pipeline = claims.advanceExecution(claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim(), 1, Set.of("node-a")).orElseThrow();
            var nodeKey = new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.NODE_SESSION, "node-a");
            var captureKey = new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.CAPTURE, "tail-a");
            CaptureHistoryFixture.expired(f.database(),SCOPE,captureKey.resourceId(),"fixture-chain",OWNER,1,TTL);
            claims.acquire(nodeKey, OWNER, 0, TTL); claims.acquire(captureKey, OWNER, 1, TTL);
            var before = claimBodies(f.database());
            f.domain().retireBusiness(SCOPE, "retire-a", ACTIVE);
            assertThat(claimBodies(f.database())).isEqualTo(before);
            var raw = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()));
            for (var key : List.of(KEY, nodeKey, captureKey)) assertThat(raw.read(key).orElseThrow().leased()).isFalse();
            assertThatThrownBy(() -> claims.renew(pipeline, TTL)).satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThatThrownBy(() -> claims.acquirePipeline(PIPELINE, OWNER, 1, TTL)).satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThatThrownBy(() -> claims.advanceExecution(pipeline, 1, Set.of("node-a"))).satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThat(f.domain().loadAuthScope(AUTH)).isEqualTo(AUTH);
            var retired = snapshot(f.database());
            f.domain().retireBusiness(SCOPE, "retire-a", ACTIVE);
            assertThat(snapshot(f.database())).isEqualTo(retired);
            assertThatThrownBy(() -> f.domain().retireBusiness(SCOPE, "another-operation", ACTIVE)).satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThatThrownBy(() -> f.domain().loadBusinessScope(new CacheBusinessScope("cluster-a", 1, "another-incarnation")))
                    .satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
        });
    }

    @Test void anAdmissionPausedAfterReadingReadyCannotEscapeACompletedRetirement() {
        withBusiness(f -> {
            var paused = new CountDownLatch(1); var proceed = new CountDownLatch(1); var once = new AtomicBoolean();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (event.getCommandName().equals("update") && event.getCommand().getString("update").getValue().equals("cache_identity")
                            && once.compareAndSet(false, true)) { paused.countDown(); await(proceed); }
                }
            };
            try (var observed = client(listener); var workers = Executors.newSingleThreadExecutor()) {
                var store = new MongoCacheWorkloadClaimStore(observed, observed.getDatabase(f.database().getName()), SCOPE, ACTIVE);
                var result = workers.submit(() -> store.acquirePipeline(PIPELINE, OWNER, 1, TTL));
                try {
                    assertThat(paused.await(10, TimeUnit.SECONDS)).isTrue();
                    f.domain().retireBusiness(SCOPE, "retire-a", ACTIVE);
                } finally { proceed.countDown(); }
                assertThatThrownBy(() -> result.get(15, TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class)
                        .satisfies(error -> fenced(error.getCause()));
                assertThat(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).countDocuments()).isEqualTo(1);
                assertThat(identity(f.database())).containsEntry("businessPhase", "RETIRED").containsEntry("claimAdmissionFence", 0L);
            }
        });
    }

    @Test void anAbortedCallerTransactionRollsBackRetirementAndAllClaimExpirations() {
        withBusiness(f -> {
            f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL);
            var before = snapshot(f.database());
            try (var session = f.admin().startSession()) {
                assertThatThrownBy(() -> session.withTransaction(() -> {
                    new MongoCacheBusinessIdentity(f.database(), SCOPE).retire(session, "retire-a");
                    assertThat(SystemCollections.CACHE_IDENTITY.on(f.database()).find(session).first())
                            .containsEntry("businessPhase", "RETIRED");
                    var reading = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()))
                            .inSession(session).read(KEY).orElseThrow();
                    assertThat(reading.leased()).isFalse();
                    throw new TapstateException(StoreError.INITIALIZATION_REFUSED, Map.of(), null);
                }, com.mongodb.TransactionOptions.builder().readConcern(com.mongodb.ReadConcern.SNAPSHOT)
                        .writeConcern(com.mongodb.WriteConcern.MAJORITY.withJournal(true)).build()))
                        .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(StoreError.INITIALIZATION_REFUSED));
            }
            assertThat(snapshot(f.database())).isEqualTo(before);
            assertThat(f.domain().workloadClaims(SCOPE).read(KEY).orElseThrow().leased()).isTrue();
        });
    }

    @Test void missingAuthorityCollectionAndClosedViewsRefuseWithoutImplicitCreation() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).drop();
            assertThatThrownBy(() -> claims.acquirePipeline(PIPELINE, OWNER, 1, TTL)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
            assertThat(f.database().listCollectionNames().into(new ArrayList<>())).doesNotContain("workload_claims");
            assertThat(identity(f.database()).getLong("claimAdmissionFence")).isZero();
            f.domain().close();
            assertThatThrownBy(() -> claims.read(KEY)).satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
        });
    }

    @Test void transientFailureRetriesTheSameScopeAndRechecksTheOriginalGuard() {
        withBusiness(f -> {
            var active = new AtomicBoolean(true); var failed = new AtomicInteger(); var modifications = new AtomicInteger();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (event.getCommandName().equals("findAndModify")) modifications.incrementAndGet();
                }
                @Override public void commandFailed(CommandFailedEvent event) {
                    if (event.getCommandName().equals("findAndModify")) { failed.incrementAndGet(); active.set(false); }
                }
            };
            try (var observed = client(listener)) {
                var claims = new MongoCacheWorkloadClaimStore(observed, observed.getDatabase(f.database().getName()), SCOPE, () -> {
                    if (!active.get()) throw MongoCacheBusinessIdentity.businessFenced();
                });
                f.admin().getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                        .append("data", new Document("failCommands", List.of("findAndModify")).append("errorCode", 112)
                                .append("errorLabels", List.of("TransientTransactionError"))));
                try { assertThatThrownBy(() -> claims.acquirePipeline(PIPELINE, OWNER, 1, TTL)).satisfies(MongoCacheWorkloadClaimStoreIT::fenced); }
                finally { f.admin().getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off")); }
                assertThat(failed).hasValue(1); assertThat(modifications).hasValue(1);
                assertThat(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).countDocuments()).isEqualTo(1);
                assertThat(identity(f.database()).getLong("claimAdmissionFence")).isZero();
            }
        });
    }

    @ParameterizedTest @ValueSource(strings={"findAndModify","commitTransaction","update"})
    void boundedCallerRetainsTheCacheOwnerUntilItsActualTransactionCanBeCleaned(String blockedCommand) {
        withBusiness(f -> {
            var claims=(io.tapstate.spi.store.DeadlineWorkloadClaimStore)f.domain().workloadClaims(SCOPE);
            var entered=new CountDownLatch(1);var release=new CountDownLatch(1);var ioReturned=new CountDownLatch(1);
            failCommand(f,new Document("failCommands",List.of(blockedCommand)).append("blockConnection",true)
                    .append("blockTimeMS",5000),new Document("times",1));
            try(var caller=Executors.newSingleThreadExecutor()) {
                long started=System.nanoTime();
                var result=caller.submit(()->claims.withDeadline(started+Duration.ofSeconds(2).toNanos(),()->{
                    entered.countDown();
                    try {return claims.acquirePipeline(PIPELINE,OWNER,1,TTL);}
                    finally {ioReturned.countDown();await(release);}
                }));
                assertThat(entered.await(1,TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(()->result.get(3,TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class);
                assertThat(Duration.ofNanos(System.nanoTime()-started)).isLessThan(Duration.ofSeconds(3));
                assertThat(ioReturned.await(1,TimeUnit.SECONDS)).as("the original IO also observes the shared budget").isTrue();
                assertThatThrownBy(f.domain()::close).isInstanceOf(TapstateException.class);
                var newCalls=new AtomicInteger();
                assertThatThrownBy(()->claims.withDeadline(deadline(),newCalls::incrementAndGet)).isInstanceOf(TapstateException.class);
                assertThat(newCalls).hasValue(0);
            } finally {
                release.countDown();
                failCommand(f,new Document(),"off");
                claims.awaitQuiescence(deadline());
            }
            // Cleanup used the original client and session retained through the failed close.
            f.domain().close();
        });
    }

    @Test void failedAbortKeepsTheExactOriginalSessionAndRetriesOnlyItsFinalization() {
        withBusiness(f -> {
            var commands=new java.util.concurrent.CopyOnWriteArrayList<org.bson.BsonDocument>();
            var listener=new CommandListener(){@Override public void commandStarted(CommandStartedEvent event){
                if(event.getCommand().containsKey("txnNumber"))commands.add(event.getCommand().clone());
            }};
            try(var observed=client(listener)) {
                var ownership=new MongoClaimOperations(observed);
                var claims=new MongoCacheWorkloadClaimStore(observed,observed.getDatabase(f.database().getName()),SCOPE,()->{
                    if(commands.stream().anyMatch(c->c.containsKey("findAndModify")))throw MongoCacheBusinessIdentity.businessFenced();
                },null,ownership);
                var before=snapshot(f.database());
                failCommand(f,new Document("failCommands",List.of("abortTransaction")).append("errorCode",2),"alwaysOn");
                try {
                    assertThatThrownBy(()->claims.withDeadline(deadline(),()->claims.acquirePipeline(PIPELINE,OWNER,1,TTL)))
                            .satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
                    assertThatThrownBy(ownership::closeIfIdle).isInstanceOf(TapstateException.class);
                    observed.getDatabase("admin").runCommand(new Document("ping",1));
                } finally {
                    failCommand(f,new Document(),"off");
                    claims.awaitQuiescence(deadline());
                }
                var original=commands.stream().filter(c->c.containsKey("startTransaction")).findFirst().orElseThrow();
                assertThat(commands.stream().filter(c->c.containsKey("abortTransaction")).toList()).isNotEmpty()
                        .allSatisfy(c->{assertThat(c.getDocument("lsid")).isEqualTo(original.getDocument("lsid"));
                            assertThat(c.getNumber("txnNumber").longValue()).isEqualTo(original.getNumber("txnNumber").longValue());});
                assertThat(commands.stream().filter(c->c.containsKey("findAndModify")).count()).isOne();
                assertThat(snapshot(f.database())).isEqualTo(before);
                ownership.closeIfIdle();
            }
        });
    }

    @ParameterizedTest @ValueSource(strings = {"acquire", "advance"})
    void unknownCommitRetriesOnlyTheOriginalCommitAndNeverReplaysTheClaimCallback(String operation) {
        withBusiness(f -> {
            var original = operation.equals("advance")
                    ? f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL).claim() : null;
            var commands=new java.util.concurrent.CopyOnWriteArrayList<org.bson.BsonDocument>();
            var listener=new CommandListener(){@Override public void commandStarted(CommandStartedEvent event){
                if(event.getCommand().containsKey("txnNumber"))commands.add(event.getCommand().clone());
            }};
            try(var observed=client(listener)) {
                var ownership=new MongoClaimOperations(observed);
                var claims=new MongoCacheWorkloadClaimStore(observed,observed.getDatabase(f.database().getName()),SCOPE,ACTIVE,null,ownership);
                failCommand(f,new Document("failCommands",List.of("commitTransaction")).append("closeConnection",true),new Document("times",2));
                try {
                    if (original == null) {
                        assertThat(claims.withDeadline(deadline(), () -> claims.acquirePipeline(PIPELINE, OWNER, 1, TTL)).acquired()).isTrue();
                    } else {
                        var result = claims.withDeadline(deadline(), () -> claims.advanceExecution(original, 1, Set.of(OWNER.nodeId()))).orElseThrow();
                        assertThat(result.executionGeneration()).isEqualTo(original.executionGeneration() + 1);
                        assertThat(f.domain().workloadClaims(SCOPE).read(KEY).orElseThrow().claim()).isEqualTo(result);
                    }
                } finally {
                    failCommand(f,new Document(),"off");claims.awaitQuiescence(deadline());
                }
                var commits=commands.stream().filter(c->c.containsKey("commitTransaction")).toList();
                assertThat(commits).hasSizeGreaterThanOrEqualTo(3).allSatisfy(c->{
                    assertThat(c.getDocument("lsid")).isEqualTo(commits.getFirst().getDocument("lsid"));
                    assertThat(c.getNumber("txnNumber").longValue()).isEqualTo(commits.getFirst().getNumber("txnNumber").longValue());
                });
                assertThat(commands.stream().filter(c->c.containsKey("findAndModify")).count()).isOne();
                ownership.closeIfIdle();
            }
        });
    }

    @Test void knownPipelineRenewalWriteConflictKeepsItsEvidenceAndOriginalFence() {
        withBusiness(f -> {
            try (var observed = client(new CommandListener() { })) {
                var operations = new MongoClaimOperations(observed);
                var claims = new MongoCacheWorkloadClaimStore(observed, observed.getDatabase(f.database().getName()),
                        SCOPE, ACTIVE, null, operations);
                var original = claims.withDeadline(deadline(), () -> claims.acquirePipeline(PIPELINE, OWNER, 1, TTL)).claim();
                failCommand(f, new Document("failCommands", List.of("findAndModify")).append("errorCode", 112)
                        .append("errorLabels", List.of("TransientTransactionError")), new Document("times", 1));
                try {
                    assertThatThrownBy(() -> claims.withRenewalDeadline(deadline(), ACTIVE, () -> claims.renew(original, TTL)))
                            .isInstanceOfSatisfying(io.tapstate.spi.store.WorkloadClaimRenewalException.class,
                                    failure -> assertThat(failure.isWriteConflict()).isTrue());
                } finally {
                    failCommand(f, new Document(), "off");
                    claims.awaitQuiescence(deadline());
                }
                var retry = claims.withRenewalDeadline(deadline(), ACTIVE, () -> claims.renew(original, TTL)).orElseThrow();
                assertThat(WorkloadClaimFence.from(retry)).isEqualTo(WorkloadClaimFence.from(original));
            }
        });
    }

    @Test void aTimedOutSnapshotPinRetainsItsConsumerOnlyUntilTheOriginalWorkerFinishes() {
        withBusiness(f -> {
            var operations = new MongoClaimOperations(f.admin());
            var original = new io.tapstate.spi.store.SrsConsumerKey("source-chain", "orders", "source");
            var other = new io.tapstate.spi.store.SrsConsumerKey("source-chain", "other", "source");
            var opened = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            try (var caller = Executors.newSingleThreadExecutor()) {
                var response = caller.submit(() -> operations.snapshotPin(original,
                        System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(400), budget -> {
                            opened.countDown();
                            await(release);
                            return true;
                        }));
                try {
                    assertThat(opened.await(1, TimeUnit.SECONDS)).isTrue();
                    assertThatThrownBy(() -> response.get(2, TimeUnit.SECONDS))
                            .hasCauseInstanceOf(TapstateException.class);
                    assertThatThrownBy(() -> operations.snapshotPin(original, deadline(), budget -> true))
                            .isInstanceOfSatisfying(TapstateException.class, refused -> {
                                assertThat(refused.code()).isEqualTo(IoError.STORE_UNAVAILABLE);
                                assertThat(refused.args()).containsEntry("detail", "original consumer snapshot pin still in progress");
                            });
                    assertThat(operations.<Boolean>snapshotPin(other, deadline(), budget -> true)).isTrue();
                } finally {
                    release.countDown();
                }
                operations.await(deadline());
                assertThat(operations.<Boolean>snapshotPin(original, deadline(), budget -> true)).isTrue();
                operations.closeIfIdle();
            }
        });
    }

    @Test void unknownRenewalCommitRetriesTheSameCommitAndKeepsTheOriginalFence() {
        withBusiness(f -> {
            var commands = new java.util.concurrent.CopyOnWriteArrayList<org.bson.BsonDocument>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (event.getCommand().containsKey("txnNumber")) commands.add(event.getCommand().clone());
                }
            };
            try (var observed = client(listener)) {
                var ownership = new MongoClaimOperations(observed);
                var claims = new MongoCacheWorkloadClaimStore(observed, observed.getDatabase(f.database().getName()),
                        SCOPE, ACTIVE, null, ownership);
                var original = claims.withDeadline(deadline(), () -> claims.acquirePipeline(PIPELINE, OWNER, 1, TTL)).claim();
                commands.clear();
                failCommand(f, new Document("failCommands", List.of("commitTransaction"))
                        .append("writeConcernError", new Document("code", 64).append("errmsg", "test commit receipt lost"))
                        .append("errorLabels", List.of("UnknownTransactionCommitResult")), new Document("times", 1));
                try {
                    var renewed = claims.withRenewalDeadline(deadline(), ACTIVE, () -> claims.renew(original, TTL)).orElseThrow();
                    assertThat(WorkloadClaimFence.from(renewed)).isEqualTo(WorkloadClaimFence.from(original));
                    assertThat(renewed.leaseUntil()).isAfter(original.leaseUntil());
                } finally {
                    failCommand(f, new Document(), "off");
                    claims.awaitQuiescence(deadline());
                }
                var commits = commands.stream().filter(c -> c.containsKey("commitTransaction")).toList();
                assertThat(commits).hasSize(2).allSatisfy(c -> {
                    assertThat(c.getDocument("lsid")).isEqualTo(commits.getFirst().getDocument("lsid"));
                    assertThat(c.getNumber("txnNumber")).isEqualTo(commits.getFirst().getNumber("txnNumber"));
                });
                assertThat(commands.stream().filter(c -> c.containsKey("findAndModify")).count()).isOne();
                ownership.closeIfIdle();
            }
        });
    }

    @Test void lateCommitUsesTheRemainingTransactionAllowanceAndRetainsItsUncertainSession() {
        withBusiness(f -> {
            var commands=new java.util.concurrent.CopyOnWriteArrayList<org.bson.BsonDocument>();
            var ready=new CountDownLatch(1);var release=new CountDownLatch(1);var ioReturned=new CountDownLatch(1);
            var paused=new AtomicBoolean();
            var listener=new CommandListener(){@Override public void commandStarted(CommandStartedEvent event){
                if(event.getCommand().containsKey("txnNumber"))commands.add(event.getCommand().clone());
            }};
            try(var observed=client(listener);var caller=Executors.newSingleThreadExecutor()) {
                var ownership=new MongoClaimOperations(observed);
                var claims=new MongoCacheWorkloadClaimStore(observed,observed.getDatabase(f.database().getName()),SCOPE,()->{
                    if(commands.stream().anyMatch(c->c.containsKey("findAndModify"))&&paused.compareAndSet(false,true)) {
                        ready.countDown();await(release);
                    }
                },null,ownership);
                failCommand(f,new Document("failCommands",List.of("commitTransaction")).append("blockConnection",true)
                        .append("blockTimeMS",3000),new Document("times",1));
                try {
                    long started=System.nanoTime();
                    var result=caller.submit(()->claims.withDeadline(started+Duration.ofSeconds(2).toNanos(),()->{
                        try{return claims.acquirePipeline(PIPELINE,OWNER,1,TTL);}
                        finally{ioReturned.countDown();}
                    }));
                    assertThat(ready.await(1,TimeUnit.SECONDS)).isTrue();
                    long pauseUntil=started+Duration.ofMillis(1200).toNanos();
                    while(pauseUntil-System.nanoTime()>0)java.util.concurrent.locks.LockSupport.parkNanos(pauseUntil-System.nanoTime());
                    release.countDown();
                    assertThatThrownBy(()->result.get(2,TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class);
                    assertThat(ioReturned.await(500,TimeUnit.MILLISECONDS)).as("commit must not restart the callback allowance").isTrue();
                    assertThatThrownBy(ownership::closeIfIdle).isInstanceOf(TapstateException.class);
                } finally {
                    release.countDown();failCommand(f,new Document(),"off");claims.awaitQuiescence(deadline());
                }
                assertThat(commands.stream().filter(c->c.containsKey("findAndModify")).count()).isOne();
                assertThat(commands.stream().filter(c->c.containsKey("commitTransaction")).count()).isPositive();
                ownership.closeIfIdle();
            }
        });
    }

    @Test void aBoundedRevokedCallbackConfirmsAbortBeforeReleasingItsSession() {
        withBusiness(f -> {
            var changed=new AtomicBoolean();
            var listener=new CommandListener(){@Override public void commandStarted(CommandStartedEvent event){
                if(event.getCommandName().equals("findAndModify"))changed.set(true);
            }};
            try(var observed=client(listener)) {
                var ownership=new MongoClaimOperations(observed);var before=snapshot(f.database());
                var claims=new MongoCacheWorkloadClaimStore(observed,observed.getDatabase(f.database().getName()),SCOPE,ACTIVE,null,ownership);
                assertThatThrownBy(()->claims.withDeadline(deadline(),()->{
                    if(changed.get())throw MongoCacheBusinessIdentity.businessFenced();
                },()->claims.acquirePipeline(PIPELINE,OWNER,1,TTL)))
                        .satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
                ownership.closeIfIdle();
                assertThat(snapshot(f.database())).isEqualTo(before);
            }
        });
    }

    @Test void boundedDuplicateKeyRetriesKeepTheOriginalDeadlineAndCallbackScope() {
        withBusiness(f -> {
            var commands=new java.util.concurrent.CopyOnWriteArrayList<org.bson.BsonDocument>();
            var listener=new CommandListener(){@Override public void commandStarted(CommandStartedEvent event){
                if(event.getCommandName().equals("findAndModify"))commands.add(event.getCommand().clone());
            }};
            try(var observed=client(listener)) {
                var ownership=new MongoClaimOperations(observed);
                var claims=new MongoCacheWorkloadClaimStore(observed,observed.getDatabase(f.database().getName()),SCOPE,ACTIVE,null,ownership);
                failCommand(f,new Document("failCommands",List.of("findAndModify")).append("blockConnection",true)
                        .append("blockTimeMS",200).append("errorCode",11000)
                        .append("errorExtraInfo",new Document("keyPattern",new Document("_id",1))
                                .append("keyValue",new Document("_id","original-claim"))),new Document("times",1));
                try {assertThat(claims.withDeadline(deadline(),()->claims.acquirePipeline(PIPELINE,OWNER,1,TTL)).acquired()).isTrue();}
                finally {failCommand(f,new Document(),"off");claims.awaitQuiescence(deadline());}
                assertThat(commands).hasSize(2).allSatisfy(c->assertThat(c.getString("findAndModify").getValue())
                        .isEqualTo(SystemCollections.CACHE_WORKLOAD_CLAIMS.collectionName()));
                assertThat(commands.get(1).getNumber("maxTimeMS").longValue()).isLessThan(commands.get(0).getNumber("maxTimeMS").longValue());
                assertThat(identity(f.database()).getLong("claimAdmissionFence")).isEqualTo(1L);
                ownership.closeIfIdle();
            }
        });
    }

    @Test void transientCommitReconcilesTheOriginalTransactionBeforeReplayingItsCallback() {
        withBusiness(f -> {
            var commands=new java.util.concurrent.CopyOnWriteArrayList<org.bson.BsonDocument>();
            var listener=new CommandListener(){@Override public void commandStarted(CommandStartedEvent event){
                if(event.getCommand().containsKey("txnNumber"))commands.add(event.getCommand().clone());
            }};
            try(var observed=client(listener)) {
                var ownership=new MongoClaimOperations(observed);
                var claims=new MongoCacheWorkloadClaimStore(observed,observed.getDatabase(f.database().getName()),SCOPE,ACTIVE,null,ownership);
                failCommand(f,new Document("failCommands",List.of("commitTransaction")).append("errorCode",251)
                        .append("errorLabels",List.of("TransientTransactionError")),new Document("times",1));
                try {assertThat(claims.withDeadline(deadline(),()->claims.acquirePipeline(PIPELINE,OWNER,1,TTL)).acquired()).isTrue();}
                finally {failCommand(f,new Document(),"off");claims.awaitQuiescence(deadline());}
                var first=commands.stream().filter(c->c.containsKey("findAndModify")).findFirst().orElseThrow();
                assertThat(commands.stream().filter(c->c.containsKey("abortTransaction")).toList()).anySatisfy(c->{
                    assertThat(c.getDocument("lsid")).isEqualTo(first.getDocument("lsid"));
                    assertThat(c.getNumber("txnNumber").longValue()).isEqualTo(first.getNumber("txnNumber").longValue());
                });
                assertThat(commands.stream().filter(c->c.containsKey("findAndModify")).count()).isEqualTo(2);
                assertThat(identity(f.database()).getLong("claimAdmissionFence")).isEqualTo(1L);
                ownership.closeIfIdle();
            }
        });
    }

    @Test void lateAbortFirstUsesTheRemainingAllowanceAndRetainsAnyUnfinishedCleanup() {
        withBusiness(f -> {
            var mutated=new AtomicBoolean();var paused=new AtomicBoolean();
            var ready=new CountDownLatch(1);var release=new CountDownLatch(1);var abortObserved=new CountDownLatch(1);
            var firstAbortMillis=new java.util.concurrent.atomic.AtomicLong(-1);
            var listener=new CommandListener(){
                @Override public void commandStarted(CommandStartedEvent event){if(event.getCommandName().equals("findAndModify"))mutated.set(true);}
                @Override public void commandFailed(CommandFailedEvent event){
                    if(event.getCommandName().equals("abortTransaction")&&firstAbortMillis.compareAndSet(-1,event.getElapsedTime(TimeUnit.MILLISECONDS)))abortObserved.countDown();
                }
                @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event){
                    if(event.getCommandName().equals("abortTransaction")&&firstAbortMillis.compareAndSet(-1,event.getElapsedTime(TimeUnit.MILLISECONDS)))abortObserved.countDown();
                }
            };
            try(var observed=client(listener);var caller=Executors.newSingleThreadExecutor()) {
                var ownership=new MongoClaimOperations(observed);
                var claims=new MongoCacheWorkloadClaimStore(observed,observed.getDatabase(f.database().getName()),SCOPE,()->{
                    if(mutated.get()&&paused.compareAndSet(false,true)){ready.countDown();await(release);throw MongoCacheBusinessIdentity.businessFenced();}
                },null,ownership);
                failCommand(f,new Document("failCommands",List.of("abortTransaction")).append("blockConnection",true)
                        .append("blockTimeMS",3000),new Document("times",1));
                try {
                    long started=System.nanoTime();
                    var result=caller.submit(()->claims.withDeadline(started+Duration.ofSeconds(2).toNanos(),
                            ()->claims.acquirePipeline(PIPELINE,OWNER,1,TTL)));
                    assertThat(ready.await(1,TimeUnit.SECONDS)).isTrue();
                    long pauseUntil=started+Duration.ofMillis(1200).toNanos();
                    while(pauseUntil-System.nanoTime()>0)java.util.concurrent.locks.LockSupport.parkNanos(pauseUntil-System.nanoTime());
                    release.countDown();
                    assertThatThrownBy(()->result.get(2,TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class);
                    assertThat(abortObserved.await(1,TimeUnit.SECONDS)).isTrue();
                    assertThat(firstAbortMillis.get()).as("the first abort cannot restart the original two-second allowance").isBetween(0L,1000L);
                    assertThatThrownBy(ownership::closeIfIdle).isInstanceOf(TapstateException.class);
                } finally {release.countDown();failCommand(f,new Document(),"off");claims.awaitQuiescence(deadline());}
                ownership.closeIfIdle();
            }
        });
    }

    private static long deadline() {return System.nanoTime()+Duration.ofSeconds(10).toNanos();}
    private static void failCommand(Fixture f,Document data,Object mode) {
        f.admin().getDatabase("admin").runCommand(new Document("configureFailPoint","failCommand")
                .append("mode",mode).append("data",data));
    }

    @Test void admissionExhaustionRefusesWithoutOverflowAndStillAllowsRetirement() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            SystemCollections.CACHE_IDENTITY.on(f.database()).updateOne(new Document(),
                    new Document("$set", new Document("claimAdmissionFence", Long.MAX_VALUE - 1)));
            assertThatThrownBy(() -> claims.acquirePipeline(PIPELINE, OWNER, 1, TTL)).satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThat(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).countDocuments()).isEqualTo(1);
            assertThat(identity(f.database()).getLong("claimAdmissionFence")).isEqualTo(Long.MAX_VALUE - 1);
            f.domain().retireBusiness(SCOPE, "retire-a", ACTIVE);
            f.domain().retireBusiness(SCOPE, "retire-a", ACTIVE);
            assertThat(identity(f.database())).containsEntry("businessPhase", "RETIRED");
        });
    }

    @Test void aPipelineCannotAcquireByBareIdWithoutItsOriginalStateScope() {
        withBusiness(f -> {
            var before = snapshot(f.database());
            assertThatThrownBy(() -> f.domain().workloadClaims(SCOPE).acquire(KEY, OWNER, 1, TTL))
                    .satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void staleScopeCapturedBeforeReplacementCannotAcquireAFreshPipelineClaim() {
        withBusiness(f -> {
            var next = new PipelineIntentScope("cluster-a", 1, "incarnation-a", "orders", 2);
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).updateOne(new Document("_id", "orders"), new Document("$set", new Document("scope", header(next))));
            var before = snapshot(f.database());
            assertThatThrownBy(() -> f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL))
                    .satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThat(snapshot(f.database())).isEqualTo(before);
            assertThat(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).countDocuments()).isEqualTo(1);
            replacePreparedScope(f, next);
            var current = f.domain().workloadClaims(SCOPE).acquirePipeline(next, OWNER, 1, TTL);
            assertThat(current.acquired()).isTrue();
            assertThat(identity(f.database()).getLong("claimAdmissionFence")).isEqualTo(1);
        });
    }

    @Test void anAdmissionPausedAfterReadingOldStateCannotEscapeItsReplacement() {
        withBusiness(f -> {
            var paused = new CountDownLatch(1); var proceed = new CountDownLatch(1); var once = new AtomicBoolean();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (event.getCommandName().equals("update") && event.getCommand().getString("update").getValue().equals("pipeline_state")
                            && once.compareAndSet(false, true)) { paused.countDown(); await(proceed); }
                }
            };
            var next = new PipelineIntentScope("cluster-a", 1, "incarnation-a", "orders", 2);
            try (var observed = client(listener); var workers = Executors.newSingleThreadExecutor()) {
                var store = new MongoCacheWorkloadClaimStore(observed, observed.getDatabase(f.database().getName()), SCOPE, ACTIVE);
                var result = workers.submit(() -> store.acquirePipeline(PIPELINE, OWNER, 1, TTL));
                try {
                    assertThat(paused.await(10, TimeUnit.SECONDS)).isTrue();
                    // Replace only the state row: admission must conflict on this Pipeline, not a global switch write.
                    SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).updateOne(new Document("_id", "orders"), new Document("$set", new Document("scope", header(next))));
                } finally { proceed.countDown(); }
                assertThatThrownBy(() -> result.get(15, TimeUnit.SECONDS)).hasCauseInstanceOf(TapstateException.class)
                        .satisfies(error -> fenced(error.getCause()));
                assertThat(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).countDocuments()).isEqualTo(1);
                assertThat(SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).find().first()).containsEntry("scope", header(next))
                        .containsEntry("runtimeWriteFence", 1L);
                assertThat(identity(f.database()).getLong("claimAdmissionFence")).isZero();
            }
        });
    }

    @Test void completedAdmissionIsIncludedInAControlledReplacementAndKeepsClaimHistory() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var first = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var next = new PipelineIntentScope("cluster-a", 1, "incarnation-a", "orders", 2);
            String preparationId = UUID.randomUUID().toString();
            try (var session = f.admin().startSession()) {
                session.withTransaction(() -> {
                    SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).updateOne(session, new Document("_id", "orders"), new Document("$set", new Document("scope", header(next))));
                    SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(session,
                            WorkloadClaimDocuments.live(io.tapstate.spi.store.WorkloadClaimFence.from(first)),
                            List.of(new Document("$set", new Document("leaseUntil", "$$NOW").append("pipelineScope", header(next))
                                    .append("pipelinePreparation", MongoCachePipelinePreparations.marker(preparationId, io.tapstate.spi.store.PipelineCachePreparations.Phase.PREPARED)))));
                    return null;
                }, com.mongodb.TransactionOptions.builder().readConcern(com.mongodb.ReadConcern.SNAPSHOT)
                        .writeConcern(com.mongodb.WriteConcern.MAJORITY.withJournal(true)).build());
            }
            assertThat(claims.renew(first, TTL)).isEmpty();
            var second = claims.acquirePipeline(next, OWNER, 1, TTL).claim();
            assertThat(second.claimGeneration()).isEqualTo(first.claimGeneration() + 1);
            assertThat(claims.release(first)).isFalse();
            assertThat(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).countDocuments()).isEqualTo(1);
        });
    }

    @Test void missingKnownCheckpointRefusesAdmissionWithoutRepairOrCounterCommit() {
        withBusiness(f -> {
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).deleteOne(new Document("_id", "orders"));
            var before = snapshot(f.database());
            assertThatThrownBy(() -> f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL))
                    .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void wrongBusinessCoordinatesNeverEnterPipelineAdmission() {
        withBusiness(f -> {
            var before = snapshot(f.database());
            for (var wrong : List.of(new PipelineIntentScope("another", 1, "incarnation-a", "orders", 1),
                    new PipelineIntentScope("cluster-a", 2, "incarnation-a", "orders", 1),
                    new PipelineIntentScope("cluster-a", 1, "another-incarnation", "orders", 1)))
                assertThatThrownBy(() -> f.domain().workloadClaims(SCOPE).acquirePipeline(wrong, OWNER, 1, TTL))
                        .satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void exhaustedPipelineWriteFenceRefusesAdmissionWithoutOverflow() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var original = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            assertThat(claims.release(original)).isTrue();
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).updateOne(new Document("_id", "orders"),
                    new Document("$set", new Document("runtimeWriteFence", Long.MAX_VALUE - 1)));
            var before = snapshot(f.database());
            assertThatThrownBy(() -> f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL))
                    .satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void aStoreWithoutScopeAdmissionCannotFallBackToItsBareIdAcquire() {
        withBusiness(f -> {
            var before = snapshot(f.database());
            var raw = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()));
            assertThatThrownBy(() -> raw.acquirePipeline(PIPELINE, OWNER, 1, TTL)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            assertThatThrownBy(() -> raw.readPipeline(PIPELINE)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void fractionalClaimGenerationIsUnreadableInsteadOfBeingTruncated() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE); claims.acquirePipeline(PIPELINE, OWNER, 1, TTL);
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document(), new Document("$set", new Document("claimGeneration", 1.75d)));
            var before = snapshot(f.database());
            assertThatThrownBy(() -> claims.read(KEY)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void aKnownMissingGenerationCannotBeReconstructedBySameOwnerAcquisition() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE); claims.acquirePipeline(PIPELINE, OWNER, 1, TTL);
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document(), new Document("$unset", new Document("claimGeneration", 1)));
            var before = snapshot(f.database());
            assertThatThrownBy(() -> claims.acquirePipeline(PIPELINE, OWNER, 1, TTL)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void aMalformedClaimTypeUsesACodedDiagnosticWithoutItsRawValueOrCause() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE); claims.acquirePipeline(PIPELINE, OWNER, 1, TTL);
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document(), new Document("$set", new Document("resourceType", "private-sentinel-type")));
            var before = snapshot(f.database());
            assertThatThrownBy(() -> claims.read(KEY)).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                assertThat(error.getCause()).isNull(); assertThat(error.getMessage()).doesNotContain("private-sentinel-type");
            });
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void lossOfAKnownPipelineClaimCannotRestartItsGenerationCounters() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var original = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            claims.advanceExecution(original, 1, Set.of("node-a")).orElseThrow();
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).deleteMany(new Document());
            var before = snapshot(f.database());
            assertThatThrownBy(() -> claims.acquirePipeline(PIPELINE, OWNER, 1, TTL)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"contextExecutionGeneration", "executionClaimGeneration", "executionNodeIds", "failureClaimGeneration", "failureAfterMemberLoss"})
    void publishedExecutionContextCannotBeDefaultedOrRepairedWhenAFieldIsLost(String field) {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var original = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var run = claims.advanceExecution(original, 1, Set.of("node-a")).orElseThrow();
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document(), new Document("$unset", new Document(field, 1)));
            var before = snapshot(f.database());
            List<org.assertj.core.api.ThrowableAssert.ThrowingCallable> operations = List.of(
                    () -> claims.read(KEY), () -> claims.readAll(List.of(KEY)), () -> claims.renew(run, TTL),
                    () -> claims.release(run), () -> claims.advanceExecution(run, 1, Set.of("node-a")),
                    () -> claims.recordExecutionFailure(run, false), () -> claims.acquirePipeline(PIPELINE, OWNER, 1, TTL));
            for (var operation : operations) {
                assertThatThrownBy(operation).isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE); assertThat(error.getCause()).isNull();
                });
                assertThat(snapshot(f.database())).isEqualTo(before);
            }
        });
    }

    @Test void primitiveTypesAndCanonicalClaimKeysCannotBeCoercedIntoValidFacts() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var first = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            claims.advanceExecution(first, 1, Set.of("node-a")).orElseThrow();
            var table = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database());
            var original = table.find().first();
            for (var mutation : List.of(new Document("claimGeneration", 1), new Document("executionGeneration", 1),
                    new Document("topologyRevision", -1L), new Document("leaseUntil", "private-sentinel-time"),
                    new Document("ownerBootId", null), new Document("resourceId", "another"),
                    new Document("executionNodeIds", List.of("node-a", "node-a")), new Document("contextExecutionGeneration", 1.25d),
                    new Document("failureAfterMemberLoss", "bad"))) {
                table.updateOne(new Document(), new Document("$set", mutation));
                var before = snapshot(f.database());
                for (org.assertj.core.api.ThrowableAssert.ThrowingCallable read : List.<org.assertj.core.api.ThrowableAssert.ThrowingCallable>of(
                        () -> claims.read(KEY), () -> claims.readAll(List.of(KEY))))
                    assertThatThrownBy(read).isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE); assertThat(error.getCause()).isNull();
                    });
                assertThat(snapshot(f.database())).isEqualTo(before);
                table.replaceOne(new Document(), original);
            }
        });
    }

    @Test void completeExplicitUnknownContextIsSafeButPartialInitialContextIsNotDefaulted() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var first = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            assertThat(first.executionGeneration()).isZero();
            assertThat(claims.read(KEY).orElseThrow().claim()).isEqualTo(first);
            var table = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database());
            var initial = table.find().first();
            table.updateOne(new Document(), new Document("$set", new Document("contextExecutionGeneration", 0L)));
            assertThatThrownBy(() -> claims.read(KEY)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            table.replaceOne(new Document(), initial);
            claims.advanceExecution(first, 1, Set.of("node-a")).orElseThrow();
            table.updateOne(new Document(), new Document("$set", new Document("contextExecutionGeneration", 0L).append("executionClaimGeneration", 0L)
                    .append("executionNodeIds", List.of()).append("failureClaimGeneration", 0L).append("failureAfterMemberLoss", false)));
            var unknown = claims.read(KEY).orElseThrow().claim();
            assertThat(unknown.contextExecutionGeneration()).isZero();
            assertThat(claims.recordExecutionFailure(unknown, false)).isEmpty();
            var next = claims.advanceExecution(unknown, 1, Set.of("node-a")).orElseThrow();
            assertThat(next.contextExecutionGeneration()).isEqualTo(next.executionGeneration());
        });
    }

    @Test void pipelineAdmissionDoesNotDependOnTheRebuildableObservationCollection() {
        withBusiness(f -> {
            SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database()).drop();
            var claim = f.domain().workloadClaims(SCOPE).acquirePipeline(PIPELINE, OWNER, 1, TTL);
            assertThat(claim.acquired()).isTrue();
            assertThat(f.domain().pipelineStates(PIPELINE).read("orders")).isPresent();
            assertThat(f.domain().pipelineObservations(PIPELINE).read("orders")).isEmpty();
            assertThat(f.database().listCollectionNames().into(new ArrayList<>())).doesNotContain("pipeline_observation");
        });
    }

    @Test void pipelineScopeSurvivesTheOriginalTenureAndAuthorizationReadsAreReadOnly() {
        withBusiness(f -> {
            MongoPreparedPipelineHistoryFixture.seed(f.admin(), f.database(), PIPELINE);
            var claims = f.domain().workloadClaims(SCOPE);
            var empty = snapshot(f.database());
            assertThat(claims.readPipeline(PIPELINE).orElseThrow().leased()).isFalse();
            assertThat(snapshot(f.database())).isEqualTo(empty);
            var first = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            assertThat(claimScope(f.database())).isEqualTo(header(PIPELINE));
            var run = claims.advanceExecution(first, 1, Set.of("node-a")).orElseThrow();
            var failed = claims.recordExecutionFailure(run, false).orElseThrow();
            var renewed = claims.renew(failed, TTL).orElseThrow();
            var before = snapshot(f.database());
            assertThat(claims.readPipeline(PIPELINE).orElseThrow().claim()).isEqualTo(renewed);
            assertThat(claims.readPipeline(PIPELINE).orElseThrow().leased()).isTrue();
            assertThat(snapshot(f.database())).isEqualTo(before);
            assertThat(claims.release(renewed)).isTrue();
            assertThat(claims.readPipeline(PIPELINE).orElseThrow().leased()).isFalse();
            assertThat(claimScope(f.database())).isEqualTo(header(PIPELINE));
        });
    }

    @Test void aNewStateScopeTakesANewTenureAndDoesNotInheritItsOldRunContext() {
        withBusiness(f -> {
            MongoPreparedPipelineHistoryFixture.seed(f.admin(), f.database(), PIPELINE);
            var claims = f.domain().workloadClaims(SCOPE);
            var run = claims.advanceExecution(claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim(), 1, Set.of("node-a")).orElseThrow();
            var failed = claims.recordExecutionFailure(run, false).orElseThrow();
            assertThat(claims.release(failed)).isTrue();
            var next = nextScope();
            replacePreparedScope(f, next, true);
            var taken = claims.acquirePipeline(next, OWNER, 1, TTL).claim();
            assertThat(taken.claimGeneration()).isEqualTo(run.claimGeneration() + 1);
            assertThat(taken.executionGeneration()).isEqualTo(run.executionGeneration());
            assertThat(taken.contextExecutionGeneration()).isZero();
            assertThat(taken.executionClaimGeneration()).isZero(); assertThat(taken.executionNodeIds()).isEmpty();
            assertThat(taken.failureClaimGeneration()).isZero(); assertThat(taken.failureAfterMemberLoss()).isFalse();
            assertThat(claimScope(f.database())).isEqualTo(header(next));
            assertThat(claims.readPipeline(next).orElseThrow().claim()).isEqualTo(taken);
            assertThatThrownBy(() -> claims.readPipeline(PIPELINE)).satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThat(claims.release(failed)).isFalse();
            var advanced = claims.advanceExecution(taken, 1, Set.of("node-a")).orElseThrow();
            assertThat(advanced.contextExecutionGeneration()).isEqualTo(advanced.executionGeneration());
            assertThat(advanced.executionClaimGeneration()).isEqualTo(taken.claimGeneration());
            assertThat(claimScope(f.database())).isEqualTo(header(next));
        });
    }

    @Test void anUnretiredLiveTenureCannotMoveToAnotherPhysicalScope() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var held = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            var next = nextScope();
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).updateOne(new Document(), new Document("$set", new Document("scope", header(next))));
            var before = snapshot(f.database());
            assertThatThrownBy(() -> claims.acquirePipeline(next, OWNER, 1, TTL)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            assertThatThrownBy(() -> claims.renew(held, TTL)).satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThatThrownBy(() -> claims.advanceExecution(held, 1, Set.of("node-a"))).satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThatThrownBy(() -> claims.release(held)).satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
            assertThat(snapshot(f.database())).isEqualTo(before);
            assertThat(claimScope(f.database())).isEqualTo(header(PIPELINE));

            // Restore the deliberately split scope before performing the legitimate release and replacement.
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).updateOne(new Document("scope", header(next)),
                    new Document("$set", new Document("scope", header(PIPELINE))));
            assertThat(claims.release(held)).isTrue();
            replacePreparedScope(f, next);
            var successor = claims.acquirePipeline(next, OWNER, 1, TTL).claim();
            assertThat(successor.claimGeneration()).isEqualTo(held.claimGeneration() + 1);
            assertThat(claims.release(held)).isFalse();
            assertThat(claims.readPipeline(next).orElseThrow().claim()).isEqualTo(successor);
        });
    }

    @Test void aKnownMissingScopeCannotBeAdoptedOrRepairedByAnyOrdinaryClaimOperation() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var held = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document(), new Document("$unset", new Document("pipelineScope", 1)));
            var before = snapshot(f.database());
            List<org.assertj.core.api.ThrowableAssert.ThrowingCallable> operations = List.of(
                    () -> claims.read(KEY), () -> claims.readAll(List.of(KEY)), () -> claims.readPipeline(PIPELINE),
                    () -> claims.renew(held, TTL), () -> claims.release(held), () -> claims.advanceExecution(held, 1, Set.of("node-a")),
                    () -> claims.recordExecutionFailure(held, false), () -> claims.acquirePipeline(PIPELINE, OWNER, 1, TTL));
            for (var operation : operations) {
                assertThatThrownBy(operation).isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE); assertThat(error.getCause()).isNull();
                });
                assertThat(snapshot(f.database())).isEqualTo(before);
            }
        });
    }

    @Test void scopeTypesCoordinatesAndUnknownFieldsCannotBeDefaulted() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE); claims.acquirePipeline(PIPELINE, OWNER, 1, TTL);
            var original = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).find().first();
            for (var change : List.of(new Document("pipelineScope.bindingVersion", 1), new Document("pipelineScope.stateGeneration", 1),
                    new Document("pipelineScope.clusterId", "another"), new Document("pipelineScope.cacheIncarnation", "private-sentinel-incarnation"),
                    new Document("pipelineScope.pipelineId", "another"), new Document("pipelineScope.extra", "private-sentinel-field"))) {
                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document(), new Document("$set", change));
                var before = snapshot(f.database());
                assertThatThrownBy(() -> claims.readPipeline(PIPELINE)).isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE); assertThat(error.getCause()).isNull();
                    assertThat(error.getMessage()).doesNotContain("private-sentinel");
                });
                assertThat(snapshot(f.database())).isEqualTo(before);
                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).replaceOne(new Document(), original);
            }
        });
    }

    @Test void fixedScopeAuthorizationReadsDoNotDependOnTheProjectionCollection() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var held = claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim();
            SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database()).drop();
            var before = snapshot(f.database());
            assertThat(claims.readPipeline(PIPELINE).orElseThrow().claim()).isEqualTo(held);
            assertThat(snapshot(f.database())).isEqualTo(before);
            assertThat(f.database().listCollectionNames().into(new ArrayList<>())).doesNotContain("pipeline_observation");
        });
    }

    @Test void matchingNumericTokensCannotMakeAnOldPhysicalScopeCurrentAgain() {
        withBusiness(f -> {
            MongoPreparedPipelineHistoryFixture.seed(f.admin(), f.database(), PIPELINE);
            var claims = f.domain().workloadClaims(SCOPE);
            var run = claims.advanceExecution(claims.acquirePipeline(PIPELINE, OWNER, 1, TTL).claim(), 1, Set.of("node-a")).orElseThrow();
            assertThat(claims.release(run)).isTrue();
            var next = nextScope();
            replacePreparedScope(f, next, true);
            claims.acquirePipeline(next, OWNER, 1, TTL);
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document(), new Document("$set",
                    new Document("claimGeneration", run.claimGeneration()).append("executionGeneration", run.executionGeneration())));
            var sameNumbers = claims.readPipeline(next).orElseThrow().claim();
            assertThat(sameNumbers.claimGeneration()).isEqualTo(run.claimGeneration());
            assertThat(sameNumbers.executionGeneration()).isEqualTo(run.executionGeneration());
            assertThatThrownBy(() -> claims.readPipeline(PIPELINE)).satisfies(MongoCacheWorkloadClaimStoreIT::fenced);
        });
    }

    @Test void aLaterRetainedScopeCannotBeOverwrittenByAnOlderAdmission() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE); claims.acquirePipeline(PIPELINE, OWNER, 1, TTL);
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document(), new Document("$set", new Document("pipelineScope", header(nextScope()))));
            var before = snapshot(f.database());
            assertThatThrownBy(() -> claims.acquirePipeline(PIPELINE, OWNER, 1, TTL)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            assertThatThrownBy(() -> claims.readPipeline(PIPELINE)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void aWideCheckpointRemainsReadableInTheOrdinaryTransaction() {
        withBusiness(f -> {
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).updateOne(
                    new Document("_id", PIPELINE.pipelineId()), new Document("$set",
                            new Document("padding", "x".repeat(16 * 1024 * 1024 - 400))));
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(
                    new Document("_id", MongoWorkloadClaimStore.id(KEY)), new Document("$set",
                            new Document("padding", "x".repeat(64 * 1024))));
            var access = new MongoCachePipelineAccess(f.admin(), f.database(), PIPELINE, null, ACTIVE);
            var expected = access.transaction(session -> MongoStateStore.toCheckpoint(access.state(session)));
            var commands = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> commands.add(command + ":" + collection));
            try {
                assertThat(f.domain().pipelineStates(PIPELINE).read(PIPELINE.pipelineId())).contains(expected);
            } finally {
                MongoCommandObservation.COLLECTIONS.remove();
            }
            assertThat(commands).containsExactly("aggregate:cache_identity", "aggregate:cache_identity",
                    "find:pipeline_state", "find:workload_claims", "commitTransaction:");
        });
    }

    @Test void aProcessBackedChildUsesTheMongoSampleForItsEffectiveDeadline() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var key = new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.NODE_SESSION, SCOPE.clusterId());
            var node = claims.acquireProcessNode(key, new WorkloadOwner(key.resourceId(), "sampled-boot"), TTL).claim();
            io.tapstate.spi.store.ProcessNodeSession.open(node, TTL);
            try {
                var child = claims.acquireNodeBackedPipeline(PIPELINE, WorkloadClaimFence.from(node), 1).claim();
                var table = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database());
                var sampledChild = table.aggregate(List.of(new Document("$match", new Document("_id", MongoWorkloadClaimStore.id(child.key()))),
                        MongoWorkloadClaimStore.leaseRemaining(true))).first();
                // An intentionally distant server sample distinguishes the forwarded deadline from a JVM wall-clock value.
                var sample = java.time.Instant.parse("2000-01-01T00:00:00Z");
                var sampledNode = table.aggregate(List.of(new Document("$match", new Document("_id", MongoWorkloadClaimStore.id(key))),
                        new Document("$set", new Document("leaseRemainingMillis", new Document("$subtract",
                                List.of("$leaseUntil", java.util.Date.from(sample))))))).first();
                var reading = MongoWorkloadClaimStore.observedPipelineReading(sampledChild, sampledNode);
                assertThat(reading.leaseRemaining()).isEqualTo(TTL);
                assertThat(reading.claim().leaseUntil()).isEqualTo(sample.plus(TTL));
                assertThat(WorkloadClaimFence.from(reading.claim())).isEqualTo(WorkloadClaimFence.from(child));
            } finally {
                io.tapstate.spi.store.ProcessNodeSession.close(node);
            }
        });
    }

    @Test void processRestartUsesANewGenerationAndAnOrphanCannotAuthorizeOldWrites() {
        withBusiness(f -> {
            var store = f.domain().workloadClaims(SCOPE);
            var key = new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.NODE_SESSION, SCOPE.clusterId());
            var first = store.acquireProcessNode(key, new WorkloadOwner(key.resourceId(), "first-boot"), TTL).claim();
            var old = WorkloadClaimFence.from(first);
            io.tapstate.spi.store.ProcessNodeSession.open(first, TTL);
            try {
                assertThat(store.read(key).orElseThrow().leased()).isTrue();
                var pipeline = store.acquireNodeBackedPipeline(PIPELINE, old, 1).claim();
                assertThat(store.readPipeline(PIPELINE).orElseThrow().leased()).isTrue();
                assertThat(store.acquireProcessNode(key, first.owner(), TTL).acquired()).isFalse();
                // A crash loses only process memory; the original Mongo documents stay in place.
                io.tapstate.spi.store.ProcessNodeSession.close(first);
                assertThat(store.readPipeline(PIPELINE).orElseThrow().leased()).isFalse();
                var next = store.acquireProcessNode(key, new WorkloadOwner(key.resourceId(), "second-boot"), TTL).claim();
                assertThat(next.claimGeneration()).isGreaterThan(first.claimGeneration());
                io.tapstate.spi.store.ProcessNodeSession.open(next, TTL);
                try {
                    assertThat(store.release(first)).isFalse();
                    assertThatThrownBy(() -> store.acquireNodeBackedPipeline(PIPELINE, old, 1)).isInstanceOf(TapstateException.class);
                    var replacement = store.acquireNodeBackedPipeline(PIPELINE, WorkloadClaimFence.from(next), 1).claim();
                    assertThat(replacement.claimGeneration()).isGreaterThan(pipeline.claimGeneration());
                    assertThat(store.advanceExecution(pipeline, 1, Set.of(first.owner().nodeId()))).isEmpty();
                } finally { io.tapstate.spi.store.ProcessNodeSession.close(next); }
            } finally { io.tapstate.spi.store.ProcessNodeSession.close(first); }
        });
    }

    @Test void anOversizedClaimSnapshotStillRequiresTheOriginalLiveNodeLease() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var owner = new WorkloadOwner(SCOPE.clusterId(), "original-boot");
            var nodeKey = new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.NODE_SESSION, SCOPE.clusterId());
            var node = claims.acquire(nodeKey, owner, 1, TTL).claim();
            var original = claims.acquireNodeBackedPipeline(PIPELINE, WorkloadClaimFence.from(node), 1).claim();
            var running = claims.advanceExecution(original, 1, Set.of(owner.nodeId())).orElseThrow();
            var fence = WorkloadClaimFence.from(running);
            assertThat(claims.readPipeline(PIPELINE).orElseThrow().leased()).isTrue();

            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).updateOne(
                    new Document("_id", PIPELINE.pipelineId()), new Document("$set",
                            new Document("padding", "x".repeat(16 * 1024 * 1024 - 16 * 1024))));
            var claimRows = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database());
            claimRows.updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)), new Document("$set",
                    new Document("padding", "x".repeat(64 * 1024))));
            var renewed = claims.renew(node, Duration.ofSeconds(90)).orElseThrow();
            var commands = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> commands.add(command + ":" + collection));
            try {
                var reading = claims.readPipeline(PIPELINE).orElseThrow();
                assertThat(WorkloadClaimFence.from(reading.claim())).isEqualTo(fence);
                assertThat(reading.claim().leaseUntil()).isEqualTo(renewed.leaseUntil());
                assertThat(reading.leased()).isTrue();
            } finally {
                MongoCommandObservation.COLLECTIONS.remove();
            }
            assertThat(commands).containsSubsequence("aggregate:cache_identity", "aggregate:workload_claims");

            var nodeId = new Document("_id", MongoWorkloadClaimStore.id(nodeKey));
            claimRows.updateOne(nodeId, new Document("$set", new Document("leaseUntil", new java.util.Date(0))));
            assertThat(claims.readPipeline(PIPELINE).orElseThrow().leased()).isFalse();
            claimRows.updateOne(nodeId, new Document("$set", new Document("ownerBootId", "replacement-boot")
                    .append("claimGeneration", node.claimGeneration() + 1)
                    .append("leaseUntil", java.util.Date.from(renewed.leaseUntil()))));
            var replaced = claims.readPipeline(PIPELINE).orElseThrow();
            assertThat(WorkloadClaimFence.from(replaced.claim())).isEqualTo(fence);
            assertThat(replaced.leased()).isFalse();
        });
    }

    private static PipelineIntentScope nextScope() { return new PipelineIntentScope("cluster-a", 1, "incarnation-a", "orders", 2); }
    private static void replacePreparedScope(Fixture f, PipelineIntentScope next) {
        replacePreparedScope(f, next, false);
    }

    private static void replacePreparedScope(Fixture f, PipelineIntentScope next, boolean prepareHistory) {
        String preparationId = UUID.randomUUID().toString();
        try (var session = f.admin().startSession()) {
            session.withTransaction(() -> {
                SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).updateOne(session, new Document(), new Document("$set", new Document("scope", header(next))));
                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(session, new Document("_id", MongoWorkloadClaimStore.id(KEY)),
                        new Document("$set", new Document("pipelineScope", header(next)).append("pipelinePreparation",
                                MongoCachePipelinePreparations.marker(preparationId, io.tapstate.spi.store.PipelineCachePreparations.Phase.PREPARED))
                                .append("contextExecutionGeneration", 0L).append("executionClaimGeneration", 0L).append("executionNodeIds", List.of())
                                .append("failureClaimGeneration", 0L).append("failureAfterMemberLoss", false)));
                if (prepareHistory) new MongoCacheClusterHistory(f.database()).seedPipeline(session, next, preparationId);
                return null;
            });
        }
    }

    private static Document claimScope(MongoDatabase database) { return SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find().first().get("pipelineScope", Document.class); }

    private static Document header(PipelineIntentScope scope) {
        return new Document("clusterId", scope.clusterId()).append("bindingVersion", scope.bindingVersion()).append("cacheIncarnation", scope.cacheIncarnation())
                .append("pipelineId", scope.pipelineId()).append("stateGeneration", scope.stateGeneration());
    }
    private static MongoClient client(CommandListener listener) {
        return MongoClients.create(MongoClientSettings.builder().applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl()))
                .addCommandListener(listener).build());
    }
    private static void await(CountDownLatch latch) {
        try { if (!latch.await(15, TimeUnit.SECONDS)) throw new AssertionError("test barrier did not open"); }
        catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
    }
    private static Document identity(MongoDatabase database) { return SystemCollections.CACHE_IDENTITY.on(database).find().first(); }
    private static List<Document> claimBodies(MongoDatabase database) {
        var rows = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find().sort(new Document("_id", 1)).into(new ArrayList<>());
        rows.forEach(row -> row.remove("leaseUntil")); return rows;
    }
    private static Map<String, List<Document>> snapshot(MongoDatabase database) {
        var facts = new java.util.TreeMap<String, List<Document>>();
        for (var table : List.of(SystemCollections.CACHE_IDENTITY, SystemCollections.CACHE_SCHEMA_MIGRATIONS, SystemCollections.CACHE_WORKLOAD_CLAIMS,
                SystemCollections.CACHE_PIPELINE_STATE, SystemCollections.CACHE_PIPELINE_OBSERVATION))
            facts.put(table.collectionName(), table.on(database).find().sort(new Document("_id", 1)).into(new ArrayList<>()));
        return facts;
    }
    private static void fenced(Throwable failure) { assertThat(failure).isInstanceOfSatisfying(TapstateException.class,
            error -> assertThat(error.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED)); }
    private static void withBusiness(Scenario scenario) {
        String databaseName = "cache_claims_" + UUID.randomUUID().toString().replace("-", "");
        var binding = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, MONGO.getReplicaSetUrl(databaseName), databaseName, null);
        try (var admin = MongoClients.create(MONGO.getReplicaSetUrl());
             var domain = MongoCacheDomain.connect(binding, Duration.ofSeconds(5), "cache-claims-test")) {
            var database = admin.getDatabase(databaseName);
            try {
                domain.prepareAuth(AUTH, "auth-a", ACTIVE);
                try (var session = admin.startSession()) {
                    for (var table : List.of(SystemCollections.CACHE_WORKLOAD_CLAIMS, SystemCollections.CACHE_PIPELINE_STATE,
                            SystemCollections.CACHE_PIPELINE_OBSERVATION)) table.prepareCollectionOn(database, session);
                }
                SystemCollections.CACHE_PIPELINE_STATE.on(database).insertOne(new Document("_id", "orders").append("scope", header(PIPELINE))
                        .append("stateJson", "NEW").append("epoch", 0L).append("touchMillis", 0L).append("runtimeWriteFence", 1L));
                // Explicit retained PREPARED fixture; ordinary acquisition cannot bootstrap a missing claim.
                var raw = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database));
                var retained = raw.acquire(KEY, OWNER, 1, TTL).claim();
                raw.release(retained);
                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)),
                        new Document("$set", new Document("pipelineScope", header(PIPELINE)).append("pipelinePreparation",
                                MongoCachePipelinePreparations.marker(UUID.randomUUID().toString(), io.tapstate.spi.store.PipelineCachePreparations.Phase.PREPARED))));
                SystemCollections.CACHE_IDENTITY.on(database).updateOne(new Document("_id", "cluster"), new Document("$set",
                        new Document("businessPhase", "READY").append("businessPreparationId", "business-a").append("claimAdmissionFence", 0L)));
                SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(database).insertOne(new Document("_id", "business").append("installedVersion", 1)
                        .append("phase", "READY").append("epoch", 1L).append("operationId", "business-a"));
                scenario.run(new Fixture(admin, database, domain, binding));
            } finally { database.drop(); }
        } catch (RuntimeException | Error failure) { throw failure; }
        catch (Exception failure) { throw new AssertionError(failure); }
    }
    private record Fixture(MongoClient admin, MongoDatabase database, MongoCacheDomain domain, StorageBinding.Connection binding) {}
    @FunctionalInterface private interface Scenario { void run(Fixture fixture) throws Exception; }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"renewed","missing","expired","replaced","malformed"})
    void oneSnapshotRechecksTheOriginalNodeBackedTenure(String mode){
        withBusiness(f->{
            var claims=f.domain().workloadClaims(SCOPE);var table=SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database());
            var owner=new WorkloadOwner(SCOPE.clusterId(),"original-boot");
            var nodeKey=new WorkloadClaimKey(SCOPE.clusterId(),WorkloadClaimType.NODE_SESSION,SCOPE.clusterId());
            var node=claims.acquire(nodeKey,owner,1,TTL).claim();
            var original=claims.acquireNodeBackedPipeline(PIPELINE,WorkloadClaimFence.from(node),1).claim();
            var running=claims.advanceExecution(original,1,Set.of(owner.nodeId())).orElseThrow();
            assertThat(claims.readPipeline(PIPELINE).orElseThrow().leased()).isTrue();
            var filter=new Document("_id",MongoWorkloadClaimStore.id(nodeKey));
            io.tapstate.spi.store.WorkloadClaim renewed=null;
            switch(mode){
                case "renewed"->renewed=claims.renew(node,Duration.ofSeconds(60)).orElseThrow();
                case "missing"->table.deleteOne(filter);
                case "expired"->table.updateOne(filter,new Document("$set",new Document("leaseUntil",new java.util.Date(0))));
                case "replaced"->table.updateOne(filter,new Document("$set",new Document("ownerBootId","replacement-boot").append("claimGeneration",node.claimGeneration()+1)));
                case "malformed"->table.updateOne(filter,new Document("$set",new Document("claimGeneration","invalid-generation")));
            }
            var commands=new java.util.ArrayList<String>();MongoCommandObservation.CURRENT.set(commands::add);
            try{
                if(mode.equals("malformed"))assertThatThrownBy(()->claims.readPipeline(PIPELINE)).isInstanceOfSatisfying(TapstateException.class,e->assertThat(e.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
                else{
                    var observed=claims.readPipeline(PIPELINE).orElseThrow();
                    assertThat(WorkloadClaimFence.from(observed.claim())).isEqualTo(WorkloadClaimFence.from(running));
                    assertThat(observed.leased()).isEqualTo(mode.equals("renewed"));
                    if(renewed!=null)assertThat(observed.claim().leaseUntil()).isEqualTo(renewed.leaseUntil());
                }
            }finally{MongoCommandObservation.CURRENT.remove();}
            assertThat(commands).containsExactly("aggregate");
        });
    }
    @Test
    void boundedNodeProofKeepsWideFallbackOriginalScopeAndRetiredAdmission() {
        withBusiness(f -> {
            var claims = f.domain().workloadClaims(SCOPE);
            var table = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database());
            var owner = new WorkloadOwner(SCOPE.clusterId(), "node-proof-boot");
            var nodeKey = new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.NODE_SESSION, owner.nodeId());
            var node = claims.acquire(nodeKey, owner, 1, TTL).claim();
            var pipeline = claims.acquireNodeBackedPipeline(PIPELINE, WorkloadClaimFence.from(node), 1).claim();
            var expected = WorkloadClaimFence.from(pipeline);
            table.updateOne(new Document("_id", MongoWorkloadClaimStore.id(nodeKey)),
                    new Document("$set", new Document("wideFixture", "x".repeat(70 * 1024))));
            var commands = new ArrayList<String>();
            MongoCommandObservation.CURRENT.set(commands::add);
            try {
                var observed = claims.readPipeline(PIPELINE).orElseThrow();
                assertThat(observed.leased()).isTrue();
                assertThat(WorkloadClaimFence.from(observed.claim())).isEqualTo(expected);
            } finally { MongoCommandObservation.CURRENT.remove(); }
            assertThat(commands).contains("find", "commitTransaction").doesNotContain("listCollections", "listIndexes");
            var stale = new PipelineIntentScope(PIPELINE.clusterId(), PIPELINE.bindingVersion(), PIPELINE.cacheIncarnation(),
                    PIPELINE.pipelineId(), PIPELINE.stateGeneration() + 1);
            assertThatThrownBy(() -> claims.readPipeline(stale)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));
            SystemCollections.CACHE_IDENTITY.on(f.database()).updateOne(new Document("_id", "cluster"),
                    new Document("$set", new Document("businessPhase", "RETIRED")));
            assertThatThrownBy(() -> claims.readPipeline(PIPELINE)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));
        });
    }

}
