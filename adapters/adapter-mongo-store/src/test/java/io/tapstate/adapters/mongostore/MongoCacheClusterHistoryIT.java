package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClients;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.CachePreparation;
import io.tapstate.spi.store.ClusterCapacity;
import io.tapstate.spi.store.ClusterExecutionProfile;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineCachePreparations;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelinePreparation;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RequiresDocker
class MongoCacheClusterHistoryIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withTmpFs(Map.of("/data/db", "rw,size=1g", "/data/configdb", "rw,size=16m"));
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private static final TransactionOptions PREPARATION = TransactionOptions.builder().readConcern(ReadConcern.LOCAL)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();

    @Test void aMissingQueueRootCannotBeRecreatedByReadingPreparedHistory() {
        try (var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var db = client.getDatabase("cluster_history_" + UUID.randomUUID().toString().replace("-", ""));
            assertThat(db.listCollectionNames().into(new ArrayList<>())).isEmpty();
            try (var session = client.startSession()) {
                var history = new MongoCacheClusterHistory(db);
                var namespaces = new MongoCacheMetadataStructure(db, Duration.ofDays(15));
                var business = new CacheBusinessScope("cluster", 1, "cache");
                var pipeline = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
                session.withTransaction(() -> {
                    namespaces.prepareClusterHistoryInTransaction(session, () -> {});
                    history.seedCluster(session, business, "original-business");
                    return null;
                }, PREPARATION);
                namespaces.verifyClusterHistory();
                session.withTransaction(() -> {
                    history.seedPipeline(session, pipeline, "original-pipeline");
                    history.requireCluster(session, business, "original-business");
                    var roots = history.requirePipeline(session, pipeline, "original-pipeline");
                    assertThat(roots.capacity()).containsEntry("receiptCount", 0L);
                    assertThat(roots.queue()).containsEntry("state", "IDLE");
                    return null;
                }, TRANSACTION);

                var key = new Document("_id", MongoPipelinePreparationFacts.scope(pipeline));
                var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(db);
                assertThat(queue.deleteOne(key).getDeletedCount()).isEqualTo(1);
                assertThatThrownBy(() -> session.withTransaction(
                        () -> history.requirePipeline(session, pipeline, "original-pipeline"), TRANSACTION))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
                assertThat(queue.find(key).first()).isNull();
                assertThat(SystemCollections.CACHE_CLUSTER_CAPACITY_OCCUPANCY.on(db).countDocuments(key)).isEqualTo(1);
            } finally {
                db.drop();
                assertThat(client.listDatabaseNames().into(new ArrayList<>())).doesNotContain(db.getName());
            }
        }
    }

    @Test void versionsOneAndTwoResumeTheSameCommittedBatchAndKeepTheOriginalPipelineFacts() throws Exception {
        for (int version : List.of(1, 2)) {
            try (var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
                var db = client.getDatabase("cluster_upgrade_" + UUID.randomUUID().toString().replace("-", ""));
                assertThat(db.listCollectionNames().into(new ArrayList<>())).isEmpty();
                var target = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                        MONGO.getReplicaSetUrl(), db.getName(), null);
                var original = new CachePreparation("original-business", new CacheAuthScope("cluster", 1,
                        StorageBinding.Mode.OP, "cache", 1));
                Runnable active = () -> {};
                try (var cache = MongoCacheDomain.connect(target, Duration.ofSeconds(10), "cluster-upgrade-it")) {
                    cache.prepareAuth(original.authScope(), original.operationId(), active);
                    cache.prepareConfirmedInitialBusiness(original, active);
                    if (version == 2) cache.prepareValidationSchema(original, UUID.randomUUID().toString());

                    var pipeline = preparedPipeline(original);
                    var originalClaim = insertLegacyPipeline(db, pipeline);
                    var states = SystemCollections.CACHE_PIPELINE_STATE.on(db);
                    var originalState = states.find().first();
                    var schemas = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(db);
                    var schemaId = new Document("_id", "business");
                    var originalSchema = schemas.find(schemaId).first();
                    assertThat(originalSchema).containsEntry("installedVersion", version);

                    var preparation = new MongoCacheClusterRecoveryPreparation(client, db, original, Duration.ofDays(15), active);
                    var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(db);
                    var oldClaimId = new Document("_id", originalClaim.get("_id"));
                    claims.updateOne(oldClaimId, new Document("$set", new Document("leaseUntil", new Date(System.currentTimeMillis() + 60_000))));
                    assertThatThrownBy(() -> preparation.prepare(cursor -> page(pipeline, cursor))).isInstanceOf(TapstateException.class);
                    assertThat(schemas.find(schemaId).first()).isEqualTo(originalSchema);
                    assertThat(db.listCollectionNames().into(new ArrayList<>())).doesNotContain("cluster_recovery_queue");
                    claims.replaceOne(oldClaimId, originalClaim);
                    var stop = new AtomicBoolean(true);
                    var interruption = new IllegalStateException("operator stopped after the first committed batch");
                    Runnable interrupted = () -> assertThatThrownBy(() -> preparation.prepare(cursor -> {
                            var progress = schemas.find(schemaId).first().get(MongoCacheClusterRecoveryPreparation.MARKER, Document.class);
                            if (cursor != null && progress != null && stop.getAndSet(false)) throw interruption;
                            return page(pipeline, cursor);
                        })).isSameAs(interruption);
                    if (version == 1) checkConcurrentLegacyRead(cache, original, interrupted);
                    else interrupted.run();
                    var pending = schemas.find(schemaId).first();
                    var journal = pending.get(MongoCacheClusterRecoveryPreparation.MARKER, Document.class);
                    assertThat(pending).containsEntry("installedVersion", version).containsEntry("phase", "PREPARING");
                    assertThat(journal).containsEntry("cursor", "orders").containsEntry("preparedCount", 1L);
                    assertThatThrownBy(() -> cache.loadBusinessScope(original.businessScope())).isInstanceOf(TapstateException.class);

                    preparation.prepare(cursor -> page(pipeline, cursor));
                    var completed = schemas.find(schemaId).first();
                    assertThat(completed).containsEntry("installedVersion", 3).containsEntry("phase", "READY");
                    assertThat(completed.get(MongoCacheClusterRecoveryPreparation.MARKER, Document.class))
                            .isEqualTo(new Document(journal).append("phase", "READY"));
                    assertThat(completed.get("validation")).isEqualTo(originalSchema.get("validation"));
                    assertThat(states.find().first()).isEqualTo(originalState);
                    assertThat(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(db)
                            .find(new Document("_id", originalClaim.get("_id"))).first()).isEqualTo(originalClaim);
                    assertThat(cache.loadBusinessScope(original.businessScope())).isEqualTo(original.businessScope());
                    preparation.prepare(cursor -> page(pipeline, cursor));
                    assertThat(schemas.find(schemaId).first()).isEqualTo(completed);

                    var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(db);
                    assertThat(queue.deleteOne(new Document()).getDeletedCount()).isEqualTo(1);
                    assertThatThrownBy(() -> preparation.prepare(cursor -> page(pipeline, cursor))).isInstanceOf(TapstateException.class);
                    assertThat(queue.countDocuments()).isZero();
                } finally {
                    db.drop();
                    assertThat(client.listDatabaseNames().into(new ArrayList<>())).doesNotContain(db.getName());
                }
            }
        }
    }

    private static MongoCacheClusterRecoveryPreparation.Page page(PipelinePreparation pipeline, String after) {
        return new MongoCacheClusterRecoveryPreparation.Page(7, after == null ? List.of(pipeline) : List.of(), false);
    }

    private static void checkConcurrentLegacyRead(MongoCacheDomain cache, CachePreparation original,
            Runnable publishPreparing) throws Exception {
        var retainedVersion = new CountDownLatch(1);
        var proceed = new CountDownLatch(1);
        try (var executor = Executors.newSingleThreadExecutor()) {
            var second = executor.submit(() -> {
                MongoCommandObservation.COLLECTIONS.set((command, table) -> {
                    if (table.equals("cache_identity") && retainedVersion.getCount() != 0) {
                        retainedVersion.countDown();
                        try {
                            if (!proceed.await(10, TimeUnit.SECONDS)) throw new AssertionError("first preparer did not publish");
                        } catch (InterruptedException stopped) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(stopped);
                        }
                    }
                });
                try { cache.prepareLegacyClusterRecoveryInputs(original, null, () -> {}); }
                finally { MongoCommandObservation.COLLECTIONS.remove(); }
            });
            try {
                assertThat(retainedVersion.await(10, TimeUnit.SECONDS)).isTrue();
                publishPreparing.run();
            } finally { proceed.countDown(); }
            second.get(10, TimeUnit.SECONDS);
        }
    }

    @Test void businessStartupCompletesTheOriginalValidationOperationBeforeClusterStoragePreparation() {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String configName = "cluster_config_" + suffix;
        String cacheName = "cluster_cache_" + suffix;
        String cluster = "cluster";
        var settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(configName), null, Duration.ofSeconds(10));
        var target = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, MONGO.getReplicaSetUrl(), cacheName, null);
        var setup = new StorageSetupScope(cluster, "installation", "original-business", 1);
        var validationOperation = UUID.randomUUID();
        try (var raw = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var config = raw.getDatabase(configName);
            var cacheDatabase = raw.getDatabase(cacheName);
            assertThat(config.listCollectionNames().into(new ArrayList<>())).isEmpty();
            assertThat(cacheDatabase.listCollectionNames().into(new ArrayList<>())).isEmpty();
            try (var cache = MongoCacheDomain.connect(target, Duration.ofSeconds(10), "cluster-validation-it")) {
                try (var original = MongoConfigurationBootstrap.prepare(settings, cluster, "installation", "original-business", 1)) {
                    var source = new SourceResource(StorageBinding.defaultSourceId(StorageBinding.Mode.OP), null, "mongodb",
                            Map.of("uri", MONGO.getReplicaSetUrl("master_" + suffix)), null, null, null, null);
                    var committed = original.bindings().commitWithFirstCache(setup, StorageBinding.Mode.OP, target, source);
                    cache.prepareFirstAuth(committed.firstCreation().orElseThrow());
                    cache.prepareInitialBusiness(committed.preparation(), () -> {});
                    original.bindings().complete(setup);
                }
                try (var maintenance = MongoConfigurationDomain.prepareValidationSchema(settings, cluster, validationOperation)) {
                    maintenance.prepareCache(cache);
                }
                var configSchema = SystemCollections.SCHEMA_MIGRATIONS.on(config);
                var configId = new Document("_id", "config");
                assertThat(configSchema.find(configId).first().get("validation", Document.class))
                        .containsEntry("phase", "PREPARING");
                try (var starting = MongoConfigurationDomain.openForBusinessStartup(settings, cluster)) {
                    var original = starting.bindings().cachePreparation().orElseThrow();
                    starting.prepareClusterRecoveryStorage(original, cache, () -> {});
                    assertThat(configSchema.find(configId).first().get("validation", Document.class))
                            .containsEntry("phase", "READY").containsEntry("operationId", validationOperation.toString());
                    var business = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(cacheDatabase)
                            .find(new Document("_id", "business")).first();
                    assertThat(business).containsEntry("installedVersion", 3);
                    assertThat(business.get("validation", Document.class))
                            .containsEntry("phase", "READY").containsEntry("operationId", validationOperation.toString());
                }
            } finally {
                cacheDatabase.drop();
                config.drop();
                assertThat(raw.listDatabaseNames().into(new ArrayList<>())).doesNotContain(cacheName, configName);
            }
        }
    }

    @Test void activeProfilesRejectMixedMembersAndOnlyOneExpiredGenerationCanBeReplaced() throws Exception {
        try (var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var db = client.getDatabase("cluster_profile_" + UUID.randomUUID().toString().replace("-", ""));
            assertThat(db.listCollectionNames().into(new ArrayList<>())).isEmpty();
            var endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                    MONGO.getReplicaSetUrl(), db.getName(), null);
            var original = new CachePreparation("original-business", new CacheAuthScope("cluster", 1,
                    StorageBinding.Mode.OP, "cache", 1));
            try (var cache = MongoCacheDomain.connect(endpoint, Duration.ofSeconds(10), "cluster-profile-it")) {
                Runnable active = () -> {};
                cache.prepareAuth(original.authScope(), original.operationId(), active);
                cache.prepareConfirmedInitialBusiness(original, active);
                new MongoCacheClusterRecoveryPreparation(client, db, original, Duration.ofDays(15), active)
                        .prepare(after -> new MongoCacheClusterRecoveryPreparation.Page(0, List.of(), false));
                var scope = original.businessScope();
                var claims = cache.workloadClaims(scope);
                var alpha = new ClusterExecutionProfile(Map.of("build", "alpha"));
                var beta = new ClusterExecutionProfile(Map.of("build", "beta"));
                var gamma = new ClusterExecutionProfile(Map.of("build", "gamma"));
                var first = claims.acquireClusterNode(nodeKey("first"), new WorkloadOwner("first", "first-boot"),
                        alpha, Duration.ofSeconds(3)).orElseThrow();
                assertThat(first.generation()).isEqualTo(1);
                var membership = cache.clusterMembership(scope, WorkloadClaimFence.from(first.attempt().claim()), active);
                assertThat(membership.createIfAbsent("cluster", Set.of("first")).revision()).isEqualTo(1);
                assertThat(claims.acquireClusterNode(nodeKey("other"), new WorkloadOwner("other", "other-boot"),
                        beta, Duration.ofSeconds(5))).isEmpty();
                assertThat(claims.read(nodeKey("other"))).isEmpty();
                var renewed = claims.renew(first.attempt().claim(), Duration.ofSeconds(3)).orElseThrow();
                assertThat(claims.release(renewed)).isTrue();
                assertThat(claims.acquireClusterNode(nodeKey("other"), new WorkloadOwner("other", "other-boot"),
                        beta, Duration.ofSeconds(5))).isEmpty();
                long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                while (db.runCommand(new Document("hello", 1)).getDate("localTime").toInstant().isBefore(renewed.leaseUntil())
                        && System.nanoTime() < deadline) Thread.sleep(20);

                try (var racers = Executors.newFixedThreadPool(2)) {
                    var begin = new CountDownLatch(1);
                    var left = racers.submit(() -> {
                        begin.await();
                        return claims.acquireClusterNode(nodeKey("left"), new WorkloadOwner("left", "left-boot"),
                                beta, Duration.ofSeconds(10));
                    });
                    var right = racers.submit(() -> {
                        begin.await();
                        return claims.acquireClusterNode(nodeKey("right"), new WorkloadOwner("right", "right-boot"),
                                gamma, Duration.ofSeconds(10));
                    });
                    begin.countDown();
                    var winners = List.of(left.get(10, TimeUnit.SECONDS), right.get(10, TimeUnit.SECONDS))
                            .stream().flatMap(java.util.Optional::stream).toList();
                    assertThat(winners).singleElement().satisfies(winner -> {
                        assertThat(winner.generation()).isEqualTo(2);
                        assertThat(membership.read("cluster")).isEmpty();
                        var next = cache.clusterMembership(scope, WorkloadClaimFence.from(winner.attempt().claim()), active);
                        assertThat(next.createIfAbsent("cluster", Set.of(winner.attempt().claim().owner().nodeId())).revision()).isEqualTo(2);
                    });
                }
                assertThat(claims.renew(renewed, Duration.ofSeconds(5))).isEmpty();
            } finally {
                db.drop();
                assertThat(client.listDatabaseNames().into(new ArrayList<>())).doesNotContain(db.getName());
            }
        }
    }

    private static WorkloadClaimKey nodeKey(String node) {
        return new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, node);
    }

    private static PipelinePreparation preparedPipeline(CachePreparation original) {
        return preparedPipeline(original, "orders");
    }

    private static PipelinePreparation preparedPipeline(CachePreparation original, String id) {
        var business = original.businessScope();
        var scope = new PipelineIntentScope(business.clusterId(), business.bindingVersion(), business.cacheIncarnation(), id, 1);
        var node = new WorkloadClaimFence(new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.NODE_SESSION, "old"),
                new WorkloadOwner("old", "boot"), 1, 0, 0);
        return new PipelinePreparation(id, 1, PipelinePreparation.Phase.COMPLETE,
                scope, UUID.randomUUID().toString(), node);
    }

    @Test void concurrentStartsShareOneMembersFrozenCapacity() throws Exception {
        try (var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var db = client.getDatabase("cluster_capacity_" + UUID.randomUUID().toString().replace("-", ""));
            assertThat(db.listCollectionNames().into(new ArrayList<>())).isEmpty();
            var endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                    MONGO.getReplicaSetUrl(), db.getName(), null);
            var original = new CachePreparation("original-business", new CacheAuthScope("cluster", 1,
                    StorageBinding.Mode.OP, "cache", 1));
            try (var cache = MongoCacheDomain.connect(endpoint, Duration.ofSeconds(10), "cluster-capacity-it")) {
                Runnable active = () -> {};
                cache.prepareAuth(original.authScope(), original.operationId(), active);
                cache.prepareConfirmedInitialBusiness(original, active);
                var left = preparedPipeline(original, "left");
                var right = preparedPipeline(original, "right");
                insertLegacyPipeline(db, left);
                insertLegacyPipeline(db, right);
                new MongoCacheClusterRecoveryPreparation(client, db, original, Duration.ofDays(15), active)
                        .prepare(after -> new MongoCacheClusterRecoveryPreparation.Page(0,
                                after == null ? List.of(left, right) : List.of(), false));
                var business = original.businessScope();
                var claims = cache.workloadClaims(business);
                var node = new WorkloadOwner("member", "boot");
                var ceilings = new java.util.HashMap<String, String>();
                ClusterCapacity.ZERO.amounts().keySet().forEach(dimension -> ceilings.put("cluster-capacity." + dimension, "10"));
                ceilings.put("deployment", "PROCESS_FAILURE_ONLY");
                var profile = new ClusterExecutionProfile(ceilings);
                var admitted = claims.acquireClusterNode(nodeKey("member"), node, profile,
                        Duration.ofMinutes(1)).orElseThrow().attempt().claim();
                var peer = claims.acquireClusterNode(nodeKey("peer"), new WorkloadOwner("peer", "peer-boot"), profile,
                        Duration.ofMinutes(1)).orElseThrow().attempt().claim();
                cache.clusterMembership(business, WorkloadClaimFence.from(admitted), active)
                        .createIfAbsent("cluster", Set.of("member", "peer"));
                assertThat(claims.release(peer)).isTrue();
                var demand = new ClusterCapacity(6, 1, 1, 2, 3, 4);
                var capacity = cache.clusterCapacity(business);
                var leftFence = WorkloadClaimFence.from(claims.acquirePipeline(left.scope(), node, 1, Duration.ofMinutes(1)).claim());
                var rightFence = WorkloadClaimFence.from(claims.acquirePipeline(right.scope(), node, 1, Duration.ofMinutes(1)).claim());
                try (var racers = Executors.newFixedThreadPool(2)) {
                    var begin = new CountDownLatch(1);
                    var a = racers.submit(() -> { begin.await(); return capacity.reserve(left.scope(), leftFence, 10, List.of("member"), demand); });
                    var b = racers.submit(() -> { begin.await(); return capacity.reserve(right.scope(), rightFence, 10, List.of("member"), demand); });
                    begin.countDown();
                    var aResult = a.get(10, TimeUnit.SECONDS);
                    var bResult = b.get(10, TimeUnit.SECONDS);
                    assertThat(aResult.isEmpty()).isNotEqualTo(bResult.isEmpty());
                    assertThat(aResult.or(() -> bResult).orElseThrow().dimension()).isEqualTo("processors");
                    var commands = new ArrayList<String>();
                    io.tapstate.spi.store.ClusterCapacityStore.View view;
                    MongoCommandObservation.CURRENT.set(commands::add);
                    try { view = capacity.view().orElseThrow(); }
                    finally { MongoCommandObservation.CURRENT.remove(); }
                    assertThat(commands).containsExactly("aggregate", "find", "find", "commitTransaction");
                    assertThat(view.used()).containsEntry("member", demand);
                    assertThat(view.lastRefusal().dimension()).isEqualTo("processors");
                    capacity.release(aResult.isEmpty() ? left.scope() : right.scope(), aResult.isEmpty() ? leftFence : rightFence, 10);
                    assertThat(capacity.reserve(aResult.isPresent() ? left.scope() : right.scope(),
                            aResult.isPresent() ? leftFence : rightFence, 10, List.of("member"), demand)).isEmpty();
                    capacity.recordUnknownDemand(left.scope(), leftFence);
                    assertThat(capacity.view().orElseThrow().lastRefusal().dimension()).isEqualTo("unknown-demand");
                    assertThat(capacity.view().orElseThrow().used()).containsEntry("member", demand);
                }
            } finally {
                db.drop();
                assertThat(client.listDatabaseNames().into(new ArrayList<>())).doesNotContain(db.getName());
            }
        }
    }

    private static Document insertLegacyPipeline(com.mongodb.client.MongoDatabase db, PipelinePreparation pipeline) {
        var coordinates = MongoPipelinePreparationFacts.scope(pipeline.scope());
        var key = new WorkloadClaimKey(pipeline.scope().clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, pipeline.pipelineId());
        var claim = new Document(MongoWorkloadClaimStore.id(key)).append("_id", MongoWorkloadClaimStore.id(key))
                .append("ownerNodeId", "old").append("ownerBootId", "boot").append("leaseUntil", new Date(1))
                .append("claimGeneration", 2L).append("executionGeneration", 9L).append("topologyRevision", 3L)
                .append("contextExecutionGeneration", 9L).append("executionClaimGeneration", 2L)
                .append("failureClaimGeneration", 0L).append("executionNodeIds", List.of("old"))
                .append("failureAfterMemberLoss", false).append("pipelineScope", coordinates)
                .append("pipelinePreparation", MongoCachePipelinePreparations.marker(pipeline.preparationId(), PipelineCachePreparations.Phase.PREPARED));
        SystemCollections.CACHE_WORKLOAD_CLAIMS.on(db).insertOne(claim);
        SystemCollections.CACHE_PIPELINE_STATE.on(db).insertOne(new Document("_id", pipeline.pipelineId())
                .append("scope", coordinates).append("epoch", 3L).append("touchMillis", 2L)
                .append("runtimeWriteFence", 4L).append("stateJson", "RUNNING"));
        return claim;
    }
}
