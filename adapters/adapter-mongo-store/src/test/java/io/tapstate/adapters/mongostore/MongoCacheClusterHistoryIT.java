package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClients;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.CachePreparation;
import io.tapstate.spi.store.ClusterCapacity;
import io.tapstate.spi.store.ClusterCapacityStore;
import io.tapstate.spi.store.ClusterExecutionProfile;
import io.tapstate.spi.store.ClusterMembershipStore;
import io.tapstate.spi.store.ClusterRecoveryStore;
import io.tapstate.spi.store.PipelineIntentSnapshot;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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

    @ParameterizedTest
    @EnumSource(value = SystemCollections.class, names = {"CACHE_CLUSTER_EXECUTION_PROFILES", "CACHE_CLUSTER_NODE_REGISTRY",
            "CACHE_CLUSTER_CAPACITY_OCCUPANCY", "CACHE_CLUSTER_RECOVERY_QUEUE"})
    void aMissingRootCannotBeRecreatedByReadingPreparedHistory(SystemCollections missing) {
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

                var root = missing.on(db);
                assertThat(root.deleteOne(historyRootKey(missing, business, pipeline)).getDeletedCount()).isEqualTo(1);
                assertThatThrownBy(() -> session.withTransaction(() -> {
                    history.requireCluster(session, business, "original-business");
                    return history.requirePipeline(session, pipeline, "original-pipeline");
                }, TRANSACTION))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
                for (var table : MongoCacheClusterHistory.TABLES) {
                    assertThat(table.on(db).countDocuments(historyRootKey(table, business, pipeline)))
                            .as("retained history root in %s", table.collectionName())
                            .isEqualTo(table == missing ? 0L : 1L);
                }
            } finally {
                db.drop();
                assertThat(client.listDatabaseNames().into(new ArrayList<>())).doesNotContain(db.getName());
            }
        }
    }

    private static Document historyRootKey(SystemCollections table, CacheBusinessScope business, PipelineIntentScope pipeline) {
        return new Document("_id", table == SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES
                || table == SystemCollections.CACHE_CLUSTER_NODE_REGISTRY
                ? business.clusterId() : MongoPipelinePreparationFacts.scope(pipeline));
    }

    @ParameterizedTest
    @ValueSource(strings = {"format", "scope", "preparation", "revision", "generation", "sequence", "bootstrap",
            "phase", "authorization", "input-type", "input-name", "input-value", "empty-input", "hash"})
    void aCorruptProfileCannotBecomeAnOrdinaryNewCluster(String damage) {
        try (var client = MongoClients.create(MONGO.getReplicaSetUrl()); var session = client.startSession()) {
            var db = client.getDatabase("cluster_profile_" + UUID.randomUUID().toString().replace("-", ""));
            assertThat(db.listCollectionNames()).isEmpty();
            try {
                var history = new MongoCacheClusterHistory(db);
                var business = new CacheBusinessScope("cluster", 1, "cache");
                var namespaces = new MongoCacheMetadataStructure(db, Duration.ofDays(15));
                session.withTransaction(() -> {
                    namespaces.prepareClusterHistoryInTransaction(session, () -> {});
                    history.seedCluster(session, business, "original-business");
                    return null;
                }, PREPARATION);
                var profiles = SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES.on(db);
                var key = new Document("_id", business.clusterId());
                var inputs = Map.of("deployment", "PROCESS_FAILURE_ONLY");
                var valid = profiles.find(key).first().append("profileGeneration", 1L).append("phase", "ACTIVE")
                        .append("authorizationUntil", new Date(10_000)).append("inputs", new Document(inputs))
                        .append("profileHash", new ClusterExecutionProfile(inputs).hash()).append("bootstrapReadyGeneration", 1L);
                profiles.replaceOne(key, valid);
                assertThat(session.withTransaction(() -> history.profile(session, business, "original-business"), TRANSACTION))
                        .isEqualTo(valid);

                var invalid = damageProfile(valid, damage);
                profiles.replaceOne(key, invalid);
                assertThatThrownBy(() -> session.withTransaction(() -> history.profile(session, business, "original-business"), TRANSACTION))
                        .isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
                assertThat(profiles.find(key).first()).isEqualTo(invalid);
            } finally {
                db.drop();
            }
        }
    }

    private static Document damageProfile(Document valid, String damage) {
        var invalid = new Document(valid);
        return switch (damage) {
            case "format" -> invalid.append("formatVersion", 1L);
            case "scope" -> invalid.append("scope", new Document(valid.get("scope", Document.class)).append("cacheIncarnation", "other-cache"));
            case "preparation" -> invalid.append("preparationId", "other-preparation");
            case "revision" -> invalid.append("revision", -1L);
            case "generation" -> invalid.append("profileGeneration", 0L);
            case "sequence" -> invalid.append("enqueueSequence", -1L);
            case "bootstrap" -> invalid.append("bootstrapReadyGeneration", 2L);
            case "phase" -> invalid.append("phase", "GENESIS");
            case "authorization" -> invalid.append("authorizationUntil", "unknown");
            case "input-type" -> invalid.append("inputs", new Document("deployment", 1));
            case "input-name" -> invalid.append("inputs", new Document(" ", "PROCESS_FAILURE_ONLY"));
            case "input-value" -> invalid.append("inputs", new Document("deployment", " "));
            case "empty-input" -> invalid.append("inputs", new Document());
            case "hash" -> invalid.append("profileHash", "a".repeat(64));
            default -> throw new AssertionError(damage);
        };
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
                    commitLegacyMembership(cache, original.businessScope(), active);
                    var originalClaim = insertLegacyPipeline(db, pipeline)
                            .append("executionNodeIds", List.of(original.businessScope().clusterId()))
                            .append("ownerNodeId", original.businessScope().clusterId());
                    SystemCollections.CACHE_WORKLOAD_CLAIMS.on(db).replaceOne(
                            new Document("_id", originalClaim.get("_id")), originalClaim);
                    var states = SystemCollections.CACHE_PIPELINE_STATE.on(db);
                    states.updateOne(new Document("_id", pipeline.pipelineId()), new Document("$set", new Document("stateJson", "PAUSED")));
                    var originalState = states.find().first();
                    var schemas = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(db);
                    var schemaId = new Document("_id", "business");
                    var originalSchema = schemas.find(schemaId).first();
                    assertThat(originalSchema).containsEntry("installedVersion", version);

                    var preparation = new MongoCacheClusterRecoveryPreparation(client, db, original, Duration.ofDays(15), active);
                    var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(db);
                    var oldClaimId = new Document("_id", originalClaim.get("_id"));
                    claims.updateOne(oldClaimId, new Document("$set", new Document("leaseUntil", new Date(System.currentTimeMillis() + 60_000))));
                    assertThatThrownBy(() -> preparation.prepare(cursor -> page(pipeline, cursor)))
                            .isInstanceOfSatisfying(TapstateException.class,
                                    failure -> assertThat(failure.code()).isEqualTo(StoreError.INITIALIZATION_REFUSED));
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
                    assertThat(journal.getString("operationId")).isNotBlank();
                    var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(db);
                    assertThat(queue.find().first()).containsEntry("state", "IDLE").doesNotContainKeys("permitUntil", "successor");
                    assertThatThrownBy(() -> cache.loadBusinessScope(original.businessScope()))
                            .isInstanceOfSatisfying(TapstateException.class,
                                    failure -> assertThat(failure.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));

                    boolean published = cache.prepareLegacyClusterRecoveryInputs(original, null, active);
                    assertThat(published).isFalse();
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

                    // A peer finished the upgrade after this opener saw PREPARING. Its check stays strict.
                    var changed = new MongoCacheClusterRecoveryPreparation(client, db, original, Duration.ofDays(7), active);
                    assertThatThrownBy(() -> changed.prepare(cursor -> page(pipeline, cursor), published))
                            .isInstanceOfSatisfying(TapstateException.class,
                                    failure -> assertThat(failure.code()).isEqualTo(StoreError.HISTORY_RETENTION_MISMATCH));
                    verifyExplicitLegacyResume(cache, db, original.businessScope(), pipeline, active);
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

    private static void commitLegacyMembership(MongoCacheDomain cache, CacheBusinessScope business, Runnable active) {
        var claims = cache.workloadClaims(business);
        var owner = new WorkloadOwner(business.clusterId(), "boot");
        var node = claims.acquire(nodeKey(owner.nodeId()), owner, 0, Duration.ofMinutes(1)).claim();
        var membership = cache.clusterMembership(business, WorkloadClaimFence.from(node), active);
        assertThat(membership.createIfAbsent(business.clusterId(), Set.of(business.clusterId(), "replacement")).activeNodeIds())
                .containsExactlyInAnyOrder(business.clusterId(), "replacement");
        assertThat(claims.release(node)).isTrue();
    }

    private static void verifyExplicitLegacyResume(MongoCacheDomain cache, com.mongodb.client.MongoDatabase database,
            CacheBusinessScope business, PipelinePreparation pipeline, Runnable active) {
        var scope = pipeline.scope();
        var claims = cache.workloadClaims(business);
        var owner = new WorkloadOwner("replacement", "new-boot");
        var ttl = Duration.ofMinutes(1);
        var profile = new ClusterExecutionProfile(Map.of("deployment", "PROCESS_FAILURE_ONLY"));
        var node = claims.acquireClusterNode(nodeKey(owner.nodeId()), owner, profile, ttl).orElseThrow();
        var membership = cache.clusterMembership(business, WorkloadClaimFence.from(node.attempt().claim()), active);
        var queue = cache.clusterRecovery(business, active);
        var cold = ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART;
        var resume = running(pipeline);
        var committed = membership.read(business.clusterId()).orElseThrow();
        assertThat(committed.activeNodeIds()).containsExactlyInAnyOrder(business.clusterId(), owner.nodeId());
        var command = WorkloadClaimFence.from(claims.acquirePipeline(scope, owner, committed.revision(), ttl).claim());
        var paused = new PipelineIntentSnapshot(scope, resume.intentRevision() - 1,
                new DesiredState(pipeline.pipelineId(), PipelineState.PAUSED, resume.desired().revision()));
        assertThat(queue.discover(paused, command, cold)).isEmpty();

        var capacity = SystemCollections.CACHE_CLUSTER_CAPACITY_OCCUPANCY.on(database);
        var key = new Document("_id", MongoPipelinePreparationFacts.scope(scope));
        var initial = capacity.find(key).first();
        var original = new Document("executionGeneration", 9L).append("claimGeneration", 2L)
                .append("membershipRevision", committed.revision());
        assertThat(initial).containsEntry("legacyPausedExecution", original);
        var withoutProof = new Document(initial);
        withoutProof.remove("legacyPausedExecution");
        capacity.replaceOne(key, withoutProof);
        assertThat(queue.discover(resume, command, cold)).isEmpty();
        capacity.replaceOne(key, new Document(initial).append("legacyPausedExecution",
                new Document(original).append("claimGeneration", 1L)));
        assertThat(queue.discover(resume, command, cold)).isEmpty();
        capacity.replaceOne(key, new Document(initial).append("revision", 1L));
        assertThat(queue.discover(resume, command, cold)).isEmpty();
        capacity.replaceOne(key, initial);

        assertThat(queue.discover(resume, command, cold)).hasValueSatisfying(item -> {
            assertThat(item.state()).isEqualTo(ClusterRecoveryStore.State.WAITING_PERMIT);
            assertThat(item.originalExecution()).isEqualTo(command.executionGeneration());
            assertThat(item.successor()).isZero();
        });
        assertThat(cache.pipelineStates(scope).read(pipeline.pipelineId())).hasValueSatisfying(checkpoint ->
                assertThat(checkpoint.stateJson()).isEqualTo("PAUSED"));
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
                try { assertThat(cache.prepareLegacyClusterRecoveryInputs(original, null, () -> {})).isFalse(); }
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
                verifyAnInvalidProposalCannotConsumeCapacity(capacity, left.scope(), leftFence, demand);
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
                    var winner = aResult.isEmpty() ? left.scope() : right.scope();
                    var winnerFence = aResult.isEmpty() ? leftFence : rightFence;
                    assertThat(capacity.reserve(winner, winnerFence, 10, List.of("member"), demand)).isEmpty();
                    assertThatThrownBy(() -> capacity.reserve(winner, winnerFence, 10, List.of("member"),
                            new ClusterCapacity(5, 1, 1, 2, 3, 4)))
                            .isInstanceOfSatisfying(TapstateException.class,
                                    failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
                    assertThat(capacity.view().orElseThrow().used()).isEqualTo(view.used());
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

    private static void verifyAnInvalidProposalCannotConsumeCapacity(ClusterCapacityStore capacity,
            PipelineIntentScope scope, WorkloadClaimFence command, ClusterCapacity demand) {
        var before = capacity.view().orElseThrow();
        long successor = command.executionGeneration() + 1;
        for (var members : List.of(List.<String>of(), List.of("member", "member"), List.of(" "))) {
            assertThatThrownBy(() -> capacity.reserve(scope, command, successor, members, demand))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        }
        assertThatThrownBy(() -> capacity.reserve(scope, command, command.executionGeneration(), List.of("member"), demand))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThatThrownBy(() -> capacity.reserve(scope, command, successor, List.of("member"), ClusterCapacity.ZERO))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(capacity.view().orElseThrow()).isEqualTo(before);
    }

    @Test void onlyAnExplicitResumeOfAProvedPausedRunCanQueueAfterProfileRollover() throws Exception {
        try (var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var db = client.getDatabase("cluster_cold_resume_" + UUID.randomUUID().toString().replace("-", ""));
            var endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                    MONGO.getReplicaSetUrl(), db.getName(), null);
            var original = new CachePreparation("original-business", new CacheAuthScope("cluster", 1,
                    StorageBinding.Mode.OP, "cache", 1));
            try (var cache = MongoCacheDomain.connect(endpoint, Duration.ofSeconds(10), "cluster-cold-resume-it")) {
                Runnable active = () -> {};
                cache.prepareAuth(original.authScope(), original.operationId(), active);
                cache.prepareConfirmedInitialBusiness(original, active);
                var pipeline = preparedPipeline(original);
                insertLegacyPipeline(db, pipeline);
                new MongoCacheClusterRecoveryPreparation(client, db, original, Duration.ofDays(15), active)
                        .prepare(after -> new MongoCacheClusterRecoveryPreparation.Page(0,
                                after == null ? List.of(pipeline) : List.of(), false));
                var business = original.businessScope();
                var scope = pipeline.scope();
                var claims = cache.workloadClaims(business);
                var node = new WorkloadOwner("member", "old-boot");
                var nodes = Set.of(node.nodeId());
                var members = List.copyOf(nodes);
                var limits = new java.util.HashMap<String, String>();
                ClusterCapacity.ZERO.amounts().keySet().forEach(key -> limits.put("cluster-capacity." + key, "10"));
                limits.put("deployment", "PROCESS_FAILURE_ONLY");
                limits.put("bootstrap-members", "1");
                limits.put("profile-protocol", "2");
                limits.put("max-concurrent-rebuilds", "1");
                var profile = new ClusterExecutionProfile(limits);
                var ttl = Duration.ofSeconds(6);
                var old = claims.acquireClusterNode(nodeKey(node.nodeId()), node, profile, ttl).orElseThrow();
                var oldNode = old.attempt().claim();
                var membership = cache.clusterMembership(business, WorkloadClaimFence.from(oldNode), active);
                var committed = membership.createIfAbsent("cluster", nodes);
                membership.publishNativeView(committed, List.of(nativeMember(node, 18001)), ttl);
                var claimed = claims.acquirePipeline(scope, node, committed.revision(), ttl).claim();
                var capacity = cache.clusterCapacity(business);
                var demand = new ClusterCapacity(1, 1, 1, 1, 1, 1);
                var next = claimed.executionGeneration() + 1;
                assertThat(capacity.reserve(running(pipeline), WorkloadClaimFence.from(claimed), next, members, demand)).isEmpty();
                var execution = claims.advanceExecution(claimed, committed.revision(), nodes).orElseThrow();
                var exact = WorkloadClaimFence.from(execution);
                capacity.recordSubmitted(running(pipeline), exact, 79);
                var state = cache.pipelineStates(scope, exact, active);
                var checkpoint = state.read(scope.pipelineId()).orElseThrow();
                assertThat(state.compareAndSwap(scope.pipelineId(), checkpoint.epoch(), "PAUSED", java.time.Instant.now()))
                        .isInstanceOf(io.tapstate.core.lifecycle.CasOutcome.Applied.class);

                var cold = ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART;
                var queue = cache.clusterRecovery(business, active);
                var first = running(pipeline);
                var resume = new PipelineIntentSnapshot(scope, first.intentRevision() + 2, first.desired());
                var paused = new PipelineIntentSnapshot(scope, first.intentRevision() + 1,
                        new DesiredState(scope.pipelineId(), PipelineState.PAUSED, first.desired().revision()));
                assertThat(queue.discover(resume, exact, cold)).isEmpty();
                capacity.recordRunning(scope, exact, 79);
                assertThat(queue.discover(resume, exact, cold)).isEmpty();
                assertThat(claims.release(execution)).isTrue();
                assertThat(claims.release(oldNode)).isTrue();

                var admin = client.getDatabase("admin");
                long deadline = System.nanoTime() + ttl.plusSeconds(2).toNanos();
                while (admin.runCommand(new Document("hello", 1)).getDate("localTime").toInstant().isBefore(oldNode.leaseUntil())) {
                    if (System.nanoTime() >= deadline) throw new AssertionError("original profile did not expire in Mongo");
                    Thread.sleep(50);
                }
                var replacement = new WorkloadOwner(node.nodeId(), "new-boot");
                var replacementTtl = Duration.ofSeconds(30);
                var admitted = claims.acquireClusterNode(nodeKey(replacement.nodeId()), replacement, profile, replacementTtl).orElseThrow();
                assertThat(admitted.generation()).isEqualTo(old.generation() + 1);
                var replacementMembership = cache.clusterMembership(business, WorkloadClaimFence.from(admitted.attempt().claim()), active);
                var replacementTopology = replacementMembership.createIfAbsent(scope.clusterId(), nodes);
                var replacementView = List.of(nativeMember(replacement, 18001));
                replacementMembership.publishNativeView(replacementTopology, replacementView, replacementTtl);
                assertThat(replacementMembership.observe(scope.clusterId(), replacementView, true).nativeView().qualified()).isTrue();
                var current = claims.acquirePipeline(scope, replacement, replacementTopology.revision(), replacementTtl).claim();
                var command = WorkloadClaimFence.from(current);
                assertThat(queue.discover(paused, command, cold)).isEmpty();

                var item = queue.discover(resume, command, cold).orElseThrow();
                assertThat(item.originalExecution()).isEqualTo(exact.executionGeneration());
                assertThat(item.successor()).isZero();
                assertThat(queue.discover(resume, command, cold)).contains(item);
                var coordKey = new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.CLUSTER_RECOVERY, scope.clusterId());
                var coordinator = WorkloadClaimFence.from(claims.acquire(coordKey, replacement, replacementTopology.revision(), replacementTtl).claim());
                assertThat(queue.ready(resume, command, members, Optional.of(demand))).isFalse();
                queue.coordinate(coordinator, nodes, 1, Duration.ZERO);
                assertThat(queue.read(scope)).contains(item);

                state = cache.pipelineStates(scope, command, active);
                var retained = state.read(scope.pipelineId()).orElseThrow();
                assertThat(retained.stateJson()).isEqualTo("PAUSED");
                var retry = new PipelineIntentSnapshot(scope, resume.intentRevision() + 2, resume.desired());
                queue.cancelObsolete(retry, command);
                assertThat(queue.read(scope)).hasValueSatisfying(cancelled -> {
                    assertThat(cancelled.intentRevision()).isEqualTo(resume.intentRevision());
                    assertThat(cancelled.state()).isEqualTo(ClusterRecoveryStore.State.CANCELLED);
                });
                assertThat(queue.discover(retry, command, cold)).hasValueSatisfying(waiting ->
                        assertThat(waiting.originalExecution()).isEqualTo(item.originalExecution()));
                assertThat(state.compareAndSwap(scope.pipelineId(), retained.epoch(), "RUNNING", java.time.Instant.now()))
                        .isInstanceOf(io.tapstate.core.lifecycle.CasOutcome.Applied.class);
                capacity.release(scope, command, exact.executionGeneration());
                assertThat(queue.ready(retry, command, members, Optional.of(demand))).isFalse();
                queue.coordinate(coordinator, nodes, 1, Duration.ZERO);
                assertThat(queue.read(scope)).hasValueSatisfying(permitted ->
                        assertThat(permitted.state()).as("recovery item %s", permitted).isEqualTo(ClusterRecoveryStore.State.PERMITTED));
                assertThat(queue.ready(retry, command, members, Optional.of(demand))).isTrue();
                var successor = claims.advanceExecution(current, replacementTopology.revision(), nodes).orElseThrow();
                assertThat(successor.executionGeneration()).isEqualTo(exact.executionGeneration() + 1);
                assertThat(claims.advanceExecution(current, replacementTopology.revision(), nodes)).isEmpty();
                assertThat(queue.read(scope)).hasValueSatisfying(starting -> {
                    assertThat(starting.state()).isEqualTo(ClusterRecoveryStore.State.STARTING);
                    assertThat(starting.successor()).isEqualTo(successor.executionGeneration());
                });
            } finally {
                db.drop();
                assertThat(client.listDatabaseNames().into(new ArrayList<>())).doesNotContain(db.getName());
            }
        }
    }

    @Test void aNewRecoveryHolderKeepsFifoAndCannotReplayAnAllocatedColdStart() throws Exception {
        try (var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var db = client.getDatabase("cluster_queue_" + UUID.randomUUID().toString().replace("-", ""));
            var endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                    MONGO.getReplicaSetUrl(), db.getName(), null);
            var original = new CachePreparation("original-business", new CacheAuthScope("cluster", 1,
                    StorageBinding.Mode.OP, "cache", 1));
            try (var cache = MongoCacheDomain.connect(endpoint, Duration.ofSeconds(10), "cluster-queue-it")) {
                Runnable active = () -> {};
                cache.prepareAuth(original.authScope(), original.operationId(), active);
                cache.prepareConfirmedInitialBusiness(original, active);
                var first = preparedPipeline(original, "a-first");
                var second = preparedPipeline(original, "b-second");
                var waiting = preparedPipeline(original, "c-unknown-demand");
                var completed = preparedPipeline(original, "d-completed");
                var poisoned = preparedPipeline(original, "e-poisoned");
                var ordinary = preparedPipeline(original, "f-ordinary");
                var sourceProof = preparedPipeline(original, "g-source-proof");
                var stopped = preparedPipeline(original, "h-stopped-while-permitted");
                var entries = List.of(first, second, waiting, completed, poisoned, ordinary, sourceProof, stopped);
                entries.forEach(item -> insertLegacyPipeline(db, item));
                SystemCollections.CACHE_PIPELINE_STATE.on(db).updateOne(new Document("_id", completed.pipelineId()),
                        new Document("$set", new Document("stateJson", "COMPLETED")));
                new MongoCacheClusterRecoveryPreparation(client, db, original, Duration.ofDays(15), active)
                        .prepare(after -> new MongoCacheClusterRecoveryPreparation.Page(0, after == null ? entries : List.of(), false));
                var business = original.businessScope();
                var claims = cache.workloadClaims(business);
                var node = new WorkloadOwner("member", "first-boot");
                var peer = new WorkloadOwner("peer", "peer-boot");
                var last = new WorkloadOwner("other", "other-boot");
                var ceilings = new java.util.HashMap<String, String>();
                ClusterCapacity.ZERO.amounts().keySet().forEach(dimension -> ceilings.put("cluster-capacity." + dimension, "10"));
                ceilings.put("deployment", "PRODUCTION_HA");
                ceilings.put("bootstrap-members", "3");
                ceilings.put("profile-protocol", "2");
                ceilings.put("max-concurrent-rebuilds", "1");
                var profile = new ClusterExecutionProfile(ceilings);
                var ttl = Duration.ofMinutes(1);
                var admitted = claims.acquireClusterNode(nodeKey(node.nodeId()), node, profile, ttl).orElseThrow().attempt().claim();
                var peerSession = claims.acquireClusterNode(nodeKey(peer.nodeId()), peer, profile, ttl).orElseThrow().attempt().claim();
                var lastSession = claims.acquireClusterNode(nodeKey(last.nodeId()), last, profile, ttl).orElseThrow().attempt().claim();
                var nodes = Set.of(node.nodeId(), peer.nodeId(), last.nodeId());
                var members = nodes.stream().sorted().toList();
                var membership = cache.clusterMembership(business, WorkloadClaimFence.from(admitted), active);
                var peerMembership = cache.clusterMembership(business, WorkloadClaimFence.from(peerSession), active);
                var lastMembership = cache.clusterMembership(business, WorkloadClaimFence.from(lastSession), active);
                var committed = membership.createIfAbsent("cluster", nodes);
                var observed = List.of(nativeMember(node, 18001), nativeMember(peer, 18002), nativeMember(last, 18003));
                assertThatThrownBy(() -> membership.publishNativeView(committed, observed.subList(1, 3), Duration.ofSeconds(40)))
                        .isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
                var stale = nativeMember(new WorkloadOwner(node.nodeId(), "retired-boot"), 18001);
                assertThatThrownBy(() -> membership.publishNativeView(committed,
                        List.of(stale, observed.get(1), observed.get(2)), Duration.ofSeconds(40)))
                        .isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
                var queue = cache.clusterRecovery(business, active);
                var a = claims.acquirePipeline(first.scope(), node, 1, ttl).claim();
                var b = claims.acquirePipeline(second.scope(), node, 1, ttl).claim();
                var unknown = claims.acquirePipeline(waiting.scope(), node, 1, ttl).claim();
                var done = claims.acquirePipeline(completed.scope(), node, 1, ttl).claim();
                var bad = claims.acquirePipeline(poisoned.scope(), node, 1, ttl).claim();
                var cold = ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART;
                var demand = Optional.of(new ClusterCapacity(6, 1, 1, 2, 3, 4));
                var firstIntent = running(first);
                var secondIntent = running(second);
                var waitingIntent = running(waiting);
                var aFence = WorkloadClaimFence.from(a);
                var bFence = WorkloadClaimFence.from(b);
                var unknownFence = WorkloadClaimFence.from(unknown);
                queue.discover(waitingIntent, unknownFence, cold).orElseThrow();
                assertThat(queue.ready(waitingIntent, unknownFence, members, Optional.empty())).isFalse();
                var poisonedIntent = running(poisoned);
                var badFence = WorkloadClaimFence.from(bad);
                var oversizedDemand = Optional.of(new ClusterCapacity(11, 1, 1, 1, 1, 1));
                queue.discover(poisonedIntent, badFence, ClusterRecoveryStore.Cause.MEMBER_LOSS).orElseThrow();
                queue.ready(poisonedIntent, badFence, members, oversizedDemand);
                var firstItem = queue.discover(firstIntent, aFence, cold).orElseThrow();
                assertThat(queue.discover(firstIntent, aFence, cold)).contains(firstItem);
                assertThat(queue.discover(secondIntent, bFence, cold).orElseThrow().sequence()).isGreaterThan(firstItem.sequence());
                assertThat(queue.discover(running(completed), WorkloadClaimFence.from(done), cold)).isEmpty();
                assertThat(queue.ready(firstIntent, aFence, members, demand)).isFalse();
                assertThat(queue.ready(secondIntent, bFence, members, demand)).isFalse();

                var key = new WorkloadClaimKey("cluster", WorkloadClaimType.CLUSTER_RECOVERY, "cluster");
                var holder = claims.acquire(key, node, 1, ttl).claim();
                var profileRows = SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES.on(db);
                var partialView = observed.subList(0, 2);
                var partialNodes = Set.of(node.nodeId(), peer.nodeId());
                var partialMembers = partialNodes.stream().sorted().toList();
                for (int round = 0; round < 2; round++) {
                    membership.publishNativeView(committed, partialView, Duration.ofSeconds(40));
                    peerMembership.publishNativeView(committed, partialView, Duration.ofSeconds(40));
                }
                assertThat(membership.observe("cluster", partialView, true).nativeView().qualified()).isTrue();
                assertThat(queue.ready(firstIntent, aFence, partialMembers, demand)).isFalse();
                queue.coordinate(WorkloadClaimFence.from(holder), partialNodes, 1, Duration.ZERO);
                assertThat(queue.read(first.scope()).orElseThrow()).satisfies(item -> {
                    assertThat(item.state()).as("ordinary quorum must not issue a cold permit below the frozen bootstrap minimum")
                            .isEqualTo(ClusterRecoveryStore.State.WAITING_PERMIT);
                    assertThat(item.successor()).isZero();
                    assertThat(item.attempts()).isZero();
                });
                assertThat(claims.read(a.key()).orElseThrow().claim().executionGeneration()).isEqualTo(a.executionGeneration());
                assertThat(cache.clusterCapacity(business).view().orElseThrow().used()).isEmpty();
                assertThat(profileRows.find().first()).doesNotContainKey("bootstrapReadyGeneration");
                assertThat(queue.ready(firstIntent, aFence, members, demand)).isFalse();

                queue.coordinate(WorkloadClaimFence.from(holder), Set.of(node.nodeId()), 1, Duration.ZERO);
                assertThat(queue.ready(firstIntent, aFence, members, demand)).isFalse();
                queue.coordinate(WorkloadClaimFence.from(holder), nodes, 1, Duration.ZERO);
                assertThat(queue.ready(firstIntent, aFence, members, demand)).isFalse();
                for (int round = 0; round < 2; round++) {
                    membership.publishNativeView(committed, observed, Duration.ofSeconds(40));
                    peerMembership.publishNativeView(committed, observed, Duration.ofSeconds(40));
                    lastMembership.publishNativeView(committed, observed, Duration.ofSeconds(40));
                }
                assertThat(membership.observe("cluster", observed, true).nativeView().qualified()).isTrue();
                assertThat(profileRows.find().first()).containsEntry("profileGeneration", 1L)
                        .containsEntry("bootstrapReadyGeneration", 1L);
                verifyMalformedNativeEvidenceCannotPublishAQualifiedView(db, membership, node, observed);
                var joining = new java.util.ArrayList<>(observed);
                joining.add(nativeMember(new WorkloadOwner("joining", "new-boot"), 18004));
                var fullButUncommitted = membership.observe("cluster", joining, true).nativeView();
                assertThat(fullButUncommitted.quorumPresent()).isTrue();
                assertThat(fullButUncommitted.qualified()).isFalse();
                assertThat(membership.observe("cluster", observed, false).nativeView().qualified()).isFalse();
                assertThat(membership.observe("cluster", observed.subList(0, 1), true).nativeView().quorumPresent()).isFalse();
                peerMembership.publishNativeView(committed, observed.subList(0, 2), Duration.ofSeconds(40));
                var divergent = membership.observe("cluster", observed, true).nativeView();
                assertThat(divergent.quorumPresent()).isTrue();
                assertThat(divergent.qualified()).isFalse();
                queue.coordinate(WorkloadClaimFence.from(holder), nodes, 1, Duration.ZERO);
                assertThat(queue.ready(firstIntent, aFence, members, demand)).isFalse();
                assertThat(queue.read(poisoned.scope()).orElseThrow().attempts()).isZero();
                peerMembership.publishNativeView(committed, observed, Duration.ofSeconds(40));
                membership.publishNativeView(committed, observed, Duration.ofSeconds(2));
                assertExpiredCohortIsRefused(client, db, business, WorkloadClaimFence.from(holder), nodes);
                membership.publishNativeView(committed, observed, Duration.ofSeconds(40));
                verifyOrdinarySubmissionAndResume(cache, business, claims, ordinary, node, peer, ttl, members, observed);
                queue.coordinate(WorkloadClaimFence.from(holder), nodes, 1, Duration.ZERO);
                assertThat(queue.ready(firstIntent, aFence, members, demand)).isTrue();
                assertThat(queue.ready(secondIntent, bFence, members, demand)).isFalse();
                assertThat(queue.read(waiting.scope()).orElseThrow().attempts()).isZero();
                assertThat(queue.read(poisoned.scope()).orElseThrow().attempts()).isEqualTo(1);
                assertThat(cache.clusterCapacity(business).view().orElseThrow().used()).hasSize(3);

                assertThat(claims.release(holder)).isTrue();
                var replacement = claims.acquire(key, peer, 1, ttl).claim();
                var recovery = WorkloadClaimFence.from(replacement);
                queue.coordinate(recovery, nodes, 1, Duration.ZERO);
                assertThat(queue.ready(firstIntent, aFence, members, demand)).isTrue();
                var successor = claims.advanceExecution(a, 1, nodes).orElseThrow();
                var allocated = queue.read(first.scope()).orElseThrow();
                assertThat(allocated.state()).isEqualTo(ClusterRecoveryStore.State.STARTING);
                assertThat(allocated.successor()).isEqualTo(a.executionGeneration() + 1);
                assertThat(allocated.attempts()).isEqualTo(1);
                assertThat(claims.advanceExecution(a, 1, nodes)).isEmpty();

                assertThat(claims.release(replacement)).isTrue();
                recovery = WorkloadClaimFence.from(claims.acquire(key, node, 1, ttl).claim());
                queue.coordinate(recovery, nodes, 1, Duration.ZERO);
                assertThat(queue.read(first.scope())).as("a live issued execution retains its permit across holder changes")
                        .contains(allocated);
                assertThat(queue.ready(secondIntent, bFence, members, demand)).isFalse();
                assertThat(queue.read(second.scope()).orElseThrow()).satisfies(item -> {
                    assertThat(item.state()).isEqualTo(ClusterRecoveryStore.State.WAITING_PERMIT);
                    assertThat(item.attempts()).isZero();
                    assertThat(item.successor()).isZero();
                });

                assertThat(claims.release(successor)).isTrue();
                assertThat(claims.release(lastSession)).isTrue();
                membership.publishNativeView(committed, partialView, Duration.ofSeconds(40));
                peerMembership.publishNativeView(committed, partialView, Duration.ofSeconds(40));
                assertThat(peerMembership.observe("cluster", partialView, true).nativeView().qualified()).isTrue();
                assertThat(profileRows.find().first()).containsEntry("profileGeneration", 1L)
                        .containsEntry("bootstrapReadyGeneration", 1L);
                assertThat(queue.ready(poisonedIntent, badFence, partialMembers, oversizedDemand)).isFalse();
                assertThat(queue.ready(secondIntent, bFence, partialMembers, demand)).isFalse();
                queue.coordinate(recovery, partialNodes, 1, Duration.ZERO);
                assertThat(queue.read(first.scope()).orElseThrow().state()).isEqualTo(ClusterRecoveryStore.State.OUTCOME_UNKNOWN);
                var successorHolder = claims.acquirePipeline(first.scope(), peer, 1, ttl).claim();
                assertThat(queue.discover(firstIntent, WorkloadClaimFence.from(successorHolder), cold).orElseThrow().sequence())
                        .isEqualTo(firstItem.sequence());
                var protectedTables = List.of(SystemCollections.CACHE_WORKLOAD_CLAIMS,
                        SystemCollections.CACHE_PIPELINE_STATE, SystemCollections.CACHE_CLUSTER_CAPACITY_OCCUPANCY,
                        SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE);
                var beforeReplay = protectedTables.stream().map(table -> table.on(db).find()
                        .sort(new Document("_id", 1)).into(new ArrayList<>())).toList();
                var replayCommands = new ArrayList<String>();
                MongoCommandObservation.COLLECTIONS.set((command, collection) -> replayCommands.add(command + ":" + collection));
                try {
                    assertThatThrownBy(() -> claims.advanceExecution(successorHolder, 1, partialNodes))
                            .isInstanceOfSatisfying(TapstateException.class,
                                    failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
                } finally {
                    MongoCommandObservation.COLLECTIONS.remove();
                }
                assertThat(replayCommands).containsSubsequence("findAndModify:workload_claims", "update:pipeline_state",
                        "abortTransaction:").doesNotContain("commitTransaction:");
                assertThat(protectedTables.stream().map(table -> table.on(db).find()
                        .sort(new Document("_id", 1)).into(new ArrayList<>())).toList()).isEqualTo(beforeReplay);
                assertThat(queue.ready(secondIntent, bFence, partialMembers, demand))
                        .as("the same generation can issue a cold permit on the remaining quorum").isTrue();
                assertThat(cache.clusterCapacity(business).view().orElseThrow().used())
                        .containsOnlyKeys(node.nodeId(), peer.nodeId());
                var next = claims.advanceExecution(b, 1, partialNodes).orElseThrow();
                var startupCapacity = (MongoCacheClusterCapacityStore) cache.clusterCapacity(business);
                assertThat(queue.result(secondIntent, WorkloadClaimFence.from(next), false, "original-failure", Duration.ZERO)).isFalse();
                assertThat(queue.read(second.scope()).orElseThrow().state()).isEqualTo(ClusterRecoveryStore.State.STARTING);
                assertThat(authorizesUnpositionedSuccessor(startupCapacity, queue, secondIntent, bFence, WorkloadClaimFence.from(next))).isFalse();
                cache.clusterCapacity(business).release(second.scope(), WorkloadClaimFence.from(next), next.executionGeneration());
                queue.coordinate(recovery, partialNodes, 1, Duration.ZERO);
                assertThat(queue.read(second.scope()).orElseThrow()).satisfies(item -> {
                    assertThat(item.state()).isEqualTo(ClusterRecoveryStore.State.REBUILD_FAILED);
                    assertThat(item.reason()).isEqualTo("original-failure");
                    assertThat(item.attempts()).isEqualTo(1);
                });
                assertThat(queue.read(poisoned.scope()).orElseThrow()).satisfies(item -> {
                    assertThat(item.attempts()).isEqualTo(3);
                    assertThat(item.state()).isEqualTo(ClusterRecoveryStore.State.REBUILD_FAILED);
                });
                var proofIntent = running(sourceProof);
                var proofClaim = claims.acquirePipeline(sourceProof.scope(), node, 1, ttl).claim();
                var proofFence = WorkloadClaimFence.from(proofClaim);
                queue.discover(proofIntent, proofFence, cold).orElseThrow();
                assertThat(queue.ready(proofIntent, proofFence, partialMembers, demand)).isFalse();
                queue.coordinate(recovery, partialNodes, 1, Duration.ZERO);
                assertThat(queue.ready(proofIntent, proofFence, partialMembers, demand)).isTrue();
                var proofSuccessor = claims.advanceExecution(proofClaim, 1, partialNodes).orElseThrow();
                var proofExecution = WorkloadClaimFence.from(proofSuccessor);
                assertThat(authorizesUnpositionedSuccessor(startupCapacity, queue, proofIntent, proofFence, proofExecution)).isTrue();
                assertThat(authorizesUnpositionedSuccessor(startupCapacity, queue, proofIntent, proofExecution, proofExecution)).isFalse();
                cache.clusterCapacity(business).recordSubmitted(proofIntent, proofExecution, 120);
                verifySourceProofRequiresTheSameNativeExecution(queue, proofIntent, proofExecution);
                assertThat(authorizesUnpositionedSuccessor(startupCapacity, queue, proofIntent, proofFence, proofExecution)).isFalse();

                var stoppedClaim = claims.acquirePipeline(stopped.scope(), node, 1, ttl).claim();
                var stoppedDemand = Optional.of(new ClusterCapacity(1, 1, 1, 1, 1, 1));
                verifyStopRetiresAnUnusedPermit(queue, startupCapacity, running(stopped), WorkloadClaimFence.from(stoppedClaim),
                        recovery, partialMembers, stoppedDemand);
                assertThat(claims.read(stoppedClaim.key()).orElseThrow().claim().executionGeneration())
                        .isEqualTo(stoppedClaim.executionGeneration());
            } finally {
                db.drop();
                assertThat(client.listDatabaseNames().into(new ArrayList<>())).doesNotContain(db.getName());
            }
        }
    }

    private static boolean authorizesUnpositionedSuccessor(MongoCacheClusterCapacityStore capacity, ClusterRecoveryStore queue,
            PipelineIntentSnapshot intent, WorkloadClaimFence original, WorkloadClaimFence successor) {
        var store = (MongoCacheClusterRecoveryStore) queue;
        return capacity.transaction(session -> store.authorizesUnpositionedSuccessor(session, intent.scope(), original, successor));
    }

    private static void verifyMalformedNativeEvidenceCannotPublishAQualifiedView(com.mongodb.client.MongoDatabase db,
            ClusterMembershipStore membership, WorkloadOwner node, List<ClusterMembershipStore.NativeMember> observed) {
        var registry = SystemCollections.CACHE_CLUSTER_NODE_REGISTRY.on(db);
        var key = new Document("_id.nodeId", node.nodeId());
        var original = registry.find(key).first();
        var nativeView = original.get("nativeView", Document.class);
        try {
            for (var corruption : List.of(new Document("schema", 2), new Document("revision", 0L),
                    new Document("at", "unrecorded"), new Document("validUntil", "unrecorded"),
                    new Document("hash", "inconsistent"))) {
                var brokenView = new Document(nativeView);
                brokenView.putAll(corruption);
                var broken = new Document(original).append("nativeView", brokenView);
                registry.replaceOne(key, broken);
                assertThatThrownBy(() -> membership.observe("cluster", observed, true))
                        .isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
                assertThat(registry.find(key).first()).isEqualTo(broken);
            }
        } finally {
            registry.replaceOne(key, original);
        }
    }

    private static void verifyStopRetiresAnUnusedPermit(ClusterRecoveryStore queue, ClusterCapacityStore capacity,
            PipelineIntentSnapshot original, WorkloadClaimFence command, WorkloadClaimFence coordinator,
            List<String> members, Optional<ClusterCapacity> demand) {
        var before = capacity.view().orElseThrow().used();
        queue.discover(original, command, ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART).orElseThrow();
        assertThat(queue.ready(original, command, members, demand)).isFalse();
        queue.coordinate(coordinator, Set.copyOf(members), 1, Duration.ZERO);
        assertThat(queue.ready(original, command, members, demand)).isTrue();

        var stopped = new PipelineIntentSnapshot(original.scope(), original.intentRevision() + 1,
                new DesiredState(original.scope().pipelineId(), PipelineState.STOPPED, original.desired().revision()));
        queue.cancelObsolete(stopped, command);

        var cancelled = queue.read(original.scope()).orElseThrow();
        assertThat(cancelled.state()).isEqualTo(ClusterRecoveryStore.State.CANCELLED);
        assertThat(cancelled.reason()).isEqualTo("intent-replaced");
        assertThat(cancelled.attempts()).isZero();
        assertThat(cancelled.successor()).isZero();
        assertThat(capacity.view().orElseThrow().used()).isEqualTo(before);
    }

    private static void verifySourceProofRequiresTheSameNativeExecution(ClusterRecoveryStore queue,
            PipelineIntentSnapshot intent, WorkloadClaimFence execution) {
        var expected = Set.of("source-a", "source-b");
        assertThat(queue.sourceReady(intent, execution, 120, 121, "source-a")).isFalse();
        queue.expectSources(intent, execution, expected);
        queue.expectSources(intent, execution, expected);
        assertThatThrownBy(() -> queue.expectSources(intent, execution, Set.of("source-a")))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));

        assertThat(queue.sourceReady(intent, execution, 120, 121, "unknown-source")).isFalse();
        assertThat(queue.sourceReady(intent, execution, 120, 121, "source-a")).isTrue();
        assertThat(queue.sourceReady(intent, execution, 120, 121, "source-a")).isTrue();
        assertThat(queue.sourceReady(intent, execution, 220, 221, "source-b")).isFalse();
        assertThat(queue.sourceReady(intent, execution, 120, 122, "source-b")).isTrue();
        assertThat(queue.result(intent, execution, true, null, Duration.ZERO)).isFalse();

        var pending = queue.readAll(Set.of(intent.scope())).get(intent.scope()).item();
        assertThat(pending.state()).isEqualTo(ClusterRecoveryStore.State.STARTING);
        assertThat(pending.attempts()).isEqualTo(1);
        assertThat(queue.sourceReady(intent, execution, 120, 122, "source-a")).isTrue();
        assertThat(queue.result(intent, execution, true, null, Duration.ZERO)).isTrue();
        var finished = queue.readAll(Set.of(intent.scope())).get(intent.scope()).item();
        assertThat(finished.state()).isEqualTo(ClusterRecoveryStore.State.RECOVERED);
        assertThat(finished.successor()).isEqualTo(execution.executionGeneration());
        assertThat(finished.attempts()).isEqualTo(1);
    }

    private static void verifyOrdinarySubmissionAndResume(MongoCacheDomain cache, CacheBusinessScope business,
            io.tapstate.spi.store.WorkloadClaimStore claims, PipelinePreparation ordinary, WorkloadOwner owner,
            WorkloadOwner replacementOwner, Duration ttl, List<String> members,
            List<io.tapstate.spi.store.ClusterMembershipStore.NativeMember> cohort) throws InterruptedException {
        var scope = ordinary.scope();
        var first = running(ordinary);
        var previous = claims.acquirePipeline(scope, owner, 1, ttl).claim();
        var capacity = cache.clusterCapacity(business);
        var demand = new ClusterCapacity(1, 1, 1, 1, 1, 1);
        assertThat(capacity.reserve(first, WorkloadClaimFence.from(previous), previous.executionGeneration() + 1,
                members, demand)).isEmpty();
        var job = claims.advanceExecution(previous, 1, Set.copyOf(members)).orElseThrow();
        var original = WorkloadClaimFence.from(job);
        capacity.recordSubmitted(first, original, 123);
        var saved = capacity.submitted(scope, original).orElseThrow();
        assertThat(saved.intentRevision()).isEqualTo(first.intentRevision());
        assertThat(saved.intent()).isEqualTo(first.desired());
        assertThat(saved.members()).containsExactlyInAnyOrderElementsOf(cohort);
        assertThat(saved.authorizationRetired()).isFalse();
        verifySubmittedJobReceiptCannotBeReplaced(capacity, first, original, saved);

        var state = cache.pipelineStates(scope, original, () -> {});
        assertThat(state.compareAndSwap(scope.pipelineId(), 3, "PAUSED", java.time.Instant.now()))
                .isInstanceOf(io.tapstate.core.lifecycle.CasOutcome.Applied.class);
        var resumed = new PipelineIntentSnapshot(scope, first.intentRevision() + 2, first.desired());
        var accepted = new io.tapstate.spi.store.PendingPipelineResume(5, resumed.intentRevision(), resumed.desired(),
                original, saved.intent().revision(), saved.profileGeneration(), saved.jobId(), 456, saved.members(), true, 0);
        assertThat(state.acceptResume(scope.pipelineId(), 4, java.time.Instant.now(), null, accepted))
                .isInstanceOf(io.tapstate.core.lifecycle.CasOutcome.Applied.class);
        assertThat(((io.tapstate.spi.store.StateStore.MetricReader) state).readForMetrics(scope.pipelineId()).orElseThrow().resume())
                .isEqualTo(accepted);

        capacity.release(scope, original, original.executionGeneration());
        var plannedExecution = original.executionGeneration() + 1;
        assertThat(capacity.reserve(resumed, original, plannedExecution, members, demand))
                .hasValueSatisfying(refusal -> assertThat(refusal.dimension()).isEqualTo("resume-authorization-pending"));
        var originRenewal = claims.renew(job, Duration.ofSeconds(5)).orElseThrow();
        assertThat(claims.release(originRenewal)).isTrue();
        var current = claims.acquirePipeline(scope, owner, 1, ttl).claim();
        long reservationDeadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        while (capacity.reserve(resumed, WorkloadClaimFence.from(current), plannedExecution, members, demand).isPresent()) {
            if (System.nanoTime() >= reservationDeadline) throw new AssertionError("the original execution did not retire");
            Thread.sleep(50);
        }
        var next = claims.advanceResumeExecution(current, 1, Set.copyOf(members), resumed.intentRevision()).orElseThrow();
        var execution = WorkloadClaimFence.from(next);
        var advanced = accepted.withSuccessor(execution.executionGeneration());
        assertThat(capacity.resumeSuccessorUnissued(scope, execution, advanced)).isTrue();
        var renewed = claims.renew(next, Duration.ofSeconds(5)).orElseThrow();
        assertThat(claims.release(renewed)).isTrue();
        var takeover = WorkloadClaimFence.from(claims.acquirePipeline(scope, replacementOwner, 1, ttl).claim());
        assertThat(takeover.executionGeneration()).isEqualTo(execution.executionGeneration());
        assertThat(capacity.prepareResumeSuccessor(scope, takeover, advanced, members.subList(0, 1))).isFalse();
        assertThat(capacity.issueResumeSubmission(scope, takeover, advanced)).isFalse();
        assertThat(capacity.prepareResumeSuccessor(scope, takeover, advanced, members))
                .as("the issued lease remains a promise until its original Mongo deadline").isFalse();
        long deadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
        while (!capacity.prepareResumeSuccessor(scope, takeover, advanced, members)) {
            if (System.nanoTime() >= deadline) throw new AssertionError("the exact successor could not be adopted");
            Thread.sleep(50);
        }
        var nextState = cache.pipelineStates(scope, takeover, () -> {});
        assertThat(nextState.acknowledgeResume(scope.pipelineId(), accepted)).isFalse();
        assertThatThrownBy(() -> capacity.recordSubmitted(resumed, takeover, 124))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(capacity.issueResumeSubmission(scope, takeover, advanced)).isTrue();
        assertThat(capacity.resumeSuccessorUnissued(scope, takeover, advanced)).isFalse();
        assertThat(capacity.prepareResumeSuccessor(scope, takeover, advanced, members)).isFalse();
        assertThat(capacity.issueResumeSubmission(scope, takeover, advanced)).isFalse();
        assertThat(capacity.repairResumeSubmission(scope, takeover, advanced, execution, 124)).isFalse();
        assertThat(capacity.repairResumeSubmission(scope, takeover, advanced, takeover, 124)).isTrue();
        assertThat(capacity.submitted(scope, takeover).orElseThrow().intentRevision()).isEqualTo(resumed.intentRevision());
        assertThat(nextState.acknowledgeResume(scope.pipelineId(), advanced)).isTrue();
        assertThat(nextState.read(scope.pipelineId()).orElseThrow().epoch()).isEqualTo(5);
        capacity.release(scope, takeover, takeover.executionGeneration());
    }

    private static void verifySubmittedJobReceiptCannotBeReplaced(ClusterCapacityStore capacity,
            PipelineIntentSnapshot intent, WorkloadClaimFence execution, ClusterCapacityStore.Submitted saved) {
        capacity.recordSubmitted(intent, execution, saved.jobId());
        capacity.recordRunning(intent.scope(), execution, saved.jobId());
        assertThatThrownBy(() -> capacity.recordSubmitted(intent, execution, saved.jobId() + 1))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThatThrownBy(() -> capacity.recordRunning(intent.scope(), execution, saved.jobId() + 1))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThat(capacity.submitted(intent.scope(), execution)).contains(saved);
    }

    private static void assertExpiredCohortIsRefused(com.mongodb.client.MongoClient clock, com.mongodb.client.MongoDatabase db,
            CacheBusinessScope business, WorkloadClaimFence holder, Set<String> nodes) {
        var validUntil = SystemCollections.CACHE_CLUSTER_NODE_REGISTRY.on(db)
                .find(new Document("_id.nodeId", holder.owner().nodeId())).first().get("nativeView", Document.class).getDate("validUntil");
        var settings = com.mongodb.MongoClientSettings.builder()
                .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                .addCommandListener(MongoCommandObservation.LISTENER).build();
        try (var observed = MongoClients.create(settings); var session = observed.startSession()) {
            var paused = new AtomicBoolean();
            var database = observed.getDatabase(db.getName());
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> {
                if (!"update".equals(command) || !"cluster_node_registry".equals(collection) || !paused.compareAndSet(false, true)) return;
                var admin = clock.getDatabase("admin");
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (admin.runCommand(new Document("hello", 1)).getDate("localTime").before(validUntil)) {
                    if (System.nanoTime() - deadline >= 0) throw new AssertionError("native view did not expire in Mongo");
                    try { Thread.sleep(10); }
                    catch (InterruptedException stopped) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(stopped);
                    }
                }
            });
            try {
                var result = session.withTransaction(() -> {
                    var profile = SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES.on(database).find(session).first();
                    return new MongoCacheNativeCohort(database, business).qualify(session, profile, 1, holder, nodes);
                }, TRANSACTION);
                assertThat(paused).isTrue();
                assertThat(result).as("an exact view document cannot authorize after its own deadline").isFalse();
            } finally {
                MongoCommandObservation.COLLECTIONS.remove();
            }
        }
    }

    private static io.tapstate.spi.store.ClusterMembershipStore.NativeMember nativeMember(WorkloadOwner owner, int port) {
        return new io.tapstate.spi.store.ClusterMembershipStore.NativeMember(owner.nodeId(), owner.bootId(),
                UUID.randomUUID().toString(), "127.0.0.1:" + port);
    }

    private static PipelineIntentSnapshot running(PipelinePreparation pipeline) {
        return new PipelineIntentSnapshot(pipeline.scope(), 5,
                new DesiredState(pipeline.pipelineId(), PipelineState.RUNNING, "original-definition"));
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
