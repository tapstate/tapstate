package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CachePreparation;
import io.tapstate.spi.store.CloudSessionIdentity;
import io.tapstate.spi.store.CloudSessionRecord;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SessionRecord;
import io.tapstate.spi.store.SrsReplicaId;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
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
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RequiresDocker
class MongoCacheHistoryResetIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withTmpFs(Map.of("/data/db", "rw,size=1g", "/data/configdb", "rw,size=16m"));
    private static final Runnable ACTIVE = () -> {};
    private static final String PROFILE = "cluster_execution_profiles";

    @Test void joinPayloadsAreIncludedInHistoryResetInventory() throws Exception {
        fixture((database, original, first, second) -> {
            for (var table : MongoCacheMetadataStructure.JOIN_RESULTS) {
                table.on(database).insertOne(new Document("_id", "retained-join"));
            }
            var inventory = second.inspectClusterHistoryReset(original, List.of(), ACTIVE);
            assertThat(inventory).isNotNull();
        });
    }

    @Test void historyResetRejectsNodeMinutesWithoutGraphs() throws Exception {
        assertIncompleteHistoryRejected(SystemCollections.CACHE_PIPELINE_NODE_MINUTES,
                SystemCollections.CACHE_PIPELINE_EXECUTION_GRAPHS);
    }

    @Test void historyResetRejectsGraphsWithoutNodeMinutes() throws Exception {
        assertIncompleteHistoryRejected(SystemCollections.CACHE_PIPELINE_EXECUTION_GRAPHS,
                SystemCollections.CACHE_PIPELINE_NODE_MINUTES);
    }

    private static void assertIncompleteHistoryRejected(SystemCollections retained, SystemCollections missing)
            throws Exception {
        fixture((database, original, first, second) -> {
            first.prepareNodeMetrics(original.businessScope(), ACTIVE);
            var marker = new Document("_id", "retained");
            retained.on(database).insertOne(marker);
            missing.on(database).drop();
            assertThatThrownBy(() -> first.inspectClusterHistoryReset(original, List.of(), ACTIVE))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(retained.on(database).find().first()).isEqualTo(marker);
        });
    }

    @Test void historyResetClearsOwnedNodeMetricsButRejectsUnknownCollections() throws Exception {
        fixture((database, original, first, second) -> {
            var minutes = SystemCollections.CACHE_PIPELINE_NODE_MINUTES;
            var graphs = SystemCollections.CACHE_PIPELINE_EXECUTION_GRAPHS;
            var initial = first.inspectClusterHistoryReset(original, List.of(), ACTIVE);
            assertThat(initial.namespaces().get(database.getName()))
                    .doesNotContain(minutes.collectionName(), graphs.collectionName());

            first.prepareNodeMetrics(original.businessScope(), ACTIVE);
            minutes.on(database).insertOne(new Document("_id", "old-minute"));
            graphs.on(database).insertOne(new Document("_id", "old-graph"));
            var inventory = first.inspectClusterHistoryReset(original, List.of(), ACTIVE);
            assertThat(inventory.namespaces().get(database.getName()))
                    .contains(minutes.collectionName(), graphs.collectionName());
            assertThat(inventory.missingResources()).isEqualTo(initial.missingResources());

            var unknown = database.getCollection("unmanaged_history_reset_probe");
            var marker = new Document("_id", "retained");
            unknown.insertOne(marker);
            assertThatThrownBy(() -> first.inspectClusterHistoryReset(original, List.of(), ACTIVE))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(unknown.find().first()).isEqualTo(marker);
            assertThat(minutes.on(database).find().first()).isNotNull();
            assertThat(graphs.on(database).find().first()).isNotNull();
            unknown.drop();

            assertThat(first.inspectClusterHistoryReset(original, List.of(), ACTIVE)).isEqualTo(inventory);
            String operation = UUID.randomUUID().toString();
            first.retireClusterHistoryReset(original, operation, inventory, List.of(), ACTIVE);
            assertThat(first.sealClusterHistoryReset(original, operation, inventory, ACTIVE)).isPositive();
            assertThat(minutes.on(database).countDocuments()).isZero();
            assertThat(graphs.on(database).countDocuments()).isZero();
            new MongoCacheMetadataStructure(database, Duration.ofDays(15)).verifyNodeMetrics(null);
        });
    }

    @Test void aLateClearAndOldAuthenticationCallbackCannotCrossTheSealedReplacement() throws Exception {
        fixture((database, original, first, second) -> {
            var oldSessions = first.sessions(original.authScope());
            var oldSession = session("original");
            oldSessions.save(oldSession);
            database.getCollection("cluster_recovery_queue").drop();
            var inventory = second.inspectClusterHistoryReset(original, List.of(), ACTIVE);
            assertThat(inventory.missingResources()).containsExactlyInAnyOrder(PROFILE, "cluster_recovery_queue");
            String operation = UUID.randomUUID().toString();
            var replacement = new CachePreparation(operation, new CacheAuthScope(original.authScope().clusterId(),
                    1, StorageBinding.Mode.OP, UUID.randomUUID().toString(), 2));
            try (var workers = Executors.newFixedThreadPool(2)) {
                var auth = new BeforeIdentityWrite();
                var clear = new BeforeIdentityWrite();
                try {
                    var oldRequest = workers.submit(() -> auth.run(() -> oldSessions.save(session("late-original"))));
                    auth.await();
                    assertThat(second.retireClusterHistoryReset(original, operation, inventory, List.of(), ACTIVE)).isZero();
                    var oldClear = workers.submit(() -> clear.run(
                            () -> first.sealClusterHistoryReset(original, operation, inventory, ACTIVE)));
                    clear.await();
                    long sealed = second.sealClusterHistoryReset(original, operation, inventory, ACTIVE);
                    assertThat(sealed).isPositive();
                    assertThat(second.sealClusterHistoryReset(original, operation, inventory, ACTIVE)).isEqualTo(sealed);
                    assertThat(second.replaceClusterHistoryReset(original, replacement, operation, inventory, sealed, ACTIVE))
                            .isEqualTo(replacement);
                    var newSessions = second.sessions(replacement.authScope());
                    var newSession = session("new");
                    newSessions.save(newSession);

                    auth.release();
                    clear.release();
                    assertThatThrownBy(() -> oldRequest.get(15, TimeUnit.SECONDS))
                            .hasCauseInstanceOf(TapstateException.class).satisfies(failure ->
                                    assertThat(((TapstateException) failure.getCause()).code()).isEqualTo(IoError.CACHE_AUTH_FENCED));
                    assertThatThrownBy(() -> oldClear.get(15, TimeUnit.SECONDS))
                            .hasCauseInstanceOf(TapstateException.class);
                    assertThat(first.replaceClusterHistoryReset(original, replacement, operation, inventory, sealed, ACTIVE))
                            .isEqualTo(replacement);
                    assertThat(first.retireClusterHistoryReset(original, operation, inventory, List.of(), ACTIVE)).isZero();
                    assertThat(first.sealClusterHistoryReset(original, operation, inventory, ACTIVE)).isEqualTo(sealed);
                    assertThat(newSessions.find(newSession.sessionId())).contains(newSession);
                    assertThat(newSessions.find(oldSession.sessionId())).isEmpty();
                    assertThat(database.getCollection("op_sessions").countDocuments()).isEqualTo(1);

                    var business = new CachePreparation(UUID.randomUUID().toString(), replacement.authScope());
                    assertThat(first.hasHistoryResetReplacement(replacement, operation, inventory, ACTIVE)).isTrue();
                    first.prepareClusterHistoryResetBusiness(business, operation, inventory, 20, null, ACTIVE);
                    second.prepareClusterHistoryResetBusiness(business, operation, inventory, 20, null, ACTIVE);
                    assertThat(first.hasHistoryResetReplacement(replacement, operation, inventory, ACTIVE)).isFalse();
                    assertThat(second.loadBusinessScope(replacement.businessScope())).isEqualTo(replacement.businessScope());
                    assertThat(database.getCollection("schema_migrations").find(new Document("_id", "business")).first())
                            .containsEntry("installedVersion", 3);
                    assertThat(database.listCollectionNames().into(new ArrayList<>())).contains("cluster_recovery_queue");
                    assertThat(newSessions.find(newSession.sessionId())).contains(newSession);
                } finally {
                    auth.release();
                    clear.release();
                }
            }
        });
    }

    @Test void aLateCloudInvalidationCannotRevokeTheReplacementSessionOrItsValidationScope() throws Exception {
        fixture(StorageBinding.Mode.CLOUD, (database, original, first, second) -> {
            var context = new CloudSessionIdentity("https://cloud.example", "organization", original.authScope().clusterId());
            var now = Instant.ofEpochMilli(Instant.now().toEpochMilli());
            var record = new CloudSessionRecord(context, "same-jwt-id", "hash", "admin", "WRITE", false,
                    now, now, now.plusSeconds(120));
            var old = first.cloudSessions(original.authScope());
            assertThat(old.create(record)).isTrue();
            var inventory = second.inspectClusterHistoryReset(original, List.of(), ACTIVE);
            String operation = UUID.randomUUID().toString();
            var replacement = new CachePreparation(operation, new CacheAuthScope(original.authScope().clusterId(),
                    1, StorageBinding.Mode.CLOUD, UUID.randomUUID().toString(), 2));

            try (var worker = Executors.newSingleThreadExecutor()) {
                var revoke = new BeforeIdentityWrite();
                try {
                    var late = worker.submit(() -> revoke.run(() -> old.invalidate(context, record.jwtId(), now)));
                    revoke.await();
                    assertThat(second.retireClusterHistoryReset(original, operation, inventory, List.of(), ACTIVE)).isZero();
                    long sealed = second.sealClusterHistoryReset(original, operation, inventory, ACTIVE);
                    assertThat(second.replaceClusterHistoryReset(original, replacement, operation, inventory, sealed, ACTIVE))
                            .isEqualTo(replacement);
                    var current = second.cloudSessions(replacement.authScope());
                    assertThat(current.create(record)).isTrue();

                    revoke.release();
                    assertThatThrownBy(() -> late.get(15, TimeUnit.SECONDS))
                            .hasCauseInstanceOf(TapstateException.class).satisfies(failure ->
                                    assertThat(((TapstateException) failure.getCause()).code()).isEqualTo(IoError.CACHE_AUTH_FENCED));
                    assertThat(SystemCollections.CLOUD_REVOCATIONS.on(database).countDocuments()).isZero();
                    current.invalidate(context, "current-revocation", now);

                    var business = new CachePreparation(UUID.randomUUID().toString(), replacement.authScope());
                    second.prepareClusterHistoryResetBusiness(business, operation, inventory, 20, business.operationId(), ACTIVE);
                    second.verifyValidationReady(business, business.operationId());
                    assertThat(current.find(context, record.jwtId())).contains(record);
                    assertThat(SystemCollections.CLOUD_REVOCATIONS.on(database).countDocuments()).isOne();
                } finally {
                    revoke.release();
                }
            }
        });
    }

    @Test void aRecreatedNamespaceCannotRetireTheScopeOfAnEarlierPhysicalInventory() throws Exception {
        fixture((database, original, first, second) -> {
            var inventory = first.inspectClusterHistoryReset(original, List.of(), ACTIVE);
            var identity = database.getCollection("cache_identity").find(new Document("_id", "cluster")).first();
            database.getCollection(PROFILE).drop();
            database.createCollection(PROFILE);
            var current = second.inspectClusterHistoryReset(original, List.of(), ACTIVE);
            assertThat(current.namespaces()).isEqualTo(inventory.namespaces());
            assertThat(current.missingResources()).isEqualTo(inventory.missingResources());
            assertThat(current.fingerprint()).isNotEqualTo(inventory.fingerprint());
            assertThatThrownBy(() -> first.retireClusterHistoryReset(original, UUID.randomUUID().toString(), inventory, List.of(), ACTIVE))
                    .isInstanceOf(TapstateException.class);
            assertThat(database.getCollection("cache_identity").find(new Document("_id", "cluster")).first()).isEqualTo(identity);
            assertThat(second.loadAuthScope(original.authScope())).isEqualTo(original.authScope());
        });
    }

    @Test void aPhysicalSrsReplicaPreventsHistoryReset() throws Exception {
        fixture((database, original, first, second) -> {
            var inventory = first.inspectClusterHistoryReset(original, List.of(), ACTIVE);
            var replica = new SrsReplicaId(original.businessScope(), "source", "capture", "db", "", "orders");
            var rows = database.getCollection(replica.shortName(0));
            rows.insertOne(new Document("_id", 1).append("payload", "replica"));

            assertThatThrownBy(() -> second.inspectClusterHistoryReset(original, List.of(), ACTIVE))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThatThrownBy(() -> first.retireClusterHistoryReset(original, UUID.randomUUID().toString(), inventory,
                    List.of(), ACTIVE)).isInstanceOf(TapstateException.class);
            assertThat(second.loadAuthScope(original.authScope())).isEqualTo(original.authScope());
            assertThat(rows.find().first()).containsEntry("payload", "replica");
        });
    }

    private static final class BeforeIdentityWrite {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch proceed = new CountDownLatch(1);
        private final AtomicBoolean first = new AtomicBoolean(true);

        void run(Runnable action) {
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> {
                if ("update".equals(command) && "cache_identity".equals(collection) && first.compareAndSet(true, false)) {
                    entered.countDown();
                    try {
                        if (!proceed.await(30, TimeUnit.SECONDS)) throw new AssertionError("identity write barrier timed out");
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(interrupted);
                    }
                }
            });
            try { action.run(); }
            finally { MongoCommandObservation.COLLECTIONS.remove(); }
        }

        void await() throws InterruptedException { assertThat(entered.await(15, TimeUnit.SECONDS)).isTrue(); }
        void release() { proceed.countDown(); }
    }

    private static SessionRecord session(String id) {
        var now = Instant.ofEpochMilli(Instant.now().toEpochMilli());
        return new SessionRecord(id, id + "-hash", "admin", "admin", "cluster", false, now, now,
                now.plusSeconds(60), now.plusSeconds(120));
    }

    private static void fixture(Scenario test) throws Exception {
        fixture(StorageBinding.Mode.OP, test);
    }

    private static void fixture(StorageBinding.Mode mode, Scenario test) throws Exception {
        try (var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
            String name = "cluster_history_reset_" + UUID.randomUUID().toString().replace("-", "");
            var database = client.getDatabase(name);
            assertThat(database.listCollectionNames().into(new ArrayList<>())).isEmpty();
            var endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, MONGO.getReplicaSetUrl(), name, null);
            var original = new CachePreparation("original-auth", new CacheAuthScope("cluster", 1, mode,
                    UUID.randomUUID().toString(), 1));
            try (var first = MongoCacheDomain.connect(endpoint, Duration.ofSeconds(10), "history-reset-first");
                 var second = MongoCacheDomain.connect(endpoint, Duration.ofSeconds(10), "history-reset-second")) {
                first.prepareAuth(original.authScope(), original.operationId(), ACTIVE);
                first.prepareConfirmedInitialBusiness(original, ACTIVE);
                if (mode == StorageBinding.Mode.CLOUD) {
                    String validation = UUID.randomUUID().toString();
                    new MongoCacheIdentity(client, database, original.authScope())
                            .beginValidationSchema(original.businessScope(), validation, ACTIVE);
                    first.prepareValidationSchema(original, validation);
                }
                new MongoCacheClusterRecoveryPreparation(client, database, original, Duration.ofDays(15), ACTIVE)
                        .prepare(after -> new MongoCacheClusterRecoveryPreparation.Page(0, List.of(), false));
                assertThat(database.getCollection(PROFILE).deleteOne(new Document("_id", "cluster")).getDeletedCount()).isEqualTo(1);
                test.run(database, original, first, second);
            } finally {
                database.drop();
                assertThat(client.listDatabaseNames().into(new ArrayList<>())).doesNotContain(name);
            }
        }
    }

    @FunctionalInterface
    private interface Scenario {
        void run(MongoDatabase database, CachePreparation original, MongoCacheDomain first, MongoCacheDomain second) throws Exception;
    }
}
