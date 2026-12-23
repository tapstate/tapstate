package io.tapstate.app;

import static com.mongodb.client.model.Projections.include;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlertSnapshot;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.alerting.CacheRtt;
import io.tapstate.spi.store.AlertNodeLifecycleStore;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;

@RequiresDocker
class NativeNodeLifecycleIT {
    @Container static final MongoDBContainer MONGO = AlertEvaluationHostIT.MONGO;
    @TempDir Path work;

    @Test void anOrderlyShutdownLeavesLegacyRetirementHistoryUnchangedAcrossReopen() {
        exercise(false);
    }

    @Test void aFailedBusinessOwnerDoesNotMarkLegacyExpectationAsAnOrderlyStop() {
        exercise(true);
    }

    private void exercise(boolean failClosed) {
        var storage = NativeAppStorage.createOnPremWithAdmin(MONGO, "native_node", "node-admin", "isolated-node-password");
        var settings = new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5));
        try (var observer = MongoClients.create(storage.configurationUri())) {
            var db = observer.getDatabase(storage.configurationDatabase());
            var rows = SystemCollections.ALERT_NODE_LIFECYCLES.on(db);
            try {
                var historical = seedLegacyBoot(storage, settings, failClosed);
                var scope = historical.registration().key().scope();
                var cache = historical.registration().cache();
                Document retained = rows.find().first();
                assertThat(retained).isNotNull();
                assertThat(rows.find()).containsExactly(retained);
                assertThat(SystemCollections.ALERT_RULES.on(db).find()).as("rules before startup").isEmpty();
                assertThat(SystemCollections.ALERT_INSTANCES.on(db).find()).as("alert states before startup").isEmpty();
                AlertNodeLifecycleStore.Key currentBoot;
                List<Document> retainedRows;
                try (var application = new SpringApplicationBuilder(Bootstrap.class)
                        .environment(CloudFixtureEnvironment.isolated()).run(
                                "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR",
                                "--tapstate.store.mongo.uri=" + storage.configurationUri(),
                                "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2",
                                "--tapstate.connectors.seed-dir=" + work.resolve("no-seeds"),
                                "--tapstate.connectors.plugins-dir=" + work.resolve("plugins"),
                                "--tapstate.control.auth.jwt-secret=isolated-node-test-signing")) {
                    NativeAppStorage.awaitBusiness(application);
                    var owner = (NativeBusinessContext) application.getBean(StorageRoot.class).runtime().business().orElseThrow();
                    var lease = NativeAppStorage.business(application).getBean(NodeSessionLease.class);
                    var currentOwner = lease.currentFence().orElseThrow().owner();
                    assertThat(currentOwner.nodeId()).isEqualTo(historical.registration().key().nodeId());
                    assertThat(currentOwner.bootId()).isNotEqualTo(historical.registration().key().bootId());
                    currentBoot = new AlertNodeLifecycleStore.Key(scope, currentOwner.nodeId(), currentOwner.bootId());
                    var currentBootFilter = new Document("authorityId", scope.authorityId())
                            .append("clusterId", scope.clusterId())
                            .append("nodeId", currentBoot.nodeId()).append("bootId", currentBoot.bootId());
                    var current = await().alias("engine observer registration for the current node boot")
                            .atMost(Duration.ofSeconds(30))
                            .until(() -> rows.find(currentBootFilter).first(), Objects::nonNull);
                    assertThat(current.getString("phase")).isEqualTo(AlertNodeLifecycleStore.Phase.EXPECTED.name());
                    retainedRows = List.of(retained, current);
                    await().atMost(Duration.ofSeconds(15)).until(() -> owner.alertHealth()
                            .map(health -> health.maintenance().get("lastSuccess") != null).orElse(false));
                    assertStoredState(db, scope, cache, retainedRows, "after startup");
                    if (failClosed) {
                        owner.close();
                        assertStoredState(db, scope, cache, retainedRows, "after failed owner close");
                    }
                }
                assertStoredState(db, scope, cache, retainedRows, "after application close");
                try (var reopened = MongoConfigurationDomain.open(settings, storage.clusterId())) {
                    var setup = historical.registration().setup();
                    var lifecycle = reopened.alertNodeLifecycles(scope, setup, () -> {});
                    assertStoredState(db, scope, cache, retainedRows, "after storage reopen");
                    var reopenedRows = lifecycle.list();
                    assertThat(reopenedRows).contains(historical)
                            .extracting(row -> row.registration().key())
                            .containsExactlyInAnyOrder(historical.registration().key(), currentBoot);
                }
            } finally {
                db.drop();
                observer.getDatabase(storage.cacheDatabase()).drop();
                observer.getDatabase(storage.masterDatabase()).drop();
            }
        }
    }

    private static void assertStoredState(MongoDatabase db, AlarmKey.Scope scope, CacheAuthScope cache,
            List<Document> retainedRows, String phase) {
        assertThat(SystemCollections.ALERT_NODE_LIFECYCLES.on(db).find())
                .as("retained lifecycle rows %s", phase).containsExactlyInAnyOrderElementsOf(retainedRows);

        // The bound runtime provisions both defaults. Scan beyond the expected count to catch any extra rule.
        var ruleScope = new Document("authorityId", scope.authorityId()).append("clusterId", scope.clusterId());
        var cacheRuleId = new Document(ruleScope).append("id", CacheRtt.DEFAULT_RULE_ID);
        var srsRuleId = new Document(ruleScope).append("id", "builtin-" + BuiltinAlarmTypes.SRS_LOG_GAP);
        var rules = SystemCollections.ALERT_RULES.on(db).find()
                .projection(include("_id", "body.typeId", "incarnation")).limit(3).into(new ArrayList<>());
        assertThat(rules).as("alert rule identities and types %s", phase)
                .extracting(rule -> rule.get("_id"), rule -> rule.get("body"))
                .containsExactlyInAnyOrder(tuple(cacheRuleId, new Document("typeId", CacheRtt.TYPE)),
                        tuple(srsRuleId, new Document("typeId", BuiltinAlarmTypes.SRS_LOG_GAP)));
        assertThat(rules).as("alert rule incarnations %s", phase)
                .allSatisfy(rule -> assertThat(rule.getString("incarnation")).isNotBlank());
        var cacheIncarnation = rules.stream().filter(rule -> cacheRuleId.equals(rule.get("_id")))
                .findFirst().orElseThrow().getString("incarnation");

        // The independent sampler may record a healthy reading or a threshold breach that has not opened an episode.
        var cacheStateId = new Document("authorityId", scope.authorityId()).append("clusterId", scope.clusterId())
                .append("resourceKind", "cluster-storage").append("resourceId", "cache")
                .append("resourceIncarnation", cache.cacheIncarnation() + ":" + cache.bindingVersion())
                .append("typeId", CacheRtt.TYPE).append("qualifier", cacheIncarnation);
        assertThat(SystemCollections.ALERT_INSTANCES.on(db).find()
                .projection(include("_id", "status", "episodeSequence", "episodeNumber"))
                .limit(2)).as("only an episode-free CACHE RTT evaluation may be stored %s", phase)
                .hasSizeLessThanOrEqualTo(1).allSatisfy(state -> {
                    assertThat(state).containsEntry("_id", cacheStateId)
                            .containsEntry("episodeSequence", 0L).containsEntry("episodeNumber", null);
                    assertThat(state.getString("status"))
                            .isIn(AlertSnapshot.Status.CLEAR.name(), AlertSnapshot.Status.PENDING.name());
                });
        assertThat(SystemCollections.ALERT_EPISODES.on(db).find())
                .as("alert episodes %s", phase).isEmpty();
    }

    private static AlertNodeLifecycleStore.Row seedLegacyBoot(NativeAppStorage storage,
            MongoConnectionSettings settings, boolean leaveExpected) {
        try (var domain = MongoConfigurationDomain.open(settings, storage.clusterId())) {
            var setup = domain.bindings().load().orElseThrow().setup();
            var scope = new AlarmKey.Scope(setup.installationId(), storage.clusterId());
            var historicalBoot = new WorkloadOwner(storage.clusterId(), UUID.randomUUID().toString());
            var key = new AlertNodeLifecycleStore.Key(scope, historicalBoot.nodeId(), historicalBoot.bootId());
            var session = new WorkloadClaimFence(
                    new WorkloadClaimKey(storage.clusterId(), WorkloadClaimType.NODE_SESSION, historicalBoot.nodeId()),
                    historicalBoot, 1, 0, 1);
            var registration = new AlertNodeLifecycleStore.Registration(key, setup, storage.preparation().authScope(),
                    session, UUID.randomUUID().toString(), 1);
            var lifecycle = domain.alertNodeLifecycles(scope, setup, () -> {});
            var registeredAt = Instant.parse("2026-01-01T00:00:00Z");
            var expected = lifecycle.register(registration, registeredAt, () -> {});
            return leaveExpected ? expected : lifecycle.retire(registration, expected.revision(),
                    UUID.randomUUID().toString(), registeredAt.plusSeconds(1), () -> {});
        }
    }
}
