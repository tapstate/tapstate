package io.tapstate.adapters.mongostore;

import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlertChannelPolicy.Deployment;
import io.tapstate.core.alerting.AlertConfiguration;
import io.tapstate.core.alerting.AlertGroupingClock;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.alerting.MessageSettings;
import java.time.Instant;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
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
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import static org.assertj.core.api.Assertions.*;

/** Explicit maintenance over actual version-one CONFIG and CACHE preparations on separate servers. */
@RequiresDocker
class MongoValidationSchemaIT {
    @Container static final MongoDBContainer CONFIG = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    @Container static final MongoDBContainer CACHE = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    static final Duration TTL = Duration.ofSeconds(30);

    @Test void legacyQueryIndexesResumeThroughExistingPreparationAndPublishOnce() {
        try (var f = new Fixture(0)) {
            var original = f.configuration.bindings().cachePreparation().orElseThrow();
            f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {});
            SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).updateOne(new Document("_id", "config"),
                    new Document("$unset", new Document("validation.queryIndexVersion", "")));
            for (var table : MongoValidationSchema.CONFIG) for (var index : table.indexes())
                if (MongoValidationSchema.queryIndex(index) && table != SystemCollections.VALIDATION_TASKS)
                    table.on(f.configDb).dropIndex(index.indexName());
            var retained = new Document("_id", "retained-history").append("fixture", true);
            SystemCollections.VALIDATION_REPORTS.on(f.configDb).insertOne(retained);
            try (var ordinary = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(ordinary.schemaVersion()).isEqualTo(2);
            }
            var revision = f.configuration.configurationRevision();
            f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {});
            assertThat(f.configSchema().get("validation", Document.class).getInteger("queryIndexVersion")).isEqualTo(1);
            assertThat(f.configuration.configurationRevision()).isEqualTo(revision + 1);
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).find(new Document("_id", "retained-history")).first()).isEqualTo(retained);
            MongoValidationSchema.verifyQueryIndexes(f.configDb);
            f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {});
            assertThat(f.configuration.configurationRevision()).isEqualTo(revision + 1);
        }
    }

    @Test void existingPipelineInstallationAddsOnlyQueryIndexesThroughItsRetainedOperation() {
        try (var f = new Fixture(1)) {
            var operation = f.upgrade();
            var pipeline = f.configuration.artifacts().get("flow0").orElseThrow();
            var preparation = f.configuration.validationPreparations().read("flow0");
            SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).updateOne(new Document("_id", "config"),
                    new Document("$unset", new Document("validation.queryIndexVersion", "")));
            for (var table : MongoValidationSchema.CONFIG) for (var index : table.indexes())
                if (MongoValidationSchema.queryIndex(index)) table.on(f.configDb).dropIndex(index.indexName());
            var revision = f.configuration.configurationRevision();
            try (var ignored = f.resume(operation)) { }
            MongoValidationSchema.verifyQueryIndexes(f.configDb);
            assertThat(f.configuration.artifacts().get("flow0").orElseThrow()).isEqualTo(pipeline);
            assertThat(f.configuration.validationPreparations().read("flow0")).isEqualTo(preparation);
            assertThat(f.configuration.configurationRevision()).isEqualTo(revision + 1);
            try (var ignored = f.resume(operation)) { }
            assertThat(f.configuration.configurationRevision()).isEqualTo(revision + 1);
        }
    }

    @Test void publishedQueryIndexesAreReportedByInspectionAndRequiredByPreparation() {
        try (var f = new Fixture(0)) {
            var original = f.configuration.bindings().cachePreparation().orElseThrow();
            f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {});
            var reports = SystemCollections.VALIDATION_REPORTS.on(f.configDb);
            assertThat(reports.listIndexes().into(new ArrayList<>())).anySatisfy(index -> {
                assertThat(index.getString("name")).isEqualTo("validation_reports_history");
                assertThat(index.get("key", Document.class)).containsEntry("terminalMetadata.endedAt.seconds", -1)
                        .containsEntry("terminalMetadata.endedAt.nanos", -1);
            });
            reports.dropIndex("validation_reports_history");
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(reopened.inspectStructure(new MongoReadBudget(Duration.ofSeconds(5))))
                        .anySatisfy(issue -> {
                            assertThat(issue.index()).isEqualTo("validation_reports_history");
                            assertThat(issue.problem()).isEqualTo(MongoStructureInspection.Problem.INDEX_MISSING);
                        });
            }
            assertThatThrownBy(() -> f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {}))
                    .isInstanceOf(TapstateException.class);
            assertThat(reports.listIndexes()).noneMatch(index -> "validation_reports_history".equals(index.get("name")));
        }
    }

    @Test void malformedLegacyQueryIndexCannotBePublishedAsPrepared() {
        try (var f = new Fixture(0)) {
            var original = f.configuration.bindings().cachePreparation().orElseThrow();
            f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {});
            SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).updateOne(new Document("_id", "config"),
                    new Document("$unset", new Document("validation.queryIndexVersion", "")));
            var reports = SystemCollections.VALIDATION_REPORTS.on(f.configDb);
            reports.dropIndex("validation_reports_history");
            reports.createIndex(new Document("_id.clusterId", 1), new com.mongodb.client.model.IndexOptions().name("validation_reports_history"));
            assertThatThrownBy(() -> f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {})).isInstanceOf(TapstateException.class);
            assertThat(f.configSchema().get("validation", Document.class)).doesNotContainKey("queryIndexVersion");
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(StorageBinding.Mode.class)
    void originalEmptyInstallationPublishesBothSchemaHalvesBeforeBusinessAndReplaysWithoutRepair(StorageBinding.Mode mode) {
        try (var f = new Fixture(0, mode)) {
            var original = f.configuration.bindings().cachePreparation().orElseThrow();
            var completed = f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {});
            assertThat(completed.ready()).isTrue(); assertThat(completed.initializedPipelines()).isZero();
            assertThat(f.configSchema().getInteger("installedVersion")).isEqualTo(2); assertThat(f.cacheSchema().getInteger("installedVersion")).isEqualTo(2);
            assertThat(f.configSchema().get("validation", Document.class).getString("operationId")).isEqualTo(completed.operationId());
            assertThat(f.cacheSchema().get("validation", Document.class).getString("operationId")).isEqualTo(completed.operationId());
            long revision = f.configuration.configurationRevision();
            assertThat(f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {})).isEqualTo(completed);
            assertThat(f.configuration.configurationRevision()).isEqualTo(revision);
            try (var ordinary = MongoConfigurationDomain.open(f.settings, "cluster")) { assertThat(ordinary.schemaVersion()).isEqualTo(2); }
            SystemCollections.VALIDATION_RUNS.on(f.cacheDb).drop();
            assertThatThrownBy(() -> f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {})).isInstanceOf(TapstateException.class);
            assertThat(f.cacheDb.listCollectionNames()).doesNotContain("validation_runs");
        }
    }

    @Test void anInterruptedInitialCacheHalfKeepsConfigurationLoadableAndOnlyTheSameOperationContinues() {
        for (boolean complete : List.of(false, true)) try (var f = new Fixture(0)) {
            var original = f.configuration.bindings().cachePreparation().orElseThrow();
            var operation = MongoConfigurationDomain.initialValidationSchemaOperation(original);
            if (complete) f.cache.prepareValidationSchema(original, operation.toString());
            else new MongoCacheIdentity(f.cacheClient, f.cacheDb, original.authScope()).beginValidationSchema(f.scope, operation.toString(), () -> {});
            assertThat(f.configSchema().getInteger("installedVersion")).isEqualTo(1);
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(reopened.schemaVersion()).isEqualTo(1);
                assertThat(reopened.prepareInitialValidationSchema(original, f.cache, () -> {}).ready()).isTrue();
            }
            assertThat(f.configSchema().get("validation", Document.class).getString("operationId")).isEqualTo(operation.toString());
        }
        try (var f = new Fixture(0)) {
            var original = f.configuration.bindings().cachePreparation().orElseThrow();
            f.cache.prepareValidationSchema(original, UUID.randomUUID().toString());
            assertThatThrownBy(() -> f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {})).isInstanceOf(TapstateException.class);
            assertThat(f.configSchema().getInteger("installedVersion")).isEqualTo(1);
        }
    }

    @Test void initialPreparationRefusesExistingPipelinesAndLiveWorkersBeforePublishingNewSchema() {
        try (var f = new Fixture(1)) {
            var original = f.configuration.bindings().cachePreparation().orElseThrow(); var before = f.configSchema(); var cacheBefore = f.cacheSchema();
            assertThatThrownBy(() -> f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {})).isInstanceOf(TapstateException.class);
            assertThat(f.configSchema()).isEqualTo(before); assertThat(f.cacheSchema()).isEqualTo(cacheBefore);
        }
        try (var f = new Fixture(0)) {
            var original = f.configuration.bindings().cachePreparation().orElseThrow(); var before = f.configSchema(); var cacheBefore = f.cacheSchema();
            f.cache.workloadClaims(f.scope).acquire(f.nodeKey(), f.nodeOwner(), 1, TTL);
            assertThatThrownBy(() -> f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {})).isInstanceOf(TapstateException.class);
            assertThat(f.configSchema()).isEqualTo(before); assertThat(f.cacheSchema()).isEqualTo(cacheBefore);
        }
    }

    @Test void versionOneOrdinaryOpenKeepsSynchronizationAvailableAndNeverCreatesValidationResources() {
        try (var f = new Fixture(1); var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
            assertThat(reopened.schemaVersion()).isEqualTo(1);
            assertThatThrownBy(reopened::validationPreparations).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> f.cache.validationPreparations(f.scope)).isInstanceOf(TapstateException.class);
            var claims = f.cache.workloadClaims(f.scope);
            var held = claims.acquire(f.nodeKey(), f.nodeOwner(), 1, TTL).claim(); assertThat(claims.release(held)).isTrue();
            assertThat(f.configSchema().getInteger("installedVersion")).isEqualTo(1);
            assertThat(f.cacheSchema().getInteger("installedVersion")).isEqualTo(1);
            assertThat(f.configDb.listCollectionNames()).doesNotContain("validation_tasks", "validation_reports", "validation_differences");
            assertThat(f.cacheDb.listCollectionNames()).doesNotContain("validation_runs");
        }
    }

    @Test void originalMaintenanceResumesAcrossClientsAndEnablesIndependentBirthWithoutChangingProductionFacts() {
        try (var f = new Fixture(2)) {
            var production = f.productionFacts(); var key = SystemCollections.CLUSTER_KEYS.on(f.configDb).find().first(); var operation = UUID.randomUUID();
            try (var preparation = f.prepare(operation)) {
                assertThat(preparation.advance(1).ready()).isFalse();
                assertThatThrownBy(() -> MongoConfigurationDomain.open(f.settings, "cluster")).isInstanceOf(TapstateException.class);
                assertThatThrownBy(() -> f.addPipeline("blocked")).isInstanceOf(TapstateException.class);
                assertThat(f.configSchema().get("validation", Document.class).getLong("initializedPipelines")).isEqualTo(1);
            }
            try (var resumed = f.resume(operation)) {
                resumed.prepareCache(f.cache);
                assertThat(resumed.advance(20).ready()).isTrue();
            }
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(reopened.schemaVersion()).isEqualTo(2);
                assertThat(f.productionFacts()).isEqualTo(production);
                assertThat(SystemCollections.CLUSTER_KEYS.on(f.configDb).find().first()).isEqualTo(key);
                var subject = reopened.validationPreparations().issue("flow0", f.scope);
                var node = f.cache.workloadClaims(f.scope).acquire(f.nodeKey(), f.nodeOwner(), 1, TTL).claim();
                var proof = f.cache.validationPreparations(f.scope).prepare(subject, WorkloadClaimFence.from(node));
                reopened.validationPreparations().complete(subject, proof);
                assertThat(reopened.preparations().read("flow0").orElseThrow().phase()).isEqualTo(PipelinePreparation.Phase.UNASSIGNED);
                assertThat(SystemCollections.CACHE_PIPELINE_STATE.on(f.cacheDb).countDocuments()).isZero();
                assertThat(SystemCollections.CACHE_SOURCE_SCHEMAS.on(f.cacheDb).countDocuments()).isZero();
            }
        }
    }

    @Test void newPipelineMarkerIsPartOfAuthoringAndExistingMarkerIsPreserved() {
        try (var f = new Fixture(0)) {
            f.upgrade(); f.addPipeline("fresh");
            var row = SystemCollections.OPERATOR_GENERATIONS.on(f.configDb).find(new Document("_id", "fresh")).first();
            var marker = MongoValidationPreparationFacts.decode(row.get("validationPreparation", Document.class), "cluster", "fresh");
            assertThat(marker.phase()).isEqualTo(MongoValidationPreparationFacts.Phase.UNASSIGNED);
            f.configuration.artifacts().save(new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: fresh\nsource: [input]\n"));
            assertThat(SystemCollections.OPERATOR_GENERATIONS.on(f.configDb).find(new Document("_id", "fresh")).first().get("validationPreparation"))
                    .isEqualTo(row.get("validationPreparation"));
        }
    }

    @Test void aDifferentOperationOrMissingOriginalCannotResumeOrAdoptAnUpgrade() {
        try (var f = new Fixture(1)) {
            var operation = UUID.randomUUID();
            assertThatThrownBy(() -> f.resume(operation)).isInstanceOf(TapstateException.class);
            try (var preparation = f.prepare(operation)) { preparation.advance(1); }
            var before = f.configSchema();
            assertThatThrownBy(() -> f.resume(UUID.randomUUID())).isInstanceOf(TapstateException.class);
            assertThat(f.configSchema()).isEqualTo(before);
            SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).deleteOne(new Document("_id", "config"));
            assertThatThrownBy(() -> f.prepare(operation)).isInstanceOf(TapstateException.class);
            assertThat(f.configSchema()).isNull();
        }
    }

    @Test void aLostMarkerDuringPreparationIsNotSilentlyBackfilled() {
        try (var f = new Fixture(2)) {
            var operation = UUID.randomUUID();
            try (var preparation = f.prepare(operation)) { preparation.advance(1); }
            SystemCollections.OPERATOR_GENERATIONS.on(f.configDb).updateOne(new Document("validationPreparation", new Document("$exists", true)),
                    new Document("$unset", new Document("validationPreparation", "")));
            try (var resumed = f.resume(operation)) {
                assertThatThrownBy(() -> resumed.advance(20)).isInstanceOf(TapstateException.class);
            }
            assertThat(SystemCollections.OPERATOR_GENERATIONS.on(f.configDb).countDocuments(new Document("validationPreparation", new Document("$exists", true)))).isZero();
            assertThat(f.configSchema().get("validation", Document.class).getString("phase")).isEqualTo("PREPARING");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"live", "malformed"})
    void liveOrMalformedWriterLeasesPreventCachePreparationAndTheOriginalOperationCanContinueAfterRelease(String lease) {
        try (var f = new Fixture(1)) {
            var claims = f.cache.workloadClaims(f.scope); var node = claims.acquire(f.nodeKey(), f.nodeOwner(), 1, TTL).claim();
            if (lease.equals("malformed")) SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cacheDb).updateOne(
                    new Document("_id", MongoWorkloadClaimStore.id(f.nodeKey())), new Document("$set", new Document("leaseUntil", new org.bson.types.MaxKey())));
            var operation = UUID.randomUUID();
            assertThatThrownBy(() -> f.prepare(operation)).isInstanceOf(TapstateException.class);
            assertThat(f.configSchema().getInteger("installedVersion")).isEqualTo(1);
            if (lease.equals("malformed")) SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cacheDb).updateOne(
                    new Document("_id", MongoWorkloadClaimStore.id(f.nodeKey())), new Document("$set", new Document("leaseUntil", Date.from(node.leaseUntil()))));
            assertThat(claims.release(node)).isTrue();
            try (var preparation = f.prepare(operation)) {
                var late = claims.acquire(f.nodeKey(), f.nodeOwner(), 1, TTL).claim();
                assertThatThrownBy(() -> preparation.prepareCache(f.cache)).isInstanceOf(TapstateException.class);
                assertThat(f.cacheSchema().getInteger("installedVersion")).isEqualTo(1);
                assertThat(f.cacheDb.listCollectionNames()).doesNotContain("validation_runs");
                assertThat(claims.release(late)).isTrue();
                preparation.prepareCache(f.cache);
                assertThat(preparation.advance(20).ready()).isTrue();
            }
            assertThat(f.cacheSchema().getInteger("installedVersion")).isEqualTo(2);
        }
    }

    @Test void versionTwoMissingCollectionsOrIndexesNeverCauseDdlOnOpenOrReplay() {
        try (var f = new Fixture(1)) {
            var operation = f.upgrade(); SystemCollections.VALIDATION_REPORTS.on(f.configDb).drop();
            try (var ordinary = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(ordinary.schemaVersion()).isEqualTo(2);
                assertThat(ordinary.inspectStructure(new MongoReadBudget(Duration.ofSeconds(5))))
                        .anySatisfy(issue -> {
                            assertThat(issue.collection()).isEqualTo("validation_reports");
                            assertThat(issue.problem()).isEqualTo(MongoStructureInspection.Problem.COLLECTION_MISSING);
                        });
            }
            assertThatThrownBy(() -> f.resume(operation)).isInstanceOf(TapstateException.class);
            assertThat(f.configDb.listCollectionNames()).doesNotContain("validation_reports");
        }
        try (var f = new Fixture(1)) {
            var operation = f.upgrade(); SystemCollections.VALIDATION_RUNS.on(f.cacheDb).dropIndex("validation_runs_pipeline");
            var before = SystemCollections.CACHE_IDENTITY.on(f.cacheDb).find().first();
            try (var resumed = f.resume(operation)) {
                assertThatThrownBy(() -> resumed.prepareCache(f.cache)).isInstanceOf(TapstateException.class);
            }
            assertThat(SystemCollections.CACHE_IDENTITY.on(f.cacheDb).find().first()).isEqualTo(before);
            assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).listIndexes()).noneMatch(row -> "validation_runs_pipeline".equals(row.get("name")));
        }
    }

    @Test void aVersionOnePartialValidationNamespaceIsUnknownAndNeverAdopted() {
        try (var f = new Fixture(1)) {
            try (var session = f.configClient.startSession()) { SystemCollections.VALIDATION_REPORTS.prepareCollectionOn(f.configDb, session); }
            assertThatThrownBy(() -> f.prepare(UUID.randomUUID())).isInstanceOf(TapstateException.class);
            assertThat(f.configSchema().getInteger("installedVersion")).isEqualTo(1);
            assertThat(f.configDb.listCollectionNames()).doesNotContain("validation_tasks", "validation_differences");
        }
    }

    @Test void twoMaintenanceClientsCountAndInitializeEachOriginalMappingOnceInBoundedBatches() throws Exception {
        try (var f = new Fixture(25); var workers = Executors.newFixedThreadPool(2)) {
            var operation = UUID.randomUUID();
            try (var a = f.prepare(operation); var b = f.resume(operation)) {
                var gate = new CountDownLatch(1);
                var first = workers.submit(() -> { gate.await(); return a.advance(20); });
                var second = workers.submit(() -> { gate.await(); return b.advance(20); }); gate.countDown();
                first.get(20, TimeUnit.SECONDS); second.get(20, TimeUnit.SECONDS);
                assertThat(a.advance(20).ready()).isTrue(); a.prepareCache(f.cache);
                var rows = SystemCollections.OPERATOR_GENERATIONS.on(f.configDb).find().projection(new Document("validationPreparation", 1)).into(new ArrayList<>());
                assertThat(rows).hasSize(25);
                assertThat(rows.stream().map(row -> row.get("validationPreparation", Document.class).getString("generation")).distinct()).hasSize(25);
                assertThat(f.configSchema().get("validation", Document.class).getLong("initializedPipelines")).isEqualTo(25);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"reopen", "existing", "authoring"})
    void foreignClusterReadinessCannotOpenOrIssueThroughAnExistingHandle(String entry) {
        try (var f = new Fixture(1)) {
            f.upgrade();
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                var preparations = reopened.validationPreparations();
                assertThat(preparations.read("flow0").phase()).isEqualTo(MongoValidationPreparationFacts.Phase.UNASSIGNED);
                SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).updateOne(new Document("_id", "config"),
                        new Document("$set", new Document("validation.scope.clusterId", "foreign")));
                assertThatThrownBy(() -> {
                    if (entry.equals("reopen")) try (var ignored = MongoConfigurationDomain.open(f.settings, "cluster")) {}
                    else if (entry.equals("existing")) preparations.issue("flow0", f.scope);
                    else f.addPipeline("foreign-authoring");
                }).isInstanceOf(TapstateException.class);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"new-claims", "existing-claims", "new-control", "existing-control", "existing-config"})
    void ordinaryNativeAccessLeavesMissingIndexesForInspection(String entry) {
        try (var f = new Fixture(1)) {
            f.upgrade();
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                var preparations = reopened.validationPreparations(); var permission = preparations.issue("flow0", f.scope);
                var generic = f.cache.workloadClaims(f.scope); var node = generic.acquire(f.nodeKey(), f.nodeOwner(), 1, TTL).claim();
                var complete = preparations.complete(permission, f.cache.validationPreparations(f.scope).prepare(permission, WorkloadClaimFence.from(node)));
                var claims = f.cache.validationClaims(complete); var control = f.cache.validationControl(complete);
                var key = ValidationClaims.key("cluster", "flow0"); var acquired = claims.acquire(key, f.nodeOwner(), 1, TTL).claim();
                var executing = claims.advanceExecution(acquired, 1, Set.of(f.nodeOwner().nodeId())).orElseThrow();
                var run = f.reserveRun(reopened, complete, executing, "task", "run");
                if (entry.equals("existing-config")) SystemCollections.VALIDATION_DIFFERENCES.on(f.configDb).dropIndex("validation_differences_report");
                else SystemCollections.VALIDATION_RUNS.on(f.cacheDb).dropIndex("validation_runs_pipeline");
                try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                    var result = switch (entry) {
                        case "new-claims" -> f.cache.validationClaims(complete).acquire(key, f.nodeOwner(), 1, TTL);
                        case "existing-claims" -> claims.renew(executing, TTL);
                        case "new-control" -> f.cache.validationControl(complete).join(run);
                        case "existing-control" -> control.join(run);
                        default -> preparations.read("flow0");
                    };
                    assertThat(result).isNotNull();
                    assertThat((List<?>) diagnostics.snapshot().get("mongo_groups")).noneSatisfy(group ->
                            assertThat(((java.util.Map<?, ?>) group).get("command")).isIn("listCollections", "listIndexes"));
                }
                if (entry.equals("existing-config")) assertThat(SystemCollections.VALIDATION_DIFFERENCES.on(f.configDb).listIndexes())
                        .noneMatch(row -> "validation_differences_report".equals(row.get("name")));
                else assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).listIndexes())
                        .noneMatch(row -> "validation_runs_pipeline".equals(row.get("name")));
            }
        }
    }

    @Test void anOriginalRetirementCanStillFinishAfterMaintenanceRefusesItsInFlightMapping() {
        try (var f = new Fixture(0)) {
            var definition = new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: retiring\nsource: []\n");
            f.configuration.artifacts().create(definition);
            var scope = new PipelineIntentScope("cluster", f.scope.bindingVersion(), f.scope.cacheIncarnation(), "retiring", 1);
            var retirements = f.configuration.retirements();
            var pending = retirements.begin(new PipelineRetirementRequest(UUID.randomUUID().toString(), scope,
                    io.tapstate.core.model.canonical.CanonicalHash.of(definition), Optional.empty()));
            assertThat(pending.privateScopesCount()).isZero();
            var before = f.configSchema();
            assertThatThrownBy(() -> { try (var ignored = f.prepare(UUID.randomUUID())) {} }).isInstanceOf(TapstateException.class);
            assertThat(f.configSchema()).isEqualTo(before);
            assertThat(f.configDb.listCollectionNames()).doesNotContain("validation_tasks", "validation_reports", "validation_differences");
            var claims = f.cache.workloadClaims(f.scope); var node = claims.acquire(f.nodeKey(), f.nodeOwner(), 1, TTL).claim();
            var receipt = f.cache.pipelineRetirements(f.scope, () -> {}).retire(pending, WorkloadClaimFence.from(node));
            retirements.complete(receipt);
            assertThat(f.configuration.artifacts().get("retiring")).isEmpty();
            assertThat(f.configuration.pipelineStates().read("retiring").orElseThrow().phase()).isEqualTo(PipelineStateMapping.Phase.RETIRED);
            assertThat(claims.release(node)).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"RETIRING", "REBUILDING"})
    void unfinishedMappingPhasesAreRejectedBeforeTheSchemaTransition(String phase) {
        try (var f = new Fixture(1)) {
            SystemCollections.OPERATOR_GENERATIONS.on(f.configDb).updateOne(new Document("_id", "flow0"), new Document("$set", new Document("phase", phase)));
            var before = f.configSchema();
            assertThatThrownBy(() -> { try (var ignored = f.prepare(UUID.randomUUID())) {} }).isInstanceOf(TapstateException.class);
            assertThat(f.configSchema()).isEqualTo(before);
            try (var session = f.configClient.startSession()) { session.withTransaction(() -> {
                ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(f.configDb), f.configDb); return null;
            }); }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"admission", "completion"})
    void schemaTwoRetirementRequiresTheOriginalValidationClosingGate(String stage) {
        try (var f = new Fixture(0)) {
            f.upgrade();
            var definition = new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: deleting\nsource: []\n");
            f.configuration.artifacts().create(definition);
            var scope = new PipelineIntentScope("cluster", f.scope.bindingVersion(), f.scope.cacheIncarnation(), "deleting", 1);
            var retirements = f.configuration.retirements();
            var pending = retirements.begin(new PipelineRetirementRequest(UUID.randomUUID().toString(), scope,
                    io.tapstate.core.model.canonical.CanonicalHash.of(definition), Optional.empty()));
            if (stage.equals("admission")) {
                assertThat(f.configuration.validationPreparations().read("deleting").closingOperationId()).isNotNull();
            } else {
                var claims = f.cache.workloadClaims(f.scope); var node = claims.acquire(f.nodeKey(), f.nodeOwner(), 1, TTL).claim();
                var receipt = f.cache.pipelineRetirements(f.scope, () -> {}).retire(pending, WorkloadClaimFence.from(node));
                assertThatThrownBy(() -> retirements.complete(receipt)).isInstanceOf(TapstateException.class);
                assertThat(f.configuration.artifacts().get("deleting")).isPresent();
            }
        }
    }

    @Test void unusedValidationRetirementNeedsNoCacheViewAndSameIdRecreationGetsANewGeneration() {
        try (var f = new Fixture(0)) {
            f.upgrade();
            var definition = new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: unused\nsource: []\n");
            f.configuration.artifacts().create(definition);
            var previous = f.configuration.validationPreparations().read("unused");
            var scope = new PipelineIntentScope("cluster", f.scope.bindingVersion(), f.scope.cacheIncarnation(), "unused", 1);
            var retirements = f.configuration.retirements();
            var pending = retirements.begin(new PipelineRetirementRequest(UUID.randomUUID().toString(), scope,
                    io.tapstate.core.model.canonical.CanonicalHash.of(definition), Optional.empty()));
            assertThat(f.configuration.retireValidation(pending, null, null, () -> {})).isTrue();
            assertThat(f.configuration.retireValidation(pending, null, null, () -> {})).isTrue();
            try (var other = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(other.retireValidation(pending, null, null, () -> {})).isTrue();
            }
            var savedMarker = f.configSchema().get("validation", Document.class);
            SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).updateOne(new Document("_id", "config"),
                    new Document("$unset", new Document("validation", "")));
            try {
                assertThatThrownBy(() -> f.configuration.retireValidation(pending, null, null, () -> {}))
                        .isInstanceOf(TapstateException.class);
            } finally {
                SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).updateOne(new Document("_id", "config"),
                        new Document("$set", new Document("validation", savedMarker)));
            }
            assertThat(f.configuration.validationPreparations().read("unused").phase()).isEqualTo(MongoValidationPreparationFacts.Phase.CLOSED);
            assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).countDocuments()).isZero();
            var node = f.cache.workloadClaims(f.scope).acquire(f.nodeKey(), f.nodeOwner(), 1, TTL).claim();
            var receipt = f.cache.pipelineRetirements(f.scope, () -> {}).retire(pending, WorkloadClaimFence.from(node));
            retirements.complete(receipt);
            f.configuration.artifacts().create(definition);
            var fresh = f.configuration.validationPreparations().read("unused");
            assertThat(fresh.generation()).isNotEqualTo(previous.generation());
            assertThat(fresh.phase()).isEqualTo(MongoValidationPreparationFacts.Phase.UNASSIGNED);
            assertThat(fresh.previous()).isNull();
        }
    }

    @Test void deletionClosesTheOriginalReportRevokesItsOwnerAndPreservesHistoryForSameIdReplacement() {
        try (var f = new Fixture(1)) {
            f.upgrade(); var preparations = f.configuration.validationPreparations();
            var first = preparations.issue("flow0", f.scope);
            var generic = f.cache.workloadClaims(f.scope); var nodeA = generic.acquire(f.nodeKey(), f.nodeOwner(), 1, TTL).claim();
            var complete = preparations.complete(first, f.cache.validationPreparations(f.scope).prepare(first, WorkloadClaimFence.from(nodeA)));
            var claims = f.cache.validationClaims(complete); var key = ValidationClaims.key("cluster", "flow0");
            var acquired = claims.acquire(key, f.nodeOwner(), 1, TTL).claim();
            var executing = claims.advanceExecution(acquired, 1, Set.of(f.nodeOwner().nodeId())).orElseThrow();
            var run = f.reserveRun(f.configuration, complete, executing, "task", "run");
            var control = f.cache.validationControl(complete); assertThat(control.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
            assertThat(f.configuration.validationAdmissions(complete).open(run.admission())).isEqualTo(ValidationReportAdmission.Birth.CREATED);
            var definition = f.configuration.artifacts().get("flow0").orElseThrow();
            var scope = new PipelineIntentScope("cluster", f.scope.bindingVersion(), f.scope.cacheIncarnation(), "flow0", 1);
            var retirements = f.configuration.retirements();
            var pending = retirements.begin(new PipelineRetirementRequest(UUID.randomUUID().toString(), scope,
                    io.tapstate.core.model.canonical.CanonicalHash.of(definition), Optional.empty()));
            var nodeB = generic.acquire(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node-b"), new WorkloadOwner("node-b", "boot-b"), 1, TTL).claim();
            assertThat(f.configuration.retireValidation(pending, f.cache, WorkloadClaimFence.from(nodeB), () -> {})).isTrue();
            var closed = preparations.read("flow0");
            assertThat(closed.phase()).isEqualTo(MongoValidationPreparationFacts.Phase.CLOSED);
            assertThat(closed.previous().claimGeneration()).isGreaterThan(executing.claimGeneration());
            assertThat(closed.previous().executionGeneration()).isGreaterThan(executing.executionGeneration());
            var ended = SystemCollections.VALIDATION_RUNS.on(f.cacheDb).find(new Document("_id", MongoValidationControlStore.runId(run))).first();
            assertThat(ended).containsEntry("state", "FAILED").containsEntry("retired", true);
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).find(new Document("_id", MongoValidationAdmissionStore.reportId(run.identity()))).first())
                    .containsEntry("closed", true);
            assertThatThrownBy(() -> claims.renew(executing, TTL)).isInstanceOf(TapstateException.class);
            var receipt = f.cache.pipelineRetirements(f.scope, () -> {}).retire(pending, WorkloadClaimFence.from(nodeB));
            for (var notes : f.configuration.requiredNotes().retirements(scope, pending.request().operationId())) {
                assertThat(notes.origin()).isEmpty(); notes.completeAfterVerifiedRelease();
            }
            retirements.complete(receipt); f.configuration.artifacts().create(definition);
            var replaced = preparations.read("flow0");
            assertThat(replaced.generation()).isNotEqualTo(closed.generation()); assertThat(replaced.previous()).isEqualTo(closed.previous());
            for (int unused = 0; unused < 2; unused++) {
                var unusedDeletion = f.beginRetirement();
                assertThat(f.configuration.retireValidation(unusedDeletion, null, null, () -> {})).isTrue();
                assertThat(preparations.read("flow0").previous()).isEqualTo(closed.previous());
                f.completeRetirement(unusedDeletion, nodeB);
                f.configuration.artifacts().create(definition);
                assertThat(preparations.read("flow0").previous()).isEqualTo(closed.previous());
            }
            var next = preparations.issue("flow0", f.scope);
            preparations.complete(next, f.cache.validationPreparations(f.scope).prepare(next, WorkloadClaimFence.from(nodeB)));
            var current = f.cache.validationClaims(next).acquire(key, nodeB.owner(), 1, TTL).claim();
            assertThat(current.claimGeneration()).isGreaterThan(closed.previous().claimGeneration());
            var oldTask = run.admission().task();
            var stale = new ValidationReportAdmission.Start(oldTask, 1, 2, UUID.randomUUID().toString(),
                    new io.tapstate.core.validation.ValidationRunIdentity(ValidationClaims.owner("flow0", executing), "task", "new-run",
                            io.tapstate.core.validation.ValidationMode.FULL, "spec", 1, "rules"));
            assertThat(f.configuration.validationAdmissions(next).reserve(stale)).isEqualTo(ValidationReportAdmission.Reservation.CLOSED);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retirementCancelsAnUnbornReportButRefusesToHideTheLossOfABornReport(boolean born) {
        try (var f = new Fixture(1)) {
            var started = f.startValidation(1, born); var run = started.runs().getFirst();
            var admission = new MongoValidationAdmissionStore(f.configClient, f.configDb, "cluster", () -> {});
            if (born) SystemCollections.VALIDATION_REPORTS.on(f.configDb)
                    .deleteOne(new Document("_id", MongoValidationAdmissionStore.reportId(run.identity())));
            var pending = f.beginRetirement();
            if (born) {
                var rows = SystemCollections.VALIDATION_RUNS.on(f.cacheDb).find().into(new ArrayList<>());
                assertThatThrownBy(() -> f.configuration.retireValidation(pending, f.cache, WorkloadClaimFence.from(started.node()), () -> {}))
                        .isInstanceOf(TapstateException.class).hasMessageContaining("original-report");
                assertThat(SystemCollections.VALIDATION_TASKS.on(f.configDb).find().first()).containsEntry("closed", false);
                assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).find().into(new ArrayList<>())).isEqualTo(rows);
                assertThat(f.configuration.artifacts().get("flow0")).isPresent();
                assertThat(f.configuration.validationPreparations().read("flow0").phase()).isNotEqualTo(MongoValidationPreparationFacts.Phase.CLOSED);
            } else {
                assertThat(f.configuration.retireValidation(pending, f.cache, WorkloadClaimFence.from(started.node()), () -> {})).isTrue();
                assertThat(admission.open(run.admission())).isEqualTo(ValidationReportAdmission.Birth.CLOSED);
                assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).countDocuments()).isZero();
            }
        }
    }

    @Test void originalDeletionResumesAfterConcurrentCleanupTenuresAndAnInterruptedRunBatch() throws Exception {
        try (var f = new Fixture(1); var workers = Executors.newFixedThreadPool(2)) {
            var started = f.startValidation(2, true); var pending = f.beginRetirement();
            var preparation = f.configuration.validationPreparations(); var closing = preparation.forRetirement(pending);
            assertThat(preparation.closeReports(closing, 20)).isTrue();
            var controls = f.cache.validationPreparations(f.scope); controls.cancel(closing, WorkloadClaimFence.from(started.node()));
            var nodeB = f.node("node-b"); var nodeC = f.node("node-c"); var gate = new CountDownLatch(1);
            var first = workers.submit(() -> { gate.await(); return controls.cleanupOwner(closing, WorkloadClaimFence.from(nodeB), TTL); });
            var second = workers.submit(() -> { gate.await(); return controls.cleanupOwner(closing, WorkloadClaimFence.from(nodeC), TTL); }); gate.countDown();
            var a = first.get(10, TimeUnit.SECONDS); var b = second.get(10, TimeUnit.SECONDS);
            assertThat(a.claimGeneration()).isNotEqualTo(b.claimGeneration());
            var newest = a.claimGeneration() > b.claimGeneration() ? a : b;
            var obsolete = a.claimGeneration() < b.claimGeneration() ? a : b;
            var control = f.cache.validationControl(closing); var run = started.runs().getFirst();
            assertThatThrownBy(() -> control.terminateLostOwner(new ValidationControlStore.LostOwner(
                    ValidationClaims.owner("flow0", obsolete), run, run.report()))).isInstanceOf(TapstateException.class);
            assertThat(control.terminateLostOwner(new ValidationControlStore.LostOwner(
                    ValidationClaims.owner("flow0", newest), run, run.report()))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            // A different client resumes the exact durable operation after one run was already retired.
            try (var resumed = MongoConfigurationDomain.open(f.settings, "cluster")) {
                var original = resumed.retirements().pending(pending.request().scope(), pending.request().operationId()).orElseThrow();
                assertThat(resumed.retireValidation(original, f.cache, WorkloadClaimFence.from(nodeB), () -> {})).isTrue();
                assertThat(resumed.retireValidation(original, f.cache, WorkloadClaimFence.from(nodeB), () -> {})).isTrue();
                assertThat(resumed.validationPreparations().read("flow0").previous().claimGeneration()).isGreaterThan(newest.claimGeneration());
            }
            assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).countDocuments(new Document("state", "FAILED").append("retired", true))).isEqualTo(2);
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).countDocuments(new Document("closed", true))).isEqualTo(2);
        }
    }

    @Test void moreThanTwentyOriginalTasksAndRunsAreRetiredAcrossBoundedRetrySteps() {
        try (var f = new Fixture(1)) {
            var started = f.startValidation(21, true); var pending = f.beginRetirement();
            var fence = WorkloadClaimFence.from(started.node());
            assertThat(f.configuration.retireValidation(pending, f.cache, fence, () -> {})).isFalse();
            assertThat(SystemCollections.VALIDATION_TASKS.on(f.configDb).countDocuments(new Document("closed", true))).isEqualTo(20);
            assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).countDocuments(new Document("retired", true))).isZero();
            assertThat(f.configuration.retireValidation(pending, f.cache, fence, () -> {})).isFalse();
            assertThat(SystemCollections.VALIDATION_TASKS.on(f.configDb).countDocuments(new Document("closed", true))).isEqualTo(21);
            assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).countDocuments(new Document("retired", true))).isEqualTo(20);
            assertThat(f.configuration.retireValidation(pending, f.cache, fence, () -> {})).isTrue();
            assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).countDocuments(new Document("retired", true))).isEqualTo(21);
            assertThat(f.configuration.validationPreparations().read("flow0").phase()).isEqualTo(MongoValidationPreparationFacts.Phase.CLOSED);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"complete", "schema-preparing", "schema-ready"})
    void explicitClusterReplacementClosesOldRightsAndOnlyCompletesANewValidationScope(String interruption) {
        try (var f = new Fixture(1)) {
            f.configuration.bindings().complete(new StorageSetupScope("cluster", "installation", "setup", 1));
            f.configuration.firstAdmin().create(f.configuration.firstAdmin().load().orElseThrow().scope(), new User("admin", "fixture-hash", "admin"));
            var started = f.startValidation(1, true); var run = started.runs().getFirst();
            var preparations = f.configuration.validationPreparations(); var original = preparations.issue("flow0", f.scope);
            var old = preparations.read("flow0"); var admissions = f.configuration.validationAdmissions(original);
            f.cacheDb.drop();
            try (var target = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "validation-explicit-recovery")) {
                var auth = f.configuration.prepareAuthenticationRecovery(target, () -> {});
                assertThat(auth.businessScope()).isNotEqualTo(f.scope);
                assertThat(preparations.read("flow0")).isEqualTo(old);
                assertThatThrownBy(() -> admissions.open(run.admission())).isInstanceOf(TapstateException.class);
                var hashes = new TreeMap<String, String>();
                f.configuration.artifacts().list().forEach(resource -> hashes.put(resource.id(), io.tapstate.core.model.canonical.CanonicalHash.of(resource)));
                var manifest = new StorageRecoveryCommands.Manifest(new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.CLUSTER, Set.of()),
                        Set.of("flow0"), hashes, CacheRecoveryStore.clusterDependencyHash(auth.authScope(), f.configuration.cacheRecoveries().inspectCluster(auth.authScope())),
                        f.configuration.configurationRevision());
                var commands = f.configuration.recoveryCommands(); var confirmed = commands.confirm(commands.plan(auth.authScope(), manifest, null, null));
                f.configuration.cacheRecoveries().stageCluster(confirmed);
                var running = commands.current(auth.authScope()).orElseThrow();
                assertThat(preparations.read("flow0").closingOperationId()).isEqualTo(UUID.fromString(running.operationId()));
                assertThatThrownBy(() -> commands.complete(running)).isInstanceOf(TapstateException.class);
                if (!interruption.equals("complete")) {
                    target.prepareConfirmedInitialBusiness(new CachePreparation(running.operationId(), auth.authScope()), () -> {});
                    if (interruption.equals("schema-preparing")) {
                        new MongoCacheIdentity(f.cacheClient, f.cacheDb, auth.authScope())
                                .beginValidationSchema(auth.businessScope(), running.operationId(), () -> {});
                        assertThat(f.cacheSchema().get("validation", Document.class)).containsEntry("phase", "PREPARING");
                    } else target.prepareValidationSchema(new CachePreparation(running.operationId(), auth.authScope()), running.operationId());
                    try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster");
                            var resumedCache = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "validation-recovery-resume")) {
                        assertThatCode(() -> reopened.prepareStoppedRecovery(resumedCache, running, () -> {})).doesNotThrowAnyException();
                    }
                } else f.configuration.prepareStoppedRecovery(target, running, () -> {});
                assertThat(SystemCollections.VALIDATION_TASKS.on(f.configDb).find().first()).containsEntry("closed", false);
                assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).find().first()).containsEntry("closed", true);
                assertThatThrownBy(() -> preparations.issue("flow0", auth.businessScope())).isInstanceOf(TapstateException.class);
                assertThat(commands.complete(running).phase()).isEqualTo(StorageRecoveryCommands.Phase.COMPLETE);
                var replacement = preparations.read("flow0");
                assertThat(replacement.phase()).isEqualTo(MongoValidationPreparationFacts.Phase.UNASSIGNED);
                assertThat(replacement.generation()).isNotEqualTo(old.generation());
                assertThat(replacement.previous()).isNull();
                assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).countDocuments()).isZero();
                assertThat(f.configuration.preparations().read("flow0").orElseThrow().phase()).isEqualTo(PipelinePreparation.Phase.UNASSIGNED);
                assertThatThrownBy(() -> original.requireComplete()).isInstanceOf(TapstateException.class);
                var next = preparations.issue("flow0", auth.businessScope());
                var node = target.workloadClaims(auth.businessScope()).acquire(f.nodeKey(), f.nodeOwner(), 1, TTL).claim();
                preparations.complete(next, target.validationPreparations(auth.businessScope()).prepare(next, WorkloadClaimFence.from(node)));
                assertThat(preparations.read("flow0").phase()).isEqualTo(MongoValidationPreparationFacts.Phase.COMPLETE);
                assertThat(commands.complete(running).phase()).isEqualTo(StorageRecoveryCommands.Phase.COMPLETE);
                assertThat(preparations.read("flow0").generation()).isEqualTo(replacement.generation());
            }
        }
    }

    @Test void emptyInitialCloudRecoveryPreparesTheNewValidationSchemaBeforeCompletion() {
        try (var f = new Fixture(0, StorageBinding.Mode.CLOUD)) {
            f.upgrade(); f.cacheDb.drop();
            try (var target = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "validation-empty-cloud-recovery")) {
                var auth = f.configuration.prepareAuthenticationRecovery(target, () -> {});
                var source = f.configuration.initialCloudRecoverySource(auth.authScope());
                var manifest = new StorageRecoveryCommands.Manifest(new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.CLUSTER, Set.of()),
                        Set.of(), Map.of(source.id(), io.tapstate.core.model.canonical.CanonicalHash.of(source)),
                        CacheRecoveryStore.clusterDependencyHash(auth.authScope(), List.of()), f.configuration.configurationRevision());
                var commands = f.configuration.recoveryCommands(); var running = commands.start(commands.confirm(commands.plan(auth.authScope(), manifest, null, null)));
                f.configuration.prepareInitialCloudRecovery(target, running, () -> {});
                assertThatCode(() -> commands.complete(running)).doesNotThrowAnyException();
                assertThat(MongoValidationSchema.scope(f.configSchema().get("validation", Document.class))).isEqualTo(auth.businessScope());
                assertThat(f.cacheSchema().getInteger("installedVersion")).isEqualTo(2);
                assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).countDocuments()).isZero();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aSecondCacheLossRequiresItsOwnConfirmedReplacementAndCannotCompleteTheOldOne(boolean prepared) {
        try (var f = new Fixture(1)) {
            f.configuration.bindings().complete(new StorageSetupScope("cluster", "installation", "setup", 1));
            f.configuration.firstAdmin().create(f.configuration.firstAdmin().load().orElseThrow().scope(), new User("admin", "fixture-hash", "admin"));
            var started = f.startValidation(1, true); var oldGeneration = f.configuration.validationPreparations().read("flow0").generation();
            f.cacheDb.drop();
            try (var firstCache = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "validation-first-loss")) {
                var firstAuth = f.configuration.prepareAuthenticationRecovery(firstCache, () -> {});
                var commands = f.configuration.recoveryCommands();
                var first = commands.confirm(commands.plan(firstAuth.authScope(), f.recoveryManifest(firstAuth.authScope()), null, null));
                f.configuration.cacheRecoveries().stageCluster(first); first = commands.current(firstAuth.authScope()).orElseThrow();
                if (prepared) f.configuration.prepareStoppedRecovery(firstCache, first, () -> {});
                f.cacheDb.drop();
                try (var nextCache = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "validation-second-loss")) {
                    var nextAuth = f.configuration.prepareAuthenticationRecovery(nextCache, () -> {}); var obsolete = first;
                    var next = commands.confirm(commands.plan(nextAuth.authScope(), f.recoveryManifest(nextAuth.authScope()), null, first.operationId()));
                    f.configuration.cacheRecoveries().stageCluster(next); next = commands.current(nextAuth.authScope()).orElseThrow();
                    var before = SystemCollections.OPERATOR_GENERATIONS.on(f.configDb).find().first();
                    assertThatThrownBy(() -> commands.complete(obsolete)).isInstanceOf(TapstateException.class);
                    assertThat(SystemCollections.OPERATOR_GENERATIONS.on(f.configDb).find().first()).isEqualTo(before);
                    f.configuration.prepareStoppedRecovery(nextCache, next, () -> {}); commands.complete(next);
                    var current = f.configuration.validationPreparations().read("flow0");
                    assertThat(current.phase()).isEqualTo(MongoValidationPreparationFacts.Phase.UNASSIGNED);
                    assertThat(current.generation()).isNotEqualTo(oldGeneration); assertThat(current.previous()).isNull();
                    assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).find().first()).containsEntry("closed", true);
                    var permission = f.configuration.validationPreparations().issue("flow0", nextAuth.businessScope());
                    var node = nextCache.workloadClaims(nextAuth.businessScope()).acquire(f.nodeKey(), f.nodeOwner(), 1, TTL).claim();
                    f.configuration.validationPreparations().complete(permission, nextCache.validationPreparations(nextAuth.businessScope()).prepare(permission, WorkloadClaimFence.from(node)));
                    assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).countDocuments(new Document("kind", "run"))).isZero();
                    assertThat(started.runs()).hasSize(1);
                }
            }
        }
    }

    @Test void concurrentClientsContinueTheSameReplacementAndCompleteOneNewGeneration() throws Exception {
        try (var f = new Fixture(1); var workers = Executors.newFixedThreadPool(2)) {
            f.configuration.bindings().complete(new StorageSetupScope("cluster", "installation", "setup", 1));
            f.configuration.firstAdmin().create(f.configuration.firstAdmin().load().orElseThrow().scope(), new User("admin", "fixture-hash", "admin"));
            f.startValidation(1, true); f.cacheDb.drop();
            try (var cache = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "validation-recovery-concurrent")) {
                var auth = f.configuration.prepareAuthenticationRecovery(cache, () -> {}); var commands = f.configuration.recoveryCommands();
                f.configuration.cacheRecoveries().stageCluster(commands.confirm(commands.plan(auth.authScope(), f.recoveryManifest(auth.authScope()), null, null)));
                var running = commands.current(auth.authScope()).orElseThrow();
                try (var other = MongoConfigurationDomain.open(f.settings, "cluster");
                        var otherCache = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "validation-recovery-other")) {
                    var gate = new CountDownLatch(1);
                    var first = workers.submit(() -> { gate.await(); return attemptRecovery(f.configuration, cache, running); });
                    var second = workers.submit(() -> { gate.await(); return attemptRecovery(other, otherCache, running); }); gate.countDown();
                    assertThat(List.of(first.get(20, TimeUnit.SECONDS), second.get(20, TimeUnit.SECONDS))).contains(true);
                    f.configuration.prepareStoppedRecovery(cache, running, () -> {});
                    other.prepareStoppedRecovery(otherCache, running, () -> {});
                    var marker = f.configSchema();
                    assertThat(commands.complete(running)).isEqualTo(other.recoveryCommands().complete(running));
                    var completed = f.configuration.validationPreparations().read("flow0");
                    assertThat(completed.phase()).isEqualTo(MongoValidationPreparationFacts.Phase.UNASSIGNED);
                    assertThat(f.configSchema()).isEqualTo(marker);
                    assertThat(commands.complete(running).phase()).isEqualTo(StorageRecoveryCommands.Phase.COMPLETE);
                    assertThat(other.validationPreparations().read("flow0")).isEqualTo(completed);
                    assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).countDocuments(new Document("closed", true))).isOne();
                }
            }
        }
    }

    @Test void explicitCacheReplacementPreservesConfigurationAndMonotonicStartPermissionsForANewRun() {
        try (var f = new Fixture(1)) {
            f.configuration.bindings().complete(new StorageSetupScope("cluster", "installation", "setup", 1));
            f.configuration.firstAdmin().create(f.configuration.firstAdmin().load().orElseThrow().scope(), new User("admin", "fixture-hash", "admin"));
            var started = f.startValidation(1, true); var old = started.runs().getFirst();
            var originalTask = SystemCollections.VALIDATION_TASKS.on(f.configDb).find().first();
            var permission = f.configuration.validationPreparations().issue("flow0", f.scope);
            var deleted = f.reserveRun(f.configuration, permission, started.owner(), "deleted-config", "never-started");
            f.configuration.validationAdmissions(permission).close(deleted.admission());
            var deletedId = new Document("_id", MongoValidationAdmissionStore.taskId(deleted.admission().task()));
            SystemCollections.VALIDATION_TASKS.on(f.configDb).updateOne(deletedId, new Document("$set", new Document("closed", true)));
            var deletedBefore = SystemCollections.VALIDATION_TASKS.on(f.configDb).find(deletedId).first();
            f.cacheDb.drop();
            try (var cache = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "validation-config-preservation")) {
                var authentication = f.configuration.prepareAuthenticationRecovery(cache, () -> {}); var commands = f.configuration.recoveryCommands();
                f.configuration.cacheRecoveries().stageCluster(commands.confirm(commands.plan(authentication.authScope(), f.recoveryManifest(authentication.authScope()), null, null)));
                var running = commands.current(authentication.authScope()).orElseThrow();
                f.configuration.prepareStoppedRecovery(cache, running, () -> {}); commands.complete(running);
                var retained = SystemCollections.VALIDATION_TASKS.on(f.configDb).find(new Document("_id", originalTask.get("_id"))).first();
                assertThat(retained).containsEntry("closed", false).containsEntry("taskGeneration", originalTask.get("taskGeneration"))
                        .containsEntry("revision", originalTask.get("revision"));
                var full = retained.get("modes", Document.class).get("full", Document.class);
                assertThat(full.getLong("nextStartSequence")).isEqualTo(2);
                assertThat(full.get("permission", Document.class)).containsEntry("phase", "CLOSED");
                assertThat(SystemCollections.VALIDATION_TASKS.on(f.configDb).find(deletedId).first()).isEqualTo(deletedBefore);
                var preparations = f.configuration.validationPreparations(); var next = preparations.issue("flow0", authentication.businessScope());
                var node = cache.workloadClaims(authentication.businessScope()).acquire(f.nodeKey(), f.nodeOwner(), 1, TTL).claim();
                preparations.complete(next, cache.validationPreparations(authentication.businessScope()).prepare(next, WorkloadClaimFence.from(node)));
                var claims = cache.validationClaims(next); var key = ValidationClaims.key("cluster", "flow0");
                var held = claims.acquire(key, node.owner(), 1, TTL).claim(); var owner = claims.advanceExecution(held, 1, Set.of(node.owner().nodeId())).orElseThrow();
                var identity = new io.tapstate.core.validation.ValidationRunIdentity(ValidationClaims.owner("flow0", owner), old.identity().taskId(), "fresh-run",
                        io.tapstate.core.validation.ValidationMode.FULL, "spec", 1, "rules");
                var command = new ValidationReportAdmission.Start(old.admission().task(), old.admission().configurationRevision(), 2, UUID.randomUUID().toString(), identity);
                var admissions = f.configuration.validationAdmissions(next);
                assertThat(admissions.reserve(command)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
                assertThat(admissions.open(command)).isEqualTo(ValidationReportAdmission.Birth.CREATED);
                assertThat(admissions.open(old.admission())).isEqualTo(ValidationReportAdmission.Birth.STALE);
                assertThat(cache.validationControl(next).join(new ValidationControlStore.Run(identity, 1, command))).isEqualTo(ValidationControlStore.Join.JOINED);
                assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).find(new Document("_id", MongoValidationAdmissionStore.reportId(old.identity()))).first())
                        .containsEntry("closed", true);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"closure-missing", "closure-type", "mode-type", "identity-missing", "generation", "counter", "phase"})
    void recoveryCannotIgnoreMalformedClosedPermissionHeadersOutsideItsOpenPermissionBatch(String corruption) {
        try (var f = new Fixture(1)) {
            f.configuration.bindings().complete(new StorageSetupScope("cluster", "installation", "setup", 1));
            f.configuration.firstAdmin().create(f.configuration.firstAdmin().load().orElseThrow().scope(), new User("admin", "fixture-hash", "admin"));
            var started = f.startValidation(1, true); var permission = f.configuration.validationPreparations().issue("flow0", f.scope);
            var bad = f.reserveRun(f.configuration, permission, started.owner(), "bad", "cancelled-before-birth");
            f.configuration.validationAdmissions(permission).close(bad.admission());
            var tasks = SystemCollections.VALIDATION_TASKS.on(f.configDb); var originalId = new Document("_id", MongoValidationAdmissionStore.taskId(bad.admission().task()));
            var row = tasks.find(originalId).first(); row.put("closed", true); var mode = row.get("modes", Document.class).get("full", Document.class);
            switch (corruption) {
                case "closure-missing" -> row.remove("closed");
                case "closure-type" -> row.put("closed", "true");
                case "mode-type" -> mode.put("nextStartSequence", 2.0);
                case "identity-missing" -> mode.get("permission", Document.class).get("identity", Document.class).remove("run");
                case "generation" -> row.put("taskGeneration", "invalid");
                case "counter" -> mode.put("nextStartSequence", 1L);
                default -> mode.get("permission", Document.class).put("phase", "UNKNOWN");
            }
            tasks.replaceOne(originalId, row); f.cacheDb.drop();
            try (var cache = MongoCacheDomain.connect(f.endpoint, Duration.ofSeconds(5), "validation-recovery-bad-header")) {
                var auth = f.configuration.prepareAuthenticationRecovery(cache, () -> {}); var commands = f.configuration.recoveryCommands();
                f.configuration.cacheRecoveries().stageCluster(commands.confirm(commands.plan(auth.authScope(), f.recoveryManifest(auth.authScope()), null, null)));
                var running = commands.current(auth.authScope()).orElseThrow();
                var before = tasks.find().sort(new Document("_id.taskId", 1)).into(new ArrayList<>());
                assertThatThrownBy(() -> f.configuration.prepareStoppedRecovery(cache, running, () -> {})).isInstanceOf(TapstateException.class);
                assertThat(tasks.find().sort(new Document("_id.taskId", 1)).into(new ArrayList<>())).isEqualTo(before);
                assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).find().first()).containsEntry("closed", false);
                assertThat(commands.current(auth.authScope()).orElseThrow().phase()).isEqualTo(StorageRecoveryCommands.Phase.RUNNING);
                assertThat(f.cacheDb.listCollectionNames()).doesNotContain("validation_runs");
            }
        }
    }

    @Test void closedPermissionVerificationHasAnExplicitHeaderCountBound() {
        try (var f = new Fixture(1)) {
            f.upgrade(); var rows = new ArrayList<Document>();
            for (int n = 0; n < MongoValidationAdmissionStore.MAX_TASKS_PER_PIPELINE; n++) rows.add(emptyTaskHeader("task-" + n));
            SystemCollections.VALIDATION_TASKS.on(f.configDb).insertMany(rows);
            try (var session = f.configClient.startSession()) {
                assertThatCode(() -> session.withTransaction(() -> {
                    MongoValidationAdmissionStore.requireClosedPipelinePermissions(session, f.configDb, "cluster", "flow0"); return null;
                })).doesNotThrowAnyException();
                SystemCollections.VALIDATION_TASKS.on(f.configDb).insertOne(emptyTaskHeader("one-too-many"));
                assertThatThrownBy(() -> session.withTransaction(() -> {
                    MongoValidationAdmissionStore.requireClosedPipelinePermissions(session, f.configDb, "cluster", "flow0"); return null;
                })).isInstanceOf(TapstateException.class).hasMessageContaining("validation.taskControlHeaders");
            }
        }
    }

    private static Document emptyTaskHeader(String task) {
        return new Document("_id", new Document("clusterId", "cluster").append("pipelineId", "flow0").append("taskId", task))
                .append("formatVersion", 2).append("taskGeneration", UUID.randomUUID().toString()).append("revision", 1L).append("closed", false)
                .append("modes", new Document("full", new Document("nextStartSequence", 1L)
                        .append("scheduledAdmission",new Document("scopeRevision",1L).append("lastDue",null).append("lastCommand",null).append("lastSequence",null)))
                        .append("incremental", new Document("nextStartSequence", 1L)));
    }

    private static boolean attemptRecovery(MongoConfigurationDomain configuration, MongoCacheDomain cache, StorageRecoveryCommands.Plan running) {
        try { configuration.prepareStoppedRecovery(cache, running, () -> {}); return true; }
        catch (TapstateException inProgress) {
            assertThat(inProgress.code()).isIn(IoError.CACHE_BUSINESS_FENCED, IoError.WORKLOAD_CLAIM_FENCED, StoreError.INITIALIZATION_REFUSED);
            return false;
        }
    }

    @Test void publicNativeValidationAccessKeepsSeparateOriginalStoresAndNoProductionPreparation() {
        try (var f = new Fixture(1)) {
            f.upgrade(); var before = f.productionFacts(); var node = f.node("node");
            var access = f.configuration.prepareValidationAccess("flow0", f.scope, f.cache, WorkloadClaimFence.from(node), () -> {});
            var replay = f.configuration.prepareValidationAccess("flow0", f.scope, f.cache, WorkloadClaimFence.from(node), () -> {});
            assertThat(replay.generation()).isEqualTo(access.generation()); assertThat(replay.preparationId()).isEqualTo(access.preparationId());
            assertThat(access.scope()).isEqualTo(f.scope); assertThat(access.pipelineId()).isEqualTo("flow0");
            var claims = access.claims(); var held = claims.acquire(ValidationClaims.key("cluster", "flow0"), node.owner(), 1, TTL).claim();
            var executing = claims.advanceExecution(held, 1, Set.of(node.owner().nodeId())).orElseThrow();
            var run = f.reserveRun(f.configuration, f.configuration.validationPreparations().issue("flow0", f.scope), executing, "task", "run");
            var controls = access.control(); assertThat(controls.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
            assertThat(access.admissions().open(run.admission())).isEqualTo(ValidationReportAdmission.Birth.CREATED);
            assertThat(controls.transition(new ValidationControlStore.Transition(run, io.tapstate.core.validation.ValidationRunState.STARTING,
                    io.tapstate.core.validation.ValidationRunState.RUNNING))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(access.results().seal(run.report())).isEqualTo(ValidationResultStore.Seal.SEALED);
            assertThat(controls.transition(new ValidationControlStore.Transition(run, io.tapstate.core.validation.ValidationRunState.RUNNING,
                    io.tapstate.core.validation.ValidationRunState.COMPLETED))).isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(controls.retire(new ValidationControlStore.Retirement(run, run.report(), io.tapstate.core.validation.ValidationRunState.COMPLETED)))
                    .isEqualTo(ValidationControlStore.Mutation.APPLIED);
            assertThat(f.productionFacts()).isEqualTo(before);
            assertThat(SystemCollections.CACHE_PIPELINE_STATE.on(f.cacheDb).countDocuments()).isZero();
            assertThat(SystemCollections.CACHE_SOURCE_SCHEMAS.on(f.cacheDb).countDocuments()).isZero();
        }
    }

    @Test void validationStartupReusesOnlyItsCurrentSchemaProof() {
        try (var f = new Fixture(1)) {
            f.upgrade();
            var commands = new ArrayList<String>();
            MongoCommandObservation.CURRENT.set(commands::add);
            try {
                MongoConfigurationDomain.duringValidationStartup(() -> {
                    f.configuration.validationTasks(() -> {});
                    assertThat(commands).containsExactly("find", "find");
                    commands.clear();
                    f.configuration.validationTasks(() -> {});
                    assertThat(commands).containsExactly("find", "find");

                    SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).updateOne(new Document("_id", "config"),
                            new Document("$set", new Document("validation.operationId", UUID.randomUUID().toString())));
                    commands.clear();
                    assertThatThrownBy(() -> f.configuration.validationTasks(() -> {})).isInstanceOf(TapstateException.class);
                    assertThat(commands).containsExactly("find");
                    return null;
                });
            } finally {
                MongoCommandObservation.CURRENT.remove();
            }
            SystemCollections.VALIDATION_TASKS.on(f.configDb).dropIndex("validation_tasks_pipeline_task");
            assertThat(MongoConfigurationDomain.duringValidationStartup(() -> f.configuration.validationTasks(() -> {})))
                    .isNotNull();
        }
    }

    @Test void validationRoutingReadsAnUnpreparedPipelineWithoutPreparingIt() {
        try (var f = new Fixture(1)) {
            f.upgrade();
            var node = WorkloadClaimFence.from(f.node("node"));
            var mappings = SystemCollections.OPERATOR_GENERATIONS.on(f.configDb);
            var key = new Document("_id", "flow0");
            var before = mappings.find(key).first();
            var commands = new ArrayList<String>();
            MongoCommandObservation.CURRENT.set(commands::add);
            try {
                assertThat(f.configuration.routeValidationClaim("flow0", f.scope, f.cache, node, () -> {})).isEmpty();
            } finally {
                MongoCommandObservation.CURRENT.remove();
            }
            assertThat(commands).containsExactly("aggregate", "aggregate");
            assertThat(mappings.find(key).first()).isEqualTo(before);
            assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).countDocuments()).isZero();
        }
    }

    @Test void validationOwnerObservationUsesThreeCommandsAcrossIndependentDatabases() {
        try (var f = new Fixture(1)) {
            f.upgrade();
            var node = f.node("node");
            var access = f.configuration.prepareValidationAccess("flow0", f.scope, f.cache, WorkloadClaimFence.from(node), () -> {});
            var key = ValidationClaims.key("cluster", "flow0");
            var claims = access.claims();
            var held = claims.acquire(key, node.owner(), 1, TTL).claim();
            var running = claims.advanceExecution(held, 1, Set.of(node.owner().nodeId())).orElseThrow();

            var commands = new ArrayList<String>();
            MongoCommandObservation.CURRENT.set(commands::add);
            try {
                var observed = f.configuration.observeValidationClaim("flow0", f.scope, f.cache, () -> {}).orElseThrow();
                assertThat(observed.claim()).isEqualTo(running);
                assertThat(observed.leased()).isTrue();
            } finally {
                MongoCommandObservation.CURRENT.remove();
            }
            assertThat(commands).containsExactly("aggregate", "aggregate", "aggregate");

            commands.clear();
            MongoCommandObservation.CURRENT.set(commands::add);
            try {
                assertThat(f.configuration.routeValidationClaim("flow0", f.scope, f.cache,
                        WorkloadClaimFence.from(node), () -> {})).hasValueSatisfying(value -> {
                    assertThat(value.claim()).isEqualTo(running);
                    assertThat(value.leased()).isTrue();
                });
            } finally {
                MongoCommandObservation.CURRENT.remove();
            }
            assertThat(commands).containsExactly("aggregate", "aggregate", "aggregate");

            var mappings = SystemCollections.OPERATOR_GENERATIONS.on(f.configDb);
            var mappingId = new Document("_id", "flow0");
            var calls = new java.util.concurrent.atomic.AtomicInteger();
            assertThat(f.configuration.observeValidationClaim("flow0", f.scope, f.cache, () -> {
                if (calls.incrementAndGet() == 2)
                    mappings.updateOne(mappingId,
                            new Document("$set", new Document("validationPreparation.generation", UUID.randomUUID().toString())));
            })).isEmpty();
            assertThatThrownBy(() -> f.configuration.observeValidationClaim("flow0", f.scope, f.cache, () -> {}))
                    .isInstanceOf(TapstateException.class);
            mappings.updateOne(mappingId,
                    new Document("$set", new Document("validationPreparation.generation", access.generation().toString())));

            var recovery = SystemCollections.STORAGE_RECOVERY.on(f.configDb);
            var recoveryId = new Document("_id", "cluster");
            calls.set(0);
            assertThat(f.configuration.observeValidationClaim("flow0", f.scope, f.cache, () -> {
                if (calls.incrementAndGet() == 2)
                    recovery.updateOne(recoveryId,
                            new Document("$set", new Document("cacheIncarnation", UUID.randomUUID().toString())));
            })).isEmpty();
            recovery.updateOne(recoveryId, new Document("$set", new Document("cacheIncarnation", f.scope.cacheIncarnation())));

            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cacheDb).updateOne(new Document("_id", MongoWorkloadClaimStore.id(key)),
                    new Document("$set", new Document("leaseUntil", new java.util.Date(0))));
            var expired = f.configuration.observeValidationClaim("flow0", f.scope, f.cache, () -> {}).orElseThrow();
            assertThat(expired.leased()).isFalse();
        }
    }

    @Test void publicNativeValidationAccessRejectsAnotherCacheBeforeIssuingItsFirstPreparation() {
        try (var f = new Fixture(1); var wrong = new Fixture(0)) {
            f.upgrade(); var node = f.node("node"); var before = f.configuration.validationPreparations().read("flow0");
            assertThatThrownBy(() -> f.configuration.prepareValidationAccess("flow0", f.scope, wrong.cache, WorkloadClaimFence.from(node), () -> {}))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.configuration.validationPreparations().read("flow0")).isEqualTo(before);
            assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).countDocuments()).isZero();
        }
    }

    @Test void publicNativeValidationAccessRetainsTheOriginalLifecycleAndDoesNotFollowAReplacement() {
        try (var f = new Fixture(1)) {
            f.upgrade(); var node = f.node("node"); var active = new java.util.concurrent.atomic.AtomicBoolean(true);
            Runnable local = () -> { if (!active.get()) throw new IllegalStateException("local validation context closed"); };
            var access = f.configuration.prepareValidationAccess("flow0", f.scope, f.cache, WorkloadClaimFence.from(node), local);
            var claims = access.claims(); active.set(false);
            assertThatThrownBy(access::requireCurrent).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> claims.acquire(ValidationClaims.key("cluster", "flow0"), node.owner(), 1, TTL)).isInstanceOf(IllegalStateException.class);
            active.set(true); var definition = f.configuration.artifacts().get("flow0").orElseThrow(); var deletion = f.beginRetirement();
            assertThat(f.configuration.retireValidation(deletion, f.cache, WorkloadClaimFence.from(node), () -> {})).isTrue();
            f.completeRetirement(deletion, node); f.configuration.artifacts().create(definition);
            var current = f.configuration.prepareValidationAccess("flow0", f.scope, f.cache, WorkloadClaimFence.from(node), () -> {});
            assertThat(current.generation()).isNotEqualTo(access.generation());
            assertThatThrownBy(access::requireCurrent).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> claims.acquire(ValidationClaims.key("cluster", "flow0"), node.owner(), 1, TTL)).isInstanceOf(TapstateException.class);
        }
    }

    @Test void retainedPublicStoresRejectLocalClosureAndForeignPipelineCommandsWithoutWrites() {
        try (var f = new Fixture(1)) {
            f.upgrade(); var node = f.node("node"); var live = new java.util.concurrent.atomic.AtomicBoolean(true);
            var access = f.configuration.prepareValidationAccess("flow0", f.scope, f.cache, WorkloadClaimFence.from(node),
                    () -> { if (!live.get()) throw new IllegalStateException("local validation context closed"); });
            var claims = access.claims(); var control = access.control(); var admissions = access.admissions(); var results = access.results();
            var acquired = claims.acquire(ValidationClaims.key("cluster", "flow0"), node.owner(), 1, TTL).claim();
            var executing = claims.advanceExecution(acquired, 1, Set.of(node.owner().nodeId())).orElseThrow();
            var run = f.reserveRun(f.configuration, f.configuration.validationPreparations().issue("flow0", f.scope), executing, "task", "run");
            var foreignOwner = new io.tapstate.core.validation.ValidationOwner("cluster", "foreign", node.owner().nodeId(), node.owner().bootId(),
                    executing.claimGeneration(), executing.executionGeneration(), executing.topologyRevision());
            var foreignIdentity = new io.tapstate.core.validation.ValidationRunIdentity(foreignOwner, "task", "foreign", io.tapstate.core.validation.ValidationMode.FULL, "spec", 1, "rules");
            var foreignStart = new ValidationReportAdmission.Start(new ValidationReportAdmission.Task("cluster", "foreign", "task", UUID.randomUUID()),
                    1, 1, UUID.randomUUID().toString(), foreignIdentity);
            var before = SystemCollections.VALIDATION_RUNS.on(f.cacheDb).find().into(new ArrayList<>());
            assertThatThrownBy(() -> admissions.reserve(foreignStart)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> admissions.open(foreignStart)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> admissions.close(foreignStart)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> control.join(new ValidationControlStore.Run(foreignIdentity, 1, foreignStart))).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> results.seal(foreignStart.report())).isInstanceOf(TapstateException.class);
            live.set(false);
            assertThatThrownBy(() -> claims.renew(executing, TTL)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> control.join(run)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> admissions.open(run.admission())).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> results.seal(run.report())).isInstanceOf(IllegalStateException.class);
            assertThat(SystemCollections.VALIDATION_RUNS.on(f.cacheDb).find().into(new ArrayList<>())).isEqualTo(before);
            assertThat(SystemCollections.VALIDATION_REPORTS.on(f.configDb).countDocuments()).isZero();
        }
    }


    @Test void successHandoffPreparationResumesOnlyTheOriginalOperation() {
        try (var f = new Fixture(0)) {
            f.configuration.prepareInitialValidationSchema(f.configuration.bindings().cachePreparation().orElseThrow(),
                    f.cache, () -> {});
            var table = SystemCollections.VALIDATION_SUCCESS_HANDOFFS;
            var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb);
            var before = f.configSchema();
            var version = f.configuration.configurationRevision();
            assertThat(MongoConfigurationDomain.inspectValidationSuccessHandoff(f.settings, "cluster"))
                    .isEqualTo(new MongoConfigurationDomain.ValidationSuccessHandoffStatus(null, false));
            assertThat(f.configDb.listCollectionNames()).doesNotContain(table.collectionName());
            assertThat(f.configSchema()).isEqualTo(before);

            var operation = UUID.randomUUID();
            var marker = new Document("formatVersion", 1).append("operationId", operation.toString()).append("phase", "PREPARING");
            schemas.updateOne(new Document("_id", "config"), new Document("$set", new Document("validation.successHandoff", marker)));
            assertThat(MongoConfigurationDomain.inspectValidationSuccessHandoff(f.settings, "cluster"))
                    .isEqualTo(new MongoConfigurationDomain.ValidationSuccessHandoffStatus(operation, false));
            assertThatThrownBy(() -> MongoConfigurationDomain.open(f.settings, "cluster")).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> MongoConfigurationDomain.prepareValidationSuccessHandoff(f.settings, "cluster", UUID.randomUUID()))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.configDb.listCollectionNames()).doesNotContain(table.collectionName());

            var ready = MongoConfigurationDomain.prepareValidationSuccessHandoff(f.settings, "cluster", operation);
            assertThat(ready).isEqualTo(new MongoConfigurationDomain.ValidationSuccessHandoffStatus(operation, true));
            var after = f.configSchema();
            assertThat(MongoConfigurationDomain.prepareValidationSuccessHandoff(f.settings, "cluster", operation)).isEqualTo(ready);
            assertThat(f.configSchema()).isEqualTo(after);
            assertThat(f.configuration.configurationRevision()).isEqualTo(version);
            assertThat(table.on(f.configDb).countDocuments()).isOne();
            var original = new Document(after.get("validation", Document.class));
            original.remove("successHandoff");
            assertThat(original).isEqualTo(before.get("validation"));
            try (var open = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(open.inspectStructure(new MongoReadBudget(Duration.ofSeconds(5))))
                        .noneMatch(difference -> table.collectionName().equals(difference.collection()));
                table.on(f.configDb).dropIndex(MongoValidationSuccessHandoffStore.SCAN_INDEX);
                assertThat(open.inspectStructure(new MongoReadBudget(Duration.ofSeconds(5))))
                        .anyMatch(difference -> MongoValidationSuccessHandoffStore.SCAN_INDEX.equals(difference.index()));
            }
            assertThatThrownBy(() -> MongoConfigurationDomain.inspectValidationSuccessHandoff(f.settings, "cluster"))
                    .isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> MongoConfigurationDomain.prepareValidationSuccessHandoff(f.settings, "cluster", operation))
                    .isInstanceOf(TapstateException.class);
            assertThat(table.on(f.configDb).listIndexes()).noneMatch(index -> MongoValidationSuccessHandoffStore.SCAN_INDEX.equals(index.getString("name")));
        }
    }

    @Test void successHandoffRefusesAnUnownedNamespaceAndUnknownCapability() {
        try (var f = new Fixture(0)) {
            f.configuration.prepareInitialValidationSchema(f.configuration.bindings().cachePreparation().orElseThrow(),
                    f.cache, () -> {});
            var before = f.configSchema();
            var table = SystemCollections.VALIDATION_SUCCESS_HANDOFFS;
            f.configDb.createCollection(table.collectionName());
            assertThatThrownBy(() -> MongoConfigurationDomain.prepareValidationSuccessHandoff(f.settings, "cluster", UUID.randomUUID()))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.configSchema()).isEqualTo(before);
            assertThat(table.on(f.configDb).countDocuments()).isZero();
            table.on(f.configDb).drop();
            var unknown = new Document("formatVersion", 2).append("operationId", UUID.randomUUID().toString()).append("phase", "READY");
            SystemCollections.SCHEMA_MIGRATIONS.on(f.configDb).updateOne(new Document("_id", "config"),
                    new Document("$set", new Document("validation.successHandoff", unknown)));
            assertThatThrownBy(() -> MongoConfigurationDomain.open(f.settings, "cluster")).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> MongoConfigurationDomain.inspectValidationSuccessHandoff(f.settings, "cluster"))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.configDb.listCollectionNames()).doesNotContain(table.collectionName());
        }
    }

    @Test void successHandoffSerializesTheLastReservationAndKeepsReplayFree() throws Exception {
        try (var f = new Fixture(0)) {
            f.configuration.prepareInitialValidationSchema(f.configuration.bindings().cachePreparation().orElseThrow(),
                    f.cache, () -> {});
            MongoConfigurationDomain.prepareValidationSuccessHandoff(f.settings, "cluster", UUID.randomUUID());
            var table = SystemCollections.VALIDATION_SUCCESS_HANDOFFS.on(f.configDb);
            var quota = new Document("_id", "quota");
            var store = new MongoValidationSuccessHandoffStore(f.configDb, "cluster");
            var start = MongoValidationSuccessHandoffStoreTest.start("cluster", "already-held");
            assertThat(MongoValidationSchemaIT.<Boolean>handoffTransaction(f, session -> store.reserveIfPrepared(session, start, f.scope))).isTrue();
            table.updateOne(quota, new Document("$set", new Document("reservations", MongoValidationSuccessHandoffStore.RESERVATION_SLOTS - 1)));
            int contenders = MongoValidationControlStore.MAX_ACTIVE_RUNS;
            var waiting = new CountDownLatch(contenders);
            var release = new CountDownLatch(1);
            var attempted = new ArrayList<ValidationReportAdmission.Start>();
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                var futures = new ArrayList<java.util.concurrent.Future<Boolean>>();
                for (int i = 0; i < contenders; i++) {
                    var candidate = MongoValidationSuccessHandoffStoreTest.start("cluster", "candidate-" + i);
                    attempted.add(candidate);
                    futures.add(executor.submit(() -> {
                        waiting.countDown();
                        assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                        try {
                            return handoffTransaction(f, session -> store.reserveIfPrepared(session, candidate, f.scope));
                        } catch (TapstateException refused) {
                            assertThat(refused.code()).isEqualTo(io.tapstate.core.validation.ValidationError.VALUE_LIMIT_EXCEEDED);
                            assertThat(refused.args()).containsEntry("limit", "validation.successHandoffReservations");
                            return false;
                        }
                    }));
                }
                assertThat(waiting.await(5, TimeUnit.SECONDS)).isTrue();
                release.countDown();
                var winners = new ArrayList<ValidationReportAdmission.Start>();
                for (int i = 0; i < contenders; i++) if (futures.get(i).get(20, TimeUnit.SECONDS)) winners.add(attempted.get(i));
                assertThat(winners).hasSize(1);
                assertThat(MongoValidationSchemaIT.<Boolean>handoffTransaction(f, session -> store.reserveIfPrepared(session, winners.getFirst(), f.scope))).isFalse();
            }
            assertThat(MongoValidationSchemaIT.<Boolean>handoffTransaction(f, session -> store.reserveIfPrepared(session, start, f.scope))).isFalse();
            assertThat(table.find(quota).first().getInteger("reservations")).isEqualTo(MongoValidationSuccessHandoffStore.RESERVATION_SLOTS);
            var page = handoffTransaction(f, session -> store.pending(session, null, 1));
            assertThat(page).hasSize(1);
            var next = handoffTransaction(f, session -> store.pending(session, page.getFirst().key(), 1));
            assertThat(next).hasSize(1).doesNotContainAnyElementsOf(page);
            var foreign = MongoValidationSuccessHandoffStoreTest.start("other-cluster", "already-held");
            assertThatThrownBy(() -> handoffTransaction(f, session -> store.reserveIfPrepared(session, foreign, f.scope))).isInstanceOf(TapstateException.class);
            assertThat(table.countDocuments()).isEqualTo(3);
        }
    }

    @Test void successHandoffBatchAccountingRollsBackAndReplaysWithoutCharging() {
        try (var f = new Fixture(0)) {
            f.configuration.prepareInitialValidationSchema(f.configuration.bindings().cachePreparation().orElseThrow(),
                    f.cache, () -> {});
            MongoConfigurationDomain.prepareValidationSuccessHandoff(f.settings, "cluster", UUID.randomUUID());
            var table = SystemCollections.VALIDATION_SUCCESS_HANDOFFS.on(f.configDb);
            var quotaId = new Document("_id", "quota");
            var store = new MongoValidationSuccessHandoffStore(f.configDb, "cluster");
            var original = MongoValidationSuccessHandoffStoreTest.start("cluster", "run");
            assertThat(MongoValidationSchemaIT.<Boolean>handoffTransaction(f, session -> store.reserveIfPrepared(session, original, f.scope))).isTrue();
            handoffTransaction(f, session -> store.settle(session, original, f.scope,
                    new MongoValidationControlStore.HandoffEvidence(io.tapstate.core.validation.ValidationRunState.COMPLETED,
                            java.time.Instant.parse("2026-12-05T05:00:00Z"), false, true)));
            var targets = java.util.stream.IntStream.range(0, 101).mapToObj(i -> new Document("target", "receiver-" + i)).toList();
            var first = targets.subList(0, 100);
            var last = targets.subList(100, 101);
            int bytes = MongoValidationTaskCodec.bsonBytes(MongoValidationSuccessHandoffStore.batch(original, 0, first))
                    + MongoValidationTaskCodec.bsonBytes(MongoValidationSuccessHandoffStore.batch(original, 1, last));
            assertThatThrownBy(() -> handoffTransaction(f, session -> {
                store.putBatch(session, original, 0, first);
                throw new IllegalStateException("controlled transaction abort");
            })).isInstanceOf(IllegalStateException.class);
            assertThat(table.find(quotaId).first()).containsEntry("batches", 0).containsEntry("batchBytes", 0L);
            assertThat(MongoValidationSchemaIT.<Boolean>handoffTransaction(f, session -> store.putBatch(session, original, 0, first))).isTrue();
            assertThat(MongoValidationSchemaIT.<Boolean>handoffTransaction(f, session -> store.putBatch(session, original, 0, first))).isFalse();
            assertThat(MongoValidationSchemaIT.<Boolean>handoffTransaction(f, session -> store.putBatch(session, original, 1, last))).isTrue();
            assertThat(table.find(quotaId).first()).containsEntry("batches", 2).containsEntry("batchBytes", (long) bytes);
            assertThat(table.countDocuments()).isEqualTo(4);

            table.updateOne(quotaId, new Document("$set", new Document("batchBytes", MongoValidationSuccessHandoffStore.BATCH_BUDGET)));
            assertThatThrownBy(() -> handoffTransaction(f, session -> store.putBatch(session, original, 2, last)))
                    .isInstanceOfSatisfying(TapstateException.class, refused ->
                            assertThat(refused.args()).containsEntry("limit", "validation.successHandoffBatches"));
            assertThat(table.countDocuments()).isEqualTo(4);
        }
    }


    @Test void successHandoffRequiresDrainedPermissionsAndRuns() {
        try (var f = new Fixture(0)) {
            f.configuration.prepareInitialValidationSchema(f.configuration.bindings().cachePreparation().orElseThrow(),
                    f.cache, () -> {});
            var operation = UUID.randomUUID();
            var schema = f.configSchema();
            var start = MongoValidationSuccessHandoffStoreTest.start("cluster", "pending-start");
            var tasks = SystemCollections.VALIDATION_TASKS.on(f.configDb);
            var pending = new Document("phase", "OPEN").append("identity", MongoValidationAdmissionStore.identity(start));
            var taskId = MongoValidationAdmissionStore.taskId(start.task());
            tasks.insertOne(new Document("_id", taskId).append("modes", new Document("full", new Document("permission", pending))));
            assertThatThrownBy(() -> MongoConfigurationDomain.prepareValidationSuccessHandoff(f.settings, "cluster", operation))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.configSchema()).isEqualTo(schema);
            tasks.deleteOne(new Document("_id", taskId));

            var runs = SystemCollections.VALIDATION_RUNS.on(f.cacheDb);
            var runId = MongoValidationControlStore.runId(new ValidationControlStore.Run(start.run(), 1, start));
            runs.insertOne(new Document("_id", runId).append("retired", false));
            assertThatThrownBy(() -> MongoConfigurationDomain.prepareValidationSuccessHandoff(f.settings, "cluster", operation))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.configSchema()).isEqualTo(schema);
            assertThat(f.configDb.listCollectionNames()).doesNotContain(SystemCollections.VALIDATION_SUCCESS_HANDOFFS.collectionName());
            runs.updateOne(new Document("_id", runId), new Document("$set", new Document("retired", true)));
            assertThat(MongoConfigurationDomain.prepareValidationSuccessHandoff(f.settings, "cluster", operation).ready()).isTrue();
            assertThat(runs.find(new Document("_id", runId)).first()).containsEntry("retired", true);
        }
    }

    @Test void successHandoffUpgradeResumesAndPreservesOwnedRulesAndSubscriptions() {
        for (var mode : StorageBinding.Mode.values()) {
            try (var f = new Fixture(0, mode)) {
                var binding = f.configuration.bindings().load().orElseThrow();
                var original = f.configuration.bindings().cachePreparation().orElseThrow();
                f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {});
                f.configuration.bindings().complete(binding.setup());
                var deployment = mode == StorageBinding.Mode.OP ? Deployment.ON_PREM : Deployment.CLOUD_MANAGED;
                var scope = new AlarmKey.Scope(mode == StorageBinding.Mode.OP ? "installation" : "org-from-original-rule", "cluster");
                var at = Instant.parse("2026-12-05T08:00:00Z");
                var initial = MongoAlertConfigurationStore.initialRules(scope, deployment, at).stream()
                        .filter(rule -> !rule.typeId().equals("cluster.engine-unavailable")).toList();
                var catalog = BuiltinAlarmTypes.catalog();
                var configuration = new MongoAlertConfigurationStore(f.configDb, scope, catalog, () -> {});
                var rules = SystemCollections.ALERT_RULES.on(f.configDb);
                var subscriptions = SystemCollections.ALERT_SUBSCRIPTIONS.on(f.configDb);

                handoffTransaction(f, session -> {
                    MongoAlertConfigurationStore.initializeRules(session, f.configDb, initial);
                    for (var template : initial) {
                        AlertConfiguration.Rule change = switch (template.typeId()) {
                            case "pipeline.failed" -> changedRule(template, "Renamed manually", template.enabled(), false, at);
                            case "source.connection-failed" -> changedRule(template, template.name(), false, false, at);
                            case "validation.failed" -> changedRule(template, template.name(), template.enabled(), true, at);
                            default -> null;
                        };
                        if (change != null) assertThat(configuration.stage(session, template, change))
                                .isEqualTo(MongoAlertConfigurationStore.Stage.STAGED);
                    }
                    var resource = new AlertConfiguration.Resources(Set.of("validation-task"), true, Set.of());
                    var receiver = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RECEIVER, scope, "old-receiver");
                    var routeId = AlertConfiguration.Identity.create(AlertConfiguration.Kind.SUBSCRIPTION, scope, "old-route");
                    var route = new AlertConfiguration.Subscription(AlertConfiguration.Header.create(routeId, deployment, at, "administrator"),
                            "Existing route", new AlertConfiguration.Match(resource, Set.of("validation.failed"), Set.of()), false,
                            List.of(new AlertConfiguration.RouteChannel("email", List.of(receiver), MessageSettings.empty())), Set.of(),
                            new AlertGroupingClock.Policy(Duration.ZERO, Duration.ofSeconds(30), Duration.ofSeconds(120)), List.of());
                    assertThat(configuration.stage(session, null, route)).isEqualTo(MongoAlertConfigurationStore.Stage.STAGED);
                    return null;
                });
                var originalRules = rules.find().into(new ArrayList<>());
                var originalSubscriptions = subscriptions.find().into(new ArrayList<>());
                var originalSchema = f.configSchema();
                var revision = f.configuration.configurationRevision();
                var operation = UUID.randomUUID();
                assertThat(MongoConfigurationDomain.inspectValidationSuccessHandoff(f.settings, "cluster").ready()).isFalse();
                try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                    assertThat(reopened.configurationRevision()).isEqualTo(revision);
                }
                assertThatThrownBy(() -> MongoConfigurationDomain.prepareValidationAlerts(f.settings, "cluster", "foreign", mode, operation))
                        .isInstanceOf(TapstateException.class);
                assertThat(f.configSchema()).isEqualTo(originalSchema);
                assertThat(rules.find()).containsExactlyInAnyOrderElementsOf(originalRules);

                // Commit only the real prepare phase to model process loss before the final CONFIG transaction.
                try (var connection = MongoConnection.forConfiguration(f.settings)) {
                    connection.verifyConnectivity();
                    var bindings = MongoConfigurationDomain.maintenanceBindings(connection, "cluster");
                    new MongoValidationSuccessHandoffPreparation(connection, "cluster", new MongoReadBudget(Duration.ofSeconds(10)))
                            .begin(bindings, original, operation, binding);
                }
                var interrupted = f.configSchema();
                assertThat(MongoConfigurationDomain.inspectValidationSuccessHandoff(f.settings, "cluster"))
                        .isEqualTo(new MongoConfigurationDomain.ValidationSuccessHandoffStatus(operation, false));
                assertThatThrownBy(() -> MongoConfigurationDomain.open(f.settings, "cluster")).isInstanceOf(TapstateException.class);
                assertThatThrownBy(() -> MongoConfigurationDomain.prepareValidationAlerts(f.settings, "cluster", "installation", mode, UUID.randomUUID()))
                        .isInstanceOf(TapstateException.class);
                assertThat(f.configSchema()).isEqualTo(interrupted);
                assertThat(rules.find()).containsExactlyInAnyOrderElementsOf(originalRules);
                assertThat(subscriptions.find()).containsExactlyInAnyOrderElementsOf(originalSubscriptions);

                var ready = MongoConfigurationDomain.prepareValidationAlerts(f.settings, "cluster", "installation", mode, operation);
                assertThat(ready).isEqualTo(new MongoConfigurationDomain.ValidationSuccessHandoffStatus(operation, true));
                var added = rules.find(new Document("_id", MongoAlertConfigurationCodec.key(scope, "builtin-cluster.engine-unavailable"))).first();
                assertThat(added).isNotNull();
                var afterRules = new ArrayList<>(originalRules);
                afterRules.add(added);
                assertThat(rules.find()).containsExactlyInAnyOrderElementsOf(afterRules);
                assertThat(subscriptions.find()).containsExactlyInAnyOrderElementsOf(originalSubscriptions);
                assertThat(f.configuration.configurationRevision()).isEqualTo(revision + 1);
                assertThat(SystemCollections.VALIDATION_SUCCESS_HANDOFFS.on(f.configDb).countDocuments()).isOne();
                var after = f.configSchema();
                assertThat(MongoConfigurationDomain.prepareValidationAlerts(f.settings, "cluster", "installation", mode, operation)).isEqualTo(ready);
                assertThat(f.configSchema()).isEqualTo(after);
                assertThat(rules.find()).containsExactlyInAnyOrderElementsOf(afterRules);
                assertThat(f.configuration.configurationRevision()).isEqualTo(revision + 1);
            }
        }
    }

    @Test void successHandoffUpgradeRefusesForeignDefaultNameAndIdWithoutWrites() {
        try (var f = new Fixture(0)) {
            var original = f.configuration.bindings().cachePreparation().orElseThrow();
            f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {});
            f.configuration.bindings().complete(f.configuration.bindings().load().orElseThrow().setup());
            var scope = new AlarmKey.Scope("installation", "cluster");
            var at = Instant.parse("2026-12-05T08:00:00Z");
            var template = MongoAlertConfigurationStore.initialRules(scope, Deployment.ON_PREM, at).stream()
                    .filter(rule -> rule.typeId().equals("validation.failed")).findFirst().orElseThrow();
            var rules = SystemCollections.ALERT_RULES.on(f.configDb);
            for (String id : List.of("custom-validation-rule", "builtin-validation.failed")) {
                var identity = AlertConfiguration.Identity.create(AlertConfiguration.Kind.RULE, scope, id);
                var header = AlertConfiguration.Header.create(identity, Deployment.ON_PREM, at, "administrator");
                var foreign = new AlertConfiguration.Rule(header, template.name(), template.typeId(), template.typeVersion(),
                        template.resources(), template.parameters(), null, true, null);
                var row = MongoAlertConfigurationCodec.write(foreign, 0);
                rules.insertOne(row);
                var before = f.configSchema();
                var revision = f.configuration.configurationRevision();
                assertThatThrownBy(() -> MongoConfigurationDomain.prepareValidationAlerts(f.settings, "cluster", "installation",
                        StorageBinding.Mode.OP, UUID.randomUUID())).isInstanceOfSatisfying(TapstateException.class,
                        refusal -> assertThat(refusal.args()).containsEntry("field", "alert-rule-ownership"));
                assertThat(f.configSchema()).isEqualTo(before);
                assertThat(f.configuration.configurationRevision()).isEqualTo(revision);
                assertThat(rules.find()).containsExactly(row);
                assertThat(f.configDb.listCollectionNames()).doesNotContain(SystemCollections.VALIDATION_SUCCESS_HANDOFFS.collectionName());
                rules.deleteOne(new Document("_id", row.get("_id")));
            }
        }
    }

    @Test void successHandoffIsPreparedBeforeAnOriginalInstallationCompletes() {
        try (var f = new Fixture(0)) {
            var original = f.configuration.bindings().cachePreparation().orElseThrow();
            f.configuration.prepareInitialValidationSchema(original, f.cache, () -> {});
            f.configuration.prepareInitialValidationAlertHandoff(original, () -> {});
            var expected = new MongoConfigurationDomain.ValidationSuccessHandoffStatus(
                    MongoConfigurationDomain.initialValidationSchemaOperation(original), true);
            assertThat(MongoConfigurationDomain.inspectValidationSuccessHandoff(f.settings, "cluster")).isEqualTo(expected);
            var rules = SystemCollections.ALERT_RULES.on(f.configDb).find().into(new ArrayList<>());
            assertThat(rules).extracting(row -> row.get("body", Document.class).getString("typeId"))
                    .containsExactlyInAnyOrder("validation.failed", "cluster.engine-unavailable");
            f.configuration.prepareInitialValidationAlertHandoff(original, () -> {});
            f.configuration.bindings().complete(f.configuration.bindings().load().orElseThrow().setup());
            assertThat(SystemCollections.ALERT_RULES.on(f.configDb).find()).containsExactlyInAnyOrderElementsOf(rules);
        }
    }

    private static AlertConfiguration.Rule changedRule(AlertConfiguration.Rule template, String name, boolean enabled,
            boolean retired, Instant at) {
        var header = retired ? template.header().retire(at.plusSeconds(1), "administrator")
                : template.header().next(at.plusSeconds(1), "administrator");
        return new AlertConfiguration.Rule(header, name, template.typeId(), template.typeVersion(),
                template.resources(), template.parameters(), template.severityOverride(), enabled, template.metric());
    }

    private static <T> T handoffTransaction(Fixture f, java.util.function.Function<com.mongodb.client.ClientSession, T> action) {
        return new MongoReadBudget(Duration.ofSeconds(10)).transaction(f.configClient, action);
    }

    static final class Fixture implements AutoCloseable {
        final MongoClient configClient = MongoClients.create(CONFIG.getReplicaSetUrl()), cacheClient = MongoClients.create(CACHE.getReplicaSetUrl());
        final String suffix = UUID.randomUUID().toString().replace("-", "");
        final MongoDatabase configDb = configClient.getDatabase("schema_config_" + suffix), cacheDb = cacheClient.getDatabase("schema_cache_" + suffix);
        final MongoConnectionSettings settings = new MongoConnectionSettings(CONFIG.getReplicaSetUrl(configDb.getName()), null, Duration.ofSeconds(5));
        final StorageBinding.Connection endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, CACHE.getReplicaSetUrl(cacheDb.getName()), cacheDb.getName(), null);
        final MongoConfigurationDomain configuration;
        final MongoCacheDomain cache;
        final CacheBusinessScope scope;
        Fixture(int pipelines) { this(pipelines, StorageBinding.Mode.OP); }
        Fixture(int pipelines, StorageBinding.Mode mode) {
            this(pipelines, mode, false);
        }
        Fixture(int pipelines, StorageBinding.Mode mode, boolean nativeAi) {
            try (var prepared = MongoConfigurationBootstrap.prepare(settings, "cluster", "installation", "setup", 1)) {
                // Retain the legacy inputs to the existing composition and recovery tests.
                SystemCollections.SCHEMA_MIGRATIONS.on(configDb).updateOne(new Document("_id", "config"),
                        new Document("$set", new Document("installedVersion", nativeAi ? 2 : 1))
                                .append("$unset", new Document("firstClearingStop", "").append("componentVersion", "")
                                .append("builderConversations", "").append("conversationBaseVersion", "")));
                if (!nativeAi) {
                    SystemCollections.CONFIG_AI_PROVIDER_SETTINGS.on(configDb).drop();
                }
            }
            configuration = MongoConfigurationDomain.open(settings, "cluster");
            var master = new SourceResource(StorageBinding.defaultSourceId(mode), null, mode == StorageBinding.Mode.CLOUD ? "mongodb-atlas" : "mongodb",
                    Map.of("uri", "mongodb://business.invalid/master"), null, null, null, null);
            var binding = configuration.bindings().commitWithFirstCache(new StorageSetupScope("cluster", "installation", "setup", 1), mode, endpoint, master);
            scope = binding.preparation().businessScope();
            cache = MongoCacheDomain.connect(endpoint, Duration.ofSeconds(5), "validation-schema-fixture");
            cache.prepareFirstAuth(binding.firstCreation().orElseThrow());
            cache.prepareInitialBusiness(binding.preparation(), () -> {});
            if (mode == StorageBinding.Mode.OP || pipelines > 0)
                configuration.artifacts().create(new SourceResource("input", null, "mongodb", Map.of("uri", "mongodb://business.invalid/source"), null, null, null, null));
            for (int index = 0; index < pipelines; index++) addPipeline("flow" + index);
        }
        void addPipeline(String id) { configuration.artifacts().create(new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: " + id + "\nsource: [input]\n")); }
        MongoConfigurationDomain.ValidationSchemaPreparation prepare(UUID operation) { return MongoConfigurationDomain.prepareValidationSchema(settings, "cluster", operation); }
        MongoConfigurationDomain.ValidationSchemaPreparation resume(UUID operation) { return MongoConfigurationDomain.resumeValidationSchema(settings, "cluster", operation); }
        UUID upgrade() {
            var operation = UUID.randomUUID();
            try (var preparation = prepare(operation)) { preparation.prepareCache(cache); while (!preparation.advance(20).ready()) {} }
            return operation;
        }
        Document configSchema() { return SystemCollections.SCHEMA_MIGRATIONS.on(configDb).find(new Document("_id", "config")).first(); }
        Document cacheSchema() { return SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(cacheDb).find(new Document("_id", "business")).first(); }
        WorkloadOwner nodeOwner() { return new WorkloadOwner("node", "boot"); }
        WorkloadClaimKey nodeKey() { return new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"); }
        WorkloadClaim node(String id) {
            return cache.workloadClaims(scope).acquire(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, id),
                    new WorkloadOwner(id, "boot"), 1, TTL).claim();
        }
        StorageRecoveryCommands.Manifest recoveryManifest(CacheAuthScope scope) {
            var hashes = new TreeMap<String, String>();
            configuration.artifacts().list().forEach(resource -> hashes.put(resource.id(), io.tapstate.core.model.canonical.CanonicalHash.of(resource)));
            return new StorageRecoveryCommands.Manifest(new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.CLUSTER, Set.of()), Set.of("flow0"), hashes,
                    CacheRecoveryStore.clusterDependencyHash(scope, configuration.cacheRecoveries().inspectCluster(scope)), configuration.configurationRevision());
        }
        record Started(WorkloadClaim node, WorkloadClaim owner, List<ValidationControlStore.Run> runs) {}
        Started startValidation(int count, boolean born) {
            upgrade(); var preparations = configuration.validationPreparations(); var permission = preparations.issue("flow0", scope);
            var node = node("node");
            var complete = preparations.complete(permission, cache.validationPreparations(scope).prepare(permission, WorkloadClaimFence.from(node)));
            var claims = cache.validationClaims(complete); var acquired = claims.acquire(ValidationClaims.key("cluster", "flow0"), node.owner(), 1, TTL).claim();
            var executing = claims.advanceExecution(acquired, 1, Set.of(node.owner().nodeId())).orElseThrow();
            var runs = new ArrayList<ValidationControlStore.Run>(); var controls = cache.validationControl(complete);
            for (int n = 0; n < count; n++) {
                var run = reserveRun(configuration, complete, executing, "task-" + n, "run-" + n);
                assertThat(controls.join(run)).isEqualTo(ValidationControlStore.Join.JOINED);
                if (born) assertThat(configuration.validationAdmissions(complete).open(run.admission())).isEqualTo(ValidationReportAdmission.Birth.CREATED);
                runs.add(run);
            }
            return new Started(node, executing, List.copyOf(runs));
        }
        PipelineRetirementPreparation beginRetirement() {
            var definition = configuration.artifacts().get("flow0").orElseThrow();
            var original = new PipelineIntentScope("cluster", scope.bindingVersion(), scope.cacheIncarnation(), "flow0",
                    configuration.pipelineStates().read("flow0").orElseThrow().stateGeneration());
            return configuration.retirements().begin(new PipelineRetirementRequest(UUID.randomUUID().toString(), original,
                    io.tapstate.core.model.canonical.CanonicalHash.of(definition), Optional.empty()));
        }
        void completeRetirement(PipelineRetirementPreparation original, WorkloadClaim node) {
            var receipt = cache.pipelineRetirements(scope, () -> {}).retire(original, WorkloadClaimFence.from(node));
            for (var notes : configuration.requiredNotes().retirements(original.request().scope(), original.request().operationId())) {
                assertThat(notes.origin()).isEmpty(); notes.completeAfterVerifiedRelease();
            }
            configuration.retirements().complete(receipt);
        }
        ValidationControlStore.Run reserveRun(MongoConfigurationDomain context, MongoValidationPreparations.Permission original, WorkloadClaim owner, String task, String run) {
            // These retained-protocol fixtures intentionally seed complete legacy permission headers.
            // Positive row-two coverage and refusal of mismatched rows have separate typed-task tests.
            var schemas=SystemCollections.SCHEMA_MIGRATIONS.on(configDb);
            var legacy=new Document(configSchema().get("validation",Document.class));
            legacy.put("formatVersion",1);legacy.remove("scheduledAdmission");
            schemas.updateOne(new Document("_id","config"),new Document("$set",new Document("validation",legacy)));
            var taskIdentity = new ValidationReportAdmission.Task("cluster", original.subject().pipelineId(), task, UUID.randomUUID());
            SystemCollections.VALIDATION_TASKS.on(configDb).insertOne(new Document("_id", MongoValidationAdmissionStore.taskId(taskIdentity))
                    .append("formatVersion", 1).append("taskGeneration", taskIdentity.generation().toString()).append("revision", 1L).append("closed", false)
                    .append("modes", new Document("full", new Document("nextStartSequence", 1L)).append("incremental", new Document("nextStartSequence", 1L))));
            var identity = new io.tapstate.core.validation.ValidationRunIdentity(ValidationClaims.owner(original.subject().pipelineId(), owner), task, run,
                    io.tapstate.core.validation.ValidationMode.FULL, "spec", 1, "rules");
            var start = new ValidationReportAdmission.Start(taskIdentity, 1, 1, UUID.randomUUID().toString(), identity);
            assertThat(context.validationAdmissions(original).reserve(start)).isEqualTo(ValidationReportAdmission.Reservation.RESERVED);
            return new ValidationControlStore.Run(identity, 1, start);
        }
        List<Document> productionFacts() {
            var rows = SystemCollections.OPERATOR_GENERATIONS.on(configDb).find().sort(new Document("_id", 1)).into(new ArrayList<>());
            rows.forEach(row -> row.remove("validationPreparation")); return rows;
        }
        @Override public void close() { try { configDb.drop(); cacheDb.drop(); } finally { configuration.close(); cache.close(); configClient.close(); cacheClient.close(); } }
    }
}
