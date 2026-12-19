package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.*;
import io.tapstate.spi.store.StorageRecoveryCommands;
import io.tapstate.spi.store.StorageRecoveryCommands.*;
import io.tapstate.testsupport.RequiresDocker;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import static org.assertj.core.api.Assertions.*;

/** CONFIG intent and CAS evidence only; no assertion here claims actual cache or target recovery. */
@RequiresDocker
class MongoStorageRecoveryCommandsIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    private static final StorageSetupScope SETUP = new StorageSetupScope("cluster", "install", "setup", 1);
    private static final SourceResource SOURCE = new SourceResource("source", null, "mysql", Map.of("host", "source.invalid", "password", "source-sentinel"),
            SourceMode.CDC, List.of(TableRef.literal("orders")), null, null);
    private static PipelineResource pipeline(String id) {
        return new PipelineResource(id, null, List.of(SourceRef.spec(SOURCE.id(), false)), null, null,
                new ServeBlock.Inline("serve", FromRef.literal("orders"), List.of(new SyncElement("sync", "views", null, null, null)), null, null), null, null);
    }
    @Test void plansAndConfirmationsRetainOneOriginalOperationWithoutChangingCacheOrPipelineGenerations() {
        withConfiguration(f -> {
            var originalCache = f.domain.bindings().cachePreparation().orElseThrow();
            Document root = SystemCollections.STORAGE_RECOVERY.on(f.database).find().first();
            long revision = f.domain.configurationRevision();
            var manifest = f.manifest(new Selection(Extent.PIPELINE, Set.of("a")), Set.of("a"), "a".repeat(64));
            var plan = f.domain.recoveryCommands().plan(f.scope(), manifest, null, null);
            assertThat(plan.phase()).isEqualTo(Phase.PLANNED);
            assertThat(f.domain.recoveryCommands().plan(f.scope(), manifest, null, null)).isEqualTo(plan);
            assertThat(f.domain.configurationRevision()).isEqualTo(revision+1);
            var confirmed = f.domain.recoveryCommands().confirm(plan);
            assertThat(confirmed.phase()).isEqualTo(Phase.CONFIRMED);
            assertThat(confirmed.controlRevision()).isEqualTo(plan.controlRevision());
            assertThat(f.domain.recoveryCommands().confirm(plan)).isEqualTo(confirmed);
            assertThat(f.domain.configurationRevision()).isEqualTo(revision+2);
            Document after = SystemCollections.STORAGE_RECOVERY.on(f.database).find().first();
            after.remove("pendingRecovery"); assertThat(after).isEqualTo(root);
            assertThat(f.domain.pipelineStates().read("a").orElseThrow().stateGeneration()).isEqualTo(1);
            assertThat(f.domain.pipelineStates().read("b").orElseThrow().stateGeneration()).isEqualTo(1);
            assertThat(f.domain.bindings().cachePreparation()).contains(originalCache);
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                assertThat(reopened.recoveryCommands().find(f.scope(), plan.operationId())).contains(confirmed);
                assertThat(reopened.bindings().cachePreparation()).contains(originalCache);
            }
            assertThat(f.domain.recoveryCommands().find(f.scope(), UUID.randomUUID().toString())).isEmpty();
        });
    }
    @Test void aConfigurationEditOrChangedInfluenceRequiresANewConfirmation() {
        withConfiguration(f -> {
            var selected = new Selection(Extent.PIPELINE, Set.of("a"));
            var plan = f.domain.recoveryCommands().plan(f.scope(), f.manifest(selected, Set.of("a"), "a".repeat(64)), null, null);
            var edited = new SourceResource(SOURCE.id(), new Metadata(Map.of(), "changed"), SOURCE.connector(), SOURCE.config(), SOURCE.mode(), SOURCE.tables(), null, null);
            f.domain.artifacts().replace(SOURCE.id(), CanonicalHash.of(SOURCE), edited);
            long changed = f.domain.configurationRevision();
            assertThatThrownBy(() -> f.domain.recoveryCommands().confirm(plan)).isInstanceOf(TapstateException.class);
            assertThat(f.domain.configurationRevision()).isEqualTo(changed);
            var refreshed = f.domain.recoveryCommands().plan(f.scope(), f.manifest(selected, Set.of("a", "b"), "b".repeat(64)), plan.operationId(), null);
            assertThat(refreshed.operationId()).isEqualTo(plan.operationId());
            assertThat(refreshed.planHash()).isNotEqualTo(plan.planHash());
            assertThat(refreshed.manifest().affectedPipelineIds()).containsExactly("a", "b");
            assertThatThrownBy(() -> f.domain.recoveryCommands().confirm(plan)).isInstanceOf(TapstateException.class);
            assertThat(f.domain.recoveryCommands().confirm(refreshed).phase()).isEqualTo(Phase.CONFIRMED);
        });
    }
    @Test void aClusterRangeCannotOmitAnExistingPipelineAndAChangedDefinitionCannotBeConfirmed() {
        withConfiguration(f -> {
            var cluster = new Selection(Extent.CLUSTER, Set.of());
            long original = f.domain.configurationRevision();
            assertThatThrownBy(() -> f.domain.recoveryCommands().plan(f.scope(), f.manifest(cluster, Set.of("a"), "a".repeat(64)), null, null))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.domain.configurationRevision()).isEqualTo(original);
            assertThat(f.domain.recoveryCommands().current(f.scope())).isEmpty();
            var all = f.manifest(cluster, Set.of("a", "b"), "a".repeat(64));
            var plan = f.domain.recoveryCommands().plan(f.scope(), all, null, null);
            var hashes = new TreeMap<>(all.definitionHashes()); hashes.put("source", "f".repeat(64));
            var wrong = new Manifest(cluster, all.affectedPipelineIds(), hashes, all.dependencyHash(), f.domain.configurationRevision());
            assertThatThrownBy(() -> f.domain.recoveryCommands().plan(f.scope(), wrong, plan.operationId(), null)).isInstanceOf(TapstateException.class);
            assertThat(f.domain.recoveryCommands().find(f.scope(), plan.operationId())).contains(plan);
        });
    }
    @Test void independentClientsPublishAndConfirmOnlyOneOriginalOperation() {
        withConfiguration(f -> {
            var manifest = f.manifest(new Selection(Extent.CLUSTER, Set.of()), Set.of("a", "b"), "a".repeat(64));
            try (var other = MongoConfigurationDomain.open(f.settings, "cluster"); var threads = Executors.newFixedThreadPool(2)) {
                var start = new CountDownLatch(1);
                var first = threads.submit(() -> { start.await(); return f.domain.recoveryCommands().plan(f.scope(), manifest, null, null); });
                var second = threads.submit(() -> { start.await(); return other.recoveryCommands().plan(f.scope(), manifest, null, null); });
                start.countDown();
                Plan a = first.get(15, TimeUnit.SECONDS), b = second.get(15, TimeUnit.SECONDS);
                assertThat(a).isEqualTo(b);
                long revision = f.domain.configurationRevision();
                var confirmedA = threads.submit(() -> f.domain.recoveryCommands().confirm(a));
                var confirmedB = threads.submit(() -> other.recoveryCommands().confirm(b));
                assertThat(confirmedA.get(15, TimeUnit.SECONDS)).isEqualTo(confirmedB.get(15, TimeUnit.SECONDS));
                assertThat(f.domain.configurationRevision()).isEqualTo(revision+1);
            }
        });
    }

    @Test void historyResetRechecksConfirmationAndFreezesOnlyItsAffectedConfiguration() {
        withConfiguration(f -> {
            f.prepareAdministrator();
            var commands = (MongoStorageRecoveryCommands) f.domain.recoveryCommands();
            var initial = f.domain.bindings().cachePreparation().orElseThrow();
            var scope = f.scope();
            var pipelineScope = new PipelineIntentScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation(), "a", 1);
            var stopped = new DesiredState("a", PipelineState.STOPPED, CanonicalHash.of(pipeline("a")), false, null, false, null);
            assertThat(f.domain.intents().compareAndSet(pipelineScope, 0, stopped)).isTrue();
            var first = commands.plan(scope, f.historyResetManifest(), null, null);
            var planned = commands.historyReset(scope, first.operationId()).orElseThrow();
            assertThat(planned.step()).isEqualTo(MongoClusterHistoryResetControl.Step.PLANNED);
            assertThat(planned.original()).isEqualTo(initial);
            assertThat(f.domain.bindings().cachePreparation()).contains(initial);
            var unrelated = new SourceResource("unrelated", null, SOURCE.connector(), SOURCE.config(), SOURCE.mode(), SOURCE.tables(), null, null);
            f.domain.artifacts().save(unrelated);
            assertThatThrownBy(() -> commands.confirm(first)).isInstanceOf(TapstateException.class);
            var refreshed = commands.plan(scope, f.historyResetManifest(), first.operationId(), null);
            assertThat(refreshed.operationId()).isEqualTo(first.operationId());
            assertThat(refreshed.planHash()).isNotEqualTo(first.planHash());

            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster")) {
                var independent = (MongoStorageRecoveryCommands) reopened.recoveryCommands();
                var confirmed = independent.confirm(refreshed);
                assertThat(independent.historyReset(scope, first.operationId()).orElseThrow().step())
                        .isEqualTo(MongoClusterHistoryResetControl.Step.CONFIRMED);
                assertThat(commands.find(scope, first.operationId())).contains(confirmed);
                assertThat(SystemCollections.STORAGE_RECOVERY.on(f.database).find().first())
                        .containsEntry("revision", 3L).containsEntry("authGeneration", 1L)
                        .containsEntry("phase", "INITIAL_PREPARATION");
                assertThat(reopened.bindings().cachePreparation()).contains(initial);
            }

            long confirmedRevision = f.domain.configurationRevision();
            var edited = new SourceResource(SOURCE.id(), new Metadata(Map.of(), "changed"), SOURCE.connector(), SOURCE.config(),
                    SOURCE.mode(), SOURCE.tables(), null, null);
            assertThatThrownBy(() -> f.domain.artifacts().replace(SOURCE.id(), CanonicalHash.of(SOURCE), edited))
                    .isInstanceOfSatisfying(TapstateException.class, refused -> assertThat(refused.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
            assertThatThrownBy(() -> f.domain.artifacts().save(pipeline("c")))
                    .isInstanceOfSatisfying(TapstateException.class, refused -> assertThat(refused.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
            assertThatThrownBy(() -> f.domain.intents().compareAndSet(pipelineScope, 1, stopped))
                    .isInstanceOfSatisfying(TapstateException.class, refused -> assertThat(refused.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
            assertThatThrownBy(() -> ((MongoStorageBindingStore) f.domain.bindings()).reserveAuthenticationRecovery(initial))
                    .isInstanceOfSatisfying(TapstateException.class, refused -> assertThat(refused.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));
            assertThat(f.domain.configurationRevision()).isEqualTo(confirmedRevision);
            var editedUnrelated = new SourceResource(unrelated.id(), new Metadata(Map.of(), "changed"), unrelated.connector(), unrelated.config(),
                    unrelated.mode(), unrelated.tables(), null, null);
            f.domain.artifacts().replace(unrelated.id(), CanonicalHash.of(unrelated), editedUnrelated);
            assertThat(f.domain.artifacts().get(unrelated.id())).contains(editedUnrelated);
            assertThat(f.domain.intents().load("a").orElseThrow().intentRevision()).isEqualTo(1);
            assertThat(f.domain.artifacts().get("c")).isEmpty();
        });
    }

    @Test void historyResetAllocatesOneIncarnationThenHandsOffToSeparateStoppedRecovery() {
        withConfiguration(f -> {
            f.prepareAdministrator();
            var commands = (MongoStorageRecoveryCommands) f.domain.recoveryCommands();
            var originalScope = f.scope();
            var plan = commands.plan(originalScope, f.historyResetManifest(), null, null);
            commands.confirm(plan);
            var confirmed = commands.historyReset(originalScope, plan.operationId()).orElseThrow();
            assertThatThrownBy(() -> commands.allocateHistoryResetAuth(confirmed)).isInstanceOf(TapstateException.class);
            // These receipt coordinates exercise the CONFIG handoff only. The CACHE commands independently prove them.
            var retired = commands.recordHistoryResetRetired(confirmed, 0L);
            assertThat(commands.recordHistoryResetRetired(confirmed, 0L)).isEqualTo(retired);
            var sealed = commands.recordHistoryResetSeal(retired, 6L);
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster"); var threads = Executors.newFixedThreadPool(2)) {
                var independent = (MongoStorageRecoveryCommands) reopened.recoveryCommands();
                assertThat(independent.historyReset(originalScope, plan.operationId())).contains(sealed);
                var start = new CountDownLatch(1);
                var one = threads.submit(() -> { start.await(); return commands.allocateHistoryResetAuth(sealed); });
                var two = threads.submit(() -> { start.await(); return independent.allocateHistoryResetAuth(sealed); });
                start.countDown();
                var allocated = one.get(15, TimeUnit.SECONDS);
                assertThat(two.get(15, TimeUnit.SECONDS)).isEqualTo(allocated);
                assertThat(allocated.target().authScope().authGeneration()).isEqualTo(2);
                assertThat(allocated.target().authScope().cacheIncarnation()).isNotEqualTo(originalScope.cacheIncarnation());
                assertThat(SystemCollections.STORAGE_RECOVERY.on(f.database).find().first())
                        .containsEntry("revision", 5L).containsEntry("phase", "AUTH_RECOVERY_PREPARING");

                var currentScope = allocated.target().authScope();
                assertThat(independent.historyReset(currentScope, plan.operationId())).contains(allocated);
                assertThatThrownBy(() -> ((MongoStorageBindingStore) f.domain.bindings()).publishAuthenticationRecovery(allocated.target()))
                        .isInstanceOfSatisfying(TapstateException.class, refused -> assertThat(refused.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));
                assertThatThrownBy(() -> commands.completeHistoryReset(allocated, confirmed.original())).isInstanceOf(TapstateException.class);
                var complete = independent.completeHistoryReset(allocated, allocated.target());
                assertThat(commands.completeHistoryReset(allocated, allocated.target())).isEqualTo(complete);
                assertThat(commands.find(currentScope, plan.operationId())).contains(complete.plan());
                assertThat(SystemCollections.STORAGE_RECOVERY.on(f.database).find().first())
                        .containsEntry("revision", 6L).containsEntry("phase", "AUTH_RECOVERY_READY");
                assertThat(f.domain.intents().load("a")).isEmpty();
                assertThat(f.domain.intents().load("b")).isEmpty();

                var asserted = f.domain.cacheRecoveries().inspectCluster(currentScope);
                var stopped = f.manifest(new Selection(Extent.CLUSTER, Set.of()), Set.of("a", "b"),
                        CacheRecoveryStore.clusterDependencyHash(currentScope, asserted));
                assertThatThrownBy(() -> commands.plan(currentScope, stopped, null, null)).isInstanceOf(TapstateException.class);
                var next = commands.plan(currentScope, stopped, null, plan.operationId());
                assertThat(next.previousOperationId()).isEqualTo(plan.operationId());
                assertThat(commands.current(currentScope)).contains(next);
                assertThat(commands.find(currentScope, plan.operationId())).contains(complete.plan());
            }
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aConfirmedHistoryResetContinuesAcrossRealConfigAndCacheClients(boolean retirementReplyWasLost) {
        try (var admin = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var suffix = UUID.randomUUID().toString().replace("-", "");
            var configDb = admin.getDatabase("history_control_" + suffix);
            var cacheDb = admin.getDatabase("history_payload_" + suffix);
            assertThat(configDb.listCollectionNames()).isEmpty();
            assertThat(cacheDb.listCollectionNames()).isEmpty();
            var settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(configDb.getName()), null, Duration.ofSeconds(5));
            var cacheEndpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                    MONGO.getReplicaSetUrl(cacheDb.getName()), cacheDb.getName(), null);
            var target = new SourceResource("views", null, "mongodb", Map.of("uri", "mongodb://master.invalid/master"),
                    null, null, null, null);
            Runnable active = () -> {};
            try (var config = MongoConfigurationBootstrap.prepare(settings, "cluster", "install", "setup", 1);
                    var cache = MongoCacheDomain.connect(cacheEndpoint, Duration.ofSeconds(5), "history-control-it")) {
                var committed = config.bindings().commitWithFirstCache(SETUP, StorageBinding.Mode.OP, cacheEndpoint, target);
                var original = committed.preparation();
                cache.prepareFirstAuth(committed.firstCreation().orElseThrow());
                cache.prepareInitialBusiness(original, active);
                config.bindings().complete(SETUP);
                new Fixture(config, configDb, settings).prepareAdministrator();
                config.artifacts().saveAll(List.of(SOURCE, pipeline("a")));
                var replicaSettings = config.srsReplicaSettings();
                var replica = new SrsReplicaSettingsStore.Identity(SOURCE.id(), "capture", "source_db", "", "orders");
                var settingsBefore = replicaSettings.compareAndSave(replica, replicaSettings.configurationRevision(), true,
                        new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.SELECTED, List.of("id"))).orElseThrow();
                var srsCollections = List.of(SystemCollections.SRS_REPLICA_CONTROL,
                        SystemCollections.SRS_LOG_DAILY, SystemCollections.SRS_LOG_GAPS, SystemCollections.SRS_BATCH_CHECKPOINTS);
                for (var collection : srsCollections) {
                    collection.on(cacheDb).insertOne(new Document("_id", "old-history"));
                }
                config.prepareClusterRecoveryStorage(original, cache, active);
                var selection = new Selection(Extent.CLUSTER_HISTORY_RESET, Set.of());
                assertThatThrownBy(() -> config.inspectClusterHistoryReset(original, cache, selection, active))
                        .isInstanceOf(TapstateException.class);

                SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(cacheDb).drop();
                // A retained CACHE may predate optional CDC evidence; a prepared one includes it in the inventory.
                var evidence = SystemCollections.SRS_CDC_CAPABILITIES;
                if (retirementReplyWasLost) {
                    evidence.on(cacheDb).drop();
                } else {
                    var collection = evidence.on(cacheDb);
                    var rangeIndex = evidence.indexes().getFirst().indexName();
                    collection.insertOne(new Document("_id", "old-grant"));
                    collection.dropIndex(rangeIndex);
                    collection.createIndex(new Document("wrong", 1), new com.mongodb.client.model.IndexOptions().name(rangeIndex));
                    assertThatThrownBy(() -> config.inspectClusterHistoryReset(original, cache, selection, active))
                            .isInstanceOf(TapstateException.class);
                    collection.dropIndex(rangeIndex);
                }
                var verified = config.inspectClusterHistoryReset(original, cache, selection, active);
                assertThat(verified.historyReset().namespaces().get(cacheDb.getName()).contains(evidence.collectionName()))
                        .isEqualTo(!retirementReplyWasLost);
                assertThat(verified.affectedPipelineIds()).containsExactly("a");
                assertThat(verified.definitionHashes()).containsOnlyKeys("a", "source", "views");
                assertThat(verified.historyReset().namespaces().get(cacheDb.getName()))
                        .containsAll(srsCollections.stream().map(SystemCollections::collectionName).toList());
                var commands = config.recoveryCommands();
                var plan = commands.plan(original.authScope(), verified, null, null);
                assertThat(config.pendingClusterHistoryReset()).isEmpty();
                assertThatThrownBy(() -> config.continueClusterHistoryReset(plan, cache, active))
                        .isInstanceOf(TapstateException.class);
                var confirmed = commands.confirm(plan);
                assertThat(config.pendingClusterHistoryReset()).contains(confirmed);
                if (retirementReplyWasLost) {
                    // CACHE committed retirement, but the original continuation never recorded its CONFIG receipt.
                    var mapping = SystemCollections.OPERATOR_GENERATIONS.on(configDb).find(new Document("_id", "a")).first();
                    var prepared = MongoPipelinePreparationFacts.decode("a", mapping, "cluster");
                    assertThat(cache.retireClusterHistoryReset(original, plan.operationId(), verified.historyReset(),
                            List.of(prepared), active)).isZero();
                    assertThat(config.pendingClusterHistoryReset()).contains(confirmed);
                    assertThatThrownBy(() -> cache.loadAuthScope(original.authScope())).isInstanceOf(TapstateException.class);
                }

                config.continueClusterHistoryReset(confirmed, cache, active);

                var replacement = config.bindings().cachePreparation().orElseThrow();
                assertThat(replacement.operationId()).isEqualTo(plan.operationId());
                assertThat(replacement.authScope().authGeneration()).isEqualTo(original.authScope().authGeneration() + 1);
                assertThat(replacement.authScope().cacheIncarnation()).isNotEqualTo(original.authScope().cacheIncarnation());
                config.verifyStoppedRecoveryPreflight(replacement, cache, active);
                assertThat(replicaSettings.get(replica)).contains(settingsBefore);
                for (var collection : srsCollections) {
                    assertThat(collection.on(cacheDb).countDocuments()).isZero();
                }
                assertThat(config.pendingClusterHistoryReset()).isEmpty();
                assertThat(config.intents().load("a")).isEmpty();
                assertThatThrownBy(() -> cache.loadAuthScope(original.authScope())).isInstanceOf(TapstateException.class);
                config.continueClusterHistoryReset(confirmed, cache, active);
                assertThat(config.bindings().cachePreparation()).contains(replacement);
                assertThat(evidence.on(cacheDb).countDocuments()).isZero();
            } finally {
                configDb.drop();
                cacheDb.drop();
                assertThat(admin.listDatabaseNames().into(new java.util.ArrayList<>()))
                        .doesNotContain(configDb.getName(), cacheDb.getName());
            }
        }
    }

    @Test void anAuthorizationFailureAfterProtectedWritesRollsBackThePlanAndRevision() {
        withConfiguration(f -> {
            long revision = f.domain.configurationRevision(); var calls = new AtomicInteger();
            var guarded = f.domain.recoveryCommands().guardedBy(() -> {
                if (calls.incrementAndGet() == 2) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            });
            assertThatThrownBy(() -> guarded.plan(f.scope(), f.manifest(new Selection(Extent.PIPELINE, Set.of("a")), Set.of("a"), "a".repeat(64)), null, null))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.domain.configurationRevision()).isEqualTo(revision);
            assertThat(f.domain.recoveryCommands().current(f.scope())).isEmpty();
        });
    }
    @Test void malformedPendingFactsRefuseOrdinaryLoadWithoutRepair() {
        withConfiguration(f -> {
            var plan = f.domain.recoveryCommands().plan(f.scope(), f.manifest(new Selection(Extent.PIPELINE, Set.of("a")), Set.of("a"), "a".repeat(64)), null, null);
            var rows = SystemCollections.STORAGE_RECOVERY.on(f.database);
            Document root = rows.find().first(); Document pending = root.get("pendingRecovery", Document.class);
            var bad = new ArrayList<Document>();
            var missing = new Document(pending); missing.remove("definitionHashes"); bad.add(missing);
            bad.add(new Document(pending).append("planHash", "f".repeat(64)));
            bad.add(new Document(pending).append("controlRevision", plan.controlRevision()+1));
            bad.add(new Document(pending).append("phase", "UNKNOWN"));
            for (var fault : bad) {
                rows.updateOne(new Document("_id", "cluster"), new Document("$set", new Document("pendingRecovery", fault)));
                assertThatThrownBy(() -> f.domain.bindings().load()).isInstanceOf(TapstateException.class);
                assertThatThrownBy(() -> MongoConfigurationDomain.open(f.settings, "cluster")).isInstanceOf(TapstateException.class);
                assertThat(rows.find().first().get("pendingRecovery")).isEqualTo(fault);
            }
            rows.replaceOne(new Document("_id", "cluster"), root);
        });
    }
    @Test void aNewRecoveryMustNameItsCompletedPredecessorAndLateRequestsCannotCreateAnother() {
        withConfiguration(f -> {
            var selected = new Selection(Extent.PIPELINE, Set.of("a"));
            var initial = f.manifest(selected, Set.of("a"), "a".repeat(64));
            var plan = f.domain.recoveryCommands().plan(f.scope(), initial, null, null);
            var confirmed = f.domain.recoveryCommands().confirm(plan);
            var running = f.domain.recoveryCommands().start(confirmed);
            var completed = f.domain.recoveryCommands().complete(running);
            assertThat(f.domain.recoveryCommands().plan(f.scope(), initial, null, null)).isEqualTo(completed);
            long revision = f.domain.configurationRevision();
            var next = f.domain.recoveryCommands().plan(f.scope(), f.manifest(selected, Set.of("a"), "a".repeat(64)), null, plan.operationId());
            assertThat(next.operationId()).isNotEqualTo(plan.operationId());
            assertThat(next.previousOperationId()).isEqualTo(plan.operationId());
            assertThatThrownBy(() -> f.domain.recoveryCommands().confirm(plan)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> f.domain.recoveryCommands().plan(f.scope(), initial, null, null)).isInstanceOf(TapstateException.class);
            assertThat(f.domain.configurationRevision()).isEqualTo(revision+1);
            assertThat(SystemCollections.STORAGE_RECOVERY.on(f.database).countDocuments()).isEqualTo(1);
        });
    }
    @Test void aRetainedSharedPlanCannotUseTheGenericStartOrCompletionAsReplacementAuthority() {
        withConfiguration(f -> {
            var auth=f.scope();var business=new CacheBusinessScope(auth.clusterId(),auth.bindingVersion(),auth.cacheIncarnation());
            String chain=io.tapstate.core.model.canonical.SourceCaptureIdentity.resolve(SOURCE.connector(),SOURCE.config(),null);
            String captureId=io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(chain);
            var preparation=new CapturePreparation(business,CapturePreparation.Mode.SHARED_SRS,chain,captureId,
                    io.tapstate.core.model.canonical.SourceCaptureIdentity.physical(SOURCE.connector(),SOURCE.config()),UUID.randomUUID().toString());
            var owner=new WorkloadOwner("node","boot");
            var capture=new WorkloadClaimFence(new WorkloadClaimKey(auth.clusterId(),WorkloadClaimType.CAPTURE,captureId),owner,1,1,0);
            var claim=new WorkloadClaimFence(new WorkloadClaimKey(auth.clusterId(),WorkloadClaimType.PIPELINE_ACTUATION,"a"),owner,1,1,0);
            var scope=new PipelineIntentScope(auth.clusterId(),auth.bindingVersion(),auth.cacheIncarnation(),"a",1);
            var member=new SrsConsumerMembership(new SrsConsumerContext(new SrsConsumerKey(chain,"a","source"),1),1,false,Set.of("orders"),claim);
            var observed=new SharedSrsRecoverySnapshot(preparation,capture,"a".repeat(64),List.of(member),
                    Map.of("a",new SharedSrsRecoverySnapshot.Pipeline(scope,claim)));
            var selection=new Selection(Extent.SHARED_SRS,Set.of(),chain,chain);
            var definitions=f.manifest(new Selection(Extent.PIPELINE,Set.of("a")),Set.of("a"),"a".repeat(64));
            var manifest=new Manifest(selection,Set.of("a"),definitions.definitionHashes(),definitions.dependencyHash(),f.domain.configurationRevision(),observed);
            var plan=new Plan(UUID.randomUUID().toString(),null,auth,manifest,MongoSharedSrsRecoveryFacts.hash(manifest),manifest.configurationRevision()+1,Phase.CONFIRMED);
            // A seeded retained plan proves decoding and refusal only; it supplies no actual CACHE control or handle.
            var table=SystemCollections.STORAGE_RECOVERY.on(f.database);
            table.updateOne(new Document("_id","cluster"),new Document("$set",new Document("pendingRecovery",MongoStorageRecoveryCommands.encode(plan))));
            var before=table.find().first();long revision=f.domain.configurationRevision();
            assertThat(f.domain.recoveryCommands().find(auth,plan.operationId())).contains(plan);
            try(var reopened=MongoConfigurationDomain.open(f.settings,"cluster")) {
                assertThat(reopened.bindings().cachePreparation().orElseThrow().authScope()).isEqualTo(auth);
                assertThat(reopened.recoveryCommands().find(auth,plan.operationId())).contains(plan);
            }
            assertThatThrownBy(() -> f.domain.recoveryCommands().start(plan)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));
            var running=new Plan(plan.operationId(),plan.previousOperationId(),auth,manifest,plan.planHash(),plan.controlRevision(),Phase.RUNNING);
            assertThatThrownBy(() -> f.domain.recoveryCommands().complete(running)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));
            assertThatThrownBy(() -> f.domain.recoveryCommands().plan(auth, f.historyResetManifest(), null, null))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));
            assertThat(table.find().first()).isEqualTo(before);assertThat(f.domain.configurationRevision()).isEqualTo(revision);
        });
    }
    @Test void completionPollUsesOneFindAndSeesTheNextCommittedRecovery() {
        withConfiguration(f -> {
            var original = f.domain.bindings().cachePreparation().orElseThrow();
            var auth = original.authScope();
            var commands = f.domain.recoveryCommands();
            assertThat(completionPollCommands(commands, original)).containsExactly("find:storage_recovery");

            var manifest = f.manifest(new Selection(Extent.PIPELINE, Set.of("a")), Set.of("a"), "a".repeat(64));
            var planned = commands.plan(auth, manifest, null, null);
            var running = commands.start(commands.confirm(planned));
            assertThat(commands.currentForCompletion(original)).contains(running);
            var other = new CacheAuthScope(auth.clusterId(), auth.bindingVersion(), auth.mode(),
                    auth.cacheIncarnation(), auth.authGeneration() + 1);
            assertThatThrownBy(() -> commands.currentForCompletion(new CachePreparation(original.operationId(), other))).isInstanceOf(TapstateException.class);

            assertThat(commands.complete(running).phase()).isEqualTo(Phase.COMPLETE);
            assertThat(completionPollCommands(commands, original)).containsExactly("find:storage_recovery");
            var next = commands.plan(auth, f.manifest(manifest.selection(), Set.of("a"), "b".repeat(64)), null, planned.operationId());
            assertThat(commands.currentForCompletion(original)).contains(next);
        });
    }

    @Test void completionPollDoesNotSkipMalformedPlansOrMissingRoots() {
        withConfiguration(f -> {
            var original = f.domain.bindings().cachePreparation().orElseThrow();
            var commands = f.domain.recoveryCommands();
            var recovery = SystemCollections.STORAGE_RECOVERY.on(f.database);
            var id = new Document("_id", "cluster");
            recovery.updateOne(id, new Document("$set", new Document("pendingRecovery", new Document("phase", "COMPLETE"))));
            assertThatThrownBy(() -> commands.currentForCompletion(original)).isInstanceOf(TapstateException.class);
            recovery.updateOne(id, new Document("$set", new Document("pendingRecovery", null)));
            assertThatThrownBy(() -> commands.currentForCompletion(original)).isInstanceOf(TapstateException.class);
            recovery.updateOne(id, new Document("$unset", new Document("pendingRecovery", 1))
                    .append("$set", new Document("revision", "invalid")));
            assertThatThrownBy(() -> commands.currentForCompletion(original)).isInstanceOf(TapstateException.class);
            recovery.updateOne(id, new Document("$set", new Document("revision", 0L)));
            recovery.insertOne(new Document("_id", "extra"));
            assertThatThrownBy(() -> commands.currentForCompletion(original)).isInstanceOf(TapstateException.class);
            recovery.deleteOne(new Document("_id", "extra"));
            recovery.deleteOne(id);
            assertThatThrownBy(() -> commands.currentForCompletion(original)).isInstanceOf(TapstateException.class);
        });
    }

    private static List<String> completionPollCommands(StorageRecoveryCommands commands, CachePreparation original) {
        var calls = new java.util.ArrayList<String>();
        MongoCommandObservation.COLLECTIONS.set((command, collection) -> calls.add(command + ":" + collection));
        try {
            assertThat(commands.currentForCompletion(original)).isEmpty();
        } finally {
            MongoCommandObservation.COLLECTIONS.remove();
        }
        return calls;
    }

    private static void withConfiguration(Scenario scenario) {
        try (var admin = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var db = admin.getDatabase("recovery_commands_" + UUID.randomUUID().toString().replace("-", ""));
            var settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(db.getName()), null, Duration.ofSeconds(5));
            try (var domain = MongoConfigurationBootstrap.prepare(settings, "cluster", "install", "setup", 1)) {
                var cache = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, "mongodb://cache.invalid/cache", "cache", null);
                var target = new SourceResource("views", null, "mongodb", Map.of("uri", "mongodb://master.invalid/master"), null, null, null, null);
                domain.bindings().commit(SETUP, StorageBinding.Mode.OP, cache, target); domain.bindings().complete(SETUP);
                var writer = new io.tapstate.core.model.canonical.CanonicalWriter();
                var parsed = new io.tapstate.core.dsl.DslParser().fromTree(writer.tree(pipeline("a")));
                assertThat(writer.write(parsed)).isEqualTo(writer.write(pipeline("a")));
                domain.artifacts().saveAll(List.of(SOURCE, pipeline("a"), pipeline("b")));
                scenario.run(new Fixture(domain, db, settings));
            } finally {
                db.drop();
                assertThat(admin.listDatabaseNames().into(new ArrayList<>())).doesNotContain(db.getName());
            }
        } catch (Exception failure) { throw new AssertionError(failure); }
    }
    private record Fixture(MongoConfigurationDomain domain, MongoDatabase database, MongoConnectionSettings settings) {
        CacheAuthScope scope() { return domain.bindings().cachePreparation().orElseThrow().authScope(); }
        void prepareAdministrator() {
            domain.firstAdmin().create(domain.firstAdmin().load().orElseThrow().scope(), new User("admin", "fixture-hash", "admin"));
        }
        Manifest manifest(Selection selection, Set<String> affected, String dependencyHash) {
            var hashes = new TreeMap<String,String>();
            for (String id : affected) hashes.put(id, CanonicalHash.of(domain.artifacts().get(id).orElseThrow()));
            for (String id : List.of("source", "views")) hashes.put(id, CanonicalHash.of(domain.artifacts().get(id).orElseThrow()));
            return new Manifest(selection, affected, hashes, dependencyHash, domain.configurationRevision());
        }
        Manifest historyResetManifest() {
            var definitions = manifest(new Selection(Extent.CLUSTER, Set.of()), Set.of("a", "b"), "a".repeat(64));
            var inventory = new ClusterHistoryResetInventory(Map.of("cache", List.of("cache_identity", "schema_migrations")),
                    Set.of("cluster_recovery_queue"), "b".repeat(64));
            return new Manifest(new Selection(Extent.CLUSTER_HISTORY_RESET, Set.of()), definitions.affectedPipelineIds(),
                    definitions.definitionHashes(), definitions.dependencyHash(), definitions.configurationRevision(), null, inventory);
        }
    }
    @FunctionalInterface private interface Scenario { void run(Fixture fixture) throws Exception; }
}
