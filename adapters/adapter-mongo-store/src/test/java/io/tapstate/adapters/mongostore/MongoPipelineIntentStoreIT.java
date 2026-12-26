package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoClients;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import com.mongodb.event.CommandFailedEvent;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.ArtifactMutation;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.ConnectorRunBindings;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.RequiredNoteOrigin;
import io.tapstate.spi.store.RequiredNoteScope;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.BsonDocument;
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
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Latest-intent CAS and mapping/version atomicity, without opening a cache client. */
@RequiresDocker
class MongoPipelineIntentStoreIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");
    private static final String HASH = CanonicalHash.of(pipeline());

    private static io.tapstate.spi.store.PipelineKeyMoveWindows.Range point(io.tapstate.core.event.SourceOrder order) {
        return new io.tapstate.spi.store.PipelineKeyMoveWindows.Range(order.epoch(), order.seq(), order.seq());
    }

    @Test
    void replayStopsBeforeReuseAndBothDurableFloorsMustCoverTheExactInterval() {
        withConfiguration((domain, database, scope) -> {
            var windows = domain.keyMoveWindows();
            var first = new io.tapstate.core.event.SourceOrder(3, 7);
            var last = new io.tapstate.core.event.SourceOrder(3, 12);
            var other = new io.tapstate.core.event.SourceOrder(1, 2);
            var orders = new io.tapstate.spi.store.PipelineKeyMoveWindows.Stream("chain", "source", "orders", null);
            var items = new io.tapstate.spi.store.PipelineKeyMoveWindows.Stream("channel", "source2", "items", "capture");
            windows.requireClear("flow");
            assertThatThrownBy(() -> windows.arm(scope, 40, "expired", orders, point(first), null,
                    () -> { throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); }))
                    .isInstanceOf(TapstateException.class);
            windows.requireClear("flow");
            var initial = windows.arm(scope, 41, "activation", orders, point(first), null, () -> {});
            windows.arm(scope, 41, "activation", orders, point(last), initial, () -> {});
            var current = windows.arm(scope, 41, "activation", items, point(other), initial, () -> {});
            assertThat(current.ranges().get(orders)).isEqualTo(new io.tapstate.spi.store.PipelineKeyMoveWindows.Range(3, 7, 12));
            var covered = Map.of(orders, last, items, other);
            try (var reopened = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                var takeover = reopened.keyMoveWindows();
                assertThatThrownBy(() -> takeover.requireClear("flow")).isInstanceOfSatisfying(
                        TapstateException.class, e -> assertThat(e.code()).isEqualTo(IoError.KEY_MOVE_RECOVERY_UNCERTAIN));
                assertThatThrownBy(() -> takeover.arm(scope, 42, "replacement", orders, point(last), null, () -> {})).isInstanceOf(TapstateException.class);
                assertThat(takeover.read("flow")).contains(current);
            }
            assertThat(windows.retire(initial, covered, covered)).isFalse();
            assertThat(windows.retire(current, Map.of(orders, last), covered)).isFalse();
            assertThat(windows.retire(current, covered, Map.of(orders, first, items, other))).isFalse();
            assertThat(windows.retire(current, covered, covered)).isTrue();
            var next = windows.arm(scope, 42, "replacement", orders, point(first), null, () -> {});
            assertThat(windows.retire(current, covered, covered)).isFalse();
            assertThat(windows.read("flow")).contains(next);
        });
    }

    @Test
    void aLegacyConfigurationCanStartWithoutEnrollingInKeyMoves() {
        withConfiguration((domain, database, scope) -> {
            var schema = SystemCollections.SCHEMA_MIGRATIONS.on(database);
            var config = new Document("_id", "config");
            schema.updateOne(config, new Document("$unset", new Document("pipelineKeyMoveWindowVersion", "")));
            SystemCollections.PIPELINE_KEY_MOVE_WINDOWS.on(database).drop();
            var original = schema.find(config).first();
            try (var reopened = MongoConfigurationDomain.openExisting(settings(database))) {
                var windows = reopened.keyMoveWindows();
                windows.requireClear(scope.pipelineId());
                var stream = new io.tapstate.spi.store.PipelineKeyMoveWindows.Stream("chain", "source", "orders", null);
                assertThatThrownBy(() -> windows.arm(scope, 42, "activation", stream,
                        point(new io.tapstate.core.event.SourceOrder(1, 2)), null, () -> {}))
                        .isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code().code()).isEqualTo("TS0480044"));
                assertThat(windows.read(scope.pipelineId())).isEmpty();
            }
            assertThat(schema.find(config).first()).isEqualTo(original);
            assertThat(database.listCollectionNames().into(new java.util.ArrayList<>()))
                    .doesNotContain(SystemCollections.PIPELINE_KEY_MOVE_WINDOWS.collectionName());
        });
    }

    @Test
    void disappearanceOfTheWindowCollectionRefusesTheNextAdmission() {
        withConfiguration((domain, database, scope) -> {
            var windows = domain.keyMoveWindows();
            var stream = new io.tapstate.spi.store.PipelineKeyMoveWindows.Stream("chain", "input", "orders", null);
            var changes = point(new io.tapstate.core.event.SourceOrder(1, 2));
            var last = windows.arm(scope, 42, "activation", stream, changes, null, () -> {});
            SystemCollections.PIPELINE_KEY_MOVE_WINDOWS.on(database).drop();
            assertThatThrownBy(() -> windows.requireClear(scope.pipelineId())).isInstanceOfSatisfying(
                    TapstateException.class, e -> assertThat(e.code()).isEqualTo(IoError.KEY_MOVE_RECOVERY_UNCERTAIN));
            assertThatThrownBy(() -> windows.arm(scope, 42, "activation", stream, changes, last, () -> {}))
                    .isInstanceOf(TapstateException.class);
            assertThat(database.listCollectionNames()).doesNotContain(SystemCollections.PIPELINE_KEY_MOVE_WINDOWS.collectionName());
        });
    }

    @Test
    void droppingTheCollectionDuringFirstAdmissionCannotRecreateIt() {
        withConfiguration((domain, database, scope) -> {
            var table = SystemCollections.PIPELINE_KEY_MOVE_WINDOWS;
            var removed = new java.util.concurrent.atomic.AtomicBoolean();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (event.getCommandName().equals("insert")
                            && table.collectionName().equals(event.getCommand().getString("insert").getValue())
                            && removed.compareAndSet(false, true)) {
                        table.on(database).drop();
                    }
                }
            };
            var settings = MongoClientSettings.builder().applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl()))
                    .addCommandListener(listener).build();
            var orders = new io.tapstate.spi.store.PipelineKeyMoveWindows.Stream("chain", "source", "orders", null);
            var change = point(new io.tapstate.core.event.SourceOrder(1, 9));
            try (var client = MongoClients.create(settings)) {
                var windows = new MongoKeyMoveWindowStore(client.getDatabase(database.getName()), () -> {});
                assertThatThrownBy(() -> windows.arm(scope, 42, "activation", orders, change, null, () -> {}))
                        .isInstanceOfSatisfying(TapstateException.class,
                                e -> assertThat(e.code()).isEqualTo(IoError.KEY_MOVE_RECOVERY_UNCERTAIN));
                assertThat(removed).isTrue();
            }
            try (var retained = MongoConfigurationDomain.openExisting(settings(database))) {
                assertThatThrownBy(() -> retained.keyMoveWindows().requireClear(scope.pipelineId()))
                        .isInstanceOfSatisfying(TapstateException.class,
                                e -> assertThat(e.code()).isEqualTo(IoError.KEY_MOVE_RECOVERY_UNCERTAIN));
            }
            assertThat(database.listCollectionNames()).doesNotContain(table.collectionName());
        });
    }

    @Test
    void aRefusedExtensionRestoresOnlyTheRangeItActuallyExtended() {
        withConfiguration((domain, database, scope) -> {
            var windows = domain.keyMoveWindows();
            var stream = new io.tapstate.spi.store.PipelineKeyMoveWindows.Stream("chain", "input", "orders", null);
            var first = point(new io.tapstate.core.event.SourceOrder(1, 2));
            var last = point(new io.tapstate.core.event.SourceOrder(1, 6));
            var admitted = windows.arm(scope, 42, "activation", stream, first, null, () -> {});
            Runnable lost = () -> { throw new IllegalStateException("execution stopped"); };
            assertThatThrownBy(() -> windows.arm(scope, 42, "activation", stream, last, admitted, lost))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(windows.read(scope.pipelineId())).contains(admitted);
            var later = point(new io.tapstate.core.event.SourceOrder(1, 9));
            assertThatThrownBy(() -> windows.arm(scope, 42, "activation", stream, last, admitted, () -> {
                windows.arm(scope, 42, "activation", stream, later, null, () -> {});
                lost.run();
            })).isInstanceOf(IllegalStateException.class);
            assertThat(windows.read(scope.pipelineId()).orElseThrow().ranges().get(stream).last()).isEqualTo(9);
        });
    }

    @Test
    void displayIntentValidationRetainsGlobalOwnershipAndSourceIdentityRefusals() {
        withConfiguration((domain, database, scope) -> {
            var desired = intent(PipelineState.STOPPED, false, false, null);
            assertThat(domain.intents().compareAndSet(scope, 0, desired)).isTrue();
            var ids = List.of(scope.pipelineId());
            var business = domain.bindings().cachePreparation().orElseThrow().businessScope();
            var globalId = new Document("bindingVersion", scope.bindingVersion()).append("namespace", "pdk.global-state");
            var globalFilter = new Document("_id", globalId);
            var globals = SystemCollections.PDK_NOTE_SCOPES.on(database);
            var original = globals.find(globalFilter).first();
            assertThat(original).isNotNull();
            globals.updateOne(globalFilter, new Document("$set", new Document("ownerKind", "PIPELINE")));
            var badOwner = domain.pipelineDisplayHeadersBeforeCache(ids, business).get(scope.pipelineId());
            assertThat(badOwner.desired()).isEmpty();
            assertThat(badOwner.intentFailure()).hasValueSatisfying(failure ->
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            globals.replaceOne(globalFilter, original);
            assertThat(domain.pipelineDisplayHeadersBeforeCache(ids, business).get(scope.pipelineId()).desired())
                    .contains(desired);
            SystemCollections.PIPELINES.on(database).insertOne(new Document("_id", StorageBinding.defaultSourceId(StorageBinding.Mode.OP))
                    .append("kind", "pipeline").append("body", "unreadable"));
            var conflictingSource = domain.pipelineDisplayHeadersBeforeCache(ids, business).get(scope.pipelineId());
            assertThat(conflictingSource.desired()).isEmpty();
            assertThat(conflictingSource.intentFailure()).hasValueSatisfying(failure ->
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
        });
    }

    @Test
    void displayMappingBatchRetainsCollectionLocalCollationResults() {
        withConfiguration((domain, database, scope) -> {
            var ids = List.of(scope.pipelineId());
            var expected = domain.pipelineDisplayHeaders(ids, false);
            var pipelines = SystemCollections.PIPELINES.on(database);
            var original = pipelines.find(new Document("_id", scope.pipelineId())).first();
            pipelines.drop();
            database.createCollection(SystemCollections.PIPELINES.collectionName(),
                    new com.mongodb.client.model.CreateCollectionOptions().collation(
                            com.mongodb.client.model.Collation.builder().locale("en")
                                    .collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
            pipelines.insertOne(original);
            assertThat(domain.pipelineDisplayHeaders(ids, false)).isEqualTo(expected);
            assertThat(domain.pipelineDisplayHeaders(List.of("FLOW"), false)).isEmpty();
            var mappings = SystemCollections.OPERATOR_GENERATIONS.on(database);
            var mapping = mappings.find(new Document("_id", scope.pipelineId())).first();
            mappings.drop();
            database.createCollection(SystemCollections.OPERATOR_GENERATIONS.collectionName(),
                    new com.mongodb.client.model.CreateCollectionOptions().collation(
                            com.mongodb.client.model.Collation.builder().locale("en")
                                    .collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
            mappings.insertOne(mapping);
            assertThat(domain.pipelineDisplayHeaders(ids, false)).isEqualTo(expected);
            assertThat(domain.pipelineDisplayHeaders(List.of("FLOW"), false)).isEqualTo(expected);
        });
    }

    @Test
    void singletonDisplayAfterCacheRetainsAuditFailuresAndLargeIntentFallback() {
        withConfiguration((domain, database, scope) -> {
            readyForActuation(domain, database, scope);
            var ids = List.of(scope.pipelineId());
            var business = domain.bindings().cachePreparation().orElseThrow().businessScope();
            var before = domain.pipelineDisplayHeadersBeforeCache(ids, business);
            var globalFilter = new Document("_id", new Document("bindingVersion", scope.bindingVersion())
                    .append("namespace", "pdk.global-state"));
            var globals = SystemCollections.PDK_NOTE_SCOPES.on(database);
            var global = globals.find(globalFilter).first();
            globals.updateOne(globalFilter, new Document("$set", new Document("ownerKind", "PIPELINE")));
            var rejected = domain.pipelineDisplayHeadersAfterCache(ids, ids, before).get(scope.pipelineId());
            assertThat(rejected.desired()).isEmpty();
            assertThat(rejected.intentFailure()).hasValueSatisfying(failure ->
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            globals.replaceOne(globalFilter, global);
            String revision = "a".repeat(70 * 1024);
            SystemCollections.PIPELINE_INTENTS.on(database).updateOne(new Document("_id", scope.pipelineId()),
                    new Document("$set", new Document("revision", revision)));
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                assertThat(domain.pipelineDisplayHeadersAfterCache(ids, ids, before).get(scope.pipelineId()).desired())
                        .hasValueSatisfying(desired -> assertThat(desired.revision()).isEqualTo(revision));
                assertThat(((Number) ((Map<?, ?>) diagnostics.snapshot().get("mongo")).get("started")).intValue())
                        .as("an oversized intent retains its original reads after the bounded attempt").isEqualTo(5);
            }
        });
    }

    @Test
    void singletonDisplayAfterCacheRetainsHistoricalPipelineCollisionPredicates() {
        withConfiguration((domain, database, scope) -> {
            readyForActuation(domain, database, scope);
            var ids = List.of(scope.pipelineId());
            var business = domain.bindings().cachePreparation().orElseThrow().businessScope();
            var before = domain.pipelineDisplayHeadersBeforeCache(ids, business);
            var pipeline = SystemCollections.PIPELINES.on(database).find(new Document("_id", scope.pipelineId())).first();
            SystemCollections.PIPELINES.on(database).drop();
            database.createCollection(SystemCollections.PIPELINES.collectionName(),
                    new com.mongodb.client.model.CreateCollectionOptions().collation(com.mongodb.client.model.Collation.builder()
                            .locale("en").collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
            SystemCollections.PIPELINES.on(database).insertMany(List.of(pipeline,
                    new Document("_id", "VIEWS").append("kind", "pipeline").append("body", "unreadable")));
            var rejected = domain.pipelineDisplayHeadersAfterCache(ids, ids, before).get(scope.pipelineId());
            assertThat(rejected.desired()).isEmpty();
            assertThat(rejected.intentFailure()).hasValueSatisfying(failure ->
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
        });
    }

    @Test
    void singletonDisplayAfterCacheRetainsForeignCollationAndMissingAuthorityRefusals() {
        withConfiguration((domain, database, scope) -> {
            var desired = readyForActuation(domain, database, scope);
            var ids = List.of(scope.pipelineId());
            var business = domain.bindings().cachePreparation().orElseThrow().businessScope();
            var before = domain.pipelineDisplayHeadersBeforeCache(ids, business);
            assertThat(domain.pipelineDisplayHeadersAfterCache(ids, ids, before).get(scope.pipelineId()).desired())
                    .contains(desired);
            database.createCollection(SystemCollections.SERVE_DEFINITIONS.collectionName(),
                    new com.mongodb.client.model.CreateCollectionOptions().collation(com.mongodb.client.model.Collation.builder()
                            .locale("en").collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
            SystemCollections.SERVE_DEFINITIONS.on(database).insertOne(
                    new Document("_id", "VIEWS").append("kind", "serve").append("body", "unreadable"));
            var collision = domain.pipelineDisplayHeadersAfterCache(ids, ids, before).get(scope.pipelineId());
            assertThat(collision.desired()).isEmpty();
            assertThat(collision.intentFailure()).hasValueSatisfying(failure ->
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            SystemCollections.SERVE_DEFINITIONS.on(database).drop();
            SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database).deleteOne(new Document("_id", "cluster"));
            var absentAuthority = domain.pipelineDisplayHeadersAfterCache(ids, ids, before).get(scope.pipelineId());
            assertThat(absentAuthority.desired()).isEmpty();
            assertThat(absentAuthority.intentFailure()).hasValueSatisfying(failure ->
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
        });
    }

    @Test
    void displaySnapshotsBatchTheBindingAuditWithoutReadOnlyCommits() {
        withConfiguration((domain, database, scope) -> {
            var ids = List.of(scope.pipelineId());
            var desired = intent(PipelineState.STOPPED, false, false, null);
            assertThat(domain.intents().compareAndSet(scope, 0, desired)).isTrue();
            var business = domain.bindings().cachePreparation().orElseThrow().businessScope();
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                assertThat(domain.pipelineDisplayHeadersBeforeCache(ids, business).get(scope.pipelineId()).desired())
                        .contains(desired);
                var receipt = diagnostics.snapshot();
                assertThat(receipt).containsEntry("complete", true);
                assertThat(((Number) ((Map<?, ?>) receipt.get("mongo")).get("started")).intValue())
                        .as("combined definitions/mappings, intents, full audit, and the populated Pipeline collision check")
                        .isEqualTo(4);
            }
            var running = readyForActuation(domain, database, scope, 1);
            Map<String, MongoConfigurationDomain.PipelineDisplayHeader> before;
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                before = domain.pipelineDisplayHeadersBeforeCache(ids, business);
                assertThat(before.get(scope.pipelineId()).desired()).isEmpty();
                assertThat(((Number) ((Map<?, ?>) diagnostics.snapshot().get("mongo")).get("started")).intValue())
                        .as("prepared mappings defer intents and their full binding audit until after CACHE")
                        .isEqualTo(1);
            }
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                assertThat(domain.pipelineDisplayHeadersAfterCache(ids, ids, before).get(scope.pipelineId()).desired())
                        .contains(running);
                var receipt = diagnostics.snapshot();
                assertThat(receipt).containsEntry("complete", true);
                assertThat(((Number) ((Map<?, ?>) receipt.get("mongo")).get("started")).intValue())
                        .as("after CACHE, the current generation, intent and full binding audit share one bounded read")
                        .isEqualTo(1);
            }
        });
    }

    @Test
    void displayReadsIntentsInOnlyOneConfigurationSnapshot() {
        withConfiguration((domain, database, scope) -> {
            var ids = List.of(scope.pipelineId());
            var business = domain.bindings().cachePreparation().orElseThrow().businessScope();
            var commands = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((name, collection) -> commands.add(name + ":" + collection));
            try {
                var unprepared = domain.pipelineDisplayHeaders(ids, true);
                var singleSnapshot = List.copyOf(commands);
                commands.clear();
                assertThat(domain.pipelineDisplayHeadersBeforeCache(ids, business)).isEqualTo(unprepared);
                assertThat(commands).containsExactlyInAnyOrderElementsOf(singleSnapshot);

                var intent = readyForActuation(domain, database, scope);
                var dormant = new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: dormant\nsource: []\n");
                domain.artifacts().create(dormant);
                var dormantScope = new PipelineIntentScope(scope.clusterId(), scope.bindingVersion(),
                        scope.cacheIncarnation(), dormant.id(), 1);
                var stopped = new DesiredState(dormant.id(), PipelineState.STOPPED, CanonicalHash.of(dormant), false);
                assertThat(domain.intents().compareAndSet(dormantScope, 0, stopped)).isTrue();
                var page = List.of(scope.pipelineId(), dormant.id());
                commands.clear();
                var complete = domain.pipelineDisplayHeaders(page, true);
                domain.pipelineDisplayHeaders(ids, false);
                var previous = List.copyOf(commands);
                commands.clear();

                var before = domain.pipelineDisplayHeadersBeforeCache(page, business);
                assertThat(before.get(scope.pipelineId()).preparation()).isEqualTo(complete.get(scope.pipelineId()).preparation());
                assertThat(before.get(scope.pipelineId()).desired()).isEmpty();
                assertThat(commands).doesNotContain("find:" + SystemCollections.PIPELINE_INTENTS.collectionName());
                var after = domain.pipelineDisplayHeadersAfterCache(page, ids, before);
                assertThat(after.get(scope.pipelineId()).desired()).contains(intent);
                assertThat(after.get(dormant.id())).isEqualTo(complete.get(dormant.id()));
                assertThat(after.get(dormant.id()).desired()).contains(stopped);
                assertThat(commands).containsExactlyInAnyOrderElementsOf(previous);
            } finally {
                MongoCommandObservation.COLLECTIONS.remove();
            }
        });
    }

    @Test
    void schedulingHintsUseOneProjectionAndTrackEveryIntentRevisionAndPhysicalScope() {
        withConfiguration((domain, database, scope) -> {
            assertThat(domain.intents().compareAndSet(scope, 0, intent(PipelineState.STOPPED, false, false, null))).isTrue();
            String material = SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material");
            var ciphers = SourceConfigCipherProvider.fixed(new SourceConfigCipher(java.util.Base64.getUrlDecoder().decode(material)));
            try (var reads = new MongoCommandWitness(MONGO.getReplicaSetUrl(), database.getName(), "find",
                    SystemCollections.PIPELINE_INTENTS.collectionName())) {
                var observed = new MongoPipelineIntentStore(reads.client, reads.database, "cluster-a",
                        new MongoStorageBindingStore(reads.client, reads.database, ciphers));
                assertThat(observed.scanCandidates()).containsExactly(new io.tapstate.spi.store.PipelineIntentStore.ScanCandidate(
                        "flow", 0, scope, 1, PipelineState.STOPPED));
                assertThat(reads.confirmedCommands()).isOne();
                assertThat(domain.intents().compareAndSet(scope, 1, intent(PipelineState.RUNNING, false, false, null))).isTrue();
                assertThat(observed.scanCandidates()).containsExactly(new io.tapstate.spi.store.PipelineIntentStore.ScanCandidate(
                        "flow", 2, scope, 2, PipelineState.RUNNING));
                assertThat(reads.confirmedCommands()).isEqualTo(2);
                var next = new PipelineIntentScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation(), "flow", scope.stateGeneration()+1);
                SystemCollections.PIPELINE_INTENTS.on(database).updateOne(new Document("_id", "flow"),
                        new Document("$set", new Document("stateGeneration", next.stateGeneration())));
                assertThat(observed.scanCandidates()).containsExactly(new io.tapstate.spi.store.PipelineIntentStore.ScanCandidate(
                        "flow", 2, next, 2, PipelineState.RUNNING));
                assertThat(reads.confirmedCommands()).isEqualTo(3);
            }
        });
    }

    @Test
    void aPreparedArtifactHandoffPreservesTheOriginalBindingWhenItsStartIsSuperseded() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            assertThat(store.compareAndSet(scope, 0, intent(PipelineState.STOPPED, false, false, null))).isTrue();
            assertThat(store.compareAndSetExplicitStart(scope, 1, intent(PipelineState.RUNNING, false, true, 0L))).isTrue();
            var original = store.load("flow").orElseThrow();
            var bindings = store.connectorBindings();
            var oldNote = new RequiredNoteScope(RequiredNoteOwner.forNode(scope.bindingVersion(),
                    new PipelineNode("flow", "target"), PipelineNode.Purpose.SYNC, scope.stateGeneration()), 1);
            var old = new ConnectorRunBindings.Binding("target", PipelineNode.Purpose.SYNC, "mongodb", "1.0", "a".repeat(64), oldNote, null, null);
            var candidate = new ConnectorRunBindings.Binding("target", PipelineNode.Purpose.SYNC, "mongodb", "2.0", "b".repeat(64), oldNote, null, null);
            bindings.seed(original, List.of(old));
            assertThat(bindings.prepare(original, List.of(candidate)).handoff().phase()).isEqualTo(ConnectorRunBindings.Phase.PREPARED);
            assertThat(bindings.prepare(original, List.of(candidate)).effective()).containsExactly(old);
            assertThat(bindings.loadAll()).containsOnlyKeys("flow").containsEntry("flow", bindings.load(scope).orElseThrow());
            assertThat(domain.retainedConnectorArtifacts()).containsExactlyInAnyOrder(old.sha256(), candidate.sha256());
            assertThatThrownBy(() -> bindings.prepare(original, List.of(old))).satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThat(store.compareAndSet(scope, 2, intent(PipelineState.PAUSED, false, false, null))).isTrue();
            assertThatThrownBy(() -> bindings.publish(original)).satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThat(bindings.load(scope).orElseThrow().effective()).containsExactly(old);
            assertThatThrownBy(() -> store.compareAndSetExplicitStart(scope, 3, intent(PipelineState.RUNNING, false, false, null)))
                    .satisfies(MongoPipelineIntentStoreIT::fenced);
            bindings.abort(scope, 2);
            assertThat(bindings.load(scope).orElseThrow().effective()).containsExactly(old);
            assertThat(bindings.load(scope).orElseThrow().handoff()).isNull();
            assertThat(domain.retainedConnectorArtifacts()).containsExactly(old.sha256());
            try (var reopened = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                assertThat(reopened.intents().connectorBindings().load(scope)).isEqualTo(bindings.load(scope));
            }
        });
    }

    @Test
    void aKeepingStopCarriesOnlyRetainedBindingsToItsDirectRetry() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            var bindings = store.connectorBindings();
            assertThat(store.compareAndSetExplicitStart(scope, 0, intent(PipelineState.RUNNING, false, false, null))).isTrue();
            var original = store.load("flow").orElseThrow();
            String chain = "mcp-pinned";
            var notes = domain.requiredNotes();
            var token = notes.initialize(new RequiredNoteOwner(scope.bindingVersion(), "pdk.chain." + chain,
                    RequiredNoteOwner.Kind.CHAIN, chain, 0));
            var noteOrigin = new RequiredNoteOrigin("mongodb", "a".repeat(64), new byte[]{1});
            notes.prepareOrigin(token, noteOrigin);
            notes.markLocalArtifactReady(token, noteOrigin);
            var pinned = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE, "mongodb", "1.0",
                    noteOrigin.artifactHash(), token, "capture-pinned", chain);
            var prepared = bindings.prepare(original, List.of(pinned));
            assertThat(store.compareAndSet(scope, 1, intent(PipelineState.STOPPED, false, false, null))).isTrue();
            var stopped = store.load("flow").orElseThrow();
            assertThatThrownBy(() -> store.compareAndSetExplicitStart(scope, 2,
                    intent(PipelineState.RUNNING, false, false, null))).satisfies(MongoPipelineIntentStoreIT::fenced);

            bindings.retainForRetry(stopped, prepared.handoff(), List.of(pinned));
            var saved = bindings.load(scope).orElseThrow();
            bindings.retainForRetry(stopped, saved.handoff(), List.of(pinned));
            assertThat(saved.effective()).isEmpty();
            assertThat(saved.handoff().intentRevision()).isEqualTo(2);
            assertThat(saved.handoff().candidates()).containsExactly(pinned);
            assertThat(store.executionBindings(scope).orElseThrow().bindings().handoff()).isNull();

            assertThat(store.compareAndSetExplicitStart(scope, 2, intent(PipelineState.RUNNING, false, true, 0L))).isTrue();
            var retry = store.load("flow").orElseThrow();
            assertThat(bindings.load(scope)).contains(saved);
            var execution = store.executionBindings(scope).orElseThrow().bindings().handoff();
            assertThat(execution.phase()).isEqualTo(ConnectorRunBindings.Phase.REQUESTED);
            assertThat(execution.intentRevision()).isEqualTo(retry.intentRevision());
            assertThatThrownBy(() -> bindings.retainForRetry(stopped, saved.handoff(), List.of(pinned)))
                    .satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThatThrownBy(() -> bindings.prepare(retry, List.of())).satisfies(MongoPipelineIntentStoreIT::fenced);

            var retried = bindings.prepare(retry, List.of(pinned));
            assertThat(retried.handoff().intentRevision()).isEqualTo(retry.intentRevision());
            assertThat(retried.effective()).isEmpty();
            assertThat(bindings.publish(retry).effective()).containsExactly(pinned);
        });
    }

    @Test
    void anAlertMayReuseOnlyTheMatchingCacheIdentityAlreadyAuditedInItsTransaction() {
        withConfiguration((domain, database, scope) -> {
            var desired = readyForActuation(domain, database, scope);
            var material = SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material");
            var cipher = SourceConfigCipherProvider.fixed(new SourceConfigCipher(java.util.Base64.getUrlDecoder().decode(material)));
            var commands = new ArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) { commands.add(event.getCommandName()); }
            };
            try (var client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(
                    new ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(listener).build());
                 var session = client.startSession()) {
                client.getDatabase("admin").runCommand(new Document("ping", 1));
                var db = client.getDatabase(database.getName());
                var bindings = new MongoStorageBindingStore(client, db, cipher);
                var store = new MongoPipelineIntentStore(client, db, scope.clusterId(), bindings);
                var previous = session.withTransaction(() -> {
                    var audited = bindings.cachePreparationForTransaction(session).orElseThrow();
                    commands.clear();
                    var expected = store.loadInTransaction(session, scope.pipelineId());
                    assertThat(expected).contains(new PipelineIntentSnapshot(scope, 1, desired));
                    int unshared = commands.size();
                    commands.clear();
                    assertThat(store.loadInTransaction(session, scope.pipelineId(), audited)).isEqualTo(expected);
                    assertThat(commands).containsExactly("find");
                    assertThat(unshared).isGreaterThan(commands.size());
                    var auth = audited.authScope();
                    for (var foreign : List.of(
                            new io.tapstate.spi.store.CacheAuthScope("foreign", auth.bindingVersion(), auth.mode(), auth.cacheIncarnation(), auth.authGeneration()),
                            new io.tapstate.spi.store.CacheAuthScope(auth.clusterId(), auth.bindingVersion()+1, auth.mode(), auth.cacheIncarnation(), auth.authGeneration()),
                            new io.tapstate.spi.store.CacheAuthScope(auth.clusterId(), auth.bindingVersion(), auth.mode(), "other", auth.authGeneration()))) {
                        var mismatch = new io.tapstate.spi.store.CachePreparation(audited.operationId(), foreign);
                        assertThatThrownBy(() -> store.loadInTransaction(session, scope.pipelineId(), mismatch))
                                .satisfies(MongoPipelineIntentStoreIT::unreadable);
                        assertThat(store.loadInTransaction(session, "absent", mismatch)).isEmpty();
                    }
                    System.out.printf("ALERT_INTENT_READ unshared=%d audited=1 originalScope=true%n", unshared);
                    return audited;
                });
                assertThatThrownBy(() -> store.loadInTransaction(session, scope.pipelineId(), previous))
                        .isInstanceOf(IllegalStateException.class);
            }
        });
    }

    @Test
    void actuationUsesOneSnapshotCommandAndReloadsTheLatestIntent() {
        withConfiguration((domain, database, scope) -> {
            var node = new io.tapstate.spi.store.WorkloadClaimFence(
                    new io.tapstate.spi.store.WorkloadClaimKey(scope.clusterId(),
                            io.tapstate.spi.store.WorkloadClaimType.NODE_SESSION, "node-a"),
                    new io.tapstate.spi.store.WorkloadOwner("node-a", "boot-a"), 1, 0, 1);
            var preparation = new io.tapstate.spi.store.PipelinePreparation(scope.pipelineId(), scope.stateGeneration(),
                    io.tapstate.spi.store.PipelinePreparation.Phase.COMPLETE, scope, UUID.randomUUID().toString(), node);
            SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(new Document("_id", scope.pipelineId()),
                    new Document("$set", new Document("cachePreparation", MongoPipelinePreparationFacts.encode(preparation))));
            var desired = intent(PipelineState.RUNNING, false, false, null);
            assertThat(domain.intents().compareAndSet(scope, 0, desired)).isTrue();
            var commands = new ArrayList<BsonDocument>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) { commands.add(event.getCommand().clone()); }
            };
            var material = SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material");
            var ciphers = SourceConfigCipherProvider.fixed(new SourceConfigCipher(java.util.Base64.getUrlDecoder().decode(material)));
            try (var client = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(listener).build())) {
                client.getDatabase("admin").runCommand(new Document("ping", 1));
                var db = client.getDatabase(database.getName());
                var store = new MongoPipelineIntentStore(client, db, scope.clusterId(), new MongoStorageBindingStore(client, db, ciphers));
                commands.clear();
                assertThat(store.loadForActuation(scope.pipelineId())).contains(new PipelineIntentSnapshot(scope, 1, desired));
                assertThat(commands).extracting(BsonDocument::getFirstKey).containsExactly("listCollections", "aggregate");
                var snapshot = commands.getLast();
                assertThat(snapshot.getString("aggregate").getValue()).isEqualTo("pipeline_intents");
                assertThat(snapshot.getDocument("readConcern").getString("level").getValue()).isEqualTo("snapshot");
                assertThat(snapshot.containsKey("txnNumber")).isFalse();
                var stopped = intent(PipelineState.STOPPED, false, false, null);
                assertThat(domain.intents().compareAndSet(scope, 1, stopped)).isTrue();
                commands.clear();
                assertThat(store.loadForActuation(scope.pipelineId())).contains(new PipelineIntentSnapshot(scope, 2, stopped));
                assertThat(commands).extracting(BsonDocument::getFirstKey).containsExactly("aggregate");
            }
        });
    }

    @Test
    void idlePollingAvoidsCommitsButRechecksALateRunningPermitInATransaction() {
        withConfiguration((domain, database, scope) -> {
            readyForActuation(domain, database, scope);
            var store = domain.intents();
            var original = store.loadForActuation(scope.pipelineId()).orElseThrow();
            var commands = new ArrayList<String>();
            MongoCommandObservation.CURRENT.set(commands::add);
            try {
                assertThat(store.scanCandidates()).hasSize(1);
                assertThat(store.stopCompletionPermit(original)).isEmpty();
                assertThat(commands).containsExactly("find", "find");
                var permit = new io.tapstate.spi.store.StopReservation.StopPermit(original.intentRevision(), 2, UUID.randomUUID());
                SystemCollections.PIPELINE_INTENTS.on(database).updateOne(new Document("_id", scope.pipelineId()),
                        new Document("$set", new Document(MongoStopReservation.PERMIT, MongoStopReservation.encodePermit(permit))));
                commands.clear();
                assertThat(store.stopCompletionPermit(original)).contains(permit);
                assertThat(commands).containsSubsequence("find", "find", "commitTransaction");
            } finally {
                MongoCommandObservation.CURRENT.remove();
            }
        });
    }

    @Test
    void actuationRetainsForeignCollectionCollationAndErrorPriority() {
        withConfiguration((domain, database, scope) -> {
            readyForActuation(domain, database, scope);
            installForeignTransformCollation(database);
            var store = domain.intents();
            var original = store.loadForActuation(scope.pipelineId()).orElseThrow();
            assertThat(store.stopCompletionPermit(original)).isEmpty();
            var held = new io.tapstate.spi.store.StopReservation.StopPermit(original.intentRevision(), 2, java.util.UUID.randomUUID());
            var row = new Document("_id", scope.pipelineId());
            SystemCollections.PIPELINE_INTENTS.on(database).updateOne(row, new Document("$set",
                    new Document(MongoStopReservation.PERMIT, MongoStopReservation.encodePermit(held))));
            assertThat(store.stopCompletionPermit(original)).contains(held);
            assertThatThrownBy(() -> domain.intents().load(scope.pipelineId()))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsEntry("id", "storage-binding");
                    });
            SystemCollections.PIPELINE_INTENTS.on(database).updateOne(new Document("_id", scope.pipelineId()),
                    new Document("$set", new Document("intentRevision", 1)));
            assertThatThrownBy(() -> domain.intents().loadForActuation(scope.pipelineId()))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsEntry("id", "pipeline-intent");
                    });
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void stopPermitWritesUseTheAdmittedScopeAfterBindingAuditRejectsCollation(boolean heldBeforeChange) {
        withConfiguration((domain, database, scope) -> {
            readyForActuation(domain, database, scope);
            var store = domain.intents();
            assertThat(store.compareAndSet(scope, 1, intent(PipelineState.STOPPED, false, false, null))).isTrue();
            var original = store.loadForActuation(scope.pipelineId()).orElseThrow();
            var permit = new io.tapstate.spi.store.StopReservation.StopPermit(original.intentRevision(), 2, UUID.randomUUID());
            if (heldBeforeChange) assertThat(store.acquireStopCompletion(original, permit)).isTrue();

            installForeignTransformCollation(database);
            assertThat(store.loadForActuation(scope.pipelineId())).contains(original);
            assertThatThrownBy(() -> store.load(scope.pipelineId()))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));

            if (heldBeforeChange) {
                store.releaseStopCompletion(original, permit);
                assertThat(store.stopCompletionPermit(original)).isEmpty();
            }
            assertThat(store.acquireStopCompletion(original, permit)).isTrue();
            assertThat(store.acquireStopCompletion(original, permit)).isTrue();
            var other = new io.tapstate.spi.store.StopReservation.StopPermit(original.intentRevision(), 2, UUID.randomUUID());
            assertThat(store.acquireStopCompletion(original, other)).isFalse();
            store.releaseStopCompletion(original, other);
            assertThat(store.stopCompletionPermit(original)).contains(permit);
            store.releaseStopCompletion(original, permit);
            assertThat(store.stopCompletionPermit(original)).isEmpty();
        });
    }

    private static void installForeignTransformCollation(MongoDatabase database) {
        var name = SystemCollections.TRANSFORM_DEFINITIONS.collectionName();
        SystemCollections.TRANSFORM_DEFINITIONS.on(database).drop();
        database.createCollection(name, new com.mongodb.client.model.CreateCollectionOptions().collation(
                com.mongodb.client.model.Collation.builder().locale("en")
                        .collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
        var source = StorageBinding.defaultSourceId(StorageBinding.Mode.OP);
        SystemCollections.TRANSFORM_DEFINITIONS.on(database).insertOne(new Document("_id", source.toUpperCase(java.util.Locale.ROOT)));
    }

    @Test
    void actuationRetainsSourceCollationWhenTheSnapshotRootIsCaseInsensitive() {
        withConfiguration((domain, database, scope) -> {
            var desired = readyForActuation(domain, database, scope);
            var root = SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database);
            var identity = root.find().first();
            root.drop();
            database.createCollection(SystemCollections.CONFIG_CLUSTER_IDENTITY.collectionName(),
                    new com.mongodb.client.model.CreateCollectionOptions().collation(
                            com.mongodb.client.model.Collation.builder().locale("en")
                                    .collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
            root.insertOne(identity);
            SystemCollections.SOURCES.on(database).insertOne(new Document("_id",
                    StorageBinding.defaultSourceId(StorageBinding.Mode.OP).toUpperCase(java.util.Locale.ROOT)));
            assertThat(domain.intents().loadForActuation(scope.pipelineId())).contains(new PipelineIntentSnapshot(scope, 1, desired));
        });
    }

    @Test
    void actuationFallsBackForLargeRowsAndRefusesForeignCacheAndMappingScopes() {
        withConfiguration((domain, database, scope) -> {
            readyForActuation(domain, database, scope);
            var intents = SystemCollections.PIPELINE_INTENTS.on(database);
            var filter = new Document("_id", scope.pipelineId());
            var original = intents.find(filter).first();
            String revision = "a".repeat(70 * 1024);
            intents.updateOne(filter, new Document("$set", new Document("revision", revision)));
            assertThat(domain.intents().loadForActuation(scope.pipelineId())).get()
                    .satisfies(snapshot -> assertThat(snapshot.desired().revision()).isEqualTo(revision));
            intents.replaceOne(filter, original);
            intents.updateOne(filter, new Document("$set", new Document("cacheIncarnation", UUID.randomUUID().toString())));
            assertThatThrownBy(() -> domain.intents().loadForActuation(scope.pipelineId())).satisfies(MongoPipelineIntentStoreIT::unreadable);
            intents.replaceOne(filter, original);
            SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(filter,
                    new Document("$set", new Document("stateGeneration", 2L)));
            assertThatThrownBy(() -> domain.intents().loadForActuation(scope.pipelineId())).satisfies(MongoPipelineIntentStoreIT::fenced);
        });
    }

    @Test
    void snapshotIntentChecksAdmittedCacheWithoutAuditingDefaultSource() {
        withConfiguration((domain, database, scope) -> {
            assertThat(domain.loadSnapshotIntent(scope.pipelineId())).isEmpty();
            var desired = readyForActuation(domain, database, scope);
            var expected = new PipelineIntentSnapshot(scope, 1, desired);
            var defaultSource = new Document("_id", StorageBinding.defaultSourceId(StorageBinding.Mode.OP));
            assertThat(SystemCollections.SOURCES.on(database).deleteOne(defaultSource).getDeletedCount()).isOne();

            assertThatThrownBy(() -> domain.intents().load(scope.pipelineId())).satisfies(MongoPipelineIntentStoreIT::unreadable);
            assertThat(domain.loadSnapshotIntent(scope.pipelineId())).contains(expected);

            var material = SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material");
            var ciphers = SourceConfigCipherProvider.fixed(new SourceConfigCipher(java.util.Base64.getUrlDecoder().decode(material)));
            try (var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
                var db = client.getDatabase(database.getName());
                var fallback = org.mockito.Mockito.mock(com.mongodb.client.MongoClient.class, org.mockito.AdditionalAnswers.delegatesTo(client));
                org.mockito.Mockito.doReturn(org.mockito.Mockito.mock(com.mongodb.connection.ClusterDescription.class))
                        .when(fallback).getClusterDescription();
                var direct = new MongoPipelineIntentStore(fallback, db, scope.clusterId(), new MongoStorageBindingStore(fallback, db, ciphers));
                assertThat(direct.loadForSnapshot(scope.pipelineId())).contains(expected);
                assertThat(direct.scanCandidates()).containsExactly(new io.tapstate.spi.store.PipelineIntentStore.ScanCandidate(
                        scope.pipelineId(), 1, scope, 1, PipelineState.RUNNING));
                assertThat(direct.stopCompletionPermit(expected)).isEmpty();

                var key = new Document("_id", scope.pipelineId());
                assertThat(SystemCollections.PIPELINE_INTENTS.on(database).updateOne(key,
                        new Document("$set", new Document("cacheIncarnation", UUID.randomUUID().toString())))
                        .getModifiedCount()).isOne();
                assertThatThrownBy(() -> domain.loadSnapshotIntent(scope.pipelineId())).satisfies(MongoPipelineIntentStoreIT::unreadable);
                assertThatThrownBy(() -> direct.loadForSnapshot(scope.pipelineId())).satisfies(MongoPipelineIntentStoreIT::unreadable);
            }
        });
    }

    @Test
    void actuationRebuildsAllCapturedFactsAfterATransientTransactionFailure() {
        withConfiguration((domain, database, scope) -> {
            readyForActuation(domain, database, scope);
            var stopped = intent(PipelineState.STOPPED, false, false, null);
            var commands = new ArrayList<String>();
            var changed = new java.util.concurrent.atomic.AtomicBoolean();
            var armed = new java.util.concurrent.atomic.AtomicBoolean();
            var material = SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material");
            var ciphers = SourceConfigCipherProvider.fixed(new SourceConfigCipher(java.util.Base64.getUrlDecoder().decode(material)));
            try (var admin = MongoClients.create(MONGO.getReplicaSetUrl())) {
                var listener = new CommandListener() {
                    @Override public void commandStarted(CommandStartedEvent event) { commands.add(event.getCommandName()); }
                    @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event) {
                        if (event.getCommandName().equals("find") && armed.compareAndSet(false, true)) {
                            admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                                    .append("mode", new Document("times", 1)).append("data", new Document("failCommands", List.of("find"))
                                            .append("errorCode", 112).append("errorLabels", List.of("TransientTransactionError"))));
                        }
                    }
                    @Override public void commandFailed(CommandFailedEvent event) {
                        if (event.getCommandName().equals("find") && changed.compareAndSet(false, true)) {
                            assertThat(domain.intents().compareAndSet(scope, 1, stopped)).isTrue();
                        }
                    }
                };
                try (var client = MongoClients.create(MongoClientSettings.builder()
                        .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(listener).build())) {
                    client.getDatabase("admin").runCommand(new Document("ping", 1));
                    var db = client.getDatabase(database.getName());
                    // Exercise the transaction fallback with a real session and server failpoint.
                    var fallback = org.mockito.Mockito.mock(com.mongodb.client.MongoClient.class, org.mockito.AdditionalAnswers.delegatesTo(client));
                    org.mockito.Mockito.doReturn(org.mockito.Mockito.mock(com.mongodb.connection.ClusterDescription.class))
                            .when(fallback).getClusterDescription();
                    var store = new MongoPipelineIntentStore(fallback, db, scope.clusterId(), new MongoStorageBindingStore(fallback, db, ciphers));
                    commands.clear();
                    try {
                        assertThat(store.loadForActuation(scope.pipelineId())).contains(new PipelineIntentSnapshot(scope, 2, stopped));
                        assertThat(changed).isTrue();
                        assertThat(commands).containsSubsequence("find", "abortTransaction", "find", "commitTransaction");
                        assertThat(java.util.Collections.frequency(commands, "commitTransaction")).isOne();
                    } finally {
                        admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                    }
                }
            }
        });
    }

    @Test
    void publishedBindingCleanupRetainsItsOriginalRevisionAcrossLaterIntents() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            var bindings = store.connectorBindings();
            assertThat(store.compareAndSetExplicitStart(scope, 0, intent(PipelineState.RUNNING, false, false, null))).isTrue();
            var original = store.load("flow").orElseThrow();
            bindings.prepare(original, List.of());
            var published = bindings.publish(original);
            assertThat(published.effectiveIntentRevision()).isEqualTo(1);
            assertThat(published.handoff().phase()).isEqualTo(ConnectorRunBindings.Phase.PUBLISHED);
            assertThatThrownBy(() -> store.compareAndSetExplicitStart(scope, 1,
                    intent(PipelineState.RUNNING, false, false, null))).satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThat(store.compareAndSet(scope, 1, intent(PipelineState.PAUSED, false, false, null))).isTrue();
            assertThatThrownBy(() -> bindings.abort(scope, 1)).satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThatThrownBy(() -> bindings.complete(scope, 2)).satisfies(MongoPipelineIntentStoreIT::fenced);
            bindings.complete(scope, 1);
            bindings.complete(scope, 1);
            assertThat(bindings.load(scope).orElseThrow().handoff()).isNull();
            assertThat(bindings.load(scope).orElseThrow().effectiveIntentRevision()).isEqualTo(1);
        });
    }

    @Test
    void latestIntentAndCoordinatesSurviveReopenWithoutAnyCacheResource() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            var desired = intent(PipelineState.RUNNING, true, true, 7L);
            long before = revision(database);
            assertThat(store.compareAndSet(scope, 0, desired)).isTrue();
            assertThat(store.load("flow")).contains(new PipelineIntentSnapshot(scope, 1, desired));
            assertThat(revision(database)).isEqualTo(before + 1);
            try (var reopened = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                assertThat(reopened.intents().load("flow")).isEqualTo(store.load("flow"));
            }
            assertThat(database.listCollectionNames().into(new ArrayList<>()))
                    .contains("pipeline_intents").doesNotContain("pipeline_desired", "pipeline_state", "cache_identity", "workload_claims", "srs_meta");
        });
    }

    @Test
    void deferredRejectionsExposeOnlyCompleteBoundedDocumentIdentifiers() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            var desired = intent(PipelineState.RUNNING, false, false, null);
            var inputs = new io.tapstate.spi.store.PipelinePreparationInputs(HASH, Map.of(), Map.of(), List.of());
            var valid = Map.<String, Object>of("id", "orders v2/archive:2026", "field", "source[0].tables[1].name");
            assertThat(store.compareAndSetStart(scope, 0, desired, inputs)).isTrue();
            store.failStart(store.pendingStart("flow").orElseThrow(), IoError.DOCUMENT_UNREADABLE, valid);
            assertThat(domain.pipelineDisplayHeaders(List.of("flow"), true).get("flow").startFailureParams())
                    .isEqualTo(valid);
            assertThat(domain.pipelineDisplayHeaders(List.of("flow"), false).get("flow").startFailure()).isEmpty();
            assertThat(domain.pipelineDisplayHeaders(List.of(), true)).isEmpty();

            var rows = SystemCollections.PIPELINE_INTENTS.on(database);
            var filter = new Document("_id", "flow");
            var original = rows.find(filter).first();
            rows.updateOne(filter, new Document("$set", new Document("startFailureParams", new Document("id", "incomplete"))));
            assertThatThrownBy(() -> store.load("flow")).satisfies(MongoPipelineIntentStoreIT::unreadable);
            var malformed = domain.pipelineDisplayHeaders(List.of("flow"), true).get("flow");
            assertThat(malformed.startFailure()).isEmpty();
            assertThat(malformed.intentFailure()).hasValueSatisfying(MongoPipelineIntentStoreIT::unreadable);
            rows.replaceOne(filter, original);

            var mappings = SystemCollections.OPERATOR_GENERATIONS.on(database);
            var currentMapping = mappings.find(filter).first();
            mappings.updateOne(filter, new Document("$set", new Document("stateGeneration", 2L))
                    .append("$unset", new Document("connectorBindings", "")));
            assertThat(domain.pipelineDisplayHeaders(List.of("flow"), true).get("flow").startFailure()).isEmpty();
            mappings.replaceOne(filter, currentMapping);

            assertThat(store.compareAndSetStart(scope, 1, desired, inputs)).isTrue();
            store.failStart(store.pendingStart("flow").orElseThrow(), IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", "mongodb://credential.invalid/private", "field", "revision"));
            var rejection = domain.pipelineDisplayHeaders(List.of("flow"), true).get("flow");
            assertThat(rejection.startFailure()).contains(IoError.DOCUMENT_UNREADABLE);
            assertThat(rejection.startFailureParams()).isEmpty();
            assertThat(SystemCollections.PIPELINE_INTENTS.on(database).find().first())
                    .doesNotContainKey("startFailureParams");
        });
    }

    @Test
    void deferredStartAdmissionKeepsTheLegacyIntentAndFencesTheNewRefusalAcrossReopen() {
        withConfiguration((domain, database, scope) -> {
            var start = intent(PipelineState.RUNNING, false, false, null);
            var inputs = new io.tapstate.spi.store.PipelinePreparationInputs(HASH, Map.of(), Map.of(), List.of());
            assertThat(domain.intents().compareAndSetStart(scope, 0, start, inputs)).isTrue();
            var legacy = domain.intents().pendingStart("flow").orElseThrow();
            assertThat(legacy.intent().startAdmission()).isNull();
            activateStartAdmissionInFixture(database);

            try (var upgraded = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                assertThat(upgraded.intents().pendingStart("flow")).contains(legacy);
                assertThat(upgraded.intents().compareAndSet(scope, 1, intent(PipelineState.STOPPED, false, false, null))).isTrue();
                assertThat(upgraded.intents().compareAndSetStart(scope, 2, start, inputs)).isTrue();
                var original = upgraded.intents().pendingStart("flow").orElseThrow().intent();
                assertThat(original.startAdmission()).isEqualTo(io.tapstate.spi.store.StartAdmission.WAITING);
                assertThat(upgraded.intents().refuseStartBeforeEffects(original, startRefusal())).isTrue();
                assertThat(upgraded.intents().admitStartEffects(original)).isFalse();
            }
            try (var restarted = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                var retained = restarted.intents().load("flow").orElseThrow();
                assertThat(retained.desired()).isEqualTo(start);
                assertThat(retained.startAdmission().refusal()).isEqualTo(startRefusal());
                assertThat(restarted.intents().pendingStart("flow")).isEmpty();
                assertThat(restarted.intents().loadForActuation("flow")).isEmpty();
            }
        });
    }

    @Test
    void aPreparedStartCanOnlyRefuseBeforeEffectsAreAdmitted() {
        withConfiguration((domain, database, scope) -> {
            readyForActuation(domain, database, scope, 0);
            activateStartAdmissionInFixture(database);
            try (var upgraded = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                var store = upgraded.intents();
                var stamped = new DesiredState("flow", PipelineState.RUNNING, HASH, false, null, true, 7L);
                assertThat(store.compareAndSetExplicitStart(scope, 1, stamped)).isTrue();
                var original = store.loadForActuation("flow").orElseThrow();
                assertThat(original.startAdmission()).isEqualTo(io.tapstate.spi.store.StartAdmission.WAITING);
                assertThat(store.admitStartEffects(original)).isTrue();
                assertThat(store.refuseStartBeforeEffects(original, startRefusal())).isFalse();
            }
            try (var restarted = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                var resumed = restarted.intents().loadForActuation("flow").orElseThrow();
                assertThat(resumed.startAdmission()).isEqualTo(io.tapstate.spi.store.StartAdmission.EFFECTS_POSSIBLE);
                assertThat(resumed.desired().rebuiltAtStateEpoch()).isEqualTo(7);
            }
        });
    }

    private static void activateStartAdmissionInFixture(MongoDatabase database) {
        var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
        var key = new Document("_id", "config");
        var schema = schemas.find(key).first();
        schemas.updateOne(key, new Document("$set", MongoStartAdmissionSchema.enablement(schema)));
    }

    private static io.tapstate.core.lifecycle.ObservationFailure startRefusal() {
        return new io.tapstate.core.lifecycle.ObservationFailure(IoError.DOCUMENT_UNREADABLE.code(),
                Map.of("id", "orders", "field", "revision"));
    }

    @Test
    void analyticsRetriesRetainTheOperationAfterAReopenAndLeaveTheNewAttemptPending() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            var start = intent(PipelineState.RUNNING, false, false, null);
            var inputs = new io.tapstate.spi.store.PipelinePreparationInputs(HASH, Map.of(), Map.of(), List.of());
            var at = java.time.Instant.now().minusSeconds(3);
            var initial = new io.tapstate.spi.store.PipelineIntentStore.RunAnalytics(at, false);
            assertThat(store.compareAndSetStart(scope, 0, start, inputs, initial)).isTrue();
            var pending = store.pendingStartForActuation("flow").orElseThrow();
            var attempt = pending.intent().runAttempt();
            assertThat(attempt.retryCount()).isZero();
            store.failStart(pending, IoError.DOCUMENT_UNREADABLE);

            try (var reopened = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                var reopenedIntents = reopened.intents();
                assertThat(reopenedIntents.pendingStart("flow")).isEmpty();
                var failed = reopenedIntents.pendingStartForActuation("flow").orElseThrow();
                assertThat(failed.intent().runAttempt()).isEqualTo(attempt);
                assertThat(failed.rejection().code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                assertThat(failed.rejection().at()).isAfterOrEqualTo(attempt.startedAt());
                var retry = new io.tapstate.spi.store.PipelineIntentStore.RunAnalytics(at.plusSeconds(2), false);
                assertThat(reopenedIntents.compareAndSetStart(scope, 1, start, inputs, retry)).isTrue();
                var retried = reopenedIntents.pendingStartForActuation("flow").orElseThrow();
                assertThat(retried.rejection()).isNull();
                assertThat(retried.intent().runAttempt().operationId()).isEqualTo(attempt.operationId());
                assertThat(retried.intent().runAttempt().attemptId()).isNotEqualTo(attempt.attemptId());
                assertThat(retried.intent().runAttempt().retryCount()).isEqualTo(1);
                assertThat(reopenedIntents.compareAndSetStart(scope, 1, start, inputs, retry)).isFalse();
                assertThat(reopenedIntents.pendingStartForActuation("flow")).contains(retried);
            }
        });
    }

    @Test
    void firstClearAcknowledgmentKeepsTheFailedAttemptForTheNextStart() {
        withConfiguration((domain, database, scope) -> {
            var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
            var config = new Document("_id", "config");
            var schema = schemas.find(config).first();
            var enablement = MongoFirstClearingStopSchema.enablement(scope.clusterId(),
                    MongoFirstClearingStopSchema.componentVersion(schema));
            schemas.updateOne(config, new Document("$set", MongoStartAdmissionSchema.updateBase(schema, enablement)));

            var store = domain.intents();
            var start = intent(PipelineState.RUNNING, false, false, null);
            var inputs = new io.tapstate.spi.store.PipelinePreparationInputs(HASH, Map.of(), Map.of(), List.of());
            var at = java.time.Instant.now().minusSeconds(3);
            var initial = new io.tapstate.spi.store.PipelineIntentStore.RunAnalytics(at, false);
            assertThat(store.compareAndSetStart(scope, 0, start, inputs, initial)).isTrue();
            var pending = store.pendingStartForActuation("flow").orElseThrow();
            var attempt = pending.intent().runAttempt();
            store.failStart(pending, IoError.DOCUMENT_UNREADABLE);

            var stop = intent(PipelineState.STOPPED, true, false, null);
            assertThat(store.compareAndSetClearingStop(scope, 1, stop))
                    .isEqualTo(io.tapstate.spi.store.PipelineIntentStore.ClearingStopWrite.SAVED);
            var clearing = store.pendingFirstClear("flow").orElseThrow();
            store.completeFirstClear(clearing.intent(), true);
            var acknowledged = store.load("flow").orElseThrow();
            assertThat(acknowledged.desired().purgeState()).isFalse();
            assertThat(acknowledged.intentRevision()).isEqualTo(3);

            var retry = new io.tapstate.spi.store.PipelineIntentStore.RunAnalytics(at.plusSeconds(2), false);
            assertThat(store.compareAndSetStart(scope, acknowledged.intentRevision(), start, inputs, retry)).isTrue();
            var retried = store.pendingStartForActuation("flow").orElseThrow().intent().runAttempt();
            assertThat(retried.operationId()).isEqualTo(attempt.operationId());
            assertThat(retried.attemptId()).isNotEqualTo(attempt.attemptId());
            assertThat(retried.retryCount()).isEqualTo(1);
        });
    }

    @Test
    void rejectedDiagnosticValuesKeepTheGenericFailure() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            var desired = intent(PipelineState.RUNNING, false, false, null);
            var inputs = new io.tapstate.spi.store.PipelinePreparationInputs(HASH, Map.of(), Map.of(), List.of());
            long revision = 0;
            for (var params : List.<Map<String, Object>>of(
                    Map.of("id", " ", "field", "revision"),
                    Map.of("id", "a".repeat(257), "field", "revision"),
                    Map.of("id", "\u00e9".repeat(129), "field", "revision"),
                    Map.of("id", "bad\nline", "field", "revision"),
                    Map.of("id", "bad\u2028line", "field", "revision"),
                    Map.of("id", "bad\u2029line", "field", "revision"),
                    Map.of("id", "document", "field", "body:raw=value"),
                    Map.of("id", "document", "field", 1))) {
                assertThat(store.compareAndSetStart(scope, revision++, desired, inputs)).isTrue();
                var pending = store.pendingStart("flow").orElseThrow();
                assertThatThrownBy(() -> store.compareAndSetStart(scope, pending.intent().intentRevision(), desired, inputs))
                        .satisfies(MongoPipelineIntentStoreIT::fenced);
                store.failStart(pending, IoError.DOCUMENT_UNREADABLE, params);
                var rejection = domain.pipelineDisplayHeaders(List.of("flow"), true).get("flow");
                assertThat(rejection.startFailure()).contains(IoError.DOCUMENT_UNREADABLE);
                assertThat(rejection.startFailureParams()).isEmpty();
            }
            assertThat(store.remove(scope, revision)).isTrue();
            assertThat(domain.pipelineDisplayHeaders(List.of("flow"), true).get("flow").startFailure()).isEmpty();
        });
    }

    @Test
    void stopCompletionPermitOrdersTheOriginalStopWithAnExplicitStart() {
        withConfiguration((domain, database, scope) -> {
            readyForActuation(domain, database, scope);
            var store = domain.intents();
            var stop = intent(PipelineState.STOPPED, false, false, null);
            var start = intent(PipelineState.RUNNING, false, true, 1L);
            assertThat(store.compareAndSet(scope, 1, stop)).isTrue();
            var original = store.load("flow").orElseThrow();
            var permit = new io.tapstate.spi.store.StopReservation.StopPermit(2, 2, UUID.randomUUID());
            var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
            var current = schemas.find(new Document("_id", "config")).first();
            assertThat(MongoStartAdmissionSchema.baseVersion(current)).isEqualTo(MongoStopReservation.CONFIG_VERSION);
            schemas.updateOne(current, new Document("$set", MongoStartAdmissionSchema.updateBase(current,
                    new Document("installedVersion", MongoFirstClearingStopSchema.VERSION))));
            assertThatThrownBy(() -> store.acquireStopCompletion(original, permit)).satisfies(MongoPipelineIntentStoreIT::fenced);

            SystemCollections.SCHEMA_MIGRATIONS.on(database).updateOne(new Document("_id", "config"),
                    new Document("$set", MongoStartAdmissionSchema.updateBase(current,
                            new Document("installedVersion", MongoStopReservation.CONFIG_VERSION))));
            assertThat(store.acquireStopCompletion(original, permit)).isTrue();
            assertThat(store.acquireStopCompletion(original, permit)).isTrue();
            assertThat(store.stopCompletionPermit(original)).contains(permit);
            assertThatThrownBy(() -> store.compareAndSetExplicitStart(scope, 2, start))
                    .satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThat(store.load("flow")).contains(original);

            var wrong = new io.tapstate.spi.store.StopReservation.StopPermit(2, 2, UUID.randomUUID());
            assertThat(store.acquireStopCompletion(original, wrong)).isFalse();
            store.releaseStopCompletion(original, wrong);
            assertThat(store.stopCompletionPermit(original)).contains(permit);
            store.releaseStopCompletion(original, permit);
            store.releaseStopCompletion(original, permit);
            assertThat(store.stopCompletionPermit(original)).isEmpty();
            assertThat(store.compareAndSetExplicitStart(scope, 2, start)).isTrue();
            assertThat(store.acquireStopCompletion(original, permit)).isFalse();
            assertThat(store.stopCompletionPermit(original)).isEmpty();
            store.releaseStopCompletion(original, permit);
            assertThat(store.load("flow").orElseThrow().intentRevision()).isEqualTo(3);
            var replacement = store.load("flow").orElseThrow();
            assertThatThrownBy(() -> store.acquireStopCompletion(replacement, permit)).satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThatThrownBy(() -> store.releaseStopCompletion(replacement, permit)).satisfies(MongoPipelineIntentStoreIT::fenced);
        });
    }

    @Test
    void stopThenStartCoalescesIntoOneLatestValueWithTheOriginalOneTimeStamp() {
        withConfiguration((domain, database, scope) -> {
            readyForActuation(domain, database, scope);
            var store = domain.intents();
            assertThat(store.compareAndSet(scope, 1, intent(PipelineState.STOPPED, true, false, null))).isTrue();
            assertThat(store.compareAndSet(scope, 2, intent(PipelineState.RUNNING, true, true, 12L))).isTrue();
            assertThat(store.load("flow")).get().satisfies(snapshot -> {
                assertThat(snapshot.intentRevision()).isEqualTo(3);
                assertThat(snapshot.scope()).isEqualTo(scope);
                assertThat(snapshot.desired().revision()).isEqualTo(HASH);
                assertThat(snapshot.desired().purgeState()).isTrue();
                assertThat(snapshot.desired().reassemble()).isTrue();
                assertThat(snapshot.desired().rebuiltAtStateEpoch()).isEqualTo(12L);
            });
            assertThat(SystemCollections.PIPELINE_INTENTS.on(database).countDocuments()).isOne();
        });
    }

    @Test
    void aRetainedStartChecksTheBindingOnceInsideTheIntentWrite() {
        withConfiguration((domain, database, scope) -> {
            assertThat(domain.intents().compareAndSet(scope, 0, intent(PipelineState.STOPPED, false, false, null))).isTrue();
            String material = SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material");
            var ciphers = SourceConfigCipherProvider.fixed(new SourceConfigCipher(java.util.Base64.getUrlDecoder().decode(material)));
            try (var reads = new MongoCommandWitness(MONGO.getReplicaSetUrl(), database.getName(), "find",
                    SystemCollections.STORAGE_BINDING.collectionName())) {
                var observed = new MongoPipelineIntentStore(reads.client, reads.database, "cluster-a",
                        new MongoStorageBindingStore(reads.client, reads.database, ciphers));
                assertThat(observed.compareAndSet(scope, 1, intent(PipelineState.RUNNING, false, false, null))).isTrue();
                assertThat(reads.confirmedCommands()).as("one authoritative binding snapshot for the intent CAS").isOne();
            }
        });
    }

    @Test
    void retainedStartReadsAndCommitsInFiveCommandsAndRefusesTheRacingRevision() {
        withConfiguration((domain, database, scope) -> {
            completeCachePreparation(database, scope);
            var old = intent(PipelineState.STOPPED, false, false, null);
            assertThat(domain.intents().compareAndSet(scope, 0, old)).isTrue();
            var next = intent(PipelineState.RUNNING, false, true, 3L);
            var inputs = io.tapstate.spi.store.PipelinePreparationInputs.of(scope,
                    (io.tapstate.core.model.PipelineResource) pipeline(), Map.of(), Map.of());
            var commands = new ArrayList<String>();
            var witness = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) { commands.add(event.getCommandName()); }
            };
            var ciphers = SourceConfigCipherProvider.fixed(new SourceConfigCipher(java.util.Base64.getUrlDecoder()
                    .decode(SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material"))));
            try (var client = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(witness).build())) {
                var db = client.getDatabase(database.getName());
                var bindings = new MongoStorageBindingStore(client, db, ciphers);
                var store = new MongoPipelineIntentStore(client, db, scope.clusterId(), bindings);
                var artifacts = new MongoConfigurationArtifactStore(client, db, ciphers);
                long before = revision(database);
                var refused = new TapstateException(IoError.PIPELINE_TABLE_SELECTION_REBUILD_REQUIRED,
                        Map.of("pipeline", scope.pipelineId(), "tables", "input.customers"), null);
                assertThatThrownBy(() -> store.commitRetainedStart(scope, 1, next, inputs, artifacts,
                        () -> { throw refused; })).isSameAs(refused);
                assertThat(commands).containsExactly("aggregate", "abortTransaction");
                assertThat(revision(database)).isEqualTo(before);
                commands.clear();
                assertThat(store.commitRetainedStart(scope, 1, next, inputs, artifacts, () -> {}))
                        .isEqualTo(MongoConfigurationDomain.RetainedStart.SAVED);
                assertThat(commands).containsExactly("aggregate", "update", "update", "update", "commitTransaction");
                long written = revision(database);
                assertThatThrownBy(() -> store.commitRetainedStart(scope, 1, next, inputs, artifacts, () -> {}))
                        .satisfies(MongoPipelineIntentStoreIT::fenced);
                assertThat(revision(database)).isEqualTo(written);
                assertThat(domain.intents().load(scope.pipelineId())).contains(new PipelineIntentSnapshot(scope, 2, next));
            }
        });
    }

    private static void completeCachePreparation(MongoDatabase database, PipelineIntentScope scope) {
        var node = new io.tapstate.spi.store.WorkloadClaimFence(
                new io.tapstate.spi.store.WorkloadClaimKey(scope.clusterId(),
                        io.tapstate.spi.store.WorkloadClaimType.NODE_SESSION, "node-a"),
                new io.tapstate.spi.store.WorkloadOwner("node-a", "boot-a"), 1, 0, 1);
        var preparation = new io.tapstate.spi.store.PipelinePreparation(scope.pipelineId(), scope.stateGeneration(),
                io.tapstate.spi.store.PipelinePreparation.Phase.COMPLETE, scope, UUID.randomUUID().toString(), node);
        SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(new Document("_id", scope.pipelineId()),
                new Document("$set", new Document("cachePreparation", MongoPipelinePreparationFacts.encode(preparation))));
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false", "true,false", "true,true"})
    void retainedResumePreservesBindingAndAdmissionBehavior(boolean reassemble, boolean explicitStart) {
        withConfiguration((domain, database, scope) -> {
            completeCachePreparation(database, scope);
            activateStartAdmissionInFixture(database);
            var start = intent(PipelineState.RUNNING, false, false, null);
            var analytics = new io.tapstate.spi.store.PipelineIntentStore.RunAnalytics(java.time.Instant.now(), false);
            assertThat(domain.intents().compareAndSet(scope, 0, start, analytics)).isTrue();
            var attempt = domain.intents().loadForActuation("flow").orElseThrow().runAttempt();
            assertThat(attempt).isNotNull();
            var paused = intent(PipelineState.PAUSED, false, false, null);
            assertThat(domain.intents().compareAndSet(scope, 1, paused)).isTrue();
            var inputs = io.tapstate.spi.store.PipelinePreparationInputs.of(scope,
                    (io.tapstate.core.model.PipelineResource) pipeline(), Map.of(), Map.of());
            var running = intent(PipelineState.RUNNING, false, reassemble, null);
            var checks = new java.util.concurrent.atomic.AtomicInteger();
            var admitted = new MongoConfigurationDomain.ResumeSources(inputs, id -> {
                throw new AssertionError("Unexpected source conflict for " + id);
            }, unbound -> {
                if (checks.incrementAndGet() == 1) {
                    var retry = new com.mongodb.MongoException("retry the CONFIG attempt");
                    retry.addLabel(com.mongodb.MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
                    throw retry;
                }
            });
            assertThat(domain.commitRetainedResume(scope, 2, running, admitted, explicitStart,
                    io.tapstate.spi.store.PipelineIntentStore.RunAnalytics.NONE, () -> {})).isTrue();
            assertThat(checks.get()).isEqualTo(2);
            var saved = domain.intents().loadForActuation("flow").orElseThrow();
            assertThat(saved.intentRevision()).isEqualTo(3);
            assertThat(saved.runAttempt()).isEqualTo(attempt);
            assertThat(saved.scope()).isEqualTo(scope);
            assertThat(saved.desired()).isEqualTo(running);
            var bindings = domain.intents().connectorBindings().load(scope);
            if (explicitStart) {
                assertThat(saved.startAdmission()).isEqualTo(io.tapstate.spi.store.StartAdmission.WAITING);
                assertThat(bindings.orElseThrow().handoff().phase()).isEqualTo(ConnectorRunBindings.Phase.REQUESTED);
                assertThat(bindings.orElseThrow().handoff().intentRevision()).isEqualTo(3);
            } else {
                assertThat(saved.startAdmission()).isNull();
                assertThat(bindings).isEmpty();
            }
        });
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void retainedResumeRefusesMissingSourceOrForeignDirectScope(boolean missing) {
        withConfiguration((domain, database, scope) -> {
            var source = new SourceResource("physical", null, "mysql", Map.of("host", "example.invalid"),
                    io.tapstate.core.model.SourceMode.CDC, List.of(io.tapstate.core.model.TableRef.literal("orders")), null, null);
            domain.artifacts().create(source);
            var pipeline = (io.tapstate.core.model.PipelineResource) new DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: [{id: physical, srs: false}]
                    """);
            assertThat(domain.artifacts().replace("flow", HASH, pipeline)).isEqualTo(ArtifactMutation.REPLACED);
            completeCachePreparation(database, scope);
            var hash = CanonicalHash.of(pipeline);
            assertThat(domain.intents().compareAndSet(scope, 0, new DesiredState("flow", PipelineState.PAUSED, hash))).isTrue();
            var original = domain.intents().load("flow");
            var other = new PipelineIntentScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation(),
                    "flow", scope.stateGeneration() + 1);
            var inputs = io.tapstate.spi.store.PipelinePreparationInputs.of(missing ? scope : other, pipeline,
                    Map.of(source.id(), source), Map.of(source.id(), java.util.Set.of("orders")));
            assertThat(inputs.directChannels()).hasSize(1);
            if (missing) assertThat(domain.artifacts().delete(source.id(), CanonicalHash.of(source))).isEqualTo(ArtifactMutation.DELETED);
            var conflicts = new ArrayList<String>();
            var admitted = new MongoConfigurationDomain.ResumeSources(inputs, id -> {
                conflicts.add(id);
                return new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            }, unbound -> {});
            assertThatThrownBy(() -> domain.commitRetainedResume(scope, 1, new DesiredState("flow", PipelineState.RUNNING, hash),
                    admitted, false, io.tapstate.spi.store.PipelineIntentStore.RunAnalytics.NONE, () -> {}))
                    .isInstanceOf(TapstateException.class);
            assertThat(conflicts).isEqualTo(missing ? List.of("physical") : List.of());
            assertThat(domain.intents().load("flow")).isEqualTo(original);
        });
    }

    @Test
    void retainedResumeRechecksAliasedSourcesOnTransactionRetry() {
        withConfiguration((domain, database, scope) -> {
            var source = new SourceResource("physical", null, "mysql", Map.of("host", "example.invalid"),
                    io.tapstate.core.model.SourceMode.CDC, List.of(io.tapstate.core.model.TableRef.literal("orders")), null, null);
            var expanded = new SourceResource(source.id(), null, source.connector(), source.config(), source.mode(),
                    List.of(io.tapstate.core.model.TableRef.literal("orders"), io.tapstate.core.model.TableRef.literal("customers")), null, null);
            domain.artifacts().create(source);
            var pipeline = (io.tapstate.core.model.PipelineResource) new DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: [{id: physical, as: reader, srs: true}]
                    """);
            assertThat(domain.artifacts().replace("flow", HASH, pipeline)).isEqualTo(ArtifactMutation.REPLACED);
            completeCachePreparation(database, scope);
            var hash = CanonicalHash.of(pipeline);
            var paused = new DesiredState("flow", PipelineState.PAUSED, hash);
            assertThat(domain.intents().compareAndSet(scope, 0, paused)).isTrue();
            var original = domain.intents().load("flow");
            var before = revision(database);
            var priorMapping = mapping(database);
            var commands = new ArrayList<String>();
            var edits = new ArrayList<ArtifactMutation>();
            var running = new DesiredState("flow", PipelineState.RUNNING, hash);
            var inputs = io.tapstate.spi.store.PipelinePreparationInputs.of(scope, pipeline, Map.of(source.id(), source),
                    Map.of("reader", java.util.Set.of("orders")));
            var conflicts = new ArrayList<String>();
            var refusal = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            // Commit the edit on a separate session after the first snapshot read, before the revision CAS.
            MongoCommandObservation.COLLECTIONS.set((name, collection) -> {
                commands.add(name + ":" + collection);
                if (edits.isEmpty() && name.equals("update") && collection.equals("configuration_version")) {
                    edits.add(java.util.concurrent.CompletableFuture.supplyAsync(() ->
                            domain.artifacts().replace(source.id(), CanonicalHash.of(source), expanded)).join());
                }
            });
            try {
                var admitted = new MongoConfigurationDomain.ResumeSources(inputs, id -> {
                    conflicts.add(id);
                    return refusal;
                }, unbound -> {});
                assertThatThrownBy(() -> domain.commitRetainedResume(scope, 1, running, admitted, false,
                        io.tapstate.spi.store.PipelineIntentStore.RunAnalytics.NONE, () -> {})).isSameAs(refusal);
                assertThat(conflicts).containsExactly(source.id());
            } finally {
                MongoCommandObservation.COLLECTIONS.remove();
            }
            assertThat(edits).containsExactly(ArtifactMutation.REPLACED);
            assertThat(commands).containsSubsequence("find:pipeline_intents", "update:configuration_version",
                    "abortTransaction:", "find:pipeline_intents", "update:configuration_version", "find:sources",
                    "abortTransaction:").doesNotContain("update:pipeline_intents", "commitTransaction:");
            assertThat(domain.intents().load("flow")).isEqualTo(original);
            assertThat(mapping(database)).isEqualTo(priorMapping);
            assertThat(revision(database)).isEqualTo(before + 1);
            var current = io.tapstate.spi.store.PipelinePreparationInputs.of(scope, pipeline, Map.of(source.id(), expanded),
                    Map.of("reader", java.util.Set.of("orders", "customers")));
            assertThat(domain.commitRetainedResume(scope, 1, running, new MongoConfigurationDomain.ResumeSources(current, id -> refusal, unbound -> {}),
                    false, io.tapstate.spi.store.PipelineIntentStore.RunAnalytics.NONE, () -> {})).isTrue();
            assertThat(domain.intents().load("flow")).contains(new PipelineIntentSnapshot(scope, 2, running));
            assertThat(domain.intents().connectorBindings().load(scope)).isEmpty();
        });
    }

    @Test
    void retainedStartResolvesTheSourceArtifactBehindAnAliasInTheIntentTransaction() {
        withConfiguration((domain, database, scope) -> {
            var source = new SourceResource("physical", null, "mysql", Map.of("host", "example.invalid"),
                    io.tapstate.core.model.SourceMode.CDC, List.of(io.tapstate.core.model.TableRef.literal("orders")), null, null);
            domain.artifacts().create(source);
            var pipeline = (io.tapstate.core.model.PipelineResource) new DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: [{id: physical, as: reader, srs: true}]
                    """);
            assertThat(domain.artifacts().replace("flow", HASH, pipeline)).isEqualTo(io.tapstate.spi.store.ArtifactMutation.REPLACED);
            completeCachePreparation(database, scope);
            var hash = CanonicalHash.of(pipeline);
            assertThat(domain.intents().compareAndSet(scope, 0, new DesiredState("flow", PipelineState.STOPPED, hash))).isTrue();
            var next = new DesiredState("flow", PipelineState.RUNNING, hash);
            var inputs = io.tapstate.spi.store.PipelinePreparationInputs.of(scope, pipeline, Map.of(source.id(), source),
                    Map.of("reader", java.util.Set.of("orders")));
            var wrong = new io.tapstate.spi.store.PipelinePreparationInputs(hash, Map.of("reader", "0".repeat(64)),
                    inputs.selectedTables(), inputs.directChannels());
            assertThatThrownBy(() -> domain.commitRetainedStart(scope, 1, next, wrong, () -> {}, () -> {}))
                    .satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThat(domain.commitRetainedStart(scope, 1, next, inputs, () -> {}, () -> {}))
                    .isEqualTo(MongoConfigurationDomain.RetainedStart.SAVED);
            assertThat(domain.intents().load(scope.pipelineId())).contains(new PipelineIntentSnapshot(scope, 2, next));
        });
    }

    @Test
    void startSnapshotCannotReadAValidPipelineFromTheWrongCollection() {
        withConfiguration((domain, database, scope) -> {
            var row = SystemCollections.PIPELINES.on(database).findOneAndDelete(new Document("_id", scope.pipelineId()));
            SystemCollections.SOURCES.on(database).insertOne(row);
            assertThatThrownBy(() -> domain.startSnapshot(scope.pipelineId())).satisfies(MongoPipelineIntentStoreIT::unreadable);
        });
    }

    @Test
    void staleRevisionOrArtifactHashCannotOverwriteTheLatestIntentOrAdvanceVersions() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            var desired = intent(PipelineState.RUNNING, false, false, null);
            assertThat(store.compareAndSet(scope, 0, desired)).isTrue();
            long before = revision(database); Document mapping = mapping(database);
            assertThat(store.compareAndSet(scope, 0, intent(PipelineState.STOPPED, true, false, null))).isFalse();
            var staleHash = new DesiredState("flow", PipelineState.STOPPED, "old-artifact-hash", true);
            assertThat(store.compareAndSet(scope, 1, staleHash)).isFalse();
            assertThat(store.compareAndSetClearingStop(scope, 1, staleHash))
                    .isEqualTo(io.tapstate.spi.store.PipelineIntentStore.ClearingStopWrite.VERSION_CONFLICT);
            assertThat(store.load("flow")).contains(new PipelineIntentSnapshot(scope, 1, desired));
            assertThat(revision(database)).isEqualTo(before);
            assertThat(mapping(database)).isEqualTo(mapping);
        });
    }

    @Test
    void retainedControlUsesTheExactRunAtTheExpectedIntentRevision() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            String assembly = "a".repeat(64);
            var running = new DesiredState("flow", PipelineState.RUNNING, HASH, false, assembly, false);
            assertThat(store.compareAndSet(scope, 0, running)).isTrue();
            var edited = new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: flow\nsource: []\n"
                    + "settings: { read_mode: snapshot_only }\n");
            assertThat(CanonicalHash.of(edited)).isNotEqualTo(HASH);
            assertThat(domain.artifacts().replace("flow", HASH, edited)).isEqualTo(io.tapstate.spi.store.ArtifactMutation.REPLACED);

            long before = revision(database);
            var pause = new DesiredState("flow", PipelineState.PAUSED, HASH, false, assembly, false);
            var wrongAssembly = new DesiredState("flow", PipelineState.PAUSED, HASH, false, null, false);
            assertThat(store.compareAndSet(scope, 0, pause)).isFalse();
            assertThat(store.compareAndSet(scope, 1, wrongAssembly)).isFalse();
            assertThat(store.load("flow")).contains(new PipelineIntentSnapshot(scope, 1, running));
            assertThat(revision(database)).isEqualTo(before);

            assertThat(store.compareAndSet(scope, 1, pause)).isTrue();
            assertThat(store.compareAndSet(scope, 2, pause)).isFalse();
            assertThat(store.compareAndSet(scope, 2,
                    new DesiredState("flow", PipelineState.STOPPED, HASH, false, assembly, false))).isTrue();
        });
    }

    @Test
    void twoIndependentClientsCanPublishOnlyOneSuccessorOfAnObservedRevision() {
        withConfiguration((domain, database, scope) -> {
            assertThat(domain.intents().compareAndSet(scope, 0, intent(PipelineState.RUNNING, false, false, null))).isTrue();
            long before = revision(database);
            try (var other = MongoConfigurationDomain.open(settings(database), "cluster-a"); var executor = Executors.newFixedThreadPool(2)) {
                var ready = new CountDownLatch(2); var start = new CountDownLatch(1);
                var a = executor.submit(() -> { ready.countDown(); assertThat(start.await(10, TimeUnit.SECONDS)).isTrue();
                    return domain.intents().compareAndSet(scope, 1, intent(PipelineState.STOPPED, true, false, null)); });
                var b = executor.submit(() -> { ready.countDown(); assertThat(start.await(10, TimeUnit.SECONDS)).isTrue();
                    return other.intents().compareAndSet(scope, 1, intent(PipelineState.PAUSED, false, false, null)); });
                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue(); start.countDown();
                assertThat(List.of(a.get(20, TimeUnit.SECONDS), b.get(20, TimeUnit.SECONDS))).containsExactlyInAnyOrder(true, false);
            }
            assertThat(domain.intents().load("flow")).get().extracting(PipelineIntentSnapshot::intentRevision).isEqualTo(2L);
            assertThat(revision(database)).isEqualTo(before + 1);
            assertThat(SystemCollections.PIPELINE_INTENTS.on(database).countDocuments()).isOne();
        });
    }

    @Test
    void removingAnAbsentIntentAlsoPreventsADelayedFirstWriterFromRevivingIt() {
        withConfiguration((domain, database, scope) -> {
            assertThat(domain.intents().remove(scope, 0)).isTrue();
            assertThat(domain.intents().compareAndSet(scope, 0, intent(PipelineState.RUNNING, false, false, null)))
                    .as("an earlier never-written observation cannot revive a removed intent").isFalse();
            assertThat(domain.intents().load("flow")).contains(new PipelineIntentSnapshot(scope, 1, null));
            assertThat(domain.intents().pipelineIds()).isEmpty();
        });
    }

    @Test
    void deletionRetainsASmallRevisionMarkerAndRejectsEarlierWritersAfterRecreation() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            assertThat(store.compareAndSet(scope, 0, intent(PipelineState.RUNNING, false, false, null))).isTrue();
            assertThat(store.remove(scope, 1)).isTrue();
            var deleted = store.load("flow").orElseThrow();
            assertThat(deleted.deleted()).isTrue(); assertThat(deleted.intentRevision()).isEqualTo(2);
            assertThat(store.pipelineIds()).isEmpty();
            assertThat(SystemCollections.PIPELINE_INTENTS.on(database).find().first())
                    .doesNotContainKeys("targetState", "revision", "assemblyRevision", "purgeState", "reassemble", "rebuiltAtStateEpoch");
            long before = revision(database);
            assertThat(store.remove(scope, 2)).isTrue(); assertThat(revision(database)).isEqualTo(before);
            assertThat(store.compareAndSet(scope, 0, intent(PipelineState.STOPPED, true, false, null))).isFalse();
            assertThat(store.compareAndSet(scope, 2, intent(PipelineState.RUNNING, false, false, null))).isTrue();
            assertThat(store.compareAndSet(scope, 1, intent(PipelineState.STOPPED, true, false, null))).isFalse();
            assertThat(store.load("flow")).get().extracting(PipelineIntentSnapshot::intentRevision).isEqualTo(3L);
        });
    }

    @Test
    void callerCannotChooseADifferentIncarnationForTheCurrentBinding() {
        withConfiguration((domain, database, scope) -> {
            var wrong = new PipelineIntentScope(scope.clusterId(), scope.bindingVersion(), UUID.randomUUID().toString(),
                    scope.pipelineId(), scope.stateGeneration());
            var originalMapping = mapping(database); long before = revision(database);
            assertThatThrownBy(() -> domain.intents().compareAndSet(wrong, 0, intent(PipelineState.RUNNING, false, false, null)))
                    .satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThat(SystemCollections.PIPELINE_INTENTS.on(database).countDocuments()).isZero();
            assertThat(mapping(database)).isEqualTo(originalMapping);
            assertThat(revision(database)).isEqualTo(before);
        });
    }

    @Test
    void aStoredDifferentIncarnationCannotBeReadRetargetedOrRemovedByAnOrdinaryCommand() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            assertThat(store.compareAndSet(scope, 0, intent(PipelineState.RUNNING, false, false, null))).isTrue();
            SystemCollections.PIPELINE_INTENTS.on(database).updateOne(new Document("_id", "flow"),
                    new Document("$set", new Document("cacheIncarnation", UUID.randomUUID().toString())));
            var stored = SystemCollections.PIPELINE_INTENTS.on(database).find().first();
            var originalMapping = mapping(database); long before = revision(database);
            assertThat(store.pipelineIds()).containsExactly("flow");
            assertThatThrownBy(() -> store.load("flow")).satisfies(MongoPipelineIntentStoreIT::unreadable);
            assertThatThrownBy(() -> store.compareAndSet(scope, 1, intent(PipelineState.STOPPED, true, false, null)))
                    .satisfies(MongoPipelineIntentStoreIT::unreadable);
            assertThatThrownBy(() -> store.remove(scope, 1)).satisfies(MongoPipelineIntentStoreIT::unreadable);
            assertThat(SystemCollections.PIPELINE_INTENTS.on(database).find().first()).isEqualTo(stored);
            assertThat(mapping(database)).isEqualTo(originalMapping); assertThat(revision(database)).isEqualTo(before);
        });
    }

    @Test
    void anOrdinaryCommandCannotAdoptAnotherStoredGenerationAtTheSameRevision() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            assertThat(store.compareAndSet(scope, 0, intent(PipelineState.RUNNING, false, false, null))).isTrue();
            SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(new Document("_id", "flow"),
                    new Document("$set", new Document("stateGeneration", 2L)));
            var next = new PipelineIntentScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation(), "flow", 2);
            var before = SystemCollections.PIPELINE_INTENTS.on(database).find().first();
            long version = revision(database); var originalMapping = mapping(database);
            assertThatThrownBy(() -> store.compareAndSet(next, 1, intent(PipelineState.STOPPED, true, false, null)))
                    .satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThatThrownBy(() -> store.remove(next, 1)).satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThat(SystemCollections.PIPELINE_INTENTS.on(database).find().first()).isEqualTo(before);
            assertThat(mapping(database)).isEqualTo(originalMapping); assertThat(revision(database)).isEqualTo(version);
        });
    }

    @Test
    void missingRecoveryAuthorityCannotBeReconstructedFromAnExistingIntentOrCallerScope() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            assertThat(store.compareAndSet(scope, 0, intent(PipelineState.RUNNING, false, false, null))).isTrue();
            SystemCollections.STORAGE_RECOVERY.on(database).deleteMany(new Document());
            var before = SystemCollections.PIPELINE_INTENTS.on(database).find().first();
            var originalMapping = mapping(database); long version = revision(database);
            assertThatThrownBy(() -> store.load("flow")).satisfies(MongoPipelineIntentStoreIT::unreadable);
            assertThatThrownBy(() -> store.compareAndSet(scope, 1, intent(PipelineState.STOPPED, true, false, null)))
                    .satisfies(MongoPipelineIntentStoreIT::unreadable);
            assertThatThrownBy(() -> store.remove(scope, 1)).satisfies(MongoPipelineIntentStoreIT::unreadable);
            assertThat(SystemCollections.STORAGE_RECOVERY.on(database).countDocuments()).isZero();
            assertThat(SystemCollections.PIPELINE_INTENTS.on(database).find().first()).isEqualTo(before);
            assertThat(mapping(database)).isEqualTo(originalMapping); assertThat(revision(database)).isEqualTo(version);
        });
    }

    @Test
    void staleBindingGenerationAndNonActiveMappingAreNeverSilentlyRetargeted() {
        withConfiguration((domain, database, scope) -> {
            var store = domain.intents();
            for (var wrong : List.of(new PipelineIntentScope("cluster-b", 1, scope.cacheIncarnation(), "flow", 1),
                    new PipelineIntentScope("cluster-a", 2, scope.cacheIncarnation(), "flow", 1),
                    new PipelineIntentScope("cluster-a", 1, scope.cacheIncarnation(), "flow", 2))) {
                assertThatThrownBy(() -> store.compareAndSet(wrong, 0, intent(PipelineState.RUNNING, false, false, null)))
                        .satisfies(MongoPipelineIntentStoreIT::fenced);
            }
            SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(new Document("_id", "flow"),
                    new Document("$set", new Document("phase", "REBUILDING").append("operationId", "recovery-a")));
            assertThatThrownBy(() -> store.compareAndSet(scope, 0, intent(PipelineState.RUNNING, false, false, null)))
                    .satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThat(store.load("flow")).isEmpty();
        });
    }

    @Test
    void postWriteLossOfOriginalAuthorityRollsBackIntentMappingAndGlobalVersion() {
        withConfiguration((domain, database, scope) -> {
            var checks = new AtomicInteger(); long before = revision(database); Document mapping = mapping(database);
            var guarded = domain.intents().guardedBy(() -> {
                if (checks.incrementAndGet() == 2) throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            });
            assertThatThrownBy(() -> guarded.compareAndSet(scope, 0, intent(PipelineState.RUNNING, false, false, null)))
                    .satisfies(MongoPipelineIntentStoreIT::fenced);
            assertThat(domain.intents().load("flow")).isEmpty();
            assertThat(revision(database)).isEqualTo(before); assertThat(mapping(database)).isEqualTo(mapping);
        });
    }

    @Test
    void aRealTransactionRetryRechecksTheOriginalGuardInsteadOfCreatingANewContext() {
        for (boolean injectFailure : List.of(false, true)) {
            withConfiguration((domain, database, scope) -> {
                var failedUpdates = new AtomicInteger(); var startedUpdates = new AtomicInteger(); var checks = new AtomicInteger();
                var witness = new CommandListener() {
                    @Override public void commandStarted(CommandStartedEvent event) {
                        if (event.getCommandName().equals("update")) startedUpdates.incrementAndGet();
                    }
                    @Override public void commandFailed(CommandFailedEvent event) {
                        if (event.getCommandName().equals("update")) failedUpdates.incrementAndGet();
                    }
                };
                try (var admin = MongoClients.create(MONGO.getReplicaSetUrl());
                        var observed = MongoClients.create(MongoClientSettings.builder().applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl()))
                                .addCommandListener(witness).build())) {
                    admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                            .append("mode", injectFailure ? new Document("times", 1) : "off")
                            .append("data", new Document("failCommands", List.of("update")).append("errorCode", 112)
                                    .append("errorLabels", List.of("TransientTransactionError"))));
                    try {
                        long before = revision(database);
                        String material = SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material");
                        var ciphers = SourceConfigCipherProvider.fixed(new SourceConfigCipher(java.util.Base64.getUrlDecoder().decode(material)));
                        var observedDatabase = observed.getDatabase(database.getName());
                        var originalBindings = new MongoStorageBindingStore(observed, observedDatabase, ciphers);
                        var guarded = new MongoPipelineIntentStore(observed, observedDatabase, "cluster-a", originalBindings).guardedBy(() -> {
                            checks.incrementAndGet();
                            if (failedUpdates.get() > 0) throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
                        });
                        if (injectFailure) {
                            assertThatThrownBy(() -> guarded.compareAndSet(scope, 0, intent(PipelineState.RUNNING, false, false, null)))
                                    .satisfies(MongoPipelineIntentStoreIT::fenced);
                            assertThat(failedUpdates.get()).isOne(); assertThat(startedUpdates.get()).isOne();
                            assertThat(checks.get()).isGreaterThanOrEqualTo(2); assertThat(revision(database)).isEqualTo(before);
                            assertThat(domain.intents().load("flow")).isEmpty();
                        } else {
                            assertThat(guarded.compareAndSet(scope, 0, intent(PipelineState.RUNNING, false, false, null))).isTrue();
                            assertThat(failedUpdates.get()).isZero(); assertThat(startedUpdates.get()).isEqualTo(2);
                            assertThat(checks.get()).isGreaterThanOrEqualTo(2); assertThat(revision(database)).isEqualTo(before + 1);
                            assertThat(domain.intents().load("flow")).isPresent();
                        }
                    } finally {
                        admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                    }
                }
            });
        }
    }

    @Test
    void corruptIntentBodiesRemainInTheIdProjectionButAreNeverDefaultedOrOverwritten() {
        for (String field : List.of("reassemble", "rebuiltAtStateEpoch", "cacheIncarnation", "intentRevision")) {
            withConfiguration((domain, database, scope) -> {
                assertThat(domain.intents().compareAndSet(scope, 0, intent(PipelineState.RUNNING, false, false, null))).isTrue();
                SystemCollections.PIPELINE_INTENTS.on(database).updateOne(new Document(), new Document("$set", new Document(field, field.equals("cacheIncarnation") ? 7L : "raw-secret-sentinel")));
                long before = revision(database);
                assertThat(domain.intents().pipelineIds()).containsExactly("flow");
                assertThatThrownBy(() -> domain.intents().load("flow")).satisfies(MongoPipelineIntentStoreIT::unreadable);
                assertThatThrownBy(() -> domain.intents().compareAndSet(scope, 1, intent(PipelineState.STOPPED, true, false, null)))
                        .satisfies(MongoPipelineIntentStoreIT::unreadable);
                assertThat(revision(database)).isEqualTo(before);
            });
        }
    }

    @Test
    void batchedReadForActuationReadsMultiplePipelinesInOneAggregateAndIsolatesFailures() {
        withConfiguration((domain, database, scope) -> {
            var cacheScope = new io.tapstate.spi.store.CacheBusinessScope(
                    scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation());
            var scopeB = new PipelineIntentScope(cacheScope.clusterId(), cacheScope.bindingVersion(), cacheScope.cacheIncarnation(), "flow-b", 1);
            var scopeC = new PipelineIntentScope(cacheScope.clusterId(), cacheScope.bindingVersion(), cacheScope.cacheIncarnation(), "flow-c", 1);
            var scopeUnprepared = new PipelineIntentScope(cacheScope.clusterId(), cacheScope.bindingVersion(), cacheScope.cacheIncarnation(), "flow-unprepared", 1);
            var scopeFenced = new PipelineIntentScope(cacheScope.clusterId(), cacheScope.bindingVersion(), cacheScope.cacheIncarnation(), "flow-fenced", 1);
            var hashes = new java.util.HashMap<String, String>();
            hashes.put("flow", HASH);
            for (String extra : List.of("flow-b", "flow-c", "flow-unprepared", "flow-fenced")) {
                var parsed = new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: " + extra + "\nsource: []\n");
                domain.artifacts().create(parsed);
                hashes.put(extra, CanonicalHash.of(parsed));
            }
            readyForActuation(domain, database, scope, 0, hashes.get("flow"));
            readyForActuation(domain, database, scopeB, 0, hashes.get("flow-b"));
            readyForActuation(domain, database, scopeC, 0, hashes.get("flow-c"));
            readyForActuation(domain, database, scopeFenced, 0, hashes.get("flow-fenced"));
            assertThat(domain.intents().compareAndSet(scopeUnprepared, 0,
                    new DesiredState("flow-unprepared", PipelineState.RUNNING, hashes.get("flow-unprepared"), false, "assembly-a", false, null))).isTrue();
            // Deleting the pipeline artifact while intent and mapping remain forces PIPELINE_INTENT_FENCED for flow-fenced alone.
            SystemCollections.PIPELINES.on(database).deleteOne(new Document("_id", "flow-fenced"));

            var store = domain.intents();
            // Warm up structure inspection before profiling.
            var singleA = store.readForActuation("flow").orElseThrow();
            var singleB = store.readForActuation("flow-b").orElseThrow();
            var singleC = store.readForActuation("flow-c").orElseThrow();

            database.runCommand(new Document("profile", 0));
            database.getCollection("system.profile").drop();
            database.runCommand(new Document("profile", 2));
            Map<String, java.util.Optional<io.tapstate.spi.store.PipelineIntentStore.ActuationReading>> batched;
            try {
                batched = store.readForActuation(List.of("flow", "flow-b", "flow-c", "flow-unprepared", "flow-missing", "flow-fenced"));
            } finally {
                database.runCommand(new Document("profile", 0));
            }

            long clusterAggregates = 0;
            long intentAggregates = 0;
            for (var entry : database.getCollection("system.profile").find(new Document("op", "command"))) {
                var command = entry.get("command", Document.class);
                if (command == null) continue;
                Object aggregate = command.get("aggregate");
                if (SystemCollections.CONFIG_CLUSTER_IDENTITY.collectionName().equals(aggregate)) clusterAggregates++;
                if (SystemCollections.PIPELINE_INTENTS.collectionName().equals(aggregate)) intentAggregates++;
            }
            assertThat(clusterAggregates).as("one batched CONFIG aggregate covers all pipelines").isEqualTo(1);
            assertThat(intentAggregates).as("no per-pipeline actuation aggregates inside batch").isZero();
            assertThat(batched.get("flow")).contains(singleA);
            assertThat(batched.get("flow-b")).contains(singleB);
            assertThat(batched.get("flow-c")).contains(singleC);
            assertThat(batched.get("flow-unprepared")).isEmpty();
            assertThat(batched.get("flow-missing")).isEmpty();
            assertThat(batched).doesNotContainKey("flow-fenced");
            assertThatThrownBy(() -> store.readForActuation("flow-fenced")).satisfies(MongoPipelineIntentStoreIT::fenced);
        });
    }

    @Test
    void missingMappingOrConfigurationVersionRefusesWithoutCreatingReplacementFacts() {
        for (var missing : List.of(SystemCollections.OPERATOR_GENERATIONS, SystemCollections.CONFIGURATION_VERSION)) {
            withConfiguration((domain, database, scope) -> {
                missing.on(database).deleteMany(new Document());
                assertThatThrownBy(() -> domain.intents().compareAndSet(scope, 0, intent(PipelineState.RUNNING, false, false, null)))
                        .satisfies(MongoPipelineIntentStoreIT::unreadable);
                assertThat(domain.intents().load("flow")).isEmpty(); assertThat(missing.on(database).countDocuments()).isZero();
            });
        }
    }

    private static DesiredState intent(PipelineState target, boolean purge, boolean reassemble, Long epoch) {
        return new DesiredState("flow", target, HASH, purge, "assembly-a", reassemble, epoch);
    }
    private static io.tapstate.core.model.Resource pipeline() { return new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: flow\nsource: []\n"); }
    private static DesiredState readyForActuation(MongoConfigurationDomain domain, MongoDatabase database, PipelineIntentScope scope) {
        return readyForActuation(domain, database, scope, 0);
    }
    private static DesiredState readyForActuation(MongoConfigurationDomain domain, MongoDatabase database, PipelineIntentScope scope,
            long expectedRevision) {
        return readyForActuation(domain, database, scope, expectedRevision, HASH);
    }
    private static DesiredState readyForActuation(MongoConfigurationDomain domain, MongoDatabase database, PipelineIntentScope scope,
            long expectedRevision, String hash) {
        var node = new io.tapstate.spi.store.WorkloadClaimFence(
                new io.tapstate.spi.store.WorkloadClaimKey(scope.clusterId(), io.tapstate.spi.store.WorkloadClaimType.NODE_SESSION, "node-a"),
                new io.tapstate.spi.store.WorkloadOwner("node-a", "boot-a"), 1, 0, 1);
        var preparation = new io.tapstate.spi.store.PipelinePreparation(scope.pipelineId(), scope.stateGeneration(),
                io.tapstate.spi.store.PipelinePreparation.Phase.COMPLETE, scope, UUID.randomUUID().toString(), node);
        SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(new Document("_id", scope.pipelineId()),
                new Document("$set", new Document("cachePreparation", MongoPipelinePreparationFacts.encode(preparation))));
        var desired = new DesiredState(scope.pipelineId(), PipelineState.RUNNING, hash, false, "assembly-a", false, null);
        assertThat(domain.intents().compareAndSet(scope, expectedRevision, desired)).isTrue();
        return desired;
    }

    private static long revision(MongoDatabase database) { return SystemCollections.CONFIGURATION_VERSION.on(database).find().first().getLong("revision"); }
    private static Document mapping(MongoDatabase database) { return SystemCollections.OPERATOR_GENERATIONS.on(database).find(new Document("_id", "flow")).first(); }
    private static void fenced(Throwable failure) { assertThat(failure).isInstanceOfSatisfying(TapstateException.class,
            error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED)); }
    private static void unreadable(Throwable failure) { assertThat(failure).isInstanceOfSatisfying(TapstateException.class, error -> {
        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE); assertThat(error.getCause()).isNull();
        assertThat(error.getMessage()).doesNotContain("raw-secret-sentinel");
    }); }
    private static MongoConnectionSettings settings(MongoDatabase database) { return new MongoConnectionSettings(MONGO.getReplicaSetUrl(database.getName()), null, Duration.ofSeconds(5)); }
    private static void withConfiguration(Scenario scenario) {
        try (var admin = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var database = admin.getDatabase("config_intent_" + UUID.randomUUID().toString().replace("-", ""));
            try (var domain = MongoConfigurationBootstrap.prepare(settings(database), "cluster-a", "installation-a", "setup-a", 1)) {
                var cache = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, "mongodb://cache.invalid/cache", "cache", null);
                var master = new SourceResource(StorageBinding.defaultSourceId(StorageBinding.Mode.OP), null, "mongodb",
                        Map.of("uri", "mongodb://master.invalid/master"), null, null, null, null);
                domain.bindings().commit(new StorageSetupScope("cluster-a", "installation-a", "setup-a", 1), StorageBinding.Mode.OP, cache, master);
                domain.artifacts().create(pipeline());
                var cacheScope = domain.bindings().cachePreparation().orElseThrow().businessScope();
                var scope = new PipelineIntentScope(cacheScope.clusterId(), cacheScope.bindingVersion(), cacheScope.cacheIncarnation(), "flow", 1);
                scenario.run(domain, database, scope);
            } catch (Exception failure) { throw new AssertionError(failure); }
            finally { database.drop(); }
        }
    }
    @FunctionalInterface private interface Scenario { void run(MongoConfigurationDomain domain, MongoDatabase database, PipelineIntentScope scope) throws Exception; }
}
