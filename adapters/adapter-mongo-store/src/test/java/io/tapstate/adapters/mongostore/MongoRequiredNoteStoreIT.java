package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.RequiredNoteOrigin;
import io.tapstate.spi.store.RequiredNoteCarry;
import io.tapstate.spi.store.RequiredNoteScope;
import io.tapstate.spi.store.RequiredNoteStore;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real configuration-domain witnesses for note deletion, clear generations and fixed-context CAS. */
@RequiresDocker
class MongoRequiredNoteStoreIT {
    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @Test void pipelineOriginPreparationPreservesForeignOriginCollationAndDamageRefusal() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var scope = f.initialize(pipeline("p1", 1));
            var originRows = SystemCollections.PDK_NOTE_ORIGINS.on(f.database);
            var stored = originRows.find().first();
            var id = stored.get("_id", Document.class);
            stored.put("_id", new Document(id).append("namespace", id.getString("namespace").toUpperCase(java.util.Locale.ROOT)));
            String name = originRows.getNamespace().getCollectionName();
            originRows.drop();
            f.database.createCollection(name, new com.mongodb.client.model.CreateCollectionOptions().collation(
                    com.mongodb.client.model.Collation.builder().locale("en").collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
            originRows.insertOne(stored);
            assertThat(f.notes.prepareOrigin(scope, origin("same-connection"))).isEqualTo(origin("same-connection"));
            SystemCollections.PDK_NOTE_SCOPES.on(f.database).updateOne(new Document("_id", scopeMetadata(f, scope).get("_id")),
                    new Document("$set", new Document("originGeneration", 0L)));
            var before = scopeMetadata(f, scope);
            assertThatThrownBy(() -> f.notes.prepareOrigin(scope, origin("same-connection")))
                    .satisfies(MongoRequiredNoteStoreIT::unreadable);
            assertThat(scopeMetadata(f, scope)).isEqualTo(before);
        });
    }

    @Test void pipelineOriginPreparationHasABoundedSameSnapshotCommandBudget() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var scope = f.notes.initialize(pipeline("p1", 1));
            for (int sibling = 0; sibling < 100; sibling++) {
                f.pipelineGeneration("sibling-" + sibling, 1);
                f.initialize(pipeline("sibling-" + sibling, 1));
            }
            var commands = new ArrayList<String>();
            var settings = com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                    .addCommandListener(new com.mongodb.event.CommandListener() {
                        @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) { commands.add(event.getCommandName()); }
                    }).build();
            try (var client = MongoClients.create(settings)) {
                client.getDatabase("admin").runCommand(new Document("ping", 1));
                var notes = new MongoRequiredNoteStore(client, client.getDatabase(f.database.getName()), f.cipher());
                commands.clear();
                assertThat(notes.prepareOrigin(scope, origin("same-connection"))).isEqualTo(origin("same-connection"));
                System.out.println("PIPELINE_ORIGIN_FIRST " + commands);
                assertThat(commands).hasSize(7);
                commands.clear();
                assertThat(notes.prepareOrigin(scope, origin("same-connection"))).isEqualTo(origin("same-connection"));
                System.out.println("PIPELINE_ORIGIN_AGAIN " + commands);
                assertThat(commands).hasSize(4);
                assertThat(scopeMetadata(f, scope)).containsEntry("writeFence", 2L).containsEntry("originGeneration", 1L);
            }
        });
    }

    @org.junit.jupiter.api.RepeatedTest(2)
    void readingTheMysqlReaderIdentityRecoversOneUnsentCheckout() {
        withNotes(f -> {
            var scope = f.initialize(chain("reader-identity"));
            assertThat(f.notes.compareAndSet(scope, "SERVER_NAME", 0, bytes("original-reader"), false)).isTrue();
            var resume = new java.util.concurrent.atomic.AtomicReference<Runnable>();
            var failedCheckouts = new AtomicInteger();
            var commands = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var settings = com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                    .applyToConnectionPoolSettings(pool -> pool.addConnectionPoolListener(new com.mongodb.event.ConnectionPoolListener() {
                        @Override public void connectionCheckOutFailed(com.mongodb.event.ConnectionCheckOutFailedEvent event) {
                            failedCheckouts.incrementAndGet();
                            resume.get().run();
                        }
                    })).addCommandListener(new com.mongodb.event.CommandListener() {
                        @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) { commands.add(event.getCommandName()); }
                    });
            try (var client = MongoClients.create(settings.build())) {
                var notes = new MongoRequiredNoteStore(client, client.getDatabase(f.database.getName()), f.cipher());
                var expected = notes.read(scope, "SERVER_NAME");
                var pool = notePool(client);
                resume.set(() -> poolMethod(pool, "ready", new Class<?>[0], new Object[0]));
                commands.clear();
                poolMethod(pool, "invalidate", new Class<?>[]{Throwable.class}, new Object[]{null});
                var result = new java.util.concurrent.atomic.AtomicReference<io.tapstate.spi.store.RequiredNoteValue>();
                var failure = org.assertj.core.api.Assertions.catchThrowable(() -> result.set(notes.read(scope, "SERVER_NAME")));
                assertThat(failedCheckouts).hasValue(1);
                assertThat(notes.read(scope, "SERVER_NAME")).isEqualTo(expected);
                assertThat(commands).doesNotContain("insert", "update", "findAndModify", "delete");
                assertThat(failure).isNull();
                assertThat(result.get()).isEqualTo(expected);
            }
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "first-checkout,false", "twice,false", "guard,false", "owner,false", "deadline,false", "ordinary-write,false",
            "twice,true", "guard,true", "owner,true", "deadline,true"})
    void aReadRecoversOnlyOneCheckoutWithinItsOriginalAuthority(String stage, boolean readValue) {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var scope = f.initialize(stage.equals("owner") ? pipeline("p1", 1) : chain("pool-recovery"));
            var before = scopeMetadata(f, scope);
            var resume = new java.util.concurrent.atomic.AtomicReference<Runnable>();
            var pause = new java.util.concurrent.atomic.AtomicReference<Runnable>();
            var failures = new AtomicInteger();
            var active = new AtomicBoolean(true);
            var delayed = new AtomicBoolean();
            var secondClear = new AtomicBoolean();
            var commands = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var settings = com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                    .applyToConnectionPoolSettings(pool -> pool.addConnectionPoolListener(new com.mongodb.event.ConnectionPoolListener() {
                        @Override public void connectionCheckOutFailed(com.mongodb.event.ConnectionCheckOutFailedEvent event) {
                            failures.incrementAndGet();resume.get().run();
                            if (stage.equals("guard")) active.set(false);
                            if (stage.equals("owner")) f.pipelineGeneration("p1", 2);
                            if (stage.equals("deadline")) java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(600));
                        }
                    })).addCommandListener(new com.mongodb.event.CommandListener() {
                        @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                            commands.add(event.getCommandName());
                        }
                        @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event) {
                            if (!event.getCommandName().equals("find")) return;
                            if (stage.equals("twice") && failures.get() == 1 && secondClear.compareAndSet(false, true)) pause.get().run();
                            if (stage.equals("deadline") && delayed.compareAndSet(false, true))
                                java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(500));
                        }
                    });
            if (stage.equals("deadline")) settings.timeout(1000, TimeUnit.MILLISECONDS);
            try (var client = MongoClients.create(settings.build())) {
                client.getDatabase("admin").runCommand(new Document("ping", 1));
                var pool = notePool(client);
                resume.set(() -> poolMethod(pool, "ready", new Class<?>[0], new Object[0]));
                pause.set(() -> poolMethod(pool, "invalidate", new Class<?>[]{Throwable.class}, new Object[]{null}));
                var notes = new MongoRequiredNoteStore(client, client.getDatabase(f.database.getName()), f.cipher())
                        .guardedBy(() -> { if (!active.get()) throw scopeFailure(); });
                commands.clear();pause.get().run();
                var opened = new java.util.concurrent.atomic.AtomicReference<RequiredNoteScope>();
                long began = System.nanoTime();
                var failure = org.assertj.core.api.Assertions.catchThrowable(() -> {
                    if (stage.equals("ordinary-write")) notes.compareAndSet(scope, "late", 0, bytes("refused"), false);
                    else if (readValue) notes.read(scope, "SERVER_NAME");
                    else opened.set(notes.open(scope.owner()));
                });
                assertThat(failures).hasValue(stage.equals("twice") ? 2 : 1);
                if (stage.equals("first-checkout")) {
                    assertThat(failure).isNull();
                    assertThat(opened.get()).isEqualTo(scope);
                    assertThat(commands).containsExactly("find", "find", "commitTransaction");
                } else if (stage.equals("guard") || stage.equals("owner")) {
                    scopeUnavailable(failure);
                    assertThat(opened.get()).isNull();
                    if (stage.equals("guard")) assertThat(commands).isEmpty();
                } else {
                    assertThat(failure).isInstanceOfSatisfying(TapstateException.class, coded -> {
                        assertThat(coded.code()).isEqualTo(IoError.STORE_UNAVAILABLE);
                        if (!stage.equals("deadline")) assertThat(coded.args()).containsEntry("detail", "MongoConnectionPoolClearedException");
                        else assertThat(coded.args().get("detail").toString()).startsWith("MongoOperationTimeoutException");
                    });
                    assertThat(opened.get()).isNull();
                    if (stage.equals("deadline")) assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began)).isLessThan(1800);
                }
                assertThat(scopeMetadata(f, scope)).isEqualTo(before);
                assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isZero();
            }
        });
    }

    @Test void anUnknownReadCommitDoesNotReplayTheRecoveredOpenCallback() {
        withNotes(f -> {
            var scope = f.initialize(chain("commit-recovery"));
            var before = scopeMetadata(f, scope);
            String app = "note-commit-" + UUID.randomUUID();
            var resume = new java.util.concurrent.atomic.AtomicReference<Runnable>();
            var failures = new AtomicInteger();
            var finds = new AtomicInteger();
            var commits = new AtomicInteger();
            var settings = com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                    .applicationName(app).timeout(750, TimeUnit.MILLISECONDS)
                    .applyToConnectionPoolSettings(pool -> pool.addConnectionPoolListener(new com.mongodb.event.ConnectionPoolListener() {
                        @Override public void connectionCheckOutFailed(com.mongodb.event.ConnectionCheckOutFailedEvent event) {
                            failures.incrementAndGet();resume.get().run();
                        }
                    })).addCommandListener(new com.mongodb.event.CommandListener() {
                        @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                            if (event.getCommandName().equals("find")) finds.incrementAndGet();
                            if (event.getCommandName().equals("commitTransaction")) commits.incrementAndGet();
                        }
                    }).build();
            try (var client = MongoClients.create(settings)) {
                client.getDatabase("admin").runCommand(new Document("ping", 1));
                var pool = notePool(client);
                resume.set(() -> poolMethod(pool, "ready", new Class<?>[0], new Object[0]));
                var notes = new MongoRequiredNoteStore(client, client.getDatabase(f.database.getName()), f.cipher());
                var data = new Document("failCommands", List.of("commitTransaction")).append("appName", app)
                        .append("writeConcernError", new Document("code", 64).append("errmsg", "test commit reply lost"))
                        .append("blockConnection", true).append("blockTimeMS", 100);
                f.admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", "alwaysOn").append("data", data));
                try {
                    poolMethod(pool, "invalidate", new Class<?>[]{Throwable.class}, new Object[]{null});
                    assertThatThrownBy(() -> notes.open(scope.owner())).isInstanceOfSatisfying(TapstateException.class,
                            coded -> assertThat(coded.code()).isEqualTo(IoError.STORE_UNAVAILABLE));
                } finally {
                    f.admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                }
                assertThat(failures).hasValue(1);
                assertThat(finds).hasValue(2);
                assertThat(commits.get()).isGreaterThan(1);
                assertThat(scopeMetadata(f, scope)).isEqualTo(before);
            }
        });
    }

    private static Object notePool(MongoClient client) {
        try {
            var delegate = driverField(client, "delegate");
            var cluster = driverField(delegate, "cluster");
            var server = ((java.util.concurrent.atomic.AtomicReference<?>) driverField(cluster, "server")).get();
            return driverField(server, "connectionPool");
        } catch (ReflectiveOperationException failure) { throw new AssertionError(failure); }
    }
    private static Object driverField(Object owner, String field) throws ReflectiveOperationException {
        var value = owner.getClass().getDeclaredField(field);value.setAccessible(true);return value.get(owner);
    }
    private static void poolMethod(Object pool, String method, Class<?>[] types, Object[] args) {
        try {
            var call = pool.getClass().getMethod(method, types);call.setAccessible(true);call.invoke(pool, args);
        } catch (ReflectiveOperationException failure) { throw new AssertionError(failure); }
    }

    @Test void pipelineAndGlobalNoteScopesShareOneSnapshotWithoutWeakeningOwnerChecks() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var primary = f.initialize(pipeline("p1", 1));
            var shared = f.initialize(global());
            var commands = new ArrayList<String>();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    commands.add(event.getCommandName());
                }
            };
            try (var observed = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                    .addCommandListener(listener).build())) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                var store = new MongoRequiredNoteStore(observed, observed.getDatabase(f.database.getName()), f.cipher());
                commands.clear();
                assertThat(store.open(primary.owner())).isEqualTo(primary);
                assertThat(store.open(shared.owner())).isEqualTo(shared);
                assertThat(commands).containsExactly("find", "find", "find", "commitTransaction",
                        "find", "find", "commitTransaction");
                commands.clear();
                assertThat(store.openPipelineScopes(primary.owner(), shared.owner()))
                        .isEqualTo(new RequiredNoteStore.PipelineScopes(primary, shared));
                assertThat(commands).containsExactly("aggregate");
                commands.clear();
                assertThat(store.origin(primary)).isEqualTo(origin("same-connection"));
                assertThat(commands).containsExactly("aggregate");
                f.pipelineGeneration("p1", 2);
                assertThatThrownBy(() -> store.origin(primary)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
                assertThatThrownBy(() -> store.openPipelineScopes(primary.owner(),shared.owner()))
                        .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
                System.out.println("PIPELINE_NOTE_SCOPES original_commands=7 combined_commands=1 old_generation_rejected=true");
            }
        });
    }

    @Test
    void repeatedClearsRetainTheOriginalConnectionBeyondTheBoxedLongCache() {
        withNotes(f -> {
            var scope = f.initialize(chain("long-lived"));
            for (int count = 0; count < 128; count++) scope = f.notes.clear(scope, false);
            assertThat(scope.generation()).isEqualTo(129);
            assertThat(f.notes.compareAndSet(scope, "key", 0, bytes("current-generation"), false)).isTrue();
            assertThat(f.notes.read(scope, "key").bytes()).containsExactly(bytes("current-generation"));
        });
    }

    @Test
    void localArtifactMarkerRemainsBoundToTheExactOriginalAndSurvivesClear() {
        withNotes(f -> {
            var scope = f.initialize(chain("retained-artifact"));
            var original = f.notes.origin(scope);
            assertThat(f.notes.localArtifactReady(scope, original)).isFalse();
            assertThatThrownBy(() -> f.notes.markLocalArtifactReady(scope, origin("different-connection")))
                    .satisfies(MongoRequiredNoteStoreIT::originMismatch);

            f.notes.markLocalArtifactReady(scope, original);
            f.notes.markLocalArtifactReady(scope, original);
            var next = f.notes.clear(scope, false);
            assertThat(f.notes.localArtifactReady(next, original)).isTrue();
            assertThat(f.notes.origin(next)).isEqualTo(original);
            assertThatThrownBy(() -> f.notes.localArtifactReady(scope, original))
                    .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
        });
    }

    @Test
    void artifactBindingCopiesOriginalNotesWithoutMutatingTheirOwner() {
        withNotes(f -> {
            var previous = f.initialize(chain("old-artifact"));
            var candidateOwner = chain("next-artifact");
            f.notes.initialize(candidateOwner);
            var original = f.notes.origin(previous);
            var replacement = new RequiredNoteOrigin(original.connectorId(), "b".repeat(64), original.settings());
            assertThat(f.notes.compareAndSet(previous, "position", 0, bytes("from-source"), false)).isTrue();
            assertThat(f.notes.compareAndSet(previous, "removed", 0, bytes("deleted"), false)).isTrue();
            assertThat(f.notes.compareAndSet(previous, "removed", 1, null, true)).isTrue();

            var candidate = f.notes.prepareArtifactBinding(candidateOwner, replacement, previous);
            assertThat(f.notes.prepareArtifactBinding(candidateOwner, replacement, previous)).isEqualTo(candidate);
            assertThat(f.notes.origin(candidate)).isEqualTo(replacement);
            assertThat(f.notes.localArtifactReady(candidate, replacement)).isTrue();
            assertThat(f.notes.read(candidate, "position").bytes()).containsExactly(bytes("from-source"));
            assertThat(f.notes.read(candidate, "removed").present()).isFalse();
            assertThat(f.notes.read(candidate, "removed").revision()).isEqualTo(1);
            assertThat(f.notes.read(previous, "removed").revision()).isEqualTo(2);
            assertThat(f.notes.origin(previous)).isEqualTo(original);
            assertThatThrownBy(() -> f.notes.prepareArtifactBinding(candidateOwner, original, previous))
                    .satisfies(MongoRequiredNoteStoreIT::originMismatch);
            assertThatThrownBy(() -> f.notes.prepareArtifactBinding(previous.owner(), replacement, previous))
                    .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
        });
    }

    @Test
    void keyDeletionRetainsTheRevisionAndNoOldPayloadOrEventArchive() {
        withNotes(f -> {
            RequiredNoteScope scope = f.initialize(global());
            assertThat(f.notes.read(scope, "key").revision()).isZero();
            assertThat(f.notes.compareAndSet(scope, "key", 0, bytes("private-note-sentinel"), false)).isTrue();
            var stored = SystemCollections.PDK_NOTES.on(f.database).find().first();
            assertThat(stored.toJson()).doesNotContain("private-note-sentinel");
            assertThat(f.notes.read(scope, "key").bytes()).containsExactly(bytes("private-note-sentinel"));
            assertThat(f.notes.compareAndSet(scope, "key", 1, null, false)).isTrue();
            var deleted = f.notes.read(scope, "key");
            assertThat(deleted.revision()).isEqualTo(2);
            assertThat(deleted.bytes()).isNull();
            Document tombstone = SystemCollections.PDK_NOTES.on(f.database).find().first();
            assertThat(tombstone).containsEntry("deleted", true).containsEntry("revision", 2L).doesNotContainKey("value");
            assertThat(f.notes.compareAndSet(scope, "key", 1, bytes("late"), false)).isFalse();
            assertThat(f.notes.compareAndSet(scope, "key", 0, bytes("late-absence"), false)).isFalse();
            assertThat(f.notes.compareAndSet(scope, "key", 2, bytes("new"), false)).isTrue();
            assertThat(f.notes.read(scope, "key").revision()).isEqualTo(3);
            assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isEqualTo(1);
            assertThat(SystemCollections.CONFIGURATION_VERSION.on(f.database).find().first().getLong("revision")).isZero();
            assertThat(f.database.listCollectionNames().into(new ArrayList<>()))
                    .doesNotContain("operator_state", "workload_claims", "srs_meta", "sessions");
        });
    }

    @Test
    void deletingANeverWrittenKeyStillBlocksAPreviouslyCapturedAbsentRevision() {
        withNotes(f -> {
            var scope = f.initialize(global());
            assertThat(f.notes.compareAndSet(scope, "absent", 0, null, false)).isTrue();
            assertThat(f.notes.read(scope, "absent").revision()).isEqualTo(1);
            assertThat(f.notes.compareAndSet(scope, "absent", 0, bytes("stale"), false)).isFalse();
        });
    }

    @Test
    void clearRefusesOldTokensAndReclamationCannotDeleteAnotherScopeOrNewGeneration() {
        withNotes(f -> {
            var old = f.initialize(global());
            var neighbor = f.initialize(chain("neighbor"));
            f.notes.compareAndSet(old, "key", 0, bytes("old"), false);
            f.notes.compareAndSet(neighbor, "key", 0, bytes("neighbor"), false);
            var current = f.notes.clear(old, false);
            assertThat(current.generation()).isEqualTo(2);
            assertThatThrownBy(() -> f.notes.read(old, "key")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> f.notes.compareAndSet(old, "late", 0, bytes("late"), false))
                    .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> f.notes.clear(old, false)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(f.notes.read(current, "key").revision()).isZero();
            f.notes.compareAndSet(current, "key", 0, bytes("current"), false);
            assertThat(f.notes.reclaimBefore(current)).isEqualTo(1);
            assertThat(f.notes.reclaimBefore(current)).isZero();
            assertThat(f.notes.read(current, "key").bytes()).containsExactly(bytes("current"));
            assertThat(f.notes.read(neighbor, "key").bytes()).containsExactly(bytes("neighbor"));
        });
    }

    @Test
    void aDelayedCleanupUsesItsCapturedUpperBoundAfterANewerClear() {
        withNotes(f -> {
            var one = f.initialize(global());
            f.notes.compareAndSet(one, "key", 0, bytes("one"), false);
            var two = f.notes.clear(one, false);
            f.notes.compareAndSet(two, "key", 0, bytes("two"), false);
            var three = f.notes.clear(two, false);
            f.notes.compareAndSet(three, "key", 0, bytes("three"), false);
            assertThat(f.notes.reclaimBefore(two)).isEqualTo(1);
            assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isEqualTo(2);
            assertThat(f.notes.reclaimBefore(three)).isEqualTo(1);
            assertThat(f.notes.read(three, "key").bytes()).containsExactly(bytes("three"));
        });
    }

    @Test
    void sharedRemoveAndClearKeepPrivateCarryBarriersAfterContentReclamation() {
        withNotes(f -> {
            var owner = pipeline("p1", 1);
            f.pipelineGeneration("p1", 1);
            var privateScope = f.initialize(owner);
            f.notes.compareAndSet(privateScope, "slot", 0, bytes("private"), false);
            var shared = f.initialize(chain("physical"));
            assertThat(f.notes.carryBlocked(shared, "slot")).isFalse();
            f.notes.compareAndSet(shared, "slot", 0, bytes("shared"), false);
            assertThat(f.notes.compareAndSet(shared, "slot", 1, null, true)).isTrue();
            assertThat(f.notes.carryBlocked(shared, "slot")).isTrue();
            assertThat(f.notes.compareAndSet(shared, "slot", 0, bytes("stale-private-copy"), false)).isFalse();
            var cleared = f.notes.clear(shared, true);
            assertThat(f.notes.carryBlocked(cleared, "other")).isTrue();
            assertThat(f.notes.reclaimBefore(cleared)).isEqualTo(1);
            assertThat(f.notes.read(privateScope, "slot").bytes()).containsExactly(bytes("private"));
            assertThat(SystemCollections.PDK_NOTE_MIGRATIONS.on(f.database).countDocuments()).isEqualTo(2);
            assertThat(f.notes.read(cleared, "slot").bytes()).isNull();
        });
    }

    @Test
    void twoClientsRacingTheSameRevisionHaveOneWinner() {
        withNotes(f -> {
            var scope = f.initialize(global());
            try (MongoClient otherClient = MongoClients.create(MONGO.getReplicaSetUrl());
                    var executor = Executors.newFixedThreadPool(2)) {
                var other = new MongoRequiredNoteStore(otherClient, otherClient.getDatabase(f.database.getName()), f.cipher());
                for (int round = 0; round < 6; round++) {
                    String key = "race_" + round;
                    CountDownLatch start = new CountDownLatch(1);
                    var first = executor.submit(() -> {
                        if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start not released");
                        return f.notes.compareAndSet(scope, key, 0, bytes("first"), false);
                    });
                    var second = executor.submit(() -> {
                        if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start not released");
                        return other.compareAndSet(scope, key, 0, bytes("second"), false);
                    });
                    start.countDown();
                    assertThat(List.of(first.get(20, TimeUnit.SECONDS), second.get(20, TimeUnit.SECONDS)))
                            .containsExactlyInAnyOrder(true, false);
                    assertThat(f.notes.read(scope, key).revision()).isEqualTo(1);
                }
            }
        });
    }

    @Test
    void aPausedCommandCannotAdoptTheScopeCreatedByClear() {
        withNotes(f -> {
            var original = f.initialize(global());
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            try (var executor = Executors.newSingleThreadExecutor()) {
                var paused = f.paused(entered, release);
                var old = executor.submit(() -> paused.compareAndSet(original, "key", 0, bytes("old"), false));
                try {
                    assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
                    var current = f.notes.clear(original, false);
                    f.notes.compareAndSet(current, "key", 0, bytes("current"), false);
                    release.countDown();
                    assertThatThrownBy(() -> old.get(20, TimeUnit.SECONDS))
                            .hasCauseInstanceOf(TapstateException.class)
                            .satisfies(error -> scopeUnavailable(error.getCause()));
                    assertThat(f.notes.read(current, "key").bytes()).containsExactly(bytes("current"));
                } finally {
                    release.countDown();
                }
            }
        });
    }

    @Test
    void aPausedCommandCannotRefreshItsExpectedRevisionAfterADelete() {
        withNotes(f -> {
            var scope = f.initialize(global());
            f.notes.compareAndSet(scope, "key", 0, bytes("original"), false);
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            try (var executor = Executors.newSingleThreadExecutor()) {
                var paused = f.paused(entered, release);
                var old = executor.submit(() -> paused.compareAndSet(scope, "key", 1, bytes("stale"), false));
                try {
                    assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
                    f.notes.compareAndSet(scope, "key", 1, null, false);
                    release.countDown();
                    assertThat(old.get(20, TimeUnit.SECONDS)).isFalse();
                    assertThat(f.notes.read(scope, "key").revision()).isEqualTo(2);
                    assertThat(f.notes.read(scope, "key").bytes()).isNull();
                } finally {
                    release.countDown();
                }
            }
        });
    }

    @Test
    void pipelineOwnerReplacementFencesOldCommandsWithoutLosingNecessaryNotes() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var firstOwner = pipeline("p1", 1);
            var old = f.initialize(firstOwner);
            f.notes.compareAndSet(old, "identity", 0, bytes("external-id"), false);
            f.pipelineGeneration("p1", 2);
            assertThatThrownBy(() -> f.notes.compareAndSet(old, "identity", 1, bytes("old"), false))
                    .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> f.notes.read(old, "identity")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            var current = f.notes.open(pipeline("p1", 2));
            assertThat(current.generation()).isEqualTo(old.generation());
            assertThat(f.notes.read(current, "identity").bytes()).containsExactly(bytes("external-id"));
            assertThat(f.notes.compareAndSet(current, "identity", 1, bytes("current"), false)).isTrue();
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.database).countDocuments()).isEqualTo(1);
        });
    }

    @Test
    void ordinaryOpenDoesNotCreateMissingScopesOrAcceptAnotherBinding() {
        withNotes(f -> {
            assertThatThrownBy(() -> f.notes.open(global())).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.database).countDocuments()).isZero();
            assertThatThrownBy(() -> f.initialize(new RequiredNoteOwner(2, "pdk.global-state",
                    RequiredNoteOwner.Kind.GLOBAL, "cluster-a", 0))).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> f.initialize(new RequiredNoteOwner(1, "pdk.global-state",
                    RequiredNoteOwner.Kind.GLOBAL, "cluster-b", 0))).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> f.initialize(pipeline("missing", 1)))
                    .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.database).countDocuments()).isZero();
        });
    }

    @Test
    void missingKeyRefusesNoteMutationAndClearWithoutMintingAnotherKey() {
        withNotes(f -> {
            var scope = f.initialize(global());
            f.notes.compareAndSet(scope, "identity", 0, bytes("retained"), false);
            SystemCollections.CLUSTER_KEYS.on(f.database).deleteMany(new Document());
            assertThatThrownBy(() -> f.notes.compareAndSet(scope, "identity", 1, null, false))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(StoreError.SOURCE_CONFIG_KEYRING_INVALID));
            assertThatThrownBy(() -> f.notes.clear(scope, true)).isInstanceOf(TapstateException.class);
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.database).find().first().getLong("generation")).isEqualTo(1);
            assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isEqualTo(1);
            assertThat(SystemCollections.CLUSTER_KEYS.on(f.database).countDocuments()).isZero();
        });
    }

    @Test
    void ciphertextCannotBeTransplantedToAnotherKeyAndErrorsExposeNoPayload() {
        withNotes(f -> {
            var scope = f.initialize(global());
            f.notes.compareAndSet(scope, "one", 0, bytes("secret-note-sentinel"), false);
            f.notes.compareAndSet(scope, "two", 0, bytes("second"), false);
            var records = SystemCollections.PDK_NOTES.on(f.database);
            Document first = records.find(new Document("_id.key", "one")).first();
            records.updateOne(new Document("_id.key", "two"),
                    new Document("$set", new Document("value", first.getString("value"))));
            assertThatThrownBy(() -> f.notes.read(scope, "two"))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(error.args()).containsExactlyEntriesOf(Map.of("id", "required-note", "field", "value"));
                        assertThat(error.getCause()).isNull();
                    });
        });
    }

    @Test
    void cleanupFailureLeavesThePublishedGenerationUsableAndCanBeRetriedExactly() {
        withNotes(f -> {
            var old = f.initialize(global());
            f.notes.compareAndSet(old, "key", 0, bytes("old"), false);
            var current = f.notes.clear(old, true);
            f.notes.compareAndSet(current, "key", 0, bytes("current"), false);
            f.admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                    .append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("delete")).append("errorCode", 13)));
            try {
                assertThatThrownBy(() -> f.notes.reclaimBefore(current)).isInstanceOf(TapstateException.class);
            } finally {
                f.admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
            }
            assertThat(f.notes.read(current, "key").bytes()).containsExactly(bytes("current"));
            assertThat(f.notes.carryBlocked(current, "other")).isTrue();
            assertThat(f.notes.reclaimBefore(current)).isEqualTo(1);
            assertThat(f.notes.read(current, "key").bytes()).containsExactly(bytes("current"));
        });
    }

    @Test
    void anUnboundConfigurationCannotPrepareFormalNoteScopes() {
        withNotes(f -> {
            SystemCollections.CONFIG_CLUSTER_IDENTITY.on(f.database).updateOne(new Document("_id", "cluster"),
                    new Document("$set", new Document("bindingVersion", 0L)));
            assertThatThrownBy(() -> f.initialize(global())).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> new RequiredNoteOwner(0, "pdk.global-state", RequiredNoteOwner.Kind.GLOBAL,
                    "cluster-a", 0)).isInstanceOf(IllegalArgumentException.class);
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.database).countDocuments()).isZero();
        });
    }

    @Test
    void closingADriveDuringAnInFlightWriteAbortsTheConfigurationTransaction() {
        withNotes(f -> {
            var scope = f.initialize(global());
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicBoolean active = new AtomicBoolean(true);
            var guarded = f.paused(entered, release).guardedBy(() -> {
                if (!active.get()) throw scopeFailure();
            });
            try (var executor = Executors.newSingleThreadExecutor()) {
                var pending = executor.submit(() -> guarded.compareAndSet(scope, "key", 0, bytes("late"), false));
                try {
                    assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
                    active.set(false);
                    release.countDown();
                    assertThatThrownBy(() -> pending.get(20, TimeUnit.SECONDS))
                            .hasCauseInstanceOf(TapstateException.class).satisfies(error -> scopeUnavailable(error.getCause()));
                    assertThat(f.notes.read(scope, "key").revision()).isZero();
                    assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isZero();
                } finally {
                    release.countDown();
                }
            }
        });
    }

    @Test
    void aDriverTransactionRetryRechecksTheOriginalExecutionGuard() {
        withNotes(f -> {
            var scope = f.initialize(global());
            AtomicInteger checks = new AtomicInteger();
            var guarded = f.notes.guardedBy(() -> {
                if (checks.incrementAndGet() > 1) throw scopeFailure();
            });
            f.admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                    .append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("update")).append("errorCode", 112)
                            .append("errorLabels", List.of("TransientTransactionError"))));
            try {
                assertThatThrownBy(() -> guarded.compareAndSet(scope, "key", 0, bytes("stale-retry"), false))
                        .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            } finally {
                f.admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
            }
            assertThat(checks.get()).isEqualTo(2);
            assertThat(f.notes.read(scope, "key").revision()).isZero();
            assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isZero();
        });
    }

    @Test
    void addingAGuardCannotRemoveAnEarlierLifecycleCheck() {
        withNotes(f -> {
            var scope = f.initialize(global());
            var closed = f.notes.guardedBy(() -> { throw scopeFailure(); });
            var additional = closed.guardedBy(() -> {});
            assertThatThrownBy(() -> additional.read(scope, "key")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
        });
    }

    @Test
    void aRetiringPipelineCannotUseItsOldOrdinaryNoteHandle() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var owner = new RequiredNoteOwner(1, "pdk.state.p1.capture.src", RequiredNoteOwner.Kind.PIPELINE, "p1", 1);
            var scope = f.initialize(owner);
            assertThat(f.notes.compareAndSet(scope, "key", 0, bytes("retained"), false)).isTrue();
            SystemCollections.OPERATOR_GENERATIONS.on(f.database).updateOne(new Document("_id", "p1"),
                    new Document("$set", new Document("phase", "RETIRING").append("operationId", "delete-a")));
            assertThatThrownBy(() -> f.notes.read(scope, "key")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> f.notes.compareAndSet(scope, "key", 1, bytes("late"), false))
                    .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isEqualTo(1);
        });
    }

    @Test
    void anOrdinaryNoteWriteCannotRepairAMissingMappingFence() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var scope = f.initialize(new RequiredNoteOwner(1, "pdk.state.p1.capture.src", RequiredNoteOwner.Kind.PIPELINE, "p1", 1));
            assertThat(f.notes.compareAndSet(scope, "key", 0, bytes("retained"), false)).isTrue();
            SystemCollections.OPERATOR_GENERATIONS.on(f.database).updateOne(new Document("_id", "p1"),
                    new Document("$unset", new Document("noteWriteFence", "")));
            Document damaged = SystemCollections.OPERATOR_GENERATIONS.on(f.database).find().first();
            Document retained = SystemCollections.PDK_NOTES.on(f.database).find().first();
            assertThatThrownBy(() -> f.notes.compareAndSet(scope, "key", 1, bytes("late"), false))
                    .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(SystemCollections.OPERATOR_GENERATIONS.on(f.database).find().first()).isEqualTo(damaged);
            assertThat(SystemCollections.PDK_NOTES.on(f.database).find().first()).isEqualTo(retained);
        });
    }

    @Test
    void malformedActiveMappingsCannotAuthorizeOrdinaryNoteReadsOrWrites() {
        for (Document change : List.of(new Document("phase", List.of("ACTIVE")), new Document("stateGeneration", 1),
                new Document("operationId", 7), new Document("noteWriteFence", 2), new Document("noteWriteFence", -1L))) {
            withNotes(f -> {
                f.pipelineGeneration("p1", 1);
                var scope = f.initialize(new RequiredNoteOwner(1, "pdk.state.p1.capture.src", RequiredNoteOwner.Kind.PIPELINE, "p1", 1));
                assertThat(f.notes.compareAndSet(scope, "key", 0, bytes("retained"), false)).isTrue();
                SystemCollections.OPERATOR_GENERATIONS.on(f.database).updateOne(new Document("_id", "p1"),
                        new Document("$set", change));
                Document damaged = SystemCollections.OPERATOR_GENERATIONS.on(f.database).find().first();
                Document retained = SystemCollections.PDK_NOTES.on(f.database).find().first();
                assertThatThrownBy(() -> f.notes.read(scope, "key")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
                assertThatThrownBy(() -> f.notes.compareAndSet(scope, "key", 1, bytes("late"), false))
                        .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
                assertThat(SystemCollections.OPERATOR_GENERATIONS.on(f.database).find().first()).isEqualTo(damaged);
                assertThat(SystemCollections.PDK_NOTES.on(f.database).find().first()).isEqualTo(retained);
            });
        }
    }

    @Test
    void aPreparedSharedCarryCanReadWhileThePrivatePipelineRebuildsOrRetires() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var source = f.initialize(pipeline("p1", 1));
            f.notes.compareAndSet(source, "late-key", 0, bytes("original"), false);
            var shared = f.initialize(chain("c1"));
            var carry = new RequiredNoteCarry(shared, source);
            assertThatThrownBy(() -> f.notes.readCarried(carry, "late-key")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(f.notes.prepareCarry(carry)).isEqualTo(carry);
            assertThat(f.notes.prepareCarry(carry)).isEqualTo(carry);
            assertThat(SystemCollections.PDK_NOTE_CARRIES.on(f.database).countDocuments()).isEqualTo(1);
            assertThat(f.notes.carries(shared)).containsExactly(carry);
            f.pipelineGeneration("p1", 2);
            assertThatThrownBy(() -> f.notes.read(source, "late-key")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(f.notes.readCarried(carry, "late-key").bytes()).containsExactly(bytes("original"));
            SystemCollections.OPERATOR_GENERATIONS.on(f.database).updateOne(new Document("_id", "p1"),
                    new Document("$set", new Document("phase", "RETIRING").append("operationId", "delete-a")));
            assertThatThrownBy(() -> f.notes.read(source, "late-key")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> f.notes.compareAndSet(source, "late-key", 1, bytes("stale"), false))
                    .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(f.notes.readCarried(carry, "late-key").bytes()).containsExactly(bytes("original"));
            assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isEqualTo(1);
        });
    }

    @Test
    void aDependencyProtectsPrivateOverwriteRemovalClearAndRetainsBothCounts() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var source = f.initialize(pipeline("p1", 1));
            f.notes.compareAndSet(source, "slot", 0, bytes("retained"), false);
            var shared = f.initialize(chain("c1"));
            f.notes.prepareCarry(new RequiredNoteCarry(shared, source));
            assertThatThrownBy(() -> f.notes.compareAndSet(source, "slot", 1, bytes("overwritten"), false))
                    .satisfies(MongoRequiredNoteStoreIT::referenced);
            assertThatThrownBy(() -> f.notes.compareAndSet(source, "slot", 1, null, false))
                    .satisfies(MongoRequiredNoteStoreIT::referenced);
            assertThatThrownBy(() -> f.notes.clear(source, false)).satisfies(MongoRequiredNoteStoreIT::referenced);
            assertThat(f.notes.read(source, "slot").bytes()).containsExactly(bytes("retained"));
            assertThat(scopeMetadata(f, source)).containsEntry("incomingCarries", 1L);
            assertThat(scopeMetadata(f, shared)).containsEntry("outgoingCarries", 1L);
        });
    }

    @Test
    void sharedClearKeepsDependencyUntilActualSharedRetirementAndOldTokensCannotRetireAgain() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var source = f.initialize(pipeline("p1", 1));
            f.notes.compareAndSet(source, "slot", 0, bytes("retained"), false);
            var shared = f.initialize(chain("c1"));
            var carry = f.notes.prepareCarry(new RequiredNoteCarry(shared, source));
            var cleared = f.notes.clear(shared, true);
            assertThat(f.notes.allCarryBlocked(cleared)).isTrue();
            assertThat(f.notes.carries(cleared)).isEmpty();
            assertThat(SystemCollections.PDK_NOTE_CARRIES.on(f.database).countDocuments()).isEqualTo(1);
            assertThatThrownBy(() -> f.notes.readCarried(carry, "slot")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> f.notes.clear(source, false)).satisfies(MongoRequiredNoteStoreIT::referenced);
            var retired = f.notes.retireShared(cleared);
            assertThat(retired.generation()).isEqualTo(3);
            assertThat(scopeMetadata(f, source)).containsEntry("incomingCarries", 0L);
            assertThat(scopeMetadata(f, retired)).containsEntry("outgoingCarries", 0L);
            assertThat(SystemCollections.PDK_NOTE_CARRIES.on(f.database).countDocuments()).isZero();
            f.notes.compareAndSet(retired, "new", 0, bytes("new-generation"), false);
            assertThatThrownBy(() -> f.notes.retireShared(cleared)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(f.notes.read(retired, "new").bytes()).containsExactly(bytes("new-generation"));
            var privateCleared = f.notes.clear(source, false);
            assertThat(f.notes.reclaimBefore(privateCleared)).isEqualTo(1);
        });
    }

    @Test
    void retiringOneSharedCaptureDoesNotReleaseAnotherCapturesPrivateDependency() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var source = f.initialize(pipeline("p1", 1));
            var one = f.initialize(chain("one"));
            var two = f.initialize(chain("two"));
            f.notes.prepareCarry(new RequiredNoteCarry(one, source));
            f.notes.prepareCarry(new RequiredNoteCarry(two, source));
            assertThat(scopeMetadata(f, source)).containsEntry("incomingCarries", 2L);
            f.notes.retireShared(one);
            assertThat(scopeMetadata(f, source)).containsEntry("incomingCarries", 1L);
            assertThatThrownBy(() -> f.notes.clear(source, false)).satisfies(MongoRequiredNoteStoreIT::referenced);
            assertThat(f.notes.carries(two)).hasSize(1);
            f.notes.retireShared(two);
            assertThat(scopeMetadata(f, source)).containsEntry("incomingCarries", 0L);
            assertThat(f.notes.clear(source, false).generation()).isEqualTo(2);
        });
    }

    @Test
    void privateCarryReadsHonorTheSharedPerKeyRemovalBarrier() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var source = f.initialize(pipeline("p1", 1));
            f.notes.compareAndSet(source, "slot", 0, bytes("old-slot"), false);
            var shared = f.initialize(chain("c1"));
            var carry = f.notes.prepareCarry(new RequiredNoteCarry(shared, source));
            f.notes.compareAndSet(shared, "slot", 0, null, true);
            assertThat(f.notes.readCarried(carry, "slot").bytes()).isNull();
            assertThat(f.notes.read(source, "slot").bytes()).containsExactly(bytes("old-slot"));
        });
    }

    @Test
    void missingDependencyRowsNeverBecomePermissionToClearOrRepair() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var source = f.initialize(pipeline("p1", 1));
            f.notes.compareAndSet(source, "slot", 0, bytes("retained"), false);
            var shared = f.initialize(chain("c1"));
            var carry = f.notes.prepareCarry(new RequiredNoteCarry(shared, source));
            SystemCollections.PDK_NOTE_CARRIES.on(f.database).deleteMany(new Document());
            assertThatThrownBy(() -> f.notes.carries(shared)).satisfies(MongoRequiredNoteStoreIT::unreadable);
            assertThatThrownBy(() -> f.notes.prepareCarry(carry)).satisfies(MongoRequiredNoteStoreIT::unreadable);
            assertThatThrownBy(() -> f.notes.compareAndSet(source, "slot", 1, null, false)).satisfies(MongoRequiredNoteStoreIT::unreadable);
            assertThatThrownBy(() -> f.notes.clear(source, false)).satisfies(MongoRequiredNoteStoreIT::unreadable);
            assertThat(f.notes.read(source, "slot").bytes()).containsExactly(bytes("retained"));
            assertThat(scopeMetadata(f, source)).containsEntry("incomingCarries", 1L);
            assertThat(scopeMetadata(f, shared)).containsEntry("outgoingCarries", 1L);
        });
    }

    @Test
    void malformedDependencyCountsAndRecordsRefuseWithoutRepair() {
        for (String damage : List.of("count", "source-generation")) {
            withNotes(f -> {
                f.pipelineGeneration("p1", 1);
                var source = f.initialize(pipeline("p1", 1));
                var shared = f.initialize(chain("c1"));
                f.notes.prepareCarry(new RequiredNoteCarry(shared, source));
                if (damage.equals("count")) SystemCollections.PDK_NOTE_SCOPES.on(f.database).updateOne(
                        new Document("_id", new Document("bindingVersion", 1L).append("namespace", shared.owner().namespace())),
                        new Document("$set", new Document("outgoingCarries", 1)));
                else SystemCollections.PDK_NOTE_CARRIES.on(f.database).updateOne(new Document(),
                        new Document("$set", new Document("sourceStateGeneration", 1)));
                Document damaged = SystemCollections.PDK_NOTE_CARRIES.on(f.database).find().first();
                assertThatThrownBy(() -> f.notes.carries(shared)).satisfies(MongoRequiredNoteStoreIT::unreadable);
                assertThatThrownBy(() -> f.notes.retireShared(shared)).satisfies(MongoRequiredNoteStoreIT::unreadable);
                assertThat(SystemCollections.PDK_NOTE_CARRIES.on(f.database).find().first()).isEqualTo(damaged);
                assertThat(scopeMetadata(f, source)).containsEntry("incomingCarries", 1L);
            });
        }
    }

    @Test
    void aGuardFailureRollsBackBothReferenceCountsAndTheRelationship() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var source = f.initialize(pipeline("p1", 1));
            var shared = f.initialize(chain("c1"));
            AtomicInteger checks = new AtomicInteger();
            var guarded = f.notes.guardedBy(() -> { if (checks.incrementAndGet() == 3) throw scopeFailure(); });
            assertThatThrownBy(() -> guarded.prepareCarry(new RequiredNoteCarry(shared, source)))
                    .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(checks.get()).isEqualTo(3);
            assertThat(f.notes.carries(shared)).isEmpty();
            assertThat(scopeMetadata(f, source)).containsEntry("incomingCarries", 0L);
            assertThat(scopeMetadata(f, shared)).containsEntry("outgoingCarries", 0L);
        });
    }

    @Test
    void aSharedGuardClosureRefusesCarryReadsWithoutChangingThePrivateOwner() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var source = f.initialize(pipeline("p1", 1));
            var shared = f.initialize(chain("c1"));
            var carry = f.notes.prepareCarry(new RequiredNoteCarry(shared, source));
            var closed = f.notes.guardedBy(() -> { throw scopeFailure(); });
            assertThatThrownBy(() -> closed.readCarried(carry, "key")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(f.notes.carries(shared)).containsExactly(carry);
        });
    }

    @Test
    void twoClientsPreparingOneDependencyDoNotDuplicateEitherCount() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var source = f.initialize(pipeline("p1", 1));
            var shared = f.initialize(chain("c1"));
            var carry = new RequiredNoteCarry(shared, source);
            try (MongoClient client = MongoClients.create(MONGO.getReplicaSetUrl());
                    var executor = Executors.newFixedThreadPool(2)) {
                var other = new MongoRequiredNoteStore(client, client.getDatabase(f.database.getName()), f.cipher());
                CountDownLatch ready = new CountDownLatch(2);
                CountDownLatch start = new CountDownLatch(1);
                var one = executor.submit(() -> { ready.countDown(); if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start"); return f.notes.prepareCarry(carry); });
                var two = executor.submit(() -> { ready.countDown(); if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start"); return other.prepareCarry(carry); });
                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue(); start.countDown();
                assertThat(one.get(20, TimeUnit.SECONDS)).isEqualTo(carry);
                assertThat(two.get(20, TimeUnit.SECONDS)).isEqualTo(carry);
                assertThat(scopeMetadata(f, source)).containsEntry("incomingCarries", 1L);
                assertThat(scopeMetadata(f, shared)).containsEntry("outgoingCarries", 1L);
            }
        });
    }

    @Test
    void dependencyPreparationAndPrivateClearCannotBothWinTheirOriginalTokens() {
        withNotes(f -> {
            try (MongoClient client = MongoClients.create(MONGO.getReplicaSetUrl()); var executor = Executors.newFixedThreadPool(2)) {
                var other = new MongoRequiredNoteStore(client, client.getDatabase(f.database.getName()), f.cipher());
                for (int round = 0; round < 6; round++) {
                    String pipeline = "p" + round;
                    f.pipelineGeneration(pipeline, 1);
                    var source = f.initialize(pipeline(pipeline, 1));
                    var shared = f.initialize(chain("c" + round));
                    var carry = new RequiredNoteCarry(shared, source);
                    CountDownLatch ready = new CountDownLatch(2);
                    CountDownLatch start = new CountDownLatch(1);
                    var add = executor.submit(() -> { ready.countDown(); if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start"); try { f.notes.prepareCarry(carry); return true; } catch (TapstateException refused) { scopeUnavailable(refused); return false; } });
                    var clear = executor.submit(() -> { ready.countDown(); if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start"); try { other.clear(source, false); return true; } catch (TapstateException refused) { referenced(refused); return false; } });
                    assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue(); start.countDown();
                    assertThat(List.of(add.get(20, TimeUnit.SECONDS), clear.get(20, TimeUnit.SECONDS)))
                            .containsExactlyInAnyOrder(true, false);
                }
            }
        });
    }

    @Test
    void missingCarryIndexesDoNotPreventOrdinaryReads() {
        withNotes(f -> {
            SystemCollections.PDK_NOTE_CARRIES.on(f.database).dropIndex("pdk_note_carry_target");
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                var shared = f.notes.initialize(chain("c1"));
                assertThat(f.notes.carries(shared)).isEmpty();
                assertThat((List<?>) diagnostics.snapshot().get("mongo_groups")).noneSatisfy(group ->
                        assertThat(((java.util.Map<?, ?>) group).get("command")).isIn("listCollections", "listIndexes"));
            }
            assertThat(IndexEnsure.existing(SystemCollections.PDK_NOTE_CARRIES.on(f.database),
                    SystemCollections.PDK_NOTE_CARRIES.indexes().getFirst())).isNull();
        });
    }

    @Test
    void loadingCarryDependenciesValidatesThePrivateScopeBeforeAPluginCanOpen() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var source = f.initialize(pipeline("p1", 1));
            var shared = f.initialize(chain("c1"));
            f.notes.prepareCarry(new RequiredNoteCarry(shared, source));
            SystemCollections.PDK_NOTE_SCOPES.on(f.database).deleteOne(new Document("_id",
                    new Document("bindingVersion", 1L).append("namespace", source.owner().namespace())));
            assertThatThrownBy(() -> f.notes.carries(shared)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(SystemCollections.PDK_NOTE_CARRIES.on(f.database).countDocuments()).isEqualTo(1);
        });
    }

    @Test
    void loadingCarryDependenciesRefusesMissingOrMalformedPrivateScopeFencesWithoutRepair() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var source = f.initialize(pipeline("p1", 1));
            var shared = f.initialize(chain("c1"));
            var carry = f.notes.prepareCarry(new RequiredNoteCarry(shared, source));
            var scopes = SystemCollections.PDK_NOTE_SCOPES.on(f.database);
            Document filter = new Document("_id", scopeMetadata(f, source).get("_id"));
            for (Object invalid : new Object[]{null, "0", 0, -1L, Long.MAX_VALUE}) {
                scopes.updateOne(filter, invalid == null
                        ? new Document("$unset", new Document("writeFence", ""))
                        : new Document("$set", new Document("writeFence", invalid)));
                assertThatThrownBy(() -> f.notes.carries(shared)).satisfies(MongoRequiredNoteStoreIT::unreadable);
                assertThatThrownBy(() -> f.notes.readCarried(carry, "key")).satisfies(MongoRequiredNoteStoreIT::unreadable);
                assertThatThrownBy(() -> f.notes.open(source.owner())).satisfies(MongoRequiredNoteStoreIT::unreadable);
                assertThat(scopeMetadata(f, source).get("writeFence")).isEqualTo(invalid);
                assertThat(SystemCollections.PDK_NOTE_CARRIES.on(f.database).countDocuments()).isEqualTo(1);
            }
            scopes.updateOne(filter, new Document("$set", new Document("writeFence", 0L)));
            assertThat(f.notes.carries(shared)).containsExactly(carry);
        });
    }

    @Test
    void originsEncryptTheWholeContextAndSurviveAnIndependentStoreOpen() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var scope = f.notes.initialize(pipeline("p1", 1));
            var origin = origin("password-and-ca-sentinel");
            assertThat(f.notes.prepareOrigin(scope, origin)).isEqualTo(origin);
            var physical = SystemCollections.PDK_NOTE_ORIGINS.on(f.database).find().first();
            assertThat(physical.toJson()).doesNotContain("origin-connector-sentinel", "password-and-ca-sentinel", "a".repeat(64));
            assertThat(physical.getLong("generation")).isEqualTo(1L);
            var reopened = new MongoRequiredNoteStore(f.admin, f.database, f.cipher());
            assertThat(reopened.origin(scope)).isEqualTo(origin);
            assertThat(origin.toString()).isEqualTo("RequiredNoteOrigin[redacted]");
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isEqualTo(1);
        });
    }

    @Test
    void sharedStartupBatchesWarmScopesOriginFenceAndBarrierWithoutLosingGenerationChecks() {
        withNotes(f -> {
            var shared = f.initialize(chain("warm-start"));
            var global = f.notes.initialize(global());
            var expected = origin("same-connection");
            var commands = new ArrayList<String>();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    commands.add(event.getCommandName());
                }
            };
            try (var observed = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                    .addCommandListener(listener).build())) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                var notes = new MongoRequiredNoteStore(observed, observed.getDatabase(f.database.getName()), f.cipher());
                commands.clear();
                assertThat(notes.openCaptureScopes(shared.owner(), global.owner()))
                        .isEqualTo(new RequiredNoteStore.CaptureScopes(shared, global));
                assertThat(commands).containsExactly("aggregate");
                commands.clear();
                assertThat(notes.prepareSharedOrigin(shared, expected)).isEqualTo(expected);
                assertThat(commands).containsExactly("aggregate", "update", "commitTransaction");
                commands.clear();
                assertThat(notes.sharedStartup(shared)).isEqualTo(new RequiredNoteStore.SharedStartup(List.of(), false, expected));
                assertThat(commands).containsExactly("aggregate");
                assertThatThrownBy(() -> notes.prepareSharedOrigin(shared, origin("other")))
                        .satisfies(MongoRequiredNoteStoreIT::originMismatch);
                f.notes.compareAndSet(shared, "key", 0, bytes("payload"), false);
                f.notes.compareAndSet(shared, "key", 1, null, true);
                assertThat(notes.sharedStartup(shared).blocked()).isFalse();
                f.notes.clear(shared, true);
                assertThatThrownBy(() -> notes.sharedStartup(shared)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
                assertThatThrownBy(() -> notes.prepareSharedOrigin(shared, expected)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
                System.out.println("CAPTURE_STARTUP_NOTES open=1 prepare=3 shared=1");
            }
        });
    }

    @Test
    void sharedStartupUsesTheSameOriginAndRejectsTheClearedScope() {
        withNotes(f -> {
            var shared = f.notes.initialize(chain("physical"));
            var original = origin("database-x");
            assertThat(f.notes.prepareSharedOrigin(shared, original)).isEqualTo(original);
            assertThat(f.notes.prepareSharedOrigin(shared, original)).isEqualTo(original);
            assertThatThrownBy(() -> f.notes.prepareSharedOrigin(shared, origin("database-y")))
                    .satisfies(MongoRequiredNoteStoreIT::originMismatch);

            assertThat(f.notes.compareAndSet(shared, "slot", 0, bytes("payload"), false)).isTrue();
            assertThat(f.notes.compareAndSet(shared, "slot", 1, null, true)).isTrue();
            var startup = f.notes.sharedStartup(shared);
            assertThat(startup.origin()).isEqualTo(original);
            assertThat(startup.carries()).isEmpty();
            assertThat(startup.blocked()).isEqualTo(f.notes.allCarryBlocked(shared));

            f.notes.clear(shared, true);
            assertThatThrownBy(() -> f.notes.sharedStartup(shared)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> f.notes.prepareSharedOrigin(shared, original)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
        });
    }

    @Test
    void preparingAnOriginIsIdempotentButNeverAdoptsANewConnectionOrArtifact() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var scope = f.notes.initialize(pipeline("p1", 1));
            var original = origin("database-x");
            f.notes.prepareOrigin(scope, original);
            String retained = SystemCollections.PDK_NOTE_ORIGINS.on(f.database).find().first().toJson();
            assertThat(f.notes.prepareOrigin(scope, original)).isEqualTo(original);
            for (var changed : List.of(origin("database-y"), new RequiredNoteOrigin(original.connectorId(), "b".repeat(64), original.settings()))) {
                assertThatThrownBy(() -> f.notes.prepareOrigin(scope, changed)).satisfies(MongoRequiredNoteStoreIT::originMismatch);
            }
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).find().first().toJson()).isEqualTo(retained);
            assertThat(f.notes.origin(scope)).isEqualTo(original);
        });
    }

    @Test
    void aPublishedMissingOriginCannotBeRepairedWithTheCurrentSourceSettings() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var scope = f.notes.initialize(pipeline("p1", 1));
            f.notes.prepareOrigin(scope, origin("database-x"));
            SystemCollections.PDK_NOTE_ORIGINS.on(f.database).deleteMany(new Document());
            assertThatThrownBy(() -> f.notes.origin(scope)).satisfies(MongoRequiredNoteStoreIT::unreadable);
            assertThatThrownBy(() -> f.notes.prepareOrigin(scope, origin("database-y"))).satisfies(MongoRequiredNoteStoreIT::unreadable);
            assertThatThrownBy(() -> f.notes.clear(scope, false)).satisfies(MongoRequiredNoteStoreIT::unreadable);
            assertThat(scopeMetadata(f, scope).getLong("originGeneration")).isEqualTo(1L);
            assertThat(scopeMetadata(f, scope).getLong("generation")).isEqualTo(1L);
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isZero();
        });
    }

    @Test
    void unknownExistingNotesCannotAcquireAGuessedOrigin() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var scope = f.notes.initialize(pipeline("p1", 1));
            f.notes.compareAndSet(scope, "slot", 0, bytes("unknown-slot"), false);
            assertThatThrownBy(() -> f.notes.prepareOrigin(scope, origin("database-y"))).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isZero();
            assertThat(f.notes.read(scope, "slot").bytes()).containsExactly(bytes("unknown-slot"));
        });
    }

    @Test
    void ordinaryClearMovesTheSameOriginAtomicallyWithoutKeepingAHistoryOrPermittingRebind() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var old = f.notes.initialize(pipeline("p1", 1));
            var original = origin("database-x");
            f.notes.prepareOrigin(old, original);
            String cipher = SystemCollections.PDK_NOTE_ORIGINS.on(f.database).find().first().getString("value");
            f.notes.compareAndSet(old, "slot", 0, bytes("old"), false);
            var current = f.notes.clear(old, false);
            assertThat(f.notes.origin(current)).isEqualTo(original);
            assertThat(scopeMetadata(f, current).getLong("originGeneration")).isEqualTo(2L);
            var physical = SystemCollections.PDK_NOTE_ORIGINS.on(f.database).find().first();
            assertThat(physical.getLong("generation")).isEqualTo(2L);
            assertThat(physical.getString("value")).isNotEqualTo(cipher);
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isEqualTo(1);
            assertThatThrownBy(() -> f.notes.origin(old)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> f.notes.prepareOrigin(current, origin("database-y"))).satisfies(MongoRequiredNoteStoreIT::originMismatch);
            f.notes.reclaimBefore(current);
            assertThat(f.notes.origin(current)).isEqualTo(original);
        });
    }

    @Test
    void verifiedSharedRetirementReleasesItsOriginButAnOldTokenCannotRetireANewContext() {
        withNotes(f -> {
            var old = f.notes.initialize(chain("c1"));
            f.notes.prepareOrigin(old, origin("database-x"));
            var retired = f.notes.retireShared(old);
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isZero();
            assertThat(scopeMetadata(f, retired).getLong("originGeneration")).isZero();
            f.notes.prepareOrigin(retired, origin("database-y"));
            assertThatThrownBy(() -> f.notes.retireShared(old)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(f.notes.origin(retired)).isEqualTo(origin("database-y"));
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isEqualTo(1);
        });
    }

    @Test
    void carryPreparationRefusesDifferentOriginalConnectionsBeforePublishingAnyDependency() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var privateScope = f.notes.initialize(pipeline("p1", 1));
            var shared = f.notes.initialize(chain("c1"));
            f.notes.prepareOrigin(privateScope, origin("database-x"));
            f.notes.prepareOrigin(shared, origin("database-y"));
            assertThatThrownBy(() -> f.notes.prepareCarry(new RequiredNoteCarry(shared, privateScope)))
                    .satisfies(MongoRequiredNoteStoreIT::originMismatch);
            assertThat(SystemCollections.PDK_NOTE_CARRIES.on(f.database).countDocuments()).isZero();
            assertThat(scopeMetadata(f, shared).getLong("outgoingCarries")).isZero();
            assertThat(scopeMetadata(f, privateScope).getLong("incomingCarries")).isZero();
        });
    }

    @Test
    void malformedOriginMarkersAndCiphertextRefuseWithoutRepair() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var one = f.initialize(pipeline("p1", 1));
            var two = f.initialize(chain("c1"));
            var scopes = SystemCollections.PDK_NOTE_SCOPES.on(f.database);
            Document filter = new Document("_id", scopeMetadata(f, one).get("_id"));
            for (Object invalid : new Object[]{null, "1", 1, -1L, 2L}) {
                scopes.updateOne(filter, invalid == null ? new Document("$unset", new Document("originGeneration", ""))
                        : new Document("$set", new Document("originGeneration", invalid)));
                assertThatThrownBy(() -> f.notes.origin(one)).satisfies(MongoRequiredNoteStoreIT::unreadable);
                assertThat(scopeMetadata(f, one).get("originGeneration")).isEqualTo(invalid);
            }
            scopes.updateOne(filter, new Document("$set", new Document("originGeneration", 1L)));
            var origins = SystemCollections.PDK_NOTE_ORIGINS.on(f.database);
            String neighborCipher = origins.find(new Document("_id", scopeMetadata(f, two).get("_id"))).first().getString("value");
            origins.updateOne(filter, new Document("$set", new Document("value", neighborCipher)));
            assertThatThrownBy(() -> f.notes.origin(one)).satisfies(MongoRequiredNoteStoreIT::unreadable);
            assertThat(origins.find(filter).first().getString("value")).isEqualTo(neighborCipher);
        });
    }

    @Test
    void independentClientsCompetingToPrepareDifferentOriginsHaveOneWinner() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var scope = f.notes.initialize(pipeline("p1", 1));
            try (MongoClient client = MongoClients.create(MONGO.getReplicaSetUrl()); var workers = Executors.newFixedThreadPool(2)) {
                var other = new MongoRequiredNoteStore(client, client.getDatabase(f.database.getName()), f.cipher());
                CountDownLatch ready = new CountDownLatch(2);
                CountDownLatch start = new CountDownLatch(1);
                var one = workers.submit(() -> prepareOriginAtOnce(f.notes, scope, origin("x"), ready, start));
                var two = workers.submit(() -> prepareOriginAtOnce(other, scope, origin("y"), ready, start));
                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                assertThat((one.get(20, TimeUnit.SECONDS) ? 1 : 0) + (two.get(20, TimeUnit.SECONDS) ? 1 : 0)).isEqualTo(1);
                assertThat(f.notes.origin(scope)).isIn(origin("x"), origin("y"));
                assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isEqualTo(1);
            }
        });
    }

    @Test
    void missingOriginIndexDoesNotPreventOrdinaryReads() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var origins = SystemCollections.PDK_NOTE_ORIGINS.on(f.database);
            origins.dropIndex("pdk_note_origin_scope");
            var scope = f.notes.initialize(pipeline("p1", 1));
            var original = origin("database-x");
            assertThat(f.notes.prepareOrigin(scope, original)).isEqualTo(original);
            assertThat(f.notes.origin(scope)).isEqualTo(original);
            assertThat(IndexEnsure.existing(origins, SystemCollections.PDK_NOTE_ORIGINS.indexes().getFirst())).isNull();
        });
    }

    @Test
    void clearCannotTurnUnknownPrivateNotesIntoANewConnectionAndReclaimTheirIdentity() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var unknown = f.notes.initialize(pipeline("p1", 1));
            f.notes.compareAndSet(unknown, "slot", 0, bytes("original-unknown-slot"), false);
            assertThatThrownBy(() -> {
                var next = f.notes.clear(unknown, false);
                f.notes.prepareOrigin(next, origin("database-y"));
                f.notes.reclaimBefore(next);
            }).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(scopeMetadata(f, unknown).getLong("generation")).isEqualTo(1L);
            assertThat(scopeMetadata(f, unknown).getLong("originGeneration")).isZero();
            assertThat(f.notes.read(unknown, "slot").bytes()).containsExactly(bytes("original-unknown-slot"));
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isZero();
        });
    }

    @Test
    void sharedRetirementCannotDeclareUnknownNotesSafeWithoutTheirOriginalContext() {
        withNotes(f -> {
            var unknown = f.notes.initialize(chain("c1"));
            f.notes.compareAndSet(unknown, "slot", 0, bytes("original-unknown-slot"), false);
            assertThatThrownBy(() -> f.notes.retireShared(unknown)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(scopeMetadata(f, unknown).getLong("generation")).isEqualTo(1L);
            assertThat(f.notes.read(unknown, "slot").bytes()).containsExactly(bytes("original-unknown-slot"));
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isZero();
        });
    }

    private static boolean prepareOriginAtOnce(RequiredNoteStore store, RequiredNoteScope scope, RequiredNoteOrigin origin,
            CountDownLatch ready, CountDownLatch start) throws InterruptedException {
        ready.countDown();
        if (!start.await(10, TimeUnit.SECONDS)) throw new AssertionError("start");
        try { store.prepareOrigin(scope, origin); return true; }
        catch (TapstateException failure) { originMismatch(failure); return false; }
    }

    private static RequiredNoteOrigin origin(String settings) {
        return new RequiredNoteOrigin("origin-connector-sentinel", "a".repeat(64), bytes(settings));
    }

    private static void originMismatch(Throwable failure) {
        assertThat(failure).isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.NOTE_ORIGIN_MISMATCH));
    }

    private static Document scopeMetadata(Fixture f, RequiredNoteScope scope) {
        return SystemCollections.PDK_NOTE_SCOPES.on(f.database).find(new Document("_id",
                new Document("bindingVersion", scope.owner().bindingVersion()).append("namespace", scope.owner().namespace()))).first();
    }

    private static void referenced(Throwable failure) {
        assertThat(failure).isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.NOTE_REFERENCED));
    }

    private static void unreadable(Throwable failure) {
        assertThat(failure).isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }

    private static TapstateException scopeFailure() {
        return new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
    }

    @Test
    void aPersistedCarryCannotGrantASharedCaptureAccessToSinkNotes() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            for (var purpose : List.of(io.tapstate.core.model.PipelineNode.Purpose.VIEW,
                    io.tapstate.core.model.PipelineNode.Purpose.SYNC)) {
                var shared = f.initialize(chain("chain-" + purpose.segment()));
                var source = f.initialize(RequiredNoteOwner.forNode(1,
                        new io.tapstate.core.model.PipelineNode("p1", "shared"), purpose, 1));
                var id = new Document("sharedBindingVersion", 1L).append("sharedNamespace", shared.owner().namespace())
                        .append("sharedGeneration", 1L).append("sourceBindingVersion", 1L)
                        .append("sourceNamespace", source.owner().namespace()).append("sourceGeneration", 1L);
                SystemCollections.PDK_NOTE_CARRIES.on(f.database).insertOne(new Document("_id", id)
                        .append("sharedOwnerId", shared.owner().ownerId()).append("sourceOwnerId", "p1")
                        .append("sourceStateGeneration", 1L));
                SystemCollections.PDK_NOTE_SCOPES.on(f.database).updateOne(
                        new Document("_id.bindingVersion", 1L).append("_id.namespace", shared.owner().namespace()),
                        new Document("$set", new Document("outgoingCarries", 1L)));
                SystemCollections.PDK_NOTE_SCOPES.on(f.database).updateOne(
                        new Document("_id.bindingVersion", 1L).append("_id.namespace", source.owner().namespace()),
                        new Document("$set", new Document("incomingCarries", 1L)));
                assertThatThrownBy(() -> f.notes.carries(shared)).satisfies(failure ->
                        assertThat(((TapstateException) failure).code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            }
        });
    }

    @Test
    void aMissingScopeCannotBeInitializedOverAnyRetainedFactFamily() {
        withNotes(f -> {
            int sequence = 0;
            for (String fact : List.of("notes", "origin", "migration", "carry-source", "carry-target")) {
                String id = "retained-" + sequence++;
                f.pipelineGeneration(id, 1);
                var owner = fact.equals("carry-target") ? chain(id) : pipeline(id, 1);
                Document physical = new Document("bindingVersion", 1L).append("namespace", owner.namespace());
                switch (fact) {
                    case "notes" -> SystemCollections.PDK_NOTES.on(f.database).insertOne(new Document("_id",
                            new Document(physical).append("generation", 2L).append("key", "retained")));
                    case "origin" -> SystemCollections.PDK_NOTE_ORIGINS.on(f.database).insertOne(new Document("_id", physical)
                            .append("generation", 2L));
                    case "migration" -> SystemCollections.PDK_NOTE_MIGRATIONS.on(f.database).insertOne(new Document("_id",
                            new Document(physical).append("key", "cleared")));
                    case "carry-source", "carry-target" -> SystemCollections.PDK_NOTE_CARRIES.on(f.database).insertOne(
                            new Document("_id", new Document("sharedBindingVersion", 1L)
                                    .append("sharedNamespace", fact.equals("carry-target") ? owner.namespace() : "pdk.chain.shared")
                                    .append("sharedGeneration", 1L).append("sourceBindingVersion", 1L)
                                    .append("sourceNamespace", fact.equals("carry-source") ? owner.namespace() : "pdk.state.other.capture.src")
                                    .append("sourceGeneration", 2L)));
                    default -> throw new AssertionError(fact);
                }
                assertThatThrownBy(() -> f.notes.initialize(owner)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
                assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.database).find(new Document("_id", physical)).first()).isNull();
            }
        });
    }

    @Test
    void privateRetirementKeepsTheOldContextUntilConfirmedAndThenPermitsANewContext() {
        withNotes(f -> {
            f.pipelineGeneration("p1",1); var old = f.notes.initialize(pipeline("p1",1));
            var original = origin("database-x"); f.notes.prepareOrigin(old,original);
            f.notes.compareAndSet(old,"slot",0,bytes("slot-x"),false);
            var global = f.initialize(global()); f.notes.compareAndSet(global,"global",0,bytes("keep-global"),false);
            retireMapping(f,"p1","rebuild-operation");
            assertThatThrownBy(() -> f.notes.open(old.owner())).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            var retirement = f.notes.retirement(old,"rebuild-operation"); var release = retirement.notes();
            assertThat(retirement.scope()).isEqualTo(old); assertThat(retirement.operationId()).isEqualTo("rebuild-operation");
            assertThat(release.origin(old)).isEqualTo(original); assertThat(release.read(old,"slot").bytes()).containsExactly(bytes("slot-x"));
            assertThat(release.compareAndSet(old,"release-result",0,bytes("verified"),false)).isTrue();
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isOne();
            assertThat(release.read(global,"global").bytes()).containsExactly(bytes("keep-global"));
            var retired = retirement.completeAfterVerifiedRelease();
            assertThat(retired.generation()).isEqualTo(old.generation()+1);
            assertThat(retirement.completeAfterVerifiedRelease()).isEqualTo(retired);
            var replay = f.notes.retirement(old,"rebuild-operation");
            assertThat(replay.completeAfterVerifiedRelease()).isEqualTo(retired);
            assertThatThrownBy(replay::origin).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(scopeMetadata(f,retired).getLong("originGeneration")).isZero();
            assertThatThrownBy(() -> release.read(global,"global")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            f.pipelineGeneration("p1",2); var current = f.notes.open(pipeline("p1",2));
            assertThat(current.generation()).isEqualTo(2); assertThat(f.notes.read(current,"slot").revision()).isZero();
            f.notes.prepareOrigin(current,origin("database-y")); f.notes.compareAndSet(current,"slot",0,bytes("slot-y"),false);
            assertThatThrownBy(retirement::completeAfterVerifiedRelease).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(f.notes.origin(current)).isEqualTo(origin("database-y"));
            assertThat(f.notes.read(current,"slot").bytes()).containsExactly(bytes("slot-y"));
            assertThat(f.notes.read(global,"global").bytes()).containsExactly(bytes("keep-global"));
            assertThat(SystemCollections.CONFIGURATION_VERSION.on(f.database).find().first().getLong("revision")).isZero();
        });
    }
    @Test
    void privateRetirementRefusesOtherOperationsOwnersAndOrdinaryScopeManagement() {
        withNotes(f -> {
            f.pipelineGeneration("p1",1); f.pipelineGeneration("p2",1);
            var one = f.initialize(pipeline("p1",1)); var two = f.initialize(pipeline("p2",1));
            assertThatThrownBy(() -> f.notes.retirement(one,"operation")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            retireMapping(f,"p1","operation");
            assertThatThrownBy(() -> f.notes.retirement(one,"other-operation")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            var release = f.notes.retirement(one,"operation").notes();
            assertThatThrownBy(() -> release.read(two,"key")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> release.initialize(one.owner())).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> release.prepareOrigin(one,origin("new"))).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> release.clear(one,false)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThatThrownBy(() -> release.reclaimBefore(one)).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            var exact = release.origin(one);
            assertThat(release.localArtifactReady(one, exact)).isFalse();
            assertThatThrownBy(() -> release.markLocalArtifactReady(two, exact))
                    .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            var scopesBefore = scopeMetadata(f, one).getLong("writeFence");
            var operators = SystemCollections.OPERATOR_GENERATIONS.on(f.database);
            var mapping = new Document("_id", "p1");
            var ownerBefore = operators.find(mapping).first().getLong("noteWriteFence");
            release.markLocalArtifactReady(one, exact);
            assertThat(release.localArtifactReady(one, exact)).isTrue();
            assertThat(scopeMetadata(f, one).getLong("writeFence")).isEqualTo(scopesBefore + 1);
            assertThat(operators.find(mapping).first().getLong("noteWriteFence")).isEqualTo(ownerBefore + 1);
            assertThat(scopeMetadata(f,one).getLong("generation")).isEqualTo(1);
        });
    }
    @Test
    void aSharedCarryBlocksPrivateReleaseWhileItsConsumerCanStillReadTheOldNotes() {
        withNotes(f -> {
            f.pipelineGeneration("p1",1); var privateNotes = f.initialize(pipeline("p1",1));
            var shared = f.initialize(chain("still-used")); f.notes.compareAndSet(privateNotes,"slot",0,bytes("keep-slot"),false);
            var carry = f.notes.prepareCarry(new RequiredNoteCarry(shared,privateNotes));
            retireMapping(f,"p1","operation");
            assertThatThrownBy(() -> f.notes.retirement(privateNotes,"operation")).satisfies(failure ->
                    assertThat(((TapstateException)failure).code()).isEqualTo(IoError.NOTE_REFERENCED));
            assertThat(f.notes.readCarried(carry,"slot").bytes()).containsExactly(bytes("keep-slot"));
            f.notes.retireShared(shared);
            var retirement = f.notes.retirement(privateNotes,"operation");
            assertThat(retirement.notes().read(privateNotes,"slot").bytes()).containsExactly(bytes("keep-slot"));
        });
    }
    @Test
    void missingOriginalContextCannotBecomeAPrivateReleaseOrCleanupPermission() {
        withNotes(f -> {
            f.pipelineGeneration("p1",1); var old = f.notes.initialize(pipeline("p1",1));
            f.notes.compareAndSet(old,"slot",0,bytes("unknown-context"),false); retireMapping(f,"p1","operation");
            assertThatThrownBy(() -> f.notes.retirement(old,"operation")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(scopeMetadata(f,old).getLong("generation")).isEqualTo(1);
            assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isOne();
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isZero();
        });
    }
    @Test
    void anUnusedPrivateScopeCanRetireButAPublishedMissingOriginCannot() {
        withNotes(f -> {
            f.pipelineGeneration("unused",1); var unused = f.notes.initialize(pipeline("unused",1));
            retireMapping(f,"unused","unused-operation");
            var retirement = f.notes.retirement(unused,"unused-operation");
            assertThat(retirement.origin()).isEmpty(); assertThat(retirement.notes().read(unused,"key").revision()).isZero();
            assertThat(retirement.completeAfterVerifiedRelease().generation()).isEqualTo(2);
            f.pipelineGeneration("damaged",1); var damaged = f.initialize(pipeline("damaged",1));
            SystemCollections.PDK_NOTE_ORIGINS.on(f.database).deleteOne(new Document("_id",
                    new Document("bindingVersion",1L).append("namespace",damaged.owner().namespace())));
            retireMapping(f,"damaged","damaged-operation");
            assertThatThrownBy(() -> f.notes.retirement(damaged,"damaged-operation")).satisfies(MongoRequiredNoteStoreIT::unreadable);
            assertThat(scopeMetadata(f,damaged).getLong("generation")).isEqualTo(1);
        });
    }
    @Test
    void aLateGlobalReleaseWriteCannotCommitAfterPrivateRetirementCompletes() {
        withNotes(f -> {
            f.pipelineGeneration("p1",1); var old = f.initialize(pipeline("p1",1));
            var global = f.initialize(global()); f.notes.compareAndSet(global,"global",0,bytes("original"),false);
            retireMapping(f,"p1","operation"); var retirement = f.notes.retirement(old,"operation");
            var entered = new CountDownLatch(1); var release = new CountDownLatch(1);
            var paused = f.paused(entered,release).retirement(old,"operation").notes();
            try (var executor = Executors.newSingleThreadExecutor()) {
                var late = executor.submit(() -> paused.compareAndSet(global,"global",1,bytes("late"),false));
                try {
                    assertThat(entered.await(10,TimeUnit.SECONDS)).isTrue();
                    assertThat(retirement.completeAfterVerifiedRelease().generation()).isEqualTo(2);
                } finally { release.countDown(); }
                assertThatThrownBy(() -> late.get(10,TimeUnit.SECONDS)).isInstanceOf(java.util.concurrent.ExecutionException.class)
                        .cause().satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            }
            assertThat(f.notes.read(global,"global").bytes()).containsExactly(bytes("original"));
            assertThat(f.notes.read(global,"global").revision()).isEqualTo(1);
        });
    }
    @Test
    void independentRetirementClientsReturnOneExactCleanupGeneration() {
        withNotes(f -> {
            f.pipelineGeneration("p1",1); var old = f.initialize(pipeline("p1",1));
            f.notes.compareAndSet(old,"slot",0,bytes("old"),false); retireMapping(f,"p1","operation");
            var first = f.notes.retirement(old,"operation"); var begin = new CountDownLatch(1);
            try (var other = MongoClients.create(MONGO.getReplicaSetUrl()); var executor = Executors.newFixedThreadPool(2)) {
                var second = new MongoRequiredNoteStore(other,other.getDatabase(f.database.getName()),f.cipher()).retirement(old,"operation");
                var a = executor.submit(() -> { begin.await(); return first.completeAfterVerifiedRelease(); });
                var b = executor.submit(() -> { begin.await(); return second.completeAfterVerifiedRelease(); });
                begin.countDown(); var result = a.get(20,TimeUnit.SECONDS);
                assertThat(result.generation()).isEqualTo(2); assertThat(b.get(20,TimeUnit.SECONDS)).isEqualTo(result);
                assertThat(second.completeAfterVerifiedRelease()).isEqualTo(result);
            }
            assertThat(scopeMetadata(f,old).getLong("generation")).isEqualTo(2);
            assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isZero();
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isZero();
        });
    }

    @Test
    void privateRetirementRefusesAnExhaustedScopeWriteFenceBeforeAnyCleanup() {
        withNotes(f -> {
            f.pipelineGeneration("p1",1); var old = f.initialize(pipeline("p1",1));
            f.notes.compareAndSet(old,"slot",0,bytes("keep"),false); retireMapping(f,"p1","operation");
            var retirement = f.notes.retirement(old,"operation");
            SystemCollections.PDK_NOTE_SCOPES.on(f.database).updateOne(new Document("_id",scopeMetadata(f,old).get("_id")),
                    new Document("$set",new Document("writeFence",Long.MAX_VALUE-1)));
            var metadata = scopeMetadata(f,old);
            assertThatThrownBy(retirement::completeAfterVerifiedRelease).satisfies(MongoRequiredNoteStoreIT::unreadable);
            assertThat(scopeMetadata(f,old)).isEqualTo(metadata);
            assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isOne();
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isOne();
        });
    }
    @Test
    void aCompletedOperationCannotRetireItsReturnedTokenAgain() {
        withNotes(f -> {
            f.pipelineGeneration("p1",1); var old = f.initialize(pipeline("p1",1)); retireMapping(f,"p1","operation");
            var retired = f.notes.retirement(old,"operation").completeAfterVerifiedRelease();
            assertThatThrownBy(() -> f.notes.retirement(retired,"operation")).satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(scopeMetadata(f,old).getLong("generation")).isEqualTo(2);
        });
    }

    @Test
    void exhaustedGlobalWriteFenceAlsoRollsBackTheRetirementMappingWrite() {
        withNotes(f -> {
            f.pipelineGeneration("p1",1); var old = f.initialize(pipeline("p1",1)); var global = f.initialize(global());
            SystemCollections.PDK_NOTE_SCOPES.on(f.database).updateOne(new Document("_id",scopeMetadata(f,global).get("_id")),
                    new Document("$set",new Document("writeFence",Long.MAX_VALUE-1)));
            assertThatThrownBy(() -> f.notes.compareAndSet(global,"key",0,bytes("ordinary"),false)).satisfies(MongoRequiredNoteStoreIT::unreadable);
            retireMapping(f,"p1","operation"); var release = f.notes.retirement(old,"operation").notes();
            var mapping = SystemCollections.OPERATOR_GENERATIONS.on(f.database).find(new Document("_id","p1")).first();
            assertThatThrownBy(() -> release.compareAndSet(global,"key",0,bytes("late"),false)).satisfies(MongoRequiredNoteStoreIT::unreadable);
            assertThat(SystemCollections.OPERATOR_GENERATIONS.on(f.database).find(new Document("_id","p1")).first()).isEqualTo(mapping);
            assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isZero();
            assertThat(scopeMetadata(f,global).getLong("writeFence")).isEqualTo(Long.MAX_VALUE-1);
        });
    }

    @Test
    void batchPrivateRetirementSkipsClusterKeyWriteFenceAndRefusesMissingKey() {
        withNotes(f -> {
            f.pipelineGeneration("p1", 1);
            var firstOwner = new RequiredNoteOwner(1, "pdk.state.p1.capture.src", RequiredNoteOwner.Kind.PIPELINE, "p1", 1);
            var secondOwner = new RequiredNoteOwner(1, "pdk.state.p1.sync.tgt", RequiredNoteOwner.Kind.PIPELINE, "p1", 1);
            var first = f.initialize(firstOwner);
            var second = f.initialize(secondOwner);
            f.notes.compareAndSet(first, "slot", 0, bytes("one"), false);
            f.notes.compareAndSet(second, "slot", 0, bytes("two"), false);
            var scope = new io.tapstate.spi.store.PipelineIntentScope("cluster-a", 1, "cache", "p1", 1);
            var request = new io.tapstate.spi.store.PipelineRetirementRequest(
                    "batch-op", scope, "a".repeat(64), java.util.Optional.empty());
            var tokens = List.of(first, second);
            var fact = new MongoPipelineRetirementFacts.Fact(request, MongoPipelineRetirementFacts.notesHash(tokens),
                    tokens.size(), "RETIRING", java.util.Optional.empty(), java.util.Optional.empty());
            SystemCollections.OPERATOR_GENERATIONS.on(f.database).updateOne(new Document("_id", "p1"),
                    new Document("$set", new Document("phase", "RETIRING").append("operationId", "batch-op")
                            .append("cachePreparation", new Document("phase", "UNASSIGNED"))
                            .append("retirement", MongoPipelineRetirementFacts.encode(fact))));

            long fenceBefore = SystemCollections.CLUSTER_KEYS.on(f.database).find().first().getLong("sourceWriteFence");
            f.notes.completeRetirements(List.of());
            var guardActive = new AtomicBoolean(true);
            var guardedHandles = f.notes.guardedBy(() -> { if (!guardActive.get()) throw scopeFailure(); })
                    .retirements(scope, "batch-op");
            assertThat(guardedHandles).hasSize(2);
            assertThat(guardedHandles.getFirst().operationId()).isEqualTo("batch-op");
            assertThat(guardedHandles.getFirst().origin()).isPresent();
            assertThat(guardedHandles.getFirst().notes()).isNotNull();
            guardActive.set(false);
            assertThatThrownBy(() -> f.notes.completeRetirements(guardedHandles))
                    .satisfies(MongoRequiredNoteStoreIT::scopeUnavailable);
            assertThat(scopeMetadata(f, first).getLong("generation")).isEqualTo(1);

            guardActive.set(true);
            f.notes.completeRetirements(guardedHandles);

            assertThat(guardedHandles).allSatisfy(handle -> assertThat(handle.completed()).isTrue());
            assertThat(scopeMetadata(f, first).getLong("generation")).isEqualTo(2);
            assertThat(scopeMetadata(f, second).getLong("generation")).isEqualTo(2);
            assertThat(SystemCollections.PDK_NOTES.on(f.database).countDocuments()).isZero();
            assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(f.database).countDocuments()).isZero();
            assertThat(SystemCollections.CLUSTER_KEYS.on(f.database).find().first().getLong("sourceWriteFence"))
                    .isEqualTo(fenceBefore);

            var prep = new io.tapstate.spi.store.PipelineRetirementPreparation() {
                @Override public io.tapstate.spi.store.PipelineRetirementRequest request() { return request; }
                @Override public String privateScopesHash() { return MongoPipelineRetirementFacts.notesHash(tokens); }
                @Override public int privateScopesCount() { return tokens.size(); }
                @Override public io.tapstate.spi.store.PipelinePreparation previousPreparation() { return null; }
                @Override public java.util.Optional<io.tapstate.spi.store.PipelineRetiredState> predecessor() { return java.util.Optional.empty(); }
            };
            var mongoNotes = new MongoRequiredNoteStore(f.admin, f.database, f.cipher());
            try (var session = f.admin.startSession()) {
                session.withTransaction(() -> {
                    mongoNotes.requireRetiredScopes(session, prep, tokens);
                    return null;
                });
            }

            f.pipelineGeneration("p2", 1);
            var p2Scope = f.initialize(pipeline("p2", 1));
            var p2Intent = new io.tapstate.spi.store.PipelineIntentScope("cluster-a", 1, "cache", "p2", 1);
            var p2Request = new io.tapstate.spi.store.PipelineRetirementRequest(
                    "p2-op", p2Intent, "b".repeat(64), java.util.Optional.empty());
            var p2Fact = new MongoPipelineRetirementFacts.Fact(p2Request,
                    MongoPipelineRetirementFacts.notesHash(List.of(p2Scope)), 1, "RETIRING",
                    java.util.Optional.empty(), java.util.Optional.empty());
            SystemCollections.OPERATOR_GENERATIONS.on(f.database).updateOne(new Document("_id", "p2"),
                    new Document("$set", new Document("phase", "RETIRING").append("operationId", "p2-op")
                            .append("cachePreparation", new Document("phase", "UNASSIGNED"))
                            .append("retirement", MongoPipelineRetirementFacts.encode(p2Fact))));
            var p2Handles = f.notes.retirements(p2Intent, "p2-op");
            assertThat(p2Handles).hasSize(1);
            // Duplicate handles in one batch reuse the newly committed receipt instead of failing on stale metadata.
            f.notes.completeRetirements(List.of(p2Handles.getFirst(), p2Handles.getFirst()));
            assertThat(p2Handles.getFirst().completed()).isTrue();
            assertThat(scopeMetadata(f, p2Scope).getLong("generation")).isEqualTo(2);

            f.pipelineGeneration("p4", 1);
            var p4Scope = f.initialize(pipeline("p4", 1));
            var p4Intent = new io.tapstate.spi.store.PipelineIntentScope("cluster-a", 1, "cache", "p4", 1);
            var p4Request = new io.tapstate.spi.store.PipelineRetirementRequest(
                    "p4-op", p4Intent, "c".repeat(64), java.util.Optional.empty());
            var p4Fact = new MongoPipelineRetirementFacts.Fact(p4Request,
                    MongoPipelineRetirementFacts.notesHash(List.of(p4Scope)), 1, "RETIRING",
                    java.util.Optional.empty(), java.util.Optional.empty());
            SystemCollections.OPERATOR_GENERATIONS.on(f.database).updateOne(new Document("_id", "p4"),
                    new Document("$set", new Document("phase", "RETIRING").append("operationId", "p4-op")
                            .append("cachePreparation", new Document("phase", "UNASSIGNED"))
                            .append("retirement", MongoPipelineRetirementFacts.encode(p4Fact))));
            var p4Handles = f.notes.retirements(p4Intent, "p4-op");
            assertThat(p4Handles).hasSize(1);
            // Mixed pipeline batch falls back cleanly to per-handle completion.
            f.notes.completeRetirements(List.of(guardedHandles.getFirst(), p4Handles.getFirst()));
            assertThat(scopeMetadata(f, p4Scope).getLong("generation")).isEqualTo(2);

            f.pipelineGeneration("p3", 1);
            var missingKeyScope = f.initialize(pipeline("p3", 1));
            retireMapping(f, "p3", "missing-key-op");
            var missingKeyRetirement = f.notes.retirement(missingKeyScope, "missing-key-op");
            SystemCollections.CLUSTER_KEYS.on(f.database).deleteMany(new Document());
            // Already-committed receipts still replay cleanly without cluster_keys.
            f.notes.completeRetirements(guardedHandles);
            assertThat(p2Handles.getFirst().completeAfterVerifiedRelease().generation()).isEqualTo(2);
            // Uncommitted retirement still refuses when cluster_keys is missing.
            assertThatThrownBy(missingKeyRetirement::completeAfterVerifiedRelease)
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(StoreError.SOURCE_CONFIG_KEYRING_INVALID));
            assertThat(scopeMetadata(f, missingKeyScope).getLong("generation")).isEqualTo(1);
        });
    }

    private static void retireMapping(Fixture f,String pipeline,String operation) {
        SystemCollections.OPERATOR_GENERATIONS.on(f.database).updateOne(new Document("_id",pipeline),
                new Document("$set",new Document("phase","REBUILDING").append("operationId",operation)));
    }

    private static RequiredNoteOwner global() {
        return new RequiredNoteOwner(1, "pdk.global-state", RequiredNoteOwner.Kind.GLOBAL, "cluster-a", 0);
    }

    private static RequiredNoteOwner chain(String id) {
        return new RequiredNoteOwner(1, "pdk.chain." + id, RequiredNoteOwner.Kind.CHAIN, id, 0);
    }

    private static RequiredNoteOwner pipeline(String id, long generation) {
        return new RequiredNoteOwner(1, "pdk.state." + id + ".capture.source", RequiredNoteOwner.Kind.PIPELINE, id, generation);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static void scopeUnavailable(Throwable failure) {
        assertThat(failure).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(IoError.NOTE_SCOPE_UNAVAILABLE));
    }

    private static void withNotes(Scenario scenario) {
        try (MongoClient admin = MongoClients.create(MONGO.getReplicaSetUrl())) {
            String name = "required_notes_" + UUID.randomUUID().toString().replace("-", "");
            MongoDatabase database = admin.getDatabase(name);
            MongoConnectionSettings settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(name), null, Duration.ofSeconds(5));
            try (MongoConfigurationDomain domain = MongoConfigurationBootstrap.prepare(settings,
                    "cluster-a", "installation-a", "setup-a", 1)) {
                SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database).updateOne(new Document("_id", "cluster"),
                        new Document("$set", new Document("bindingVersion", 1L)));
                scenario.run(new Fixture(admin, database, domain.requiredNotes()));
            } catch (Exception failure) {
                throw new AssertionError(failure);
            } finally {
                database.drop();
            }
        }
    }

    private record Fixture(MongoClient admin, MongoDatabase database, RequiredNoteStore notes) {
        RequiredNoteScope initialize(RequiredNoteOwner owner) {
            RequiredNoteScope scope = notes.initialize(owner);
            if (owner.kind() != RequiredNoteOwner.Kind.GLOBAL) notes.prepareOrigin(scope, origin("same-connection"));
            return scope;
        }

        void pipelineGeneration(String id, long generation) {
            SystemCollections.OPERATOR_GENERATIONS.on(database).replaceOne(new Document("_id", id),
                    new Document("_id", id).append("stateGeneration", generation).append("phase", "ACTIVE")
                            .append("noteWriteFence", 0L),
                    new com.mongodb.client.model.ReplaceOptions().upsert(true));
        }

        SourceConfigCipher cipher() {
            String material = SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material");
            return new SourceConfigCipher(Base64.getUrlDecoder().decode(material));
        }

        RequiredNoteStore paused(CountDownLatch entered, CountDownLatch release) {
            SourceConfigCipher selected = cipher();
            SourceConfigCipherProvider provider = new SourceConfigCipherProvider() {
                @Override public SourceConfigCipher current() { return selected; }
                @Override public SourceConfigCipher refresh() { return selected; }
                @Override public SourceConfigCipher currentForWrite() {
                    entered.countDown();
                    try {
                        if (!release.await(10, TimeUnit.SECONDS)) throw new AssertionError("write not released");
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(interrupted);
                    }
                    return selected;
                }
            };
            return new MongoRequiredNoteStore(admin, database, provider);
        }
    }

    @FunctionalInterface
    private interface Scenario { void run(Fixture fixture) throws Exception; }
}
