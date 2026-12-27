package io.tapstate.adapters.mongostore;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.AiConversationStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.spi.store.PipelineDraftStore.Published;
import io.tapstate.spi.store.PipelineDraftStore.RevisionFeed;
import io.tapstate.spi.store.PipelineDraftStore.RevisionFeed.Notice;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.BsonDocument;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real configuration-only encrypted editing, publication and metadata-only wire projection witnesses. */
@RequiresDocker
class MongoConfigurationDraftStoreIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");
    private static final Instant NOW = Instant.parse("2026-10-17T00:00:00Z");
    private static final DslParser PARSER = new DslParser();

    @Test
    void privateSummaryAndBodyAreEncryptedAndBsonValuesSurviveRestartWithoutCache() {
        withConfiguration((domain, database) -> {
            var settings = Map.<String, Object>of("password", "body-secret", "long", 5L, "decimal", new BigDecimal("12.3400"),
                    "binary", new byte[]{1, 2, 3}, "nested", Map.of("$numberLong", "7"));
            var graph = new PipelineDraft.Graph(List.of(new PipelineDraft.Node("node", "transform", null, null, settings,
                    Map.of("hint", "metadata-secret"))), List.of(), new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.DAG, "summary-secret", "description-secret", graph,
                    null, null, null, null, NOW, NOW, "author");
            assertThat(domain.drafts().create(draft)).isEqualTo(PipelineDraftMutation.CREATED);
            var raw = SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).find().first();
            assertThat(raw.toJson()).doesNotContain("body-secret", "metadata-secret", "summary-secret", "description-secret", "$numberLong");
            assertThat(raw.keySet()).containsExactlyInAnyOrder("_id", "formatVersion", "revision", "deleted", "updatedAt", "summary", "body");
            assertThat(revision(database)).isOne();
            try (var reopened = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                var restored = reopened.drafts().get("orders").orElseThrow();
                var values = restored.graph().nodes().getFirst().config();
                assertThat(values).containsEntry("password", "body-secret").containsEntry("long", 5L)
                        .containsEntry("decimal", new BigDecimal("12.3400")).containsEntry("nested", Map.of("$numberLong", "7"));
                assertThat((byte[]) values.get("binary")).containsExactly((byte) 1, (byte) 2, (byte) 3);
                assertThat(reopened.drafts().listSummaries()).singleElement().satisfies(summary -> assertThat(summary.name()).isEqualTo("summary-secret"));
            }
        });
    }

    @Test void storedRevisionsReplayAfterDowntimeAndEditsDuringBootstrapReachTheLiveFeed() {
        withConfiguration((domain, database) -> {
            var drafts = domain.drafts();
            drafts.create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null));
            try (var feed = drafts.watchRevisions()) {
                drafts.replace("orders", 1, draft("orders", 2, PipelineDraft.Mode.DAG, null, null, null));
                // This revision committed after the subscription opened, before its recovery scan.
                var second = new Notice("orders", 2L, false);
                assertThat(feed.poll()).containsExactly(second);
                awaitNotice(feed, second);
                drafts.delete("orders", 2);
                awaitNotice(feed, new Notice("orders", 2L, true));
            }
            drafts.create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null));
            try (var restarted = drafts.watchRevisions()) {
                assertThat(restarted.poll()).containsExactly(new Notice("orders", 3L, false));
            }
        });
    }

    private static void awaitNotice(RevisionFeed feed, Notice expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(12).toNanos();
        while (System.nanoTime() < deadline) if (feed.poll().contains(expected)) return;
        throw new AssertionError("missing draft revision notice " + expected);
    }

    @Test
    void summariesReallyProjectOutTheEncryptedBodyOnTheMongoWire() {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null));
            List<BsonDocument> commands = new CopyOnWriteArrayList<>();
            CommandListener witness = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (event.getCommandName().equals("find")) commands.add(event.getCommand().clone());
                }
            };
            try (var observed = MongoClients.create(MongoClientSettings.builder().applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl()))
                    .addCommandListener(witness).build())) {
                var ciphers = SourceConfigCipherProvider.fixed(cipher(database));
                var target = observed.getDatabase(database.getName());
                var store = new MongoConfigurationDraftStore(observed, target, ciphers, new MongoConfigurationArtifactStore(observed, target, ciphers));
                assertThat(store.listSummaries(0, 1)).hasSize(1);
                assertThat(commands).hasSize(1);
                var projection = commands.getFirst().getDocument("projection");
                assertThat(projection.keySet()).containsExactlyInAnyOrder("_id", "formatVersion", "revision", "deleted", "updatedAt", "summary");
                assertThat(projection.getInt32("summary").getValue()).isOne();
                assertThat(projection.containsKey("body")).isFalse();
            }
        });
    }

    @Test
    void autosaveRebaseDeleteAndRecreationKeepDraftCasWithoutAdvancingPublishedConfiguration() {
        withConfiguration((domain, database) -> {
            var store = domain.drafts();
            assertThat(store.create(draft("orders", 1, PipelineDraft.Mode.WIZARD, "old", 1L, "published"))).isEqualTo(PipelineDraftMutation.CREATED);
            assertThat(store.create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null))).isEqualTo(PipelineDraftMutation.ALREADY_EXISTS);
            assertThat(store.replace("orders", 1, draft("orders", 2, PipelineDraft.Mode.DAG, "old", 1L, "published")))
                    .isEqualTo(PipelineDraftMutation.MODE_CONFLICT);
            var replacement = draft("orders", 2, PipelineDraft.Mode.WIZARD, "new", 1L, "published");
            assertThat(store.replace("orders", 1, replacement)).isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
            assertThat(store.rebase("orders", 1, "old", replacement)).isEqualTo(PipelineDraftMutation.REPLACED);
            assertThat(store.delete("orders", 1)).isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
            assertThat(store.delete("orders", 2)).isEqualTo(PipelineDraftMutation.DELETED);
            assertThat(revision(database)).isOne();
            assertThat(SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).find().first().keySet())
                    .containsExactlyInAnyOrder("_id", "formatVersion", "revision", "deleted", "updatedAt");
            assertThat(store.get("orders")).isEmpty();
            assertThat(store.create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null))).isEqualTo(PipelineDraftMutation.CREATED);
            assertThat(store.get("orders").orElseThrow().revision()).isEqualTo(3);
            assertThat(store.replace("orders", 2, draft("orders", 3, PipelineDraft.Mode.DAG, null, null, null)))
                    .isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
            assertThat(store.publish(publication("orders", 2, null, Map.of()))).isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
            assertThat(revision(database)).isOne();
        });
    }

    @Test
    void publishingIncludesArtifactStableStateNotesAndPublicationMarkersInOneConfigurationTransaction() {
        withConfiguration((domain, database) -> {
            var source = source("src", "secret"); domain.artifacts().create(source);
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null));
            long before = revision(database);
            var publication = publication("orders", 1, null, Map.of("src", CanonicalHash.of(source)));
            assertThat(domain.drafts().publish(publication)).isEqualTo(PipelineDraftMutation.PUBLISHED);
            assertThat(domain.artifacts().get("orders")).contains(publication.artifact());
            var saved = domain.drafts().get("orders").orElseThrow();
            assertThat(saved.baseArtifactHash()).isEqualTo(publication.publishedArtifactHash());
            assertThat(saved.publishedDraftRevision()).isOne();
            assertThat(revision(database)).isEqualTo(before + 1);
            assertThat(SystemCollections.OPERATOR_GENERATIONS.on(database).find(new Document("_id", "orders")).first())
                    .containsEntry("stateGeneration", 1L);
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(database).find(new Document("_id.namespace", "pdk.state.orders.capture.src")).first()).isNotNull();
            assertThat(domain.drafts().replace("orders", 1, draft("orders", 2, PipelineDraft.Mode.DAG, null, null, null)))
                    .isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
            assertThat(domain.drafts().replace("orders", 1, draft("orders", 2, PipelineDraft.Mode.DAG,
                    saved.baseArtifactHash(), saved.publishedDraftRevision(), saved.publishedArtifactHash())))
                    .isEqualTo(PipelineDraftMutation.REPLACED);
            assertThat(revision(database)).isEqualTo(before + 1);
        });
    }

    @ParameterizedTest
    @CsvSource({"2, true", "4, false"})
    void publicationAttemptsCommitAtMostThreeTimes(int unknownReplies, boolean confirmed) {
        withPublicationFault("commitTransaction", unknownReplies, ambiguousCommitFault(confirmed), confirmed,
                (store, publication, commands) -> {
                    if (confirmed) {
                        assertThat(store.publishWithGeneration(publication)).isEqualTo(new Published(PipelineDraftMutation.PUBLISHED, 1));
                    } else {
                        assertThatThrownBy(() -> store.publishWithGeneration(publication))
                                .isInstanceOfSatisfying(TapstateException.class, error -> {
                                    assertThat(error.code()).isEqualTo(IoError.PIPELINE_COMMIT_OUTCOME_UNKNOWN);
                                    assertThat(error.args()).containsExactlyEntriesOf(Map.of("pipeline", "orders"));
                                });
                    }
                    var starts = commands.stream().filter(command -> command.containsKey("startTransaction")).toList();
                    assertThat(starts).hasSize(1);
                    var first = starts.getFirst();
                    assertThat(first.getDocument("readConcern").getString("level").getValue()).isEqualTo("snapshot");
                    assertThat(commands.stream().filter(command -> command.containsKey("abortTransaction"))).isEmpty();
                    assertThat(commands.stream().filter(command -> command.containsKey("commitTransaction")))
                            .hasSize(3).allSatisfy(commit -> {
                                assertThat(commit.get("lsid")).isEqualTo(first.get("lsid"));
                                assertThat(commit.get("txnNumber")).isEqualTo(first.get("txnNumber"));
                                var writeConcern = commit.getDocument("writeConcern");
                                assertThat(writeConcern.getString("w").getValue()).isEqualTo("majority");
                                assertThat(writeConcern.getBoolean("j").getValue()).isTrue();
                            });
                });
    }

    @Test
    void publicationRetriesATransientTransactionBodyFailure() {
        withPublicationFault("find", 1, new Document("errorCode", 112)
                .append("errorLabels", List.of(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)), true,
                (store, publication, commands) -> {
                    assertThat(store.publishWithGeneration(publication)).isEqualTo(new Published(PipelineDraftMutation.PUBLISHED, 1));
                    var starts = commands.stream().filter(command -> command.containsKey("startTransaction")).toList();
                    assertThat(starts).hasSize(2);
                    assertThat(starts.getFirst().get("txnNumber")).isNotEqualTo(starts.getLast().get("txnNumber"));
                    assertThat(commands.stream().filter(command -> command.containsKey("abortTransaction")))
                            .singleElement().satisfies(abort -> assertThat(abort.get("txnNumber")).isEqualTo(starts.getFirst().get("txnNumber")));
                    assertThat(commands.stream().filter(command -> command.containsKey("commitTransaction")))
                            .singleElement().satisfies(commit -> assertThat(commit.get("txnNumber")).isEqualTo(starts.getLast().get("txnNumber")));
                });
    }

    private static Document ambiguousCommitFault(boolean confirmed) {
        // A command error prevents execution when exhausting the commit budget.
        // The recovery case still exercises write-concern replies before the third attempt succeeds.
        var fault = confirmed
                ? new Document("writeConcernError", new Document("code", 64).append("errmsg", "test commit acknowledgement lost"))
                : new Document("errorCode", 1);
        return fault.append("errorLabels", List.of(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL));
    }

    private static void withPublicationFault(String command, int times, Document fault, boolean committed,
            PublicationScenario scenario) {
        withConfiguration((domain, raw) -> {
            var database = raw.withReadConcern(ReadConcern.MAJORITY);
            domain.artifacts().create(source("src", "secret"));
            var initialDraft = draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null);
            domain.drafts().create(initialDraft);
            long before = revision(database);
            var publication = publication("orders", 1, null, Map.of());
            withObservedFault(database, command, times, fault, (store, commands) -> {
                scenario.run(store, publication, commands);
                var saved = domain.drafts().get("orders").orElseThrow();
                var generation = SystemCollections.OPERATOR_GENERATIONS.on(database).find(new Document("_id", "orders")).first();
                var scope = SystemCollections.PDK_NOTE_SCOPES.on(database)
                        .find(new Document("_id.namespace", "pdk.state.orders.capture.src")).first();
                if (committed) {
                    assertThat(domain.artifacts().get("orders")).contains(publication.artifact());
                    assertThat(saved.baseArtifactHash()).isEqualTo(publication.publishedArtifactHash());
                    assertThat(saved.publishedDraftRevision()).isEqualTo(publication.expectedDraftRevision());
                    assertThat(saved.publishedArtifactHash()).isEqualTo(publication.publishedArtifactHash());
                    assertThat(generation).containsEntry("stateGeneration", 1L);
                    assertThat(scope).isNotNull();
                    assertThat(revision(database)).isEqualTo(before + 1);
                } else {
                    assertThat(domain.artifacts().get("orders")).isEmpty();
                    assertThat(saved).isEqualTo(initialDraft);
                    assertThat(generation).isNull();
                    assertThat(scope).isNull();
                    assertThat(revision(database)).isEqualTo(before);
                }
            });
        });
    }

    @ParameterizedTest
    @CsvSource({"2, true", "4, false"})
    void definitionChangesBoundAmbiguousCommits(int unknownReplies, boolean confirmed) {
        withConfiguration((domain, raw) -> {
            var database = raw.withReadConcern(ReadConcern.MAJORITY);
            var publication = publishedDefinition(domain);
            var changed = changedDefinition();
            var hash = CanonicalHash.of(changed);
            var change = new PipelineDraft.DefinitionChange("orders", publication.publishedArtifactHash(),
                    changed, hash, Map.of(), draft -> changedDraft(draft, hash));
            long before = revision(database);
            var initialDraft = domain.drafts().get("orders").orElseThrow();
            var generations = SystemCollections.OPERATOR_GENERATIONS.on(database);
            var generationBefore = generations.find(new Document("_id", "orders")).first();
            withObservedFault(database, "commitTransaction", unknownReplies, ambiguousCommitFault(confirmed), (store, commands) -> {
                if (confirmed) {
                    assertThat(store.changeDefinition(change)).isEqualTo(PipelineDraftMutation.REPLACED);
                } else {
                    assertThatThrownBy(() -> store.changeDefinition(change))
                            .isInstanceOfSatisfying(TapstateException.class, error -> {
                                assertThat(error.code()).isEqualTo(IoError.PIPELINE_COMMIT_OUTCOME_UNKNOWN);
                                assertThat(error.args()).containsExactlyEntriesOf(Map.of("pipeline", "orders"));
                            });
                }
                var starts = commands.stream().filter(command -> command.containsKey("startTransaction")).toList();
                assertThat(starts).hasSize(1);
                assertThat(commands.stream().filter(command -> command.containsKey("commitTransaction")))
                        .hasSize(3).allSatisfy(commit -> {
                            assertThat(commit.get("lsid")).isEqualTo(starts.getFirst().get("lsid"));
                            assertThat(commit.get("txnNumber")).isEqualTo(starts.getFirst().get("txnNumber"));
                        });

                assertThat(domain.artifacts().get("orders")).contains(confirmed ? changed : publication.artifact());
                assertThat(domain.drafts().get("orders")).contains(confirmed ? changedDraft(initialDraft, hash) : initialDraft);
                assertThat(generations.find(new Document("_id", "orders")).first()).isEqualTo(generationBefore);
                assertThat(revision(database)).isEqualTo(confirmed ? before + 1 : before);
            });
        });
    }

    private static void withObservedFault(MongoDatabase database, String command, int times, Document fault,
            BiConsumer<MongoConfigurationDraftStore, List<BsonDocument>> scenario) {
        withObservedFault(database, command, times, fault, false, scenario);
    }

    private static void withObservedFault(MongoDatabase database, String command, int times, Document fault,
            boolean conversations, BiConsumer<MongoConfigurationDraftStore, List<BsonDocument>> scenario) {
        var ciphers = SourceConfigCipherProvider.fixed(cipher(database));
        List<BsonDocument> commands = new CopyOnWriteArrayList<>();
        var witness = new CommandListener() {
            @Override public void commandStarted(CommandStartedEvent event) {
                if (event.getCommand().containsKey("autocommit")) commands.add(event.getCommand().clone());
            }
        };
        String appName = database.getName();
        try (var observed = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).applicationName(appName)
                .addCommandListener(witness).build())) {
            var target = observed.getDatabase(database.getName());
            var store = new MongoConfigurationDraftStore(observed, target, ciphers, new MongoConfigurationArtifactStore(observed, target, ciphers));
            if (conversations) {
                var users = new MongoFirstAdminStore(observed, target, new MongoStorageBindingStore(observed, target, ciphers));
                store.attach(new MongoAiConversationStore(observed, target, ciphers, "cluster-a", users, store));
            }
            var admin = observed.getDatabase("admin");
            admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", times))
                    .append("data", fault.append("failCommands", List.of(command)).append("appName", appName)));
            try {
                scenario.accept(store, commands);
            } finally {
                admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                if (command.equals("commitTransaction") && fault.containsKey("errorCode") && !commands.isEmpty()) {
                    // A refused commit leaves a server transaction open. Release it after verifying state.
                    admin.runCommand(new Document("killSessions", List.of(commands.getFirst().getDocument("lsid"))));
                }
            }
        }
    }

    @FunctionalInterface
    private interface PublicationScenario {
        void run(MongoConfigurationDraftStore store, PipelineDraft.Publication publication, List<BsonDocument> commands);
    }

    @Test
    void concurrentAlertActivityDoesNotReplayPublicationDependencyReads() {
        withConfiguration((domain, database) -> {
            var source = source("src", "secret"); domain.artifacts().create(source);
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null));
            var publication = publication("orders", 1, null, Map.of("src", CanonicalHash.of(source)));
            long before = revision(database);
            var dependencyReads = new java.util.concurrent.atomic.AtomicInteger();
            var triggered = new java.util.concurrent.atomic.AtomicBoolean();
            var competing = new java.util.concurrent.atomic.AtomicReference<java.util.concurrent.Future<?>>();
            try (var writer = Executors.newSingleThreadExecutor()) {
                MongoCommandObservation.COLLECTIONS.set((command, collection) -> {
                    if (!command.equals("aggregate") || !collection.equals("sources")) return;
                    dependencyReads.incrementAndGet();
                    if (!triggered.compareAndSet(false, true)) return;
                    competing.set(writer.submit(() -> SystemCollections.CONFIGURATION_VERSION.on(database)
                            .updateOne(new Document("_id", "configuration"),
                                    new Document("$inc", new Document("alertWriteFence", 1L)))));
                    try { competing.get().get(100, TimeUnit.MILLISECONDS); }
                    catch (java.util.concurrent.TimeoutException orderingHeld) {
                        // A publication that already owns the ordering document completes before this writer.
                    } catch (Exception failed) { throw new AssertionError(failed); }
                });
                try { assertThat(domain.drafts().publish(publication)).isEqualTo(PipelineDraftMutation.PUBLISHED); }
                finally { MongoCommandObservation.COLLECTIONS.remove(); }
                competing.get().get(5, TimeUnit.SECONDS);
            }
            assertThat(triggered).isTrue();
            assertThat(dependencyReads).as("an unrelated alert write must not replay the dependency snapshot").hasValue(1);
            assertThat(revision(database)).isEqualTo(before + 1);
            assertThat(domain.artifacts().get("orders")).contains(publication.artifact());
            assertThat(domain.drafts().get("orders").orElseThrow().publishedArtifactHash()).isEqualTo(publication.publishedArtifactHash());
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "wrong-type", "array", "exhausted", "invalid-schema"})
    void earlyPublicationOrderingCannotCommitAcrossInvalidConfiguration(String damage) {
        withConfiguration((domain, database) -> {
            var source = source("src", "secret"); domain.artifacts().create(source);
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null));
            var versions = SystemCollections.CONFIGURATION_VERSION.on(database);
            if (damage.equals("missing")) versions.deleteOne(new Document("_id", "configuration"));
            else if (damage.equals("invalid-schema")) SystemCollections.SCHEMA_MIGRATIONS.on(database)
                    .updateOne(new Document("_id", "config"), new Document("$set", new Document("validation", new Document("phase", "PREPARING"))));
            else versions.updateOne(new Document("_id", "configuration"), new Document("$set",
                    new Document("revision", damage.equals("wrong-type") ? "invalid" : damage.equals("array") ? List.of(1L) : Long.MAX_VALUE - 1)));
            var before = versions.find().first();
            var saved = domain.drafts().get("orders");
            assertThatThrownBy(() -> domain.drafts().publish(publication("orders", 1, null, Map.of("src", CanonicalHash.of(source)))))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        if (!damage.equals("invalid-schema")) assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    });
            assertThat(versions.find().first()).isEqualTo(before);
            assertThat(domain.artifacts().get("orders")).isEmpty();
            assertThat(domain.drafts().get("orders")).isEqualTo(saved);
            assertThat(SystemCollections.OPERATOR_GENERATIONS.on(database).find(new Document("_id", "orders")).first()).isNull();
        });
    }

    @Test
    void failedFinalDraftWriteRollsBackArtifactScopeMappingVersionAndKeyFence() {
        withConfiguration((domain, database) -> {
            domain.artifacts().create(source("src", "secret"));
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null));
            var second = draft("another", 1, PipelineDraft.Mode.DAG, null, null, null);
            second = new PipelineDraft(second.pipelineId(), 1, 1, second.mode(), second.name(), second.description(), second.graph(), null,
                    null, null, null, NOW, NOW.plusSeconds(1), "author");
            domain.drafts().create(second);
            SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).createIndex(new Document("updatedAt", 1),
                    new IndexOptions().unique(true).name("forced_unique_updated_at"));
            long version = revision(database);
            var key = SystemCollections.CLUSTER_KEYS.on(database).find().first();
            assertThatThrownBy(() -> domain.drafts().publish(publication("orders", 1, null, Map.of())))
                    .isInstanceOf(TapstateException.class);
            assertThat(domain.artifacts().get("orders")).isEmpty();
            assertThat(SystemCollections.OPERATOR_GENERATIONS.on(database).find(new Document("_id", "orders")).first()).isNull();
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(database).find(new Document("_id.namespace", "pdk.state.orders.capture.src")).first()).isNull();
            assertThat(domain.drafts().get("orders").orElseThrow().publishedDraftRevision()).isNull();
            assertThat(revision(database)).isEqualTo(version);
            assertThat(SystemCollections.CLUSTER_KEYS.on(database).find().first()).isEqualTo(key);
        });
    }

    @Test
    void definitionChangesCarryTheMatchingEncryptedDraftAndAdvanceOnePublishedRevision() {
        withConfiguration((domain, database) -> {
            var publication = publishedDefinition(domain);
            var changed = changedDefinition();
            String hash = CanonicalHash.of(changed);
            long before = revision(database);
            var mapping = SystemCollections.OPERATOR_GENERATIONS.on(database).find(new Document("_id", "orders")).first();
            assertThat(domain.drafts().changeDefinition(new PipelineDraft.DefinitionChange("orders",
                    publication.publishedArtifactHash(), changed, hash, Map.of(), current -> changedDraft(current, hash))))
                    .isEqualTo(PipelineDraftMutation.REPLACED);
            assertThat(domain.artifacts().get("orders")).contains(changed);
            var saved = domain.drafts().get("orders").orElseThrow();
            assertThat(saved.revision()).isEqualTo(2);
            assertThat(saved.baseArtifactHash()).isEqualTo(hash);
            assertThat(saved.name()).isEqualTo("definition-change-secret");
            assertThat(saved.publishedDraftRevision()).isOne();
            assertThat(saved.publishedArtifactHash()).isEqualTo(publication.publishedArtifactHash());
            assertThat(revision(database)).isEqualTo(before + 1);
            assertThat(SystemCollections.OPERATOR_GENERATIONS.on(database).find(new Document("_id", "orders")).first())
                    .isEqualTo(mapping);
            assertThat(SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).find().first().toJson())
                    .doesNotContain("definition-change-secret");
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"absent", "deleted", "unrelated"})
    void definitionChangesNeverCreateResurrectOrRebaseAnUnrelatedDraft(String state) {
        withConfiguration((domain, database) -> {
            var original = publication("orders", 1, null, Map.of()).artifact();
            domain.artifacts().create(original);
            if (!state.equals("absent")) {
                domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, "another-definition", null, null));
                if (state.equals("deleted")) domain.drafts().delete("orders", 1);
            }
            var rows = SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database);
            var beforeDraft = rows.find().first();
            long before = revision(database);
            var changed = changedDefinition();
            assertThat(domain.drafts().changeDefinition(new PipelineDraft.DefinitionChange("orders",
                    CanonicalHash.of(original), changed, CanonicalHash.of(changed), Map.of(), current -> {
                        throw new AssertionError("an unrelated or absent draft must not be changed");
                    }))).isEqualTo(PipelineDraftMutation.REPLACED);
            assertThat(domain.artifacts().get("orders")).contains(changed);
            assertThat(rows.find().first()).isEqualTo(beforeDraft);
            assertThat(revision(database)).isEqualTo(before + 1);
        });
    }

    @Test
    void movedDefinitionOrWorkspaceDependencyRefusesWithoutChangingConfigurationOrDraft() {
        withConfiguration((domain, database) -> {
            var source = source("src", "first-secret");
            domain.artifacts().create(source);
            var publication = publishedDefinition(domain);
            var changed = changedDefinition();
            domain.artifacts().replace("src", CanonicalHash.of(source), source("src", "changed-secret"));
            long before = revision(database);
            var beforeDraft = SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).find().first();
            for (var expected : List.of(Map.of("hash", "moved", "dependency", "current"),
                    Map.of("hash", publication.publishedArtifactHash(), "dependency", CanonicalHash.of(source)))) {
                Map<String, String> dependencies = expected.get("dependency").equals("current") ? Map.of()
                        : Map.of("src", expected.get("dependency"));
                assertThat(domain.drafts().changeDefinition(new PipelineDraft.DefinitionChange("orders",
                        expected.get("hash"), changed, CanonicalHash.of(changed), dependencies,
                        current -> changedDraft(current, CanonicalHash.of(changed)))))
                        .isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);
            }
            assertThat(domain.artifacts().get("orders")).contains(publication.artifact());
            assertThat(SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).find().first()).isEqualTo(beforeDraft);
            assertThat(revision(database)).isEqualTo(before);
        });
    }

    @Test
    void aFailedFinalDefinitionDraftWriteRollsBackArtifactVersionMappingAndKeyFence() {
        withConfiguration((domain, database) -> {
            var publication = publishedDefinition(domain);
            var other = draft("another", 1, PipelineDraft.Mode.DAG, null, null, null);
            domain.drafts().create(new PipelineDraft(other.pipelineId(), other.schemaVersion(), other.revision(), other.mode(),
                    other.name(), other.description(), other.graph(), other.wizard(), other.baseArtifactHash(),
                    other.publishedDraftRevision(), other.publishedArtifactHash(), NOW, NOW.plusSeconds(2), "author"));
            var rows = SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database);
            rows.createIndex(new Document("updatedAt", 1), new IndexOptions().unique(true).name("forced_definition_updated_at"));
            var beforeDraft = rows.find(new Document("_id", "orders")).first();
            long before = revision(database);
            var mapping = SystemCollections.OPERATOR_GENERATIONS.on(database).find(new Document("_id", "orders")).first();
            var key = SystemCollections.CLUSTER_KEYS.on(database).find().first();
            var changed = changedDefinition();
            assertThatThrownBy(() -> domain.drafts().changeDefinition(new PipelineDraft.DefinitionChange("orders",
                    publication.publishedArtifactHash(), changed, CanonicalHash.of(changed), Map.of(),
                    current -> changedDraft(current, CanonicalHash.of(changed)))))
                    .isInstanceOf(TapstateException.class);
            assertThat(domain.artifacts().get("orders")).contains(publication.artifact());
            assertThat(rows.find(new Document("_id", "orders")).first()).isEqualTo(beforeDraft);
            assertThat(revision(database)).isEqualTo(before);
            assertThat(SystemCollections.OPERATOR_GENERATIONS.on(database).find(new Document("_id", "orders")).first()).isEqualTo(mapping);
            assertThat(SystemCollections.CLUSTER_KEYS.on(database).find().first()).isEqualTo(key);
        });
    }

    @Test
    void staleDependenciesAndEveryOtherArtifactKindRefusePublicationWithoutSideEffects() {
        withConfiguration((domain, database) -> {
            var original = source("src", "old"); domain.artifacts().create(original);
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null));
            domain.artifacts().replace("src", CanonicalHash.of(original), source("src", "new"));
            long before = revision(database);
            assertThat(domain.drafts().publish(publication("orders", 1, null, Map.of("src", CanonicalHash.of(original)))))
                    .isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);
            assertThat(revision(database)).isEqualTo(before);
            for (String kind : List.of("source", "transform", "view", "serve")) {
                String id = "taken_" + kind;
                var existing = kind.equals("source") ? source(id, "secret") : PARSER.parse("version: tapstate/v1\nkind: " + kind + "\nid: " + id + "\n"
                        + (kind.equals("transform") ? "type: filter\nexpr: 'true'\n" : kind.equals("view") ? "primary_key: id\n" : ""));
                domain.artifacts().create(existing);
                domain.drafts().create(draft(id, 1, PipelineDraft.Mode.DAG, null, null, null));
                long version = revision(database);
                assertThat(domain.drafts().publish(publication(id, 1, null, Map.of()))).isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);
                assertThat(domain.artifacts().get(id)).contains(existing);
                assertThat(revision(database)).isEqualTo(version);
            }
        });
    }

    @Test
    void twoClientsKeepOneDraftCreateAndOneExpectedRevisionWinner() {
        withConfiguration((domain, database) -> {
            try (var other = MongoConfigurationDomain.open(settings(database), "cluster-a"); var executor = Executors.newFixedThreadPool(2)) {
                var ready = new CountDownLatch(2); var start = new CountDownLatch(1);
                var a = executor.submit(() -> { ready.countDown(); start.await(10, TimeUnit.SECONDS); return domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null)); });
                var b = executor.submit(() -> { ready.countDown(); start.await(10, TimeUnit.SECONDS); return other.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null)); });
                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue(); start.countDown();
                assertThat(List.of(a.get(20, TimeUnit.SECONDS), b.get(20, TimeUnit.SECONDS)))
                        .containsExactlyInAnyOrder(PipelineDraftMutation.CREATED, PipelineDraftMutation.ALREADY_EXISTS);
                var x = executor.submit(() -> domain.drafts().replace("orders", 1, draft("orders", 2, PipelineDraft.Mode.DAG, null, null, null)));
                var y = executor.submit(() -> other.drafts().replace("orders", 1, draft("orders", 2, PipelineDraft.Mode.DAG, null, null, null)));
                assertThat(List.of(x.get(20, TimeUnit.SECONDS), y.get(20, TimeUnit.SECONDS)))
                        .containsExactlyInAnyOrder(PipelineDraftMutation.REPLACED, PipelineDraftMutation.REVISION_CONFLICT);
                assertThat(revision(database)).isOne();
            }
        });
    }

    @Test
    void bodySwapsAndPlaintextAreRefusedWithoutRepairWhileSummariesStayIndependent() {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("a", 1, PipelineDraft.Mode.DAG, null, null, null));
            domain.drafts().create(draft("b", 1, PipelineDraft.Mode.DAG, null, null, null));
            var rows = SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database);
            String body = rows.find(new Document("_id", "a")).first().getString("body");
            rows.updateOne(new Document("_id", "b"), new Document("$set", new Document("body", body)));
            assertThatThrownBy(() -> domain.drafts().get("b")).satisfies(MongoConfigurationDraftStoreIT::unreadable);
            assertThat(domain.drafts().listSummaries()).hasSize(2);
            assertThatThrownBy(() -> MongoConfigurationDomain.open(settings(database), "cluster-a"))
                    .satisfies(MongoConfigurationDraftStoreIT::unreadable);
            rows.replaceOne(new Document("_id", "b"), MongoPipelineDraftStore.toDocument(draft("b", 1, PipelineDraft.Mode.DAG, null, null, null)));
            assertThatThrownBy(() -> domain.drafts().get("b")).satisfies(MongoConfigurationDraftStoreIT::unreadable);
            assertThat(rows.find(new Document("_id", "b")).first()).containsKey("graph");
        });
    }

    @Test
    void authenticatedMissingGraphFieldsNeverReceiveLegacyEmptyDefaults() {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null));
            var raw = new org.bson.RawBsonDocument(new Document("graph", new Document("viewport", new Document("x", 0D).append("y", 0D).append("zoom", 1D))), new org.bson.codecs.DocumentCodec());
            byte[] bytes = Arrays.copyOfRange(raw.getBackingArray(), raw.getByteOffset(), raw.getByteOffset() + raw.getByteLength());
            String envelope = cipher(database).encryptBytes(JsonWriter.write(List.of("pipeline-draft", "orders", 1L, "body")), "pipeline-draft", bytes);
            SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).updateOne(new Document("_id", "orders"), new Document("$set", new Document("body", envelope)));
            assertThatThrownBy(() -> domain.drafts().get("orders")).satisfies(MongoConfigurationDraftStoreIT::unreadable);
            assertThat(domain.drafts().list()).isEmpty();
            assertThat(domain.drafts().listSummaries()).hasSize(1);
        });
    }

    @Test
    void wizardRelatedTransformsAndOutputKeepTheirTypedPrivateValues() {
        withConfiguration((domain, database) -> {
            var fields = Map.<String, Object>of("nested", Map.of("$date", "literal"), "amount", new BigDecimal("1.2300"));
            var transform = new PipelineDraft.Transform("t", "fields", fields);
            var wizard = new PipelineDraft.Wizard(new PipelineDraft.Root("root", "src", "orders", List.of("id"), List.of(transform)),
                    List.of(new PipelineDraft.Related("child", "root", "src", "lines",
                            new PipelineDraft.Relation(List.of(new PipelineDraft.FieldPair("order_id", "id")), PipelineDraft.Shape.ARRAY,
                                    "lines", List.of("id"), List.of("id")), List.of(transform))),
                    List.of(transform), new PipelineDraft.Output("target", fields));
            var draft = new PipelineDraft("wizard", 1, 1, PipelineDraft.Mode.WIZARD, "private-name", "", null, wizard,
                    null, null, null, NOW, NOW, "author");
            domain.drafts().create(draft);
            assertThat(domain.drafts().get("wizard").orElseThrow()).isEqualTo(draft);
            assertThat(SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).find().first().toJson())
                    .doesNotContain("private-name", "literal", "order_id");
        });
    }

    @Test
    void requestCaptureOwnsNestedMapsAndBinaryBeforeCallingTheKeyProvider() {
        withConfiguration((domain, database) -> {
            byte[] callerBytes = new byte[]{1, 2};
            var callerMap = new java.util.LinkedHashMap<String, Object>(); callerMap.put("value", "original-secret");
            var graph = new PipelineDraft.Graph(List.of(new PipelineDraft.Node("n", "transform", null, null,
                    Map.of("nested", callerMap, "bytes", callerBytes), Map.of())), List.of(), new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("snapshot", 1, 1, PipelineDraft.Mode.DAG, "", "", graph, null, null, null, null, NOW, NOW, "author");
            SourceConfigCipher original = cipher(database);
            SourceConfigCipherProvider provider = new SourceConfigCipherProvider() {
                @Override public SourceConfigCipher current() { return original; }
                @Override public SourceConfigCipher refresh() { callerBytes[0] = 9; callerMap.put("value", "changed-secret"); return original; }
            };
            try (var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
                var ownDatabase = client.getDatabase(database.getName());
                var store = new MongoConfigurationDraftStore(client, ownDatabase, provider,
                        new MongoConfigurationArtifactStore(client, ownDatabase, provider));
                store.create(draft);
                assertThat(callerBytes[0]).isEqualTo((byte) 9);
                var config = store.get("snapshot").orElseThrow().graph().nodes().getFirst().config();
                assertThat(config).containsEntry("nested", Map.of("value", "original-secret"));
                assertThat((byte[]) config.get("bytes")).containsExactly((byte) 1, (byte) 2);
            }
        });
    }

    @Test
    void unsupportedValuesAndMissingKeyNeverCommitOrRecreateNecessaryConfiguration() {
        withConfiguration((domain, database) -> {
            var graph = new PipelineDraft.Graph(List.of(new PipelineDraft.Node("n", "transform", null, null,
                    Map.of("secret", new BigDecimal("123456789012345678901234567890123456789")), Map.of())), List.of(), new PipelineDraft.Viewport(0, 0, 1));
            var invalid = new PipelineDraft("bad", 1, 1, PipelineDraft.Mode.DAG, "", "", graph, null, null, null, null, NOW, NOW, "author");
            assertThatThrownBy(() -> domain.drafts().create(invalid)).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(IoError.DOCUMENT_INVALID); assertThat(error.getCause()).isNull();
                assertThat(error.getMessage()).doesNotContain("123456789012345678901234567890123456789");
            });
            assertThat(domain.drafts().get("bad")).isEmpty();
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null));
            var before = SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).find().first();
            SystemCollections.CLUSTER_KEYS.on(database).deleteMany(new Document());
            assertThatThrownBy(() -> domain.drafts().replace("orders", 1, draft("orders", 2, PipelineDraft.Mode.DAG, null, null, null)))
                    .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(StoreError.SOURCE_CONFIG_KEYRING_INVALID));
            assertThatThrownBy(() -> domain.drafts().delete("orders", 1)).isInstanceOf(TapstateException.class);
            assertThat(SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).find().first()).isEqualTo(before);
            assertThat(SystemCollections.CLUSTER_KEYS.on(database).countDocuments()).isZero();
            assertThat(revision(database)).isOne();
        });
    }

    @Test
    void ordinaryOpenNeverRecreatesADeletedDraftIndex() {
        withConfiguration((domain, database) -> {
            SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).dropIndex("pipeline_drafts_revision");
            try (var reopened = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                assertThat(reopened.drafts().list()).isEmpty();
            }
            assertThat(IndexEnsure.existing(SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database),
                    SystemCollections.CONFIG_PIPELINE_DRAFTS.indexes().getFirst())).isNull();
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"ttl", "extra-ttl", "partial", "sparse", "hidden"})
    void unsafeDraftIndexesAreReportedByInspectionWithoutRepair(String option) {
        withConfiguration((domain, database) -> {
            var collection = SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database);
            String name = option.equals("extra-ttl") ? "extra_unsafe_ttl" : "pipeline_drafts_updated_at";
            if (!option.equals("extra-ttl")) collection.dropIndex(name);
            var options = new IndexOptions().name(name);
            switch (option) {
                case "ttl", "extra-ttl" -> options.expireAfter(1_000_000_000L, TimeUnit.SECONDS);
                case "partial" -> options.partialFilterExpression(new Document("deleted", false));
                case "sparse" -> options.sparse(true);
                case "hidden" -> options.hidden(true);
                default -> throw new AssertionError(option);
            }
            collection.createIndex(new Document("updatedAt", option.equals("extra-ttl") ? -1 : 1), options);
            var before = collection.listIndexes().into(new java.util.ArrayList<>());
            try (var reopened = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                assertThat(reopened.drafts().list()).isEmpty();
                assertThat(reopened.inspectStructure(new MongoReadBudget(java.time.Duration.ofSeconds(5))))
                        .anySatisfy(issue -> {
                            assertThat(issue.collection()).isEqualTo(SystemCollections.CONFIG_PIPELINE_DRAFTS.collectionName());
                            assertThat(issue.index()).isEqualTo(name);
                        });
            }
            assertThat(collection.listIndexes().into(new java.util.ArrayList<>())).isEqualTo(before);
        });
    }

    @Test
    void anIncompleteFullRowCannotBeMistakenForASummaryProjection() {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null));
            var rows = SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database);
            rows.updateOne(new Document("_id", "orders"), new Document("$unset", new Document("body", "")));
            var before = rows.find().first();
            assertThat(domain.drafts().listSummaries()).hasSize(1);
            assertThatThrownBy(() -> domain.drafts().replace("orders", 1,
                    draft("orders", 2, PipelineDraft.Mode.DAG, null, null, null)))
                    .satisfies(MongoConfigurationDraftStoreIT::unreadable);
            assertThatThrownBy(() -> domain.drafts().delete("orders", 1)).satisfies(MongoConfigurationDraftStoreIT::unreadable);
            assertThat(rows.find().first()).isEqualTo(before);
            assertThat(revision(database)).isOne();
        });
    }

    @Test
    void encryptsTopLevelSettingsAndLiftsLegacyWizardReadModeAcrossReopen() {
        withConfiguration((domain, database) -> {
            var settings = new PipelineDraft.Settings(
                    io.tapstate.core.model.ReadMode.CDC_ONLY,
                    "2026-12-14T08:00:00Z",
                    Map.of("src_a", "latest", "src_a_alias", "2026-12-14T10:00:00+08:00"));
            var dag = new PipelineDraft("dag-sync", 1, 1, PipelineDraft.Mode.DAG, "DAG Sync", "",
                    new PipelineDraft.Graph(List.of(), List.of(), new PipelineDraft.Viewport(0, 0, 1)),
                    null, null, null, null, NOW, NOW, "author", settings);
            assertThat(domain.drafts().create(dag)).isEqualTo(PipelineDraftMutation.CREATED);

            var wizardLegacy = new PipelineDraft("wiz-legacy", 1, 1, PipelineDraft.Mode.WIZARD, "Wizard", "",
                    null, new PipelineDraft.Wizard(null, List.of(), List.of(), null, Map.of(),
                            io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY),
                    null, null, null, NOW, NOW, "author");
            assertThat(domain.drafts().create(wizardLegacy)).isEqualTo(PipelineDraftMutation.CREATED);

            var rawDag = SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).find(new Document("_id", "dag-sync")).first();
            assertThat(rawDag.toJson()).doesNotContain("cdc_only", "2026-12-14T10:00:00+08:00", "src_a_alias");

            try (var reopened = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                assertThat(reopened.drafts().get("dag-sync")).contains(dag);
                var restoredWizard = reopened.drafts().get("wiz-legacy").orElseThrow();
                assertThat(restoredWizard.settings()).isEqualTo(
                        new PipelineDraft.Settings(io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY, null, Map.of()));
            }
        });
    }

    private static PipelineDraft.Publication publishedDefinition(MongoConfigurationDomain domain) {
        domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.DAG, null, null, null));
        var publication = publication("orders", 1, null, Map.of());
        assertThat(domain.drafts().publish(publication)).isEqualTo(PipelineDraftMutation.PUBLISHED);
        return publication;
    }
    private static PipelineResource changedDefinition() {
        return (PipelineResource) PARSER.parse("version: tapstate/v1\nkind: pipeline\nid: orders\nsource: src\nmetadata: {description: changed}\n");
    }
    private static PipelineDraft changedDraft(PipelineDraft draft, String base) {
        return new PipelineDraft(draft.pipelineId(), draft.schemaVersion(), draft.revision() + 1, draft.mode(),
                "definition-change-secret", draft.description(), draft.graph(), draft.wizard(), base,
                draft.publishedDraftRevision(), draft.publishedArtifactHash(), draft.createdAt(), NOW.plusSeconds(2), "editor");
    }
    private static PipelineDraft draft(String id, long revision, PipelineDraft.Mode mode, String base, Long publishedRevision, String publishedHash) {
        return new PipelineDraft(id, 1, revision, mode, id, "", mode == PipelineDraft.Mode.DAG ? new PipelineDraft.Graph(List.of(), List.of(), new PipelineDraft.Viewport(0, 0, 1)) : null,
                mode == PipelineDraft.Mode.WIZARD ? new PipelineDraft.Wizard(new PipelineDraft.Root(id, "src", "orders", List.of(), List.of()), List.of(), List.of(), null) : null,
                base, publishedRevision, publishedHash, NOW, NOW, "author");
    }
    private static PipelineDraft.Publication publication(String id, long revision, String expected, Map<String, String> dependencies) {
        var pipeline = (PipelineResource) PARSER.parse("version: tapstate/v1\nkind: pipeline\nid: " + id + "\nsource: src\n");
        return new PipelineDraft.Publication(id, revision, expected, pipeline, CanonicalHash.of(pipeline), NOW.plusSeconds(1), "publisher", dependencies);
    }
    private static SourceResource source(String id, String secret) {
        return (SourceResource) PARSER.parse("version: tapstate/v1\nkind: source\nid: " + id + "\nconnector: mongodb\nconfig: {password: " + secret + "}\n");
    }
    private static SourceConfigCipher cipher(MongoDatabase database) {
        return new SourceConfigCipher(Base64.getUrlDecoder().decode(SystemCollections.CLUSTER_KEYS.on(database).find().first().getString("material")));
    }
    private static void unreadable(Throwable failure) {
        assertThat(failure).isInstanceOfSatisfying(TapstateException.class, error -> {
            assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
            assertThat(error.getCause()).isNull();
            assertThat(error.getMessage()).doesNotContain("body-secret", "summary-secret");
        });
    }
    private static long revision(MongoDatabase database) { return SystemCollections.CONFIGURATION_VERSION.on(database).find().first().getLong("revision"); }
    private static MongoConnectionSettings settings(MongoDatabase database) {
        return new MongoConnectionSettings(MONGO.getReplicaSetUrl(database.getName()), null, Duration.ofSeconds(5));
    }
    @Test
    void ongoingInspectionRequiresConversationCollectionsOnlyAfterActivation() {
        withConfiguration((domain, database) -> {
            var parts = SystemCollections.AI_PARTS.on(database);
            String name = parts.getNamespace().getCollectionName();
            parts.drop();
            assertThat(domain.inspectStructure(new MongoReadBudget(Duration.ofSeconds(5))))
                    .anySatisfy(issue -> {
                        assertThat(issue.collection()).isEqualTo(name);
                        assertThat(issue.problem()).isEqualTo(MongoStructureInspection.Problem.COLLECTION_MISSING);
                    });
            var config = new Document("_id", "config");
            var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
            var schema = schemas.find(config).first();
            schemas.updateOne(config, new Document("$set", new Document("installedVersion", schema.get(MongoAiConversationSchema.BASE)))
                    .append("$unset", new Document(MongoAiConversationSchema.FIELD, "").append(MongoAiConversationSchema.BASE, "")));
            assertThat(domain.inspectStructure(new MongoReadBudget(Duration.ofSeconds(5))))
                    .noneMatch(issue -> name.equals(issue.collection()));
        });
    }

    @Test
    void firstConversationCreationCannotSurviveConcurrentDraftDeletionAndRecreation() {
        verifyFirstConversation(CreationRace.RECREATE_DRAFT);
    }

    @Test
    void firstConversationCreationStopsIfTheDraftIsDeleted() {
        verifyFirstConversation(CreationRace.DELETE_DRAFT);
    }

    @Test
    void concurrentFirstConversationsUseTheSameDraftBinding() {
        verifyFirstConversation(CreationRace.CREATE_SIBLING);
    }

    private enum CreationRace { DELETE_DRAFT, RECREATE_DRAFT, CREATE_SIBLING }

    private static void verifyFirstConversation(CreationRace race) {
        withConfiguration((domain, database) -> {
            var original = draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null);
            domain.drafts().create(original);
            var readBinding = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var first = new java.util.concurrent.atomic.AtomicBoolean(true);
            var history = domain.drafts().conversations().orElseThrow();
            var scope = new AiConversationStore.Scope("local", "owner", "orders");
            try (var worker = Executors.newSingleThreadExecutor()) {
                var creation = worker.submit(() -> {
                    MongoCommandObservation.COLLECTIONS.set((command, collection) -> {
                        if (command.equals("find") && collection.equals(SystemCollections.AI_PIPELINE_BINDINGS.collectionName())
                                && first.compareAndSet(true, false)) {
                            readBinding.countDown();
                            try { assertThat(release.await(15, TimeUnit.SECONDS)).isTrue(); }
                            catch (InterruptedException failure) { Thread.currentThread().interrupt(); throw new AssertionError(failure); }
                        }
                    });
                    try {
                        return history.create(scope, () -> {}, tx -> {
                            if (tx.draft() == null) return false;
                            tx.create(new AiConversationStore.Header("old", "key", 1, 1, "old-history"));
                            return true;
                        });
                    } finally { MongoCommandObservation.COLLECTIONS.remove(); }
                });
                try {
                    assertThat(readBinding.await(15, TimeUnit.SECONDS)).isTrue();
                    if (race == CreationRace.CREATE_SIBLING) {
                        history.create(scope, () -> {}, tx -> {
                            tx.create(new AiConversationStore.Header("other", "another-key", 1, 1, "new-history"));
                            return true;
                        });
                    } else {
                        assertThat(domain.drafts().delete("orders", 1)).isEqualTo(PipelineDraftMutation.DELETED);
                        if (race == CreationRace.RECREATE_DRAFT)
                            assertThat(domain.drafts().create(original)).isEqualTo(PipelineDraftMutation.CREATED);
                    }
                } finally { release.countDown(); }
                boolean same = race == CreationRace.CREATE_SIBLING;
                assertThat(creation.get(15, TimeUnit.SECONDS)).isEqualTo(same);
                if (race == CreationRace.DELETE_DRAFT) domain.drafts().create(original);
                assertThat(SystemCollections.AI_PIPELINE_BINDINGS.on(database).countDocuments()).isEqualTo(same ? 1 : 0);
                assertThat(SystemCollections.AI_CONVERSATIONS.on(database).countDocuments()).isEqualTo(same ? 2 : 0);
                if (!same) assertThat(SystemCollections.AI_USAGE_LIMITS.on(database).countDocuments()).isZero();
                history.read(scope, tx -> {
                    assertThat(tx.header("old").isPresent()).isEqualTo(same);
                    assertThat(tx.header("other").isPresent()).isEqualTo(same);
                    return null;
                });
            }
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"create", "createIndexes"})
    void deniedConversationPreparationDdlIsCodedAndRetainsItsCursor(String command) {
        withConfiguration((domain, database) -> {
            var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
            var schema = schemas.find(new Document("_id", "config")).first();
            var marker = schema.get(MongoAiConversationSchema.FIELD, Document.class);
            marker.put("phase", "PREPARING"); marker.put("cursor", 0);
            schemas.updateOne(new Document("_id", "config"), new Document("$set", new Document(MongoAiConversationSchema.FIELD, marker)));
            var table = SystemCollections.AI_PIPELINE_BINDINGS.on(database);
            if (command.equals("create")) table.drop(); else table.dropIndexes();
            String process = "conversation-ddl-" + UUID.randomUUID();
            var settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(database.getName()), null, Duration.ofSeconds(5), process);
            try (var connection = MongoConnection.forConfiguration(settings); var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
                connection.verifyConnectivity();
                var admin = client.getDatabase("admin");
                admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                        .append("data", new Document("failCommands", List.of(command)).append("errorCode", 13)
                                .append("appName", MongoConnection.processTag(process))));
                try {
                    assertThatThrownBy(() -> MongoAiConversationSchema.prepare(connection, "cluster-a", marker.getString("operationId")))
                            .isInstanceOfSatisfying(TapstateException.class, error -> {
                                assertThat(error.code()).isEqualTo(IoError.STORE_UNAVAILABLE);
                                assertThat(error.args().get("detail")).asString().contains("code=13");
                            });
                    assertThat(schemas.find(new Document("_id", "config")).first().get(MongoAiConversationSchema.FIELD)).isEqualTo(marker);
                } finally {
                    admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                }
                MongoAiConversationSchema.prepare(connection, "cluster-a", marker.getString("operationId"));
                assertThat(schemas.find(new Document("_id", "config")).first().get(MongoAiConversationSchema.FIELD, Document.class))
                        .containsEntry("phase", "READY").containsEntry("operationId", marker.getString("operationId"));
            }
        });
    }

    @Test
    void authorizationNeverWaitsForTheCatalogWhileHoldingTheSharedKey() {
        verifyAuthorizationBeforeKeyFence(false);
    }

    @Test
    void reviewedSaveAuthorizesBeforeTakingTheSharedKey() {
        verifyAuthorizationBeforeKeyFence(true);
    }

    private void verifyAuthorizationBeforeKeyFence(boolean reviewed) {
        withConfiguration((domain, database) -> {
            var first = draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null);
            assertThat(domain.drafts().create(first)).isEqualTo(PipelineDraftMutation.CREATED);
            var store = domain.drafts().conversations().orElseThrow();
            var actor = new io.tapstate.spi.store.AiConversationStore.Scope("local", "a", "orders");
            store.create(actor, () -> {}, tx -> {
                tx.create(new io.tapstate.spi.store.AiConversationStore.Header("chat", "key", 1, 1, "title"));
                return null;
            });
            var checks = new java.util.concurrent.atomic.AtomicInteger();
            try (var other = MongoClients.create(MONGO.getReplicaSetUrl()); var session = other.startSession()) {
                store.write(actor, () -> {
                    if (checks.incrementAndGet() != 2) return;
                    // A capture holding the catalog monitor must be able to finish its key write
                    // before this final visibility check can return. Never retry the probe itself.
                    session.startTransaction();
                    var keys = SystemCollections.CLUSTER_KEYS.on(other.getDatabase(database.getName()));
                    try {
                        assertThat(keys.updateOne(session, new Document("_id", "cluster"),
                                new Document("$inc", new Document("sourceWriteFence", 1L))).getModifiedCount()).isOne();
                        session.commitTransaction();
                    } catch (com.mongodb.MongoException conflict) {
                        throw new AssertionError("final authorization holds the capture write fence", conflict);
                    }
                }, tx -> {
                    if (reviewed) {
                        var next = draft("orders", 2, PipelineDraft.Mode.WIZARD, null, null, null);
                        assertThat(tx.replaceDraft(next)).isEqualTo(PipelineDraftMutation.REPLACED);
                    }
                    tx.recordReceipt("chat", "saved", "result");
                    return null;
                });
            }
            assertThat(checks.get()).isGreaterThanOrEqualTo(4);
            assertThat(domain.drafts().get("orders").orElseThrow().revision()).isEqualTo(reviewed ? 2 : 1);
            String result = store.read(actor, tx -> tx.receipt("chat", "saved").orElseThrow());
            assertThat(result).isEqualTo("result");
        });
    }

    @Test
    void reviewedSaveCannotCommitAfterItsSelectedSourceIsDeletedAtFinalAuthorization() {
        assertSourceRemovalInvalidatesReview(false);
    }

    @Test
    void replacingASelectedSourceWithAViewInvalidatesTheReviewedSave() {
        assertSourceRemovalInvalidatesReview(true);
    }

    private void assertSourceRemovalInvalidatesReview(boolean replaceWithView) {
        withConfiguration((domain, database) -> {
            var selected = source("selected", "secret");
            assertThat(domain.artifacts().create(selected)).isEqualTo(io.tapstate.spi.store.ArtifactMutation.CREATED);
            var first = draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null);
            assertThat(domain.drafts().create(first)).isEqualTo(PipelineDraftMutation.CREATED);
            var candidate = new PipelineDraft(first.pipelineId(), first.schemaVersion(), 2, first.mode(),
                    first.name(), first.description(), null,
                    new PipelineDraft.Wizard(new PipelineDraft.Root("root", selected.id(), "orders", List.of(), List.of()),
                            List.of(), List.of(), null),
                    first.baseArtifactHash(), first.publishedDraftRevision(), first.publishedArtifactHash(),
                    first.createdAt(), NOW.plusSeconds(1), "author");
            var store = domain.drafts().conversations().orElseThrow();
            var actor = new AiConversationStore.Scope("local", "a", "orders");
            store.create(actor, () -> {}, tx -> {
                tx.create(new AiConversationStore.Header("chat", "key", 1, 1, "title"));
                return null;
            });
            var checks = new java.util.concurrent.atomic.AtomicInteger();
            assertThatThrownBy(() -> store.write(actor, () -> {
                if (domain.artifacts().get(selected.id()).filter(SourceResource.class::isInstance).isEmpty()) {
                    throw new IllegalStateException("selected source is no longer visible");
                }
                if (checks.incrementAndGet() == 2) {
                    // Remove the Source after visibility succeeds and before the final write fence.
                    if (replaceWithView) {
                        domain.artifacts().save(new io.tapstate.core.model.ViewResource(selected.id(), null, "id", null, null));
                    } else {
                        assertThat(domain.artifacts().delete(selected.id(), CanonicalHash.of(selected)))
                                .isEqualTo(io.tapstate.spi.store.ArtifactMutation.DELETED);
                    }
                }
            }, tx -> {
                assertThat(tx.replaceDraft(candidate)).isEqualTo(PipelineDraftMutation.REPLACED);
                tx.recordReceipt("chat", "apply", "saved");
                return null;
            })).isInstanceOf(IllegalStateException.class).hasMessage("selected source is no longer visible");
            if (replaceWithView) {
                assertThat(domain.artifacts().get(selected.id())).get().isInstanceOf(io.tapstate.core.model.ViewResource.class);
            } else {
                assertThat(domain.artifacts().get(selected.id())).isEmpty();
            }
            assertThat(domain.drafts().get("orders")).contains(first);
            boolean receiptAbsent = store.read(actor, tx -> tx.receipt("chat", "apply").isEmpty());
            assertThat(receiptAbsent).isTrue();
        });
    }

    @Test
    void writerOpenedBeforeActivationCannotOrphanNewHistory() {
        withConfiguration((domain, database) -> {
            var config = new Document("_id", "config");
            var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(database);
            var ready = schemas.find(config).first();
            schemas.updateOne(config, new Document("$set", new Document("installedVersion", ready.get(MongoAiConversationSchema.BASE)))
                    .append("$unset", new Document(MongoAiConversationSchema.FIELD, "").append(MongoAiConversationSchema.BASE, "")));
            try (var previous = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                assertThat(previous.drafts().conversations()).isEmpty();
                var first = draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null);
                assertThat(previous.drafts().create(first)).isEqualTo(PipelineDraftMutation.CREATED);
                schemas.replaceOne(config, ready);
                var store = domain.drafts().conversations().orElseThrow();
                var actor = new AiConversationStore.Scope("space", "account", "orders");
                store.create(actor, () -> {}, tx -> {
                    tx.create(new AiConversationStore.Header("chat", "key", 1, 1, "private"));
                    return null;
                });
                assertThatThrownBy(() -> previous.drafts().delete("orders", 1))
                        .isInstanceOfSatisfying(TapstateException.class, error -> {
                            assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                            assertThat(error.args()).containsEntry("field", MongoAiConversationSchema.FIELD);
                        });
                assertThat(domain.drafts().delete("orders", 1)).isEqualTo(PipelineDraftMutation.DELETED);
                assertThat(domain.drafts().create(first)).isEqualTo(PipelineDraftMutation.CREATED);
                boolean hidden = store.read(actor, tx -> tx.header("chat").isEmpty());
                assertThat(hidden).isTrue();
            }
        });
    }

    @Test
    void reviewedSourcesOnLegacyInstallationsStillDetectRecreation() {
        withConfiguration((domain, database) -> {
            SystemCollections.SCHEMA_MIGRATIONS.on(database).updateOne(new Document("_id", "config"),
                    new Document("$unset", new Document("sourceIdentity", "")));
            var source = source("legacy", "secret");
            domain.artifacts().create(source);
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var actor = new AiConversationStore.Scope("local", "a", "orders");
            var ids = java.util.Set.of("legacy");
            var before = store.read(actor, tx -> tx.sourceProofs(ids));
            assertThat(before).containsKey("legacy");
            var again = store.read(actor, tx -> tx.sourceProofs(ids));
            assertThat(again).isEqualTo(before);
            domain.artifacts().delete("legacy", CanonicalHash.of(source));
            domain.artifacts().create(source);
            var after = store.read(actor, tx -> tx.sourceProofs(ids));
            assertThat(after).isNotEqualTo(before);
            assertThat(domain.sourceIdentityPreparation()).isEmpty();
        });
    }

    @Test
    void privateHistorySharesReviewedSaveAndDoesNotFollowDraftRecreation() {
        withConfiguration((domain, database) -> {
            var first = draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null);
            assertThat(domain.drafts().create(first)).isEqualTo(PipelineDraftMutation.CREATED);
            var store = domain.drafts().conversations().orElseThrow();
            var a = new io.tapstate.spi.store.AiConversationStore.Scope("local", "a", "orders");
            var b = new io.tapstate.spi.store.AiConversationStore.Scope("local", "b", "orders");
            var head = new io.tapstate.spi.store.AiConversationStore.Header("chat", "key", 1, 1, "private-title");
            var epoch = store.create(a, () -> {}, tx -> {
                tx.create(head);
                tx.append("chat", new io.tapstate.spi.store.AiConversationStore.Turn("t", 1, "k", "private-question"));
                return tx.epoch();
            });
            var checks = new java.util.concurrent.atomic.AtomicInteger();
            assertThatThrownBy(() -> store.write(a, () -> {
                if (checks.incrementAndGet() == 2) throw new IllegalStateException("authority withdrawn before commit");
            }, tx -> {
                tx.recordReceipt("chat", "withdrawn", "must roll back");
                return null;
            })).hasMessageContaining("authority withdrawn");
            boolean absent = store.read(a, tx -> tx.receipt("chat", "withdrawn").isEmpty());
            assertThat(absent).isTrue();
            boolean hidden = store.read(b, tx -> tx.header("chat").isEmpty() && tx.turn("chat", "t").isEmpty());
            assertThat(hidden).isTrue();
            assertThat(SystemCollections.AI_TURNS.on(database).find().first().toJson()).doesNotContain("private-question");
            try (var reopened = MongoConfigurationDomain.open(settings(database), "cluster-a")) {
                var history = reopened.drafts().conversations().orElseThrow();
                String text = history.read(a, tx -> tx.submitted("chat", "k").orElseThrow().data());
                assertThat(text).isEqualTo("private-question");
            }
            var next = draft("orders", 2, PipelineDraft.Mode.WIZARD, null, null, null);
            assertThatThrownBy(() -> store.write(a, () -> {}, tx -> {
                assertThat(tx.replaceDraft(next)).isEqualTo(PipelineDraftMutation.REPLACED);
                tx.recordReceipt("chat", "apply", "saved");
                throw new IllegalStateException("abort after both writes");
            })).isInstanceOf(IllegalStateException.class);
            assertThat(domain.drafts().get("orders").orElseThrow().revision()).isOne();
            boolean rolledBack = store.read(a, tx -> tx.receipt("chat", "apply").isEmpty());
            assertThat(rolledBack).isTrue();
            assertThat(domain.drafts().delete("orders", 1)).isEqualTo(PipelineDraftMutation.DELETED);
            assertThat(domain.drafts().create(first)).isEqualTo(PipelineDraftMutation.CREATED);
            String replacement = store.create(a, () -> {}, tx -> {
                assertThat(tx.header("chat")).isEmpty();
                return tx.epoch();
            });
            assertThat(replacement).isNotEqualTo(epoch);
            long now = System.currentTimeMillis();
            for (int n = 0; n < 5; n++) store.maintain(now, ignored -> { throw new AssertionError(); });
            assertThat(SystemCollections.AI_TURNS.on(database).countDocuments()).isZero();
            assertThat(SystemCollections.AI_CONVERSATIONS.on(database).find().first().toJson())
                    .doesNotContain("private-title", "data").contains("cleaned");
            assertThat(SystemCollections.AI_USAGE_LIMITS.on(database).find().first().getLong("bytes")).isZero();
        });
    }

    @Test
    void invalidConversationRecordsFailClosedWithoutChargingOrExposingContent() {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var actor = new AiConversationStore.Scope("local", "owner", "orders");
            store.create(actor, () -> {}, tx -> {
                tx.create(new AiConversationStore.Header("chat", "key", 1, 1, "title"));
                return null;
            });
            var documents = SystemCollections.AI_CONVERSATIONS.on(database);
            var id = new Document("_id", "chat");
            var original = documents.find(id).first();
            var oversized = new AiConversationStore.Header("chat", "key", 2, 2, "x".repeat((1 << 20) + 1));
            assertThatThrownBy(() -> store.write(actor, () -> {}, tx -> {
                tx.update(oversized, 1);
                return null;
            })).isInstanceOfSatisfying(TapstateException.class, error ->
                    assertThat(error.code()).isEqualTo(IoError.DOCUMENT_TOO_LARGE));
            assertThat(documents.find(id).first()).isEqualTo(original);

            documents.updateOne(id, new Document("$unset", new Document("deleted", "")));
            assertThatThrownBy(() -> store.read(actor, tx -> tx.created("key")))
                    .isInstanceOfSatisfying(TapstateException.class, error ->
                            assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
        });
    }

    @Test
    void receiptSettlementAtQuotaCapacityChargesItsEnvelopeOnceAndKeepsOlderAttemptMetadata() {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var scope = new AiConversationStore.Scope("local", "owner", "orders");
            long allowance = 1024 * 1024;
            long accountLimit = 256L << 20;
            String key = "s".repeat(128);
            String receipt = "{\"digest\":\"" + "0".repeat(64) + "\",\"result\":{\"state\":\"cancelled\"}}";
            String previous = "{\"dependencies\":[\"" + "old-table-".repeat(20_000) + "\"]}";
            String metadata = "{\"state\":\"cancelled\",\"dependencies\":[\"" + "current-table-".repeat(15_000) + "\"]}";
            String terminal = "{\"type\":\"finish\",\"state\":\"cancelled\"}";
            long receiptCharge = 512L + key.length() + receipt.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
            long metadataBytes = metadata.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
            long terminalBytes = terminal.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
            String emitted = "x".repeat((int) (allowance - metadataBytes - terminalBytes - receiptCharge - 1));
            long retained = emitted.length() + metadataBytes + terminalBytes;
            store.create(scope, () -> {}, tx -> {
                tx.create(new AiConversationStore.Header("chat", "create", 1, 1, "running"));
                tx.save("chat", new AiConversationStore.Attempt("old", "1", 0, previous));
                tx.reserve("chat", 0, previous.getBytes(java.nio.charset.StandardCharsets.UTF_8).length);
                tx.reserve("chat", 1, allowance);
                tx.save("chat", new AiConversationStore.Attempt("turn", "1", Long.MAX_VALUE, "active"));
                tx.append("chat", new AiConversationStore.Part("turn", "1", 1, emitted));
                return true;
            });
            long used = SystemCollections.AI_USAGE_LIMITS.on(database).find().first().getLong("bytes");
            store.write(scope, () -> {}, tx -> { tx.reserve("chat", 0, accountLimit - used); return true; });
            assertThat(SystemCollections.AI_USAGE_LIMITS.on(database).find().into(new java.util.ArrayList<>()))
                    .hasSize(2).allSatisfy(row -> assertThat(row.getLong("bytes")).isEqualTo(accountLimit));
            store.write(scope, () -> {}, tx -> {
                tx.append("chat", new AiConversationStore.Part("turn", "1", 2, terminal));
                tx.save("chat", new AiConversationStore.Attempt("turn", "1", 0, metadata));
                tx.reserve("chat", -1, retained - allowance);
                tx.recordReceipt("chat", key, receipt);
                return true;
            });
            long settled = accountLimit - allowance + retained + receiptCharge;
            assertThat(settled).isEqualTo(accountLimit - 1);
            assertThat(SystemCollections.AI_USAGE_LIMITS.on(database).find().into(new java.util.ArrayList<>()))
                    .hasSize(2).allSatisfy(row -> {
                        assertThat(row.getLong("bytes")).isEqualTo(settled);
                        assertThat(row.getInteger("active")).isZero();
                    });
            assertThat(SystemCollections.AI_CONVERSATIONS.on(database).find().first().getLong("bytes")).isEqualTo(settled);
            store.write(scope, () -> {}, tx -> {
                assertThat(tx.receipt("chat", key)).contains(receipt);
                assertThat(tx.attempt("chat", "old", "1").orElseThrow().data()).isEqualTo(previous);
                assertThat(tx.attempt("chat", "turn", "1").orElseThrow().data()).isEqualTo(metadata);
                assertThat(tx.parts("chat", "turn", "1", 1, 2, 1).getFirst().data()).isEqualTo(terminal);
                return true;
            });
            assertThatThrownBy(() -> store.write(scope, () -> {}, tx -> {
                tx.recordReceipt("chat", "r".repeat(128), receipt);
                return true;
            })).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.CONVERSATION_HISTORY_LIMIT));
            assertThat(SystemCollections.AI_ACTIONS.on(database).countDocuments()).isOne();
            assertThat(SystemCollections.AI_USAGE_LIMITS.on(database).find().into(new java.util.ArrayList<>()))
                    .hasSize(2).allSatisfy(row -> assertThat(row.getLong("bytes")).isEqualTo(settled));
        });
    }

    @Test
    void idleConversationMaintenanceUsesOneReadOnlyTransaction() {
        withConfiguration((domain, database) -> {
            var commands = new CopyOnWriteArrayList<String>();
            var witness = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) { commands.add(event.getCommandName()); }
            };
            try (var observed = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(witness).build())) {
                var target = observed.getDatabase(database.getName());
                var ciphers = SourceConfigCipherProvider.fixed(cipher(database));
                var drafts = new MongoConfigurationDraftStore(observed, target, ciphers,
                        new MongoConfigurationArtifactStore(observed, target, ciphers));
                var admin = new MongoFirstAdminStore(observed, target, new MongoStorageBindingStore(observed, target, ciphers));
                var store = new MongoAiConversationStore(observed, target, ciphers, "cluster-a", admin, drafts);
                commands.clear();
                assertThat(store.maintain(System.currentTimeMillis(), expired -> { throw new AssertionError(); })).isFalse();
                assertThat(commands).containsExactly("find", "find", "find", "find", "commitTransaction");
            }
        });
    }

    @ParameterizedTest
    @CsvSource({"version,missing", "version,wrong", "activity,missing", "activity,wrong", "deleted,missing", "deleted,wrong"})
    void malformedConversationHeaderMetadataIsCoded(String field, String damage) {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var actor = new AiConversationStore.Scope("local", "owner", "orders");
            store.create(actor, () -> {}, tx -> {
                tx.create(new AiConversationStore.Header("chat", "key", 1, 1, "private-title"));
                return null;
            });
            var documents = SystemCollections.AI_CONVERSATIONS.on(database);
            var update = damage.equals("missing") ? new Document("$unset", new Document(field, ""))
                    : new Document("$set", new Document(field, "private-corrupt-value"));
            documents.updateOne(new Document("_id", "chat"), update);
            assertThatThrownBy(() -> store.read(actor, tx -> tx.created("key")))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(error.args()).containsEntry("id", "chat").containsEntry("field", field);
                        assertThat(error.getMessage()).doesNotContain("private-title", "private-corrupt-value");
                    });
            assertThatThrownBy(() -> store.read(actor, tx -> tx.deletionTarget("chat")))
                    .isInstanceOfSatisfying(TapstateException.class, error ->
                            assertThat(error.args()).containsEntry("field", field));
            if (!field.equals("deleted")) {
                assertThatThrownBy(() -> store.read(actor, tx -> tx.header("chat")))
                        .isInstanceOfSatisfying(TapstateException.class, error ->
                                assertThat(error.args()).containsEntry("field", field));
            }
        });
    }

    @ParameterizedTest
    @CsvSource({"data,missing", "data,bson", "data,envelope", "data,header-envelope",
            "formatVersion,bson", "formatVersion,header-missing", "turn,missing", "turn,bson", "attempt,missing",
            "attempt,bson", "leaseUntil,bson", "leaseUntil,missing", "conversation,missing", "conversation,bson", "scope,missing", "scope,bson", "scope,text", "conversation,text", "conversation,foreign",
            "deleted,header-missing", "deleted,header-bson", "deleted,header-flipped", "ownerProof,header-missing"})
    void unreadableExpirationDoesNotStarveOtherMaintenanceAndIsRetried(String field, String damage) {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            domain.drafts().create(draft("retired", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var actor = new AiConversationStore.Scope("local", "owner", "orders");
            store.create(actor, () -> {}, tx -> {
                for (String name : List.of("poison", "healthy", "deleted")) {
                    tx.create(new AiConversationStore.Header(name, name, 1, 1, name));
                    if (!name.equals("deleted")) {
                        tx.reserve(name, 1, 8192);
                        tx.save(name, new AiConversationStore.Attempt("turn", "1", name.equals("poison") ? 10 : 20, "running"));
                        if (name.equals("poison")) {
                            for (int n = 0; n < 65; n++)
                                tx.save(name, new AiConversationStore.Attempt("completed-" + n, "1", 0, "done"));
                        }
                    } else {
                        tx.append(name, new AiConversationStore.Turn("deleted-turn", 1, "deleted-key", "private-question"));
                    }
                }
                tx.delete(tx.header("deleted").orElseThrow());
                return null;
            });
            var retiredActor = new AiConversationStore.Scope("local", "owner", "retired");
            store.create(retiredActor, () -> {}, tx -> {
                tx.create(new AiConversationStore.Header("retired-chat", "retired-key", 1, 1, "retired"));
                return null;
            });
            domain.drafts().delete("retired", 1);
            store.create(new AiConversationStore.Scope("local", "another-owner", "orders"), () -> {}, tx -> {
                tx.create(new AiConversationStore.Header("foreign", "foreign-key", 1, 1, "foreign-private-title"));
                return null;
            });
            var foreign = SystemCollections.AI_CONVERSATIONS.on(database).find(new Document("_id", "foreign")).first();
            var attempts = SystemCollections.AI_ATTEMPTS.on(database);
            var original = attempts.find(new Document("conversation", "poison").append("turn", "turn")).first();
            var poisonKey = new Document("_id", original.get("_id"));
            Object corrupt = damage.equals("foreign") ? "foreign" : damage.equals("text") ? "private-wrong-binding"
                    : damage.endsWith("envelope") ? "unreadable-envelope" : field.equals("leaseUntil") ? 10.5 : 42;
            var update = damage.endsWith("missing") ? new Document("$unset", new Document(field, ""))
                    : new Document("$set", new Document(field, corrupt));
            var heads = SystemCollections.AI_CONVERSATIONS.on(database);
            var originalHead = heads.find(new Document("_id", "poison")).first();
            if (damage.equals("header-flipped")) update = new Document("$set", new Document("deleted", true));
            if (damage.startsWith("header-")) heads.updateOne(new Document("_id", "poison"), update);
            else attempts.updateOne(poisonKey, update);
            var damaged = attempts.find(poisonKey).first();
            long now = System.currentTimeMillis();
            var recoveries = new java.util.ArrayList<String>();
            java.util.function.Function<AiConversationStore.Expired, AiConversationStore.Interruption> interrupt = expired -> {
                var h = expired.header();
                recoveries.add(h.id());
                return new AiConversationStore.Interruption(
                        new AiConversationStore.Header(h.id(), h.createKey(), h.version() + 1, now, "done"),
                        new AiConversationStore.Attempt("turn", "1", 0, "interrupted"),
                        new AiConversationStore.Part("turn", "1", 1, "finish"), 4096);
            };
            String diagnosticField = damage.equals("foreign") ? "scope" : field;
            assertThatThrownBy(() -> store.maintain(now, interrupt)).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                assertThat(error.args()).containsEntry("field", diagnosticField);
                if (field.equals("data") || field.equals("formatVersion")) {
                    String id = damage.startsWith("header-") ? "poison" : original.getObjectId("_id").toHexString();
                    assertThat(error.args()).containsEntry("id", id);
                    if (damage.endsWith("envelope")) assertThat(error.getCause()).isInstanceOf(TapstateException.class);
                }
                assertThat(error.getMessage()).doesNotContain("unreadable-envelope", "running");
            });
            assertThat(SystemCollections.AI_CONVERSATIONS.on(database).find(new Document("_id", "retired-chat")).first())
                    .containsEntry("deleted", true);
            assertThat(SystemCollections.AI_TURNS.on(database).countDocuments()).isZero();
            int failures = 1;
            for (int n = 0; n < 8; n++) {
                try { store.maintain(now, interrupt); }
                catch (TapstateException error) { failures++; }
            }
            assertThat(recoveries).containsExactly("healthy");
            assertThat(SystemCollections.AI_CONVERSATIONS.on(database).find(new Document("_id", "foreign")).first())
                    .isEqualTo(foreign);
            assertThat(failures).isGreaterThanOrEqualTo(2);
            assertThat(attempts.find(poisonKey).first()).isEqualTo(damaged);
            assertThat(SystemCollections.AI_CONVERSATIONS.on(database).find(new Document("_id", "deleted")).first())
                    .containsEntry("cleaned", true);
            attempts.replaceOne(poisonKey, original);
            if (damage.startsWith("header-")) heads.replaceOne(new Document("_id", "poison"), originalHead);
            for (int n = 0; n < 8 && !recoveries.contains("poison"); n++) store.maintain(now, interrupt);
            assertThat(recoveries).containsExactly("healthy", "poison");
            assertThat(attempts.find(poisonKey).first()).containsEntry("leaseUntil", 0L);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "wrong-type", "negative", "text"})
    void batchedTranscriptRejectsUnreadableLeases(String damage) {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var actor = new AiConversationStore.Scope("space", "account", "orders");
            store.create(actor, () -> {}, tx -> {
                tx.create(new AiConversationStore.Header("chat", "key", 1, 1, "title"));
                tx.save("chat", new AiConversationStore.Attempt("turn", "1", 20, "private"));
                return null;
            });
            var update = damage.equals("missing") ? new Document("$unset", new Document("leaseUntil", ""))
                    : new Document("$set", new Document("leaseUntil", switch (damage) {
                        case "negative" -> -1L;
                        case "text" -> "invalid";
                        default -> 10.5;
                    }));
            SystemCollections.AI_ATTEMPTS.on(database).updateOne(new Document("conversation", "chat"), update);
            var refs = List.of(new AiConversationStore.Ref("chat", "turn", "1"));
            assertThatThrownBy(() -> store.maintain(30, ignored -> { throw new AssertionError(); }))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(error.args()).containsEntry("field", "leaseUntil");
                    });
            assertThatThrownBy(() -> store.read(actor, tx -> tx.attempts(refs)))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(error.args()).containsEntry("field", "leaseUntil");
                    });
        });
    }

    @ParameterizedTest
    @CsvSource({"expiration,account", "expiration,workspace", "cleanup,account", "cleanup,workspace"})
    void corruptMaintenanceOwnerCannotSettleAnotherActiveOwnersQuota(String operation, String field) {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var actor = new AiConversationStore.Scope("workspace-a", "account-a", "orders");
            var foreignActor = new AiConversationStore.Scope("workspace-b", "account-b", "orders");
            for (var scope : List.of(actor, foreignActor)) {
                String conversation = scope.equals(actor) ? "damaged-owner" : "foreign-owner";
                store.create(scope, () -> {}, tx -> {
                    tx.create(new AiConversationStore.Header(conversation, conversation, 1, 1, "private-title"));
                    tx.reserve(conversation, 1, 8192);
                    tx.save(conversation, new AiConversationStore.Attempt("turn", "1",
                            scope.equals(actor) ? 10 : Long.MAX_VALUE, "running"));
                    return null;
                });
            }
            var heads = SystemCollections.AI_CONVERSATIONS.on(database);
            var foreign = heads.find(new Document("_id", "foreign-owner")).first();
            var usage = SystemCollections.AI_USAGE_LIMITS.on(database);
            var foreignKey = new Document("_id", foreign.getString(field));
            var before = usage.find(foreignKey).first();
            if (operation.equals("cleanup")) store.write(actor, () -> {}, tx -> {
                tx.delete(tx.header("damaged-owner").orElseThrow());
                return null;
            });
            heads.updateOne(new Document("_id", "damaged-owner"),
                    new Document("$set", new Document(field, foreign.getString(field))));
            Throwable failure = org.assertj.core.api.Assertions.catchThrowable(() -> {
                for (int n = 0; n < 4; n++) store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker);
            });
            assertThat(usage.find(foreignKey).first()).as("unrelated active owner quota").isEqualTo(before);
            assertThat(failure).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                assertThat(error.args()).containsEntry("field", field);
            });
            assertThat(heads.find(new Document("_id", "foreign-owner")).first()).isEqualTo(foreign);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"flag", "epoch", "version", "liveEpoch"})
    void malformedRetirementCannotDeleteLiveHistoryOrStarveExpiry(String damage) {
        withConfiguration((domain, database) -> {
            var history = domain.drafts().conversations().orElseThrow();
            var bindings = SystemCollections.AI_PIPELINE_BINDINGS.on(database);
            for (var pipeline : List.of("active", "expiring")) {
                domain.drafts().create(draft(pipeline, 1, PipelineDraft.Mode.WIZARD, null, null, null));
                history.create(new AiConversationStore.Scope("space", "account", pipeline), () -> {}, tx -> {
                    tx.create(new AiConversationStore.Header(pipeline, pipeline, 1, 1, "title"));
                    tx.append(pipeline, new AiConversationStore.Turn("turn-" + pipeline, 1, "key", "user"));
                    if (pipeline.equals("expiring")) {
                        tx.reserve(pipeline, 1, 8192);
                        tx.save(pipeline, new AiConversationStore.Attempt("turn", "1", 20, "running"));
                    }
                    return null;
                });
            }
            var heads = SystemCollections.AI_CONVERSATIONS.on(database);
            var active = heads.find(new Document("_id", "active")).first();
            var epoch = active.getString("epoch");
            var binding = bindings.find(new Document("epoch", epoch)).first();
            if (damage.equals("flag")) bindings.updateOne(binding, new Document("$set", new Document("retired", true)));
            else bindings.insertOne(new Document("_id", "retired/" + epoch).append("retired", true)
                    .append("formatVersion", damage.equals("version") ? 2 : 1)
                    .append("epoch", damage.equals("epoch") ? 7 : epoch));
            int failures = 0;
            for (int i = 0; i < 6; i++) {
                try { history.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker); }
                catch (TapstateException failure) {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    failures++;
                }
            }
            assertThat(heads.countDocuments(new Document("deleted", false))).isEqualTo(2);
            assertThat(heads.find(new Document("_id", "active")).first()).isEqualTo(active);
            assertThat(SystemCollections.AI_TURNS.on(database).countDocuments()).isEqualTo(2);
            assertThat(SystemCollections.AI_ATTEMPTS.on(database).find().first()).containsEntry("leaseUntil", 0L);
            assertThat(failures).isPositive();
        });
    }

    @Test
    void malformedRetirementCannotRetainHealthyRetirementMarkers() {
        withConfiguration((domain, database) -> {
            var store = domain.drafts().conversations().orElseThrow();
            var bindings = SystemCollections.AI_PIPELINE_BINDINGS.on(database);
            var heads = SystemCollections.AI_CONVERSATIONS.on(database);
            for (var pipeline : List.of("active", "healthy")) {
                domain.drafts().create(draft(pipeline, 1, PipelineDraft.Mode.WIZARD, null, null, null));
                store.create(new AiConversationStore.Scope("space", "account", pipeline), () -> {}, tx -> {
                    tx.create(new AiConversationStore.Header(pipeline, pipeline, 1, 1, "title"));
                    tx.append(pipeline, new AiConversationStore.Turn("turn-" + pipeline, 1, "key", "question"));
                    return null;
                });
            }
            var active = heads.find(new Document("_id", "active")).first();
            var damaged = new Document("_id", "retired/00000000-0000-4000-8000-000000000000")
                    .append("retired", true).append("formatVersion", 2)
                    .append("epoch", "00000000-0000-4000-8000-000000000000");
            bindings.insertOne(damaged);
            var healthy = heads.find(new Document("_id", "healthy")).first();
            var marker = new Document("_id", "retired/" + healthy.getString("epoch"));
            domain.drafts().delete("healthy", 1);
            int failures = 0;
            for (int i = 0; i < 24; i++) {
                try { store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker); }
                catch (TapstateException failure) {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("field", "formatVersion");
                    failures++;
                }
            }
            assertThat(heads.find(new Document("_id", "healthy")).first()).containsEntry("cleaned", true);
            assertThat(bindings.find(marker).first()).as("healthy retirement marker reclaimed").isNull();
            assertThat(bindings.find(new Document("_id", damaged.getString("_id"))).first()).isEqualTo(damaged);
            assertThat(heads.find(new Document("_id", "active")).first()).isEqualTo(active);
            assertThat(SystemCollections.AI_TURNS.on(database).countDocuments(new Document("conversation", "healthy"))).isZero();
            assertThat(failures).isPositive();
            bindings.updateOne(new Document("_id", damaged.getString("_id")),
                    new Document("$set", new Document("formatVersion", 1)));
            for (int i = 0; i < 8; i++) store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker);
            assertThat(bindings.find(new Document("_id", damaged.getString("_id"))).first())
                    .as("repaired marker is revisited").isNull();
            assertThat(heads.find(new Document("_id", "active")).first()).isEqualTo(active);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"turn", "initial", "parts"})
    void malformedTranscriptSequencesAreCoded(String read) {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var history = domain.drafts().conversations().orElseThrow();
            var actor = new AiConversationStore.Scope("space", "account", "orders");
            history.create(actor, () -> {}, tx -> {
                tx.create(new AiConversationStore.Header("chat", "key", 1, 1, "title"));
                tx.append("chat", new AiConversationStore.Turn("turn", 1, "input", "question"));
                tx.append("chat", new AiConversationStore.Part("turn", "1", 1, "reply"));
                return null;
            });
            var rows = read.equals("turn") ? SystemCollections.AI_TURNS : SystemCollections.AI_PARTS;
            Object badSequence = read.equals("parts") ? (Object) 1.0 : 1;
            rows.on(database).updateOne(new Document("conversation", "chat"),
                    new Document("$set", new Document("seq", badSequence)));
            assertThatThrownBy(() -> history.read(actor, tx -> switch (read) {
                case "turn" -> tx.turns("chat", 2, 1);
                case "initial" -> tx.initialParts(List.of(new AiConversationStore.Ref("chat", "turn", "1")), 1);
                default -> tx.parts("chat", "turn", "1", 0, 1, 1);
            })).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                assertThat(error.args()).containsEntry("field", "seq");
            });
        });
    }

    @Test
    void conflictingTerminalSequenceDoesNotStarveHealthyExpirationsOrDeletion() {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var scope = new AiConversationStore.Scope("local", "owner", "orders");
            store.create(scope, () -> {}, tx -> {
                for (String id : List.of("damaged", "healthy", "deleted")) {
                    tx.create(new AiConversationStore.Header(id, id, 1, 1, "private-title"));
                    if (id.equals("deleted")) {
                        tx.append(id, new AiConversationStore.Turn("deleted-turn", 1, "deleted-key", "private-question"));
                        tx.delete(tx.header(id).orElseThrow());
                    } else {
                        tx.reserve(id, 1, 8192);
                        tx.save(id, new AiConversationStore.Attempt("turn", "1", id.equals("damaged") ? 10 : 20,
                                "{\"through\":1}"));
                        tx.append(id, new AiConversationStore.Part("turn", "1", 1, "private-reply"));
                    }
                }
                return null;
            });
            var parts = SystemCollections.AI_PARTS.on(database);
            var damagedPartKey = new Document("conversation", "damaged");
            var originalPart = parts.find(damagedPartKey).first();
            parts.updateOne(damagedPartKey, new Document("$set", new Document("seq", 2L)));
            var damagedPart = parts.find(damagedPartKey).first();
            var attempts = SystemCollections.AI_ATTEMPTS.on(database);
            var damagedAttempt = attempts.find(damagedPartKey).first();
            var visited = new java.util.ArrayList<String>();
            java.util.function.Function<AiConversationStore.Expired, AiConversationStore.Interruption> interrupt = expired -> {
                var h = expired.header();
                visited.add(h.id());
                assertThat(expired.attempt().data()).isEqualTo("{\"through\":1}");
                return new AiConversationStore.Interruption(
                        new AiConversationStore.Header(h.id(), h.createKey(), h.version() + 1, 90, "done"),
                        new AiConversationStore.Attempt("turn", "1", 0, "interrupted"),
                        new AiConversationStore.Part("turn", "1", 2, "finish"), 4096);
            };
            assertThatThrownBy(() -> store.maintain(90, interrupt)).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                assertThat(failure.args()).containsEntry("id", damagedAttempt.getObjectId("_id").toHexString())
                        .containsEntry("field", "seq");
                assertThat(failure.getMessage()).doesNotContain("private-reply", "private-title", "private-question");
            });
            assertThat(visited).containsExactly("damaged");
            for (int i = 0; i < 5; i++) {
                try { store.maintain(90, interrupt); }
                catch (TapstateException failure) { unreadable(failure); }
            }
            assertThat(visited).contains("healthy");
            assertThat(attempts.find(damagedPartKey).first()).isEqualTo(damagedAttempt);
            assertThat(parts.find(damagedPartKey).first()).isEqualTo(damagedPart);
            assertThat(attempts.find(new Document("conversation", "healthy")).first()).containsEntry("leaseUntil", 0L);
            assertThat(parts.countDocuments(new Document("conversation", "healthy"))).isEqualTo(2);
            assertThat(SystemCollections.AI_TURNS.on(database).countDocuments()).isZero();
            assertThat(SystemCollections.AI_CONVERSATIONS.on(database).find(new Document("_id", "deleted")).first())
                    .containsEntry("cleaned", true);
            parts.replaceOne(damagedPartKey, originalPart);
            for (int i = 0; i < 5; i++) store.maintain(90, interrupt);
            assertThat(attempts.find(damagedPartKey).first()).containsEntry("leaseUntil", 0L);
            assertThat(parts.countDocuments(damagedPartKey)).isEqualTo(2);
        });
    }

    @Test
    void unreadablePayloadInTheInterruptionCallbackDoesNotBlockAHealthyLease() {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var scope = new AiConversationStore.Scope("local", "owner", "orders");
            store.create(scope, () -> {}, tx -> {
                for (String id : List.of("damaged", "healthy")) {
                    tx.create(new AiConversationStore.Header(id, id, 1, 1, "title"));
                    tx.reserve(id, 1, 8192);
                    tx.save(id, new AiConversationStore.Attempt("turn", "1", id.equals("damaged") ? 10 : 20, id));
                }
                return null;
            });
            java.util.function.Function<AiConversationStore.Expired, AiConversationStore.Interruption> decode = expired -> {
                if ("damaged".equals(expired.attempt().data())) {
                    throw new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "turn/1", "field", "data"), null);
                }
                return interruptWorker(expired);
            };
            assertThatThrownBy(() -> store.maintain(90, decode)).satisfies(MongoConfigurationDraftStoreIT::unreadable);
            for (int i = 0; i < 3; i++) {
                try { store.maintain(90, decode); }
                catch (TapstateException failure) { unreadable(failure); }
            }
            var rows = SystemCollections.AI_ATTEMPTS.on(database);
            assertThat(rows.find(new Document("conversation", "damaged")).first()).containsEntry("leaseUntil", 10L);
            assertThat(rows.find(new Document("conversation", "healthy")).first()).containsEntry("leaseUntil", 0L);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "nonboolean", "flipped", "payload"})
    void unreadableDeletionFlagRetainsRetirementUntilRepairWithoutStarvingHealthyCleanup(String damage) {
        withConfiguration((domain, database) -> {
            var store = domain.drafts().conversations().orElseThrow();
            for (var pipeline : List.of("damaged", "healthy", "pending")) {
                domain.drafts().create(draft(pipeline, 1, PipelineDraft.Mode.WIZARD, null, null, null));
                store.create(new AiConversationStore.Scope("space", "account", pipeline), () -> {}, tx -> {
                    tx.create(new AiConversationStore.Header(pipeline, pipeline, 1, 1, "title"));
                    tx.append(pipeline, new AiConversationStore.Turn("turn-" + pipeline, 1, "key", "question"));
                    tx.reserve(pipeline, 1, 8192);
                    tx.save(pipeline, new AiConversationStore.Attempt("turn-" + pipeline, "1", 200, "running"));
                    return null;
                });
                if (pipeline.equals("pending")) store.write(new AiConversationStore.Scope("space", "account", pipeline), () -> {}, tx -> {
                    tx.delete(tx.header(pipeline).orElseThrow());
                    return null;
                });
                domain.drafts().delete(pipeline, 1);
            }
            var heads = SystemCollections.AI_CONVERSATIONS.on(database);
            var key = new Document("_id", "damaged");
            var original = heads.find(key).first();
            var marker = new Document("_id", "retired/" + original.getString("epoch"));
            var bindings = SystemCollections.AI_PIPELINE_BINDINGS.on(database);
            heads.updateOne(key, damage.equals("missing") ? new Document("$unset", new Document("deleted", ""))
                    : new Document("$set", new Document("deleted", damage.equals("nonboolean") ? "false" : true)));
            if (damage.equals("payload")) heads.updateOne(key, new Document("$set", new Document("cleaned", false)));
            int failures = 0;
            for (int i = 0; i < 24; i++) {
                try { store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker); }
                catch (TapstateException failure) {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("field", "deleted");
                    failures++;
                }
            }
            assertThat(bindings.find(marker).first()).as("damaged retirement remains recoverable").isNotNull();
            assertThat(failures).isPositive();
            assertThat(heads.find(new Document("_id", "healthy")).first()).containsEntry("cleaned", true);
            assertThat(heads.find(new Document("_id", "pending")).first()).containsEntry("cleaned", true);
            assertThat(SystemCollections.AI_TURNS.on(database).countDocuments(new Document("conversation", "damaged"))).isOne();
            heads.replaceOne(key, original);
            for (int i = 0; i < 24; i++) store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker);
            assertThat(heads.find(key).first()).containsEntry("cleaned", true);
            assertThat(bindings.find(marker).first()).isNull();
            for (var name : List.of(SystemCollections.AI_TURNS, SystemCollections.AI_ATTEMPTS, SystemCollections.AI_PARTS))
                assertThat(name.on(database).countDocuments()).as(name.name()).isZero();
            for (var usage : SystemCollections.AI_USAGE_LIMITS.on(database).find())
                assertThat(usage).containsEntry("active", 0).containsEntry("bytes", 0L);
        });
    }

    @Test
    void unreadableRetirementAtEndOfSweepCannotStarveExpiredWorkers() {
        withConfiguration((domain, database) -> {
            var store = domain.drafts().conversations().orElseThrow();
            for (var pipeline : List.of("live", "retired")) {
                domain.drafts().create(draft(pipeline, 1, PipelineDraft.Mode.WIZARD, null, null, null));
                store.create(new AiConversationStore.Scope("space", "account", pipeline), () -> {}, tx -> {
                    tx.create(new AiConversationStore.Header(pipeline, pipeline, 1, 1, "title"));
                    if (pipeline.equals("live")) {
                        tx.reserve(pipeline, 1, 8192);
                        tx.save(pipeline, new AiConversationStore.Attempt("turn", "1", 20, "running"));
                    }
                    return null;
                });
            }
            domain.drafts().delete("retired", 1);
            var heads = SystemCollections.AI_CONVERSATIONS.on(database);
            var retired = new Document("_id", "retired");
            var original = heads.find(retired).first();
            heads.updateOne(retired, new Document("$unset", new Document("ownerProof", "")));
            var attempts = SystemCollections.AI_ATTEMPTS.on(database);
            for (int i = 0; i < 5; i++) {
                try { store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker); }
                catch (TapstateException failure) {
                    assertThat(failure.args()).containsEntry("field", "ownerProof");
                }
            }
            assertThat(attempts.find(new Document("conversation", "live")).first()).containsEntry("leaseUntil", 0L);
            assertThat(heads.find(retired).first()).containsEntry("deleted", false);
            heads.replaceOne(retired, original);
            for (int i = 0; i < 5; i++) store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker);
            assertThat(heads.find(retired).first()).containsEntry("cleaned", true);
        });
    }

    private static AiConversationStore.Interruption interruptWorker(AiConversationStore.Expired expired) {
        var h = expired.header();
        return new AiConversationStore.Interruption(
                new AiConversationStore.Header(h.id(), h.createKey(), h.version() + 1, 90, "done"),
                new AiConversationStore.Attempt("turn", "1", 0, "interrupted"),
                new AiConversationStore.Part("turn", "1", 1, "finish"), 4096);
    }

    @Test void retiringABindingCannotBorrowAnotherPipelinesLiveEpoch() {
        withConfiguration((domain, database) -> {
            var store = domain.drafts().conversations().orElseThrow();
            for (var pipeline : List.of("first", "second")) {
                domain.drafts().create(draft(pipeline, 1, PipelineDraft.Mode.WIZARD, null, null, null));
                store.create(new AiConversationStore.Scope("space", "account", pipeline), () -> {}, tx -> {
                    tx.create(new AiConversationStore.Header(pipeline, pipeline, 1, 1, "title"));
                    tx.append(pipeline, new AiConversationStore.Turn("turn-" + pipeline, 1, "key", "question"));
                    return null;
                });
            }
            var heads = SystemCollections.AI_CONVERSATIONS.on(database);
            var first = heads.find(new Document("_id", "first")).first();
            var second = heads.find(new Document("_id", "second")).first();
            var bindings = SystemCollections.AI_PIPELINE_BINDINGS.on(database);
            var binding = bindings.find(new Document("epoch", first.getString("epoch"))).first();
            bindings.updateOne(new Document("_id", binding.get("_id")),
                    new Document("$set", new Document("epoch", second.getString("epoch"))));
            var usage = SystemCollections.AI_USAGE_LIMITS.on(database).find().sort(new Document("_id", 1)).into(new java.util.ArrayList<>());
            assertThatThrownBy(() -> domain.drafts().delete("first", 1)).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                assertThat(failure.args()).containsEntry("field", "epoch");
            });
            assertThat(domain.drafts().get("first")).isPresent();
            for (int i = 0; i < 8; i++) store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker);
            assertThat(heads.find(new Document("_id", "second")).first()).isEqualTo(second);
            assertThat(SystemCollections.AI_TURNS.on(database).countDocuments(new Document("conversation", "second"))).isOne();
            assertThat(SystemCollections.AI_USAGE_LIMITS.on(database).find().sort(new Document("_id", 1)).into(new java.util.ArrayList<>())).isEqualTo(usage);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "nonboolean"})
    void unreadableCleanupFlagDoesNotHideADeletionOrStarveOtherCleanup(String damage) {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var actor = new AiConversationStore.Scope("space", "account", "orders");
            store.create(actor, () -> {}, tx -> {
                for (var name : List.of("damaged", "healthy")) {
                    tx.create(new AiConversationStore.Header(name, name, 1, 1, "title"));
                    tx.append(name, new AiConversationStore.Turn("turn-" + name, 1, "key", "question"));
                    tx.reserve(name, 0, 8192);
                    tx.delete(tx.header(name).orElseThrow());
                }
                return null;
            });
            var heads = SystemCollections.AI_CONVERSATIONS.on(database);
            var key = new Document("_id", "damaged");
            var original = heads.find(key).first();
            heads.updateOne(key, damage.equals("missing") ? new Document("$unset", new Document("cleaned", ""))
                    : new Document("$set", new Document("cleaned", "invalid")));
            int failures = 0;
            for (int i = 0; i < 12; i++) {
                try { store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker); }
                catch (TapstateException failure) {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("id", "damaged").containsEntry("field", "cleaned");
                    failures++;
                }
            }
            assertThat(failures).isPositive();
            assertThat(heads.find(new Document("_id", "healthy")).first()).containsEntry("cleaned", true);
            assertThat(SystemCollections.AI_TURNS.on(database).countDocuments(new Document("conversation", "damaged"))).isOne();
            var usage = SystemCollections.AI_USAGE_LIMITS.on(database);
            assertThat(usage.find().into(new java.util.ArrayList<>())).hasSize(2).allSatisfy(row ->
                    assertThat(row).containsEntry("bytes", 12288L).containsEntry("active", 0));
            heads.replaceOne(key, original);
            for (int i = 0; i < 12; i++) store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker);
            assertThat(heads.find(key).first()).containsEntry("cleaned", true);
            assertThat(SystemCollections.AI_TURNS.on(database).countDocuments()).isZero();
            assertThat(usage.find().into(new java.util.ArrayList<>())).hasSize(2).allSatisfy(row ->
                    assertThat(row).containsEntry("bytes", 0L).containsEntry("active", 0));
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"ownerProof", "active", "bytes", "formatVersion"})
    void damagedTombstoneCannotBlockOtherDeletionsOrHealthyExpirations(String field) {
        String badId = "damaged";
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var scope = new AiConversationStore.Scope("space", "account", "orders");
            store.create(scope, () -> {}, tx -> {
                for (String name : List.of(badId, "deleted", "expiring")) {
                    tx.create(new AiConversationStore.Header(name, name, 1, 1, "title"));
                    tx.reserve(name, 1, 8192);
                    tx.save(name, new AiConversationStore.Attempt("turn", "1",
                            name.equals(badId) ? 10 : 20, "running"));
                    if (!name.equals("expiring")) tx.delete(tx.header(name).orElseThrow());
                }
                return null;
            });

            var heads = SystemCollections.AI_CONVERSATIONS.on(database);
            var damaged = new Document("_id", badId);
            var original = heads.find(damaged).first();
            var other = heads.find(new Document("_id", "deleted")).first();
            var changes = new Document("activity", 1L);
            var mutation = new Document("$set", changes);
            if (field.equals("bytes")) mutation.append("$unset", new Document(field, ""));
            else changes.append(field, field.equals("ownerProof") ? other.get(field) : "invalid");
            heads.updateOne(damaged, mutation);
            var attempts = SystemCollections.AI_ATTEMPTS.on(database);
            var completed = new Document("conversation", "expiring");
            int failures = 0;
            for (int i = 0; i < 10; i++) {
                try { store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker); }
                catch (TapstateException failure) {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("field", field);
                    failures++;
                }
            }
            assertThat(failures).isPositive();
            assertThat(attempts.find(completed).first()).containsEntry("leaseUntil", 0L);
            assertThat(heads.find(new Document("_id", "deleted")).first()).containsEntry("cleaned", true);
            assertThat(heads.find(damaged).first()).containsEntry("cleaned", false);
            assertThat(SystemCollections.AI_USAGE_LIMITS.on(database).find().into(new java.util.ArrayList<>()))
                    .isNotEmpty().allSatisfy(row -> assertThat(row).containsEntry("active", 1));
            assertThat(attempts.find(new Document("conversation", badId)).first()).containsEntry("leaseUntil", 10L);
            heads.replaceOne(damaged, original);
            for (int i = 0; i < 5; i++) store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker);
            assertThat(heads.find(damaged).first()).containsEntry("cleaned", true);
        });
    }

    @ParameterizedTest
    @CsvSource({"active,missing", "active,nonnumeric", "active,underflow",
            "bytes,missing", "bytes,nonnumeric", "bytes,underflow"})
    void damagedLiveCountersCannotStarveHealthyExpiryOrDeletion(String field, String damage) {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var scope = new AiConversationStore.Scope("space", "account", "orders");
            store.create(scope, () -> {}, tx -> {
                for (var name : List.of("damaged", "healthy", "pending")) {
                    tx.create(new AiConversationStore.Header(name, name, 1, 1, "title"));
                    tx.reserve(name, 1, 8192);
                    tx.save(name, new AiConversationStore.Attempt("turn", "1",
                            name.equals("damaged") ? 10 : 20, "running"));
                    if (name.equals("pending")) tx.delete(tx.header(name).orElseThrow());
                }
                return null;
            });
            var heads = SystemCollections.AI_CONVERSATIONS.on(database);
            var selected = new Document("_id", "damaged");
            var original = heads.find(selected).first();
            Object invalid = field.equals("active") ? (Object) Integer.valueOf(0) : Long.valueOf(0);
            heads.updateOne(selected, damage.equals("missing")
                    ? new Document("$unset", new Document(field, ""))
                    : new Document("$set", new Document(field, damage.equals("nonnumeric") ? "private-counter" : invalid)));
            var damaged = heads.find(selected).first();
            var failures = new java.util.ArrayList<TapstateException>();
            for (int i = 0; i < 12; i++) {
                try { store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker); }
                catch (TapstateException failure) { failures.add(failure); }
            }
            assertThat(failures).isNotEmpty().allSatisfy(failure -> {
                assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                assertThat(failure.args()).containsEntry("id", "damaged").containsEntry("field", field);
                assertThat(failure.args().toString()).doesNotContain("private-counter");
            });
            var attempts = SystemCollections.AI_ATTEMPTS.on(database);
            assertThat(attempts.find(new Document("conversation", "healthy")).first()).containsEntry("leaseUntil", 0L);
            assertThat(heads.find(new Document("_id", "pending")).first()).containsEntry("cleaned", true);
            assertThat(heads.find(selected).first()).isEqualTo(damaged);
            assertThat(attempts.find(new Document("conversation", "damaged")).first()).containsEntry("leaseUntil", 10L);
            assertThat(SystemCollections.AI_PARTS.on(database).countDocuments(new Document("conversation", "damaged"))).isZero();
            heads.replaceOne(selected, original);
            for (int i = 0; i < 4; i++) store.maintain(90, MongoConfigurationDraftStoreIT::interruptWorker);
            assertThat(attempts.find(new Document("conversation", "damaged")).first()).containsEntry("leaseUntil", 0L);
            assertThat(heads.find(selected).first()).containsEntry("active", 0).containsEntry("bytes", 8192L);
        });
    }

    @Test
    void prematureCleanedFlagCannotDiscardPendingDeletionOrStarveMaintenance() {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var store = domain.drafts().conversations().orElseThrow();
            var scope = new AiConversationStore.Scope("space", "account", "orders");
            store.create(scope, () -> {}, tx -> {
                for (String name : List.of("damaged", "deleted", "expiring")) {
                    String turn = name.equals("expiring") ? "turn" : name + "-turn";
                    tx.create(new AiConversationStore.Header(name, name, 1, 1, "private-title"));
                    tx.reserve(name, 1, 8192);
                    tx.save(name, new AiConversationStore.Attempt(turn, "1",
                            name.equals("expiring") ? 20 : Long.MAX_VALUE, "running"));
                    tx.append(name, new AiConversationStore.Turn(turn, 1, name, "private-question"));
                    if (!name.equals("expiring")) tx.delete(tx.header(name).orElseThrow());
                }
                return null;
            });
            var heads = SystemCollections.AI_CONVERSATIONS.on(database);
            var damagedKey = new Document("_id", "damaged");
            var original = heads.find(damagedKey).first();
            heads.updateOne(damagedKey, new Document("$set", new Document("cleaned", true).append("activity", 1L)));
            var damaged = heads.find(damagedKey).first();
            var attempts = SystemCollections.AI_ATTEMPTS.on(database);
            var damagedAttempt = attempts.find(new Document("conversation", "damaged")).first();
            var usage = SystemCollections.AI_USAGE_LIMITS.on(database);
            var before = usage.find().into(new java.util.ArrayList<>());
            long now = 91_000_002L;
            assertThatThrownBy(() -> store.maintain(now, MongoConfigurationDraftStoreIT::interruptWorker))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsEntry("id", "damaged").containsEntry("field", "cleaned");
                    });
            assertThat(heads.find(damagedKey).first()).isEqualTo(damaged);
            assertThat(attempts.find(new Document("conversation", "damaged")).first()).isEqualTo(damagedAttempt);
            assertThat(usage.find().into(new java.util.ArrayList<>())).containsExactlyInAnyOrderElementsOf(before);
            for (int n = 0; n < 10; n++) {
                try { store.maintain(now, MongoConfigurationDraftStoreIT::interruptWorker); }
                catch (TapstateException failure) {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("field", "cleaned");
                }
            }
            assertThat(heads.find(damagedKey).first()).isEqualTo(damaged);
            assertThat(attempts.find(new Document("conversation", "damaged")).first()).isEqualTo(damagedAttempt);
            assertThat(SystemCollections.AI_TURNS.on(database).countDocuments(new Document("conversation", "damaged"))).isOne();
            assertThat(attempts.find(new Document("conversation", "expiring")).first()).containsEntry("leaseUntil", 0L);
            assertThat(heads.find(new Document("_id", "deleted")).first()).containsEntry("cleaned", true);
            heads.replaceOne(damagedKey, original);
            for (int n = 0; n < 6; n++) store.maintain(now, MongoConfigurationDraftStoreIT::interruptWorker);
            assertThat(heads.find(damagedKey).first()).containsEntry("cleaned", true);
            assertThat(attempts.countDocuments(new Document("conversation", "damaged"))).isZero();
            assertThat(SystemCollections.AI_TURNS.on(database).countDocuments(new Document("conversation", "damaged"))).isZero();
            // The surviving header keeps its 4096-byte base and the unreturned half of its reservation.
            assertThat(usage.find().into(new java.util.ArrayList<>())).hasSize(2).allSatisfy(row -> {
                assertThat(row.getInteger("active")).isZero();
                assertThat(row.getLong("bytes")).isEqualTo(8192L);
            });
        });
    }

    @Test
    void expiredAttemptIsSettledOnceAndDeletedPartsAreReclaimedByBoundedBatches() {
        withConfiguration((domain, database) -> {
            var first = draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null);
            assertThat(domain.drafts().create(first)).isEqualTo(PipelineDraftMutation.CREATED);
            var store = domain.drafts().conversations().orElseThrow();
            var actor = new AiConversationStore.Scope("local", "a", "orders");
            store.create(actor, () -> {}, tx -> {
                tx.create(new AiConversationStore.Header("chat", "key", 1, 1, "active"));
                tx.reserve("chat", 1, 8192);
                tx.save("chat", new AiConversationStore.Attempt("turn", "1", 90, "running"));
                for (int n = 1; n <= 65; n++)
                    tx.append("chat", new AiConversationStore.Part("turn", "1", n, "private-reply"));
                return true;
            });
            assertThat(store.maintain(89, ignored -> { throw new AssertionError(); })).isFalse();
            assertThat(store.maintain(90, expired -> {
                assertThat(expired.attempt().data()).isEqualTo("running");
                return new AiConversationStore.Interruption(
                        new AiConversationStore.Header("chat", "key", 2, 90, "done"),
                        new AiConversationStore.Attempt("turn", "1", 0, "interrupted"),
                        new AiConversationStore.Part("turn", "1", 66, "finish"), 4096);
            })).isTrue();
            assertThat(store.maintain(91, ignored -> { throw new AssertionError(); })).isFalse();
            store.write(actor, () -> {}, tx -> {
                assertThat(tx.parts("chat", "turn", "1", 65, 66, 1).getFirst().data()).isEqualTo("finish");
                tx.delete(tx.header("chat").orElseThrow());
                return true;
            });
            long now = System.currentTimeMillis();
            store.maintain(now, ignored -> { throw new AssertionError(); });
            assertThat(SystemCollections.AI_PARTS.on(database).countDocuments()).isEqualTo(2);
            for (int n = 0; n < 4; n++) store.maintain(now, ignored -> { throw new AssertionError(); });
            assertThat(SystemCollections.AI_PARTS.on(database).countDocuments()).isZero();
            assertThat(SystemCollections.AI_ATTEMPTS.on(database).countDocuments()).isZero();
            assertThat(SystemCollections.AI_USAGE_LIMITS.on(database).find()
                    .into(new java.util.ArrayList<>())).hasSize(2).allSatisfy(row -> {
                assertThat(row.getLong("bytes")).isZero();
                assertThat(row.getInteger("active")).isZero();
            });
            assertThat(SystemCollections.AI_CONVERSATIONS.on(database).countDocuments()).isOne();
            store.maintain(now + 91_000_000L, ignored -> { throw new AssertionError(); });
            assertThat(SystemCollections.AI_CONVERSATIONS.on(database).countDocuments()).isZero();
        });
    }

    @Test
    void lostCommitAcknowledgementRetriesTheSameTransactionWithoutAdmittingAnotherQuestion() {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var scope = new AiConversationStore.Scope("local", "owner", "orders");
            domain.drafts().conversations().orElseThrow().create(scope, () -> {}, tx -> {
                tx.create(new AiConversationStore.Header("c", "create", 1, 1, "private-title"));
                return true;
            });
            withObservedFault(database, "commitTransaction", 1, ambiguousCommitFault(true), true, (drafts, commands) -> {
                var history = drafts.conversations().orElseThrow();
                var admissions = new java.util.concurrent.atomic.AtomicInteger();
                history.write(scope, () -> {}, tx -> {
                    admissions.incrementAndGet();
                    tx.append("c", new AiConversationStore.Turn("t", 1, "key", "question"));
                    tx.save("c", new AiConversationStore.Attempt("t", "1", 100, "queued"));
                    return true;
                });
                assertThat(admissions).hasValue(1);
                var commits = commands.stream().filter(c -> c.containsKey("commitTransaction")).toList();
                assertThat(commits).hasSize(2);
                assertThat(commits.getLast().get("txnNumber")).isEqualTo(commits.getFirst().get("txnNumber"));
                assertThat(commits.getLast().get("lsid")).isEqualTo(commits.getFirst().get("lsid"));
                var turns = history.read(scope, tx -> tx.turns("c", 2, 20));
                assertThat(turns).containsExactly(new AiConversationStore.Turn("t", 1, "key", "question"));
                assertThat(SystemCollections.AI_ATTEMPTS.on(database).countDocuments()).isOne();
            });
        });
    }

    @Test
    void readingTwentyRepliesUsesOneBoundedFindPerHistoryCollectionAndNeverWrites() {
        withConfiguration((domain, database) -> {
            domain.drafts().create(draft("orders", 1, PipelineDraft.Mode.WIZARD, null, null, null));
            var scope = new AiConversationStore.Scope("local","owner","orders");
            var refs = new java.util.ArrayList<AiConversationStore.Ref>();
            for (int n = 1; n <= 20; n++) refs.add(new AiConversationStore.Ref("c", "t" + n, "1"));
            domain.drafts().conversations().orElseThrow().create(scope, () -> {}, tx -> {
                tx.create(new AiConversationStore.Header("c", "create", 1, 1, "private-title"));
                long seq = 0;
                for (var ref : refs) {
                    tx.append("c", new AiConversationStore.Turn(ref.turn(), ++seq, "k" + seq, "question"));
                    tx.save("c", new AiConversationStore.Attempt(ref.turn(), "1", 0, "completed"));
                    tx.append("c", new AiConversationStore.Part(ref.turn(),"1",1,"reply"));
                }
                return true;
            });
            var commands = new CopyOnWriteArrayList<String>();
            var witness = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    String op = event.getCommandName();
                    if (op.equals("find")) commands.add(event.getCommand().getString("find").getValue());
                    else commands.add(op);
                }
            };
            try (var observed = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(witness).build())) {
                var ciphers = SourceConfigCipherProvider.fixed(cipher(database));
                var target = observed.getDatabase(database.getName());
                var drafts = new MongoConfigurationDraftStore(observed, target, ciphers,
                        new MongoConfigurationArtifactStore(observed, target, ciphers));
                var users = new MongoFirstAdminStore(observed, target, new MongoStorageBindingStore(observed, target, ciphers));
                var store = new MongoAiConversationStore(observed, target, ciphers, "cluster-a", users, drafts);
                for (int count : List.of(1,20)) {
                    commands.clear();
                    store.read(scope, tx -> {
                        assertThat(tx.header("c")).isPresent();
                        assertThat(tx.turns("c",21,count)).hasSize(count);
                        assertThat(tx.attempts(refs.subList(0,count))).hasSize(count);
                        assertThat(tx.initialParts(refs.subList(0,count),64)).hasSize(count);
                        return true;
                    });
                    assertThat(commands).containsExactly("schema_migrations", "pipeline_drafts", "ai_pipeline_bindings",
                            "ai_conversations", "ai_turns", "ai_attempts", "ai_parts", "commitTransaction");
                }
                commands.clear();
                store.read(new AiConversationStore.Scope("local","other","orders"), tx -> {
                    assertThat(tx.header("c")).isEmpty();
                    return true;
                });
                assertThat(commands).doesNotContain("ai_parts","ai_turns","ai_attempts","update","insert","delete");
            }
        });
    }

    private static void withConfiguration(Scenario scenario) {
        try (var admin = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var database = admin.getDatabase("config_drafts_" + UUID.randomUUID().toString().replace("-", ""));
            try (var domain = MongoConfigurationBootstrap.prepare(settings(database), "cluster-a", "installation-a", "setup-a", 1)) {
                domain.bindings().commit(new StorageSetupScope("cluster-a", "installation-a", "setup-a", 1), StorageBinding.Mode.OP,
                        new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, "mongodb://cache.invalid/cache", "cache", null), source("views", "secret"));
                scenario.run(domain, database);
            } catch (Exception failure) { throw new AssertionError(failure); }
            finally { database.drop(); }
        }
    }
    @FunctionalInterface private interface Scenario { void run(MongoConfigurationDomain domain, MongoDatabase database) throws Exception; }
}
