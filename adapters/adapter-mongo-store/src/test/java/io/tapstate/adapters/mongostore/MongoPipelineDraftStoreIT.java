package io.tapstate.adapters.mongostore;

import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Witnesses draft CAS and publication preconditions against a real Mongo replica-set. */
@RequiresDocker
class MongoPipelineDraftStoreIT {


    @RegisterExtension
    private static final SharedMongoCase REPLICA_SET =
            SharedMongoCase.forSuite(MongoPipelineDraftStoreIT.class);

    @Test
    void publishesArtifactAndMarkersTogetherAndRejectsAStaleArtifact() {
        String uri = REPLICA_SET.getReplicaSetUrl();
        try (MongoClient client = MongoClients.create(uri)) {
            var database = client.getDatabase(REPLICA_SET.database("tapstate_pipeline_draft_it"));
            var drafts = database.getCollection("pipeline_drafts");
            var artifacts = database.getCollection("artifacts");
            drafts.drop();
            artifacts.drop();

            MongoPipelineDraftStore store = new MongoPipelineDraftStore(client, drafts, artifacts);
            PipelineDraft initial = draft("orders", 1, PipelineDraft.Mode.DAG);
            assertThat(store.create(initial)).isEqualTo(PipelineDraftMutation.CREATED);

            Resource artifact = artifact("orders");
            String artifactHash = CanonicalHash.of(artifact);
            assertThat(store.publish(new PipelineDraft.Publication("orders", 1, null, artifact, artifactHash,
                    Instant.parse("2026-09-21T01:00:00Z"), "publisher")))
                    .isEqualTo(PipelineDraftMutation.PUBLISHED);

            Document storedArtifact = artifacts.find(new Document("_id", "orders")).first();
            assertThat(storedArtifact).isNotNull();
            assertThat(storedArtifact.getString("contentHash")).isEqualTo(artifactHash);
            assertThat(store.get("orders").orElseThrow().publishedDraftRevision()).isEqualTo(1L);

            assertThat(store.replace("orders", 1, draft("orders", 2, PipelineDraft.Mode.DAG)))
                    .isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);

            assertThat(store.replace("orders", 1, draft("orders", 2, PipelineDraft.Mode.DAG,
                    artifactHash, 1L, artifactHash)))
                    .isEqualTo(PipelineDraftMutation.REPLACED);
            assertThat(store.publish(new PipelineDraft.Publication("orders", 2, "stale-hash", artifact,
                    artifactHash, Instant.parse("2026-09-21T02:00:00Z"), "publisher")))
                    .isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);
            assertThat(artifacts.countDocuments()).isEqualTo(1);
            assertThat(store.get("orders").orElseThrow().publishedDraftRevision()).isEqualTo(1L);
        }
    }

    @Test
    void createListReplaceAndDeleteUseRevisionAndModePreconditions() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            var database = client.getDatabase(REPLICA_SET.database("tapstate_pipeline_draft_it"));
            var drafts = database.getCollection("pipeline_drafts");
            var artifacts = database.getCollection("artifacts");
            drafts.drop();
            artifacts.drop();
            MongoPipelineDraftStore store = new MongoPipelineDraftStore(client, drafts, artifacts);

            PipelineDraft initial = draft("orders", 1, PipelineDraft.Mode.DAG);
            assertThat(store.create(initial)).isEqualTo(PipelineDraftMutation.CREATED);
            assertThat(store.create(initial)).isEqualTo(PipelineDraftMutation.ALREADY_EXISTS);
            assertThat(store.create(draft("customers", 1, PipelineDraft.Mode.DAG)))
                    .isEqualTo(PipelineDraftMutation.CREATED);
            assertThat(store.get("missing")).isEmpty();
            assertThat(store.list()).extracting(PipelineDraft::pipelineId).containsExactly("customers", "orders");

            assertThat(store.replace("missing", 1, draft("missing", 2, PipelineDraft.Mode.DAG)))
                    .isEqualTo(PipelineDraftMutation.NOT_FOUND);
            assertThat(store.replace("orders", 2, draft("orders", 3, PipelineDraft.Mode.DAG)))
                    .isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
            assertThat(store.replace("orders", 1, draft("orders", 2, PipelineDraft.Mode.WIZARD)))
                    .isEqualTo(PipelineDraftMutation.MODE_CONFLICT);
            assertThat(store.replace("orders", 1, draft("orders", 2, PipelineDraft.Mode.DAG)))
                    .isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
            assertThat(store.replace("orders", 1, draft("orders", 2, PipelineDraft.Mode.DAG,
                    null, null, null)))
                    .isEqualTo(PipelineDraftMutation.REPLACED);
            assertThat(store.get("orders").orElseThrow().revision()).isEqualTo(2);

            assertThat(store.delete("orders", 1)).isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
            try (var feed = store.watchRevisions()) {
                assertThat(feed.poll()).hasSize(2);
                assertThat(store.delete("orders", 2)).isEqualTo(PipelineDraftMutation.DELETED);
                var notices = feed.poll();
                for (int poll = 0; notices.isEmpty() && poll < 10; poll++) notices = feed.poll();
                assertThat(notices).singleElement().satisfies(notice -> {
                    assertThat(notice.pipelineId()).isEqualTo("orders");
                    assertThat(notice.deleted()).isTrue();
                });
            }
            assertThat(store.delete("orders", 2)).isEqualTo(PipelineDraftMutation.NOT_FOUND);
            assertThat(store.list()).extracting(PipelineDraft::pipelineId).containsExactly("customers");

            assertThat(store.create(draft("orders", 1, PipelineDraft.Mode.DAG)))
                    .isEqualTo(PipelineDraftMutation.CREATED);
            assertThat(store.get("orders").orElseThrow().revision()).isEqualTo(3);
            assertThat(store.replace("orders", 2, draft("orders", 3, PipelineDraft.Mode.DAG)))
                    .isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
            Resource ordersArtifact = artifact("orders");
            assertThat(store.publish(new PipelineDraft.Publication("orders", 2, null, ordersArtifact,
                    CanonicalHash.of(ordersArtifact), Instant.parse("2026-09-21T03:00:00Z"), "stale-publisher")))
                    .isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
        }
    }

    @Test
    void rebaseChangesOnlyThePublicationBaseWithThePriorBaseAsPrecondition() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            var database = client.getDatabase(REPLICA_SET.database("tapstate_pipeline_draft_rebase_it"));
            var drafts = database.getCollection("pipeline_drafts");
            var artifacts = database.getCollection("artifacts");
            drafts.drop();
            artifacts.drop();
            MongoPipelineDraftStore store = new MongoPipelineDraftStore(client, drafts, artifacts);
            assertThat(store.create(draft("orders", 1, PipelineDraft.Mode.DAG,
                    "old-hash", 1L, "published-hash"))).isEqualTo(PipelineDraftMutation.CREATED);

            PipelineDraft rebased = draft("orders", 2, PipelineDraft.Mode.DAG,
                    "new-hash", 1L, "published-hash");
            assertThat(store.replace("orders", 1, rebased)).isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
            assertThat(store.rebase("orders", 1, "wrong-hash", rebased))
                    .isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
            assertThat(store.rebase("orders", 1, "old-hash", rebased))
                    .isEqualTo(PipelineDraftMutation.REPLACED);
            assertThat(store.get("orders").orElseThrow().baseArtifactHash()).isEqualTo("new-hash");
            assertThat(store.get("orders").orElseThrow().publishedArtifactHash()).isEqualTo("published-hash");
            assertThat(store.rebase("orders", 1, "old-hash", rebased))
                    .isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
        }
    }

    @Test
    void publishDistinguishesMissingAndStaleDraftRevisions() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            var database = client.getDatabase(REPLICA_SET.database("tapstate_pipeline_draft_it"));
            var drafts = database.getCollection("pipeline_drafts");
            var artifacts = database.getCollection("artifacts");
            drafts.drop();
            artifacts.drop();
            MongoPipelineDraftStore store = new MongoPipelineDraftStore(client, drafts, artifacts);
            Resource missingArtifact = artifact("missing");
            PipelineDraft.Publication missing = new PipelineDraft.Publication("missing", 1, null, missingArtifact,
                    CanonicalHash.of(missingArtifact), Instant.parse("2026-09-21T01:00:00Z"), "publisher");
            assertThat(store.publish(missing)).isEqualTo(PipelineDraftMutation.NOT_FOUND);

            assertThat(store.create(draft("orders", 1, PipelineDraft.Mode.DAG)))
                    .isEqualTo(PipelineDraftMutation.CREATED);
            Resource ordersArtifact = artifact("orders");
            PipelineDraft.Publication stale = new PipelineDraft.Publication("orders", 2, null, ordersArtifact,
                    CanonicalHash.of(ordersArtifact), Instant.parse("2026-09-21T01:00:00Z"), "publisher");
            assertThat(store.publish(stale)).isEqualTo(PipelineDraftMutation.REVISION_CONFLICT);
            assertThat(artifacts.countDocuments()).isZero();
        }
    }

    @Test
    void publishRejectsDependenciesThatChangedAfterValidation() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            var database = client.getDatabase(REPLICA_SET.database("tapstate_pipeline_draft_it"));
            var drafts = database.getCollection("pipeline_drafts");
            var artifacts = database.getCollection("artifacts");
            drafts.drop();
            artifacts.drop();
            MongoPipelineDraftStore store = new MongoPipelineDraftStore(client, drafts, artifacts);
            assertThat(store.create(draft("orders", 1, PipelineDraft.Mode.DAG)))
                    .isEqualTo(PipelineDraftMutation.CREATED);
            artifacts.insertOne(new Document("_id", "crm").append("contentHash", "new-source-hash"));

            Resource ordersArtifact = artifact("orders");
            PipelineDraft.Publication staleDependency = new PipelineDraft.Publication("orders", 1, null,
                    ordersArtifact, CanonicalHash.of(ordersArtifact), Instant.parse("2026-09-21T04:00:00Z"),
                    "publisher", Map.of("crm", "hash-used-during-validation"));

            assertThat(store.publish(staleDependency)).isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);
            assertThat(artifacts.find(new Document("_id", "orders")).first()).isNull();
            assertThat(store.get("orders").orElseThrow().publishedDraftRevision()).isNull();
        }
    }

    @Test
    void refusesToReplaceAnArtifactOfAnotherKind() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            var database = client.getDatabase(REPLICA_SET.database("tapstate_pipeline_draft_it"));
            var drafts = database.getCollection("pipeline_drafts");
            var artifacts = database.getCollection("artifacts");
            drafts.drop();
            artifacts.drop();
            MongoPipelineDraftStore store = new MongoPipelineDraftStore(client, drafts, artifacts);
            assertThat(store.create(draft("mysql", 1, PipelineDraft.Mode.DAG)))
                    .isEqualTo(PipelineDraftMutation.CREATED);
            artifacts.insertOne(new Document("_id", "mysql").append("kind", "source")
                    .append("contentHash", "source-hash"));
            Resource pipeline = artifact("mysql");

            assertThat(store.publish(new PipelineDraft.Publication("mysql", 1, null, pipeline,
                    CanonicalHash.of(pipeline), Instant.parse("2026-09-21T01:00:00Z"), "publisher")))
                    .isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);
            assertThat(artifacts.find(new Document("_id", "mysql")).first().getString("kind"))
                    .isEqualTo("source");
        }
    }

    @Test
    void replacesAStoredDraftAfterComparingItsMigratedModeAndSkipsUnreadableRowsInLists() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            var database = client.getDatabase(REPLICA_SET.database("tapstate_pipeline_draft_it"));
            var drafts = database.getCollection("pipeline_drafts");
            var artifacts = database.getCollection("artifacts");
            drafts.drop();
            artifacts.drop();
            MongoPipelineDraftStore store = new MongoPipelineDraftStore(client, drafts, artifacts);
            drafts.insertOne(new Document("_id", "legacy").append("revision", 1L)
                    .append("name", "Legacy").append("updatedBy", "migration"));
            assertThat(store.replace("legacy", 1, draft("legacy", 2, PipelineDraft.Mode.DAG,
                    null, null, null)))
                    .isEqualTo(PipelineDraftMutation.REPLACED);

            drafts.insertOne(new Document("_id", "corrupt").append("schemaVersion", 99)
                    .append("revision", 1L).append("mode", "unknown"));
            assertThat(store.list()).extracting(PipelineDraft::pipelineId).containsExactly("legacy");
            assertThat(store.listSummaries()).extracting(summary -> summary.pipelineId()).containsExactly("legacy");
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> store.get("corrupt"))
                    .isInstanceOf(TapstateException.class)
                    .extracting(error -> ((TapstateException) error).code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
        }
    }

    @Test
    void changesTheDefinitionAndTheDraftBasedOnItInOneTransaction() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            Fixture fixture = fixture(client, "tapstate_definition_change_it");
            String before = fixture.published("orders");
            Resource changed = changedArtifact("orders");
            String after = CanonicalHash.of(changed);

            assertThat(fixture.store.changeDefinition(new PipelineDraft.DefinitionChange("orders", before, changed,
                    after, Map.of(), draft -> renamed(draft, after))))
                    .isEqualTo(PipelineDraftMutation.REPLACED);

            assertThat(fixture.artifacts.find(new Document("_id", "orders")).first().getString("contentHash"))
                    .isEqualTo(after);
            PipelineDraft synced = fixture.store.get("orders").orElseThrow();
            assertThat(synced.revision()).isEqualTo(2);
            assertThat(synced.baseArtifactHash()).isEqualTo(after);
            assertThat(synced.name()).isEqualTo("changed with the definition");
        }
    }

    @Test
    void leavesADraftBasedOnAnotherDefinitionAsItIs() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            Fixture fixture = fixture(client, "tapstate_definition_change_behind_it");
            String before = fixture.published("orders");
            assertThat(fixture.store.rebase("orders", 1, before, draft("orders", 2, PipelineDraft.Mode.DAG,
                    "an-older-definition", 1L, before))).isEqualTo(PipelineDraftMutation.REPLACED);
            PipelineDraft behind = fixture.store.get("orders").orElseThrow();
            Resource changed = changedArtifact("orders");

            assertThat(fixture.store.changeDefinition(new PipelineDraft.DefinitionChange("orders", before, changed,
                    CanonicalHash.of(changed), Map.of(), draft -> renamed(draft, CanonicalHash.of(changed)))))
                    .isEqualTo(PipelineDraftMutation.REPLACED);

            assertThat(fixture.store.get("orders")).contains(behind);
        }
    }

    @Test
    void refusesADefinitionThatMovedOrADependencyThatMovedAndWritesNothing() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            Fixture fixture = fixture(client, "tapstate_definition_change_conflict_it");
            String before = fixture.published("orders");
            PipelineDraft draft = fixture.store.get("orders").orElseThrow();
            Resource changed = changedArtifact("orders");
            String after = CanonicalHash.of(changed);

            assertThat(fixture.store.changeDefinition(new PipelineDraft.DefinitionChange("orders", "a-moved-definition",
                    changed, after, Map.of(), current -> renamed(current, after))))
                    .isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);
            assertThat(fixture.store.changeDefinition(new PipelineDraft.DefinitionChange("orders", before, changed,
                    after, Map.of("crm", "a-moved-dependency"), current -> renamed(current, after))))
                    .isEqualTo(PipelineDraftMutation.ARTIFACT_CONFLICT);

            assertThat(fixture.artifacts.find(new Document("_id", "orders")).first().getString("contentHash"))
                    .isEqualTo(before);
            assertThat(fixture.store.get("orders")).contains(draft);
        }
    }

    @Test
    void idStaysOccupiedWhenPublicationAndDeletionInterleaveWithTheProbe() {
        String uri = REPLICA_SET.getReplicaSetUrl();
        String databaseName = REPLICA_SET.database("tapstate_draft_occupancy_race");
        try (MongoClient writer = MongoClients.create(uri)) {
            var db = writer.getDatabase(databaseName);
            var drafts = db.getCollection("pipeline_drafts");
            var artifacts = db.getCollection("artifacts");
            var writerStore = new MongoPipelineDraftStore(writer, drafts, artifacts);
            artifacts.insertOne(new Document("_id", "existing"));
            assertThat(writerStore.create(draft("orders", 1, PipelineDraft.Mode.DAG)))
                    .isEqualTo(PipelineDraftMutation.CREATED);
            var moved = new AtomicBoolean();
            var interleave = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (!"find".equals(event.getCommandName())
                            || !"pipeline_drafts".equals(event.getCommand().getString("find").getValue())
                            || !moved.compareAndSet(false, true)) return;
                    Resource pipeline = artifact("orders");
                    assertThat(writerStore.publish(new PipelineDraft.Publication("orders", 1, null, pipeline,
                            CanonicalHash.of(pipeline), Instant.parse("2026-09-21T01:00:00Z"), "publisher")))
                            .isEqualTo(PipelineDraftMutation.PUBLISHED);
                    assertThat(writerStore.delete("orders", 1)).isEqualTo(PipelineDraftMutation.DELETED);
                }
            };
            try (var reader = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(uri)).addCommandListener(interleave).build())) {
                var readerDb = reader.getDatabase(databaseName);
                var store = new MongoPipelineDraftStore(reader, readerDb.getCollection("pipeline_drafts"),
                        readerDb.getCollection("artifacts"));
                assertThat(store.idOccupied("orders")).contains(true);
                assertThat(moved).isTrue();
                assertThat(drafts.find(new Document("_id", "orders")).first().getBoolean("deleted")).isTrue();
                assertThat(artifacts.find(new Document("_id", "orders")).first()).isNotNull();
            }
        }
    }

    @Test
    void idPreflightAndCreateAgreeOnIntegralAndFractionalLegacyTombstones() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            var db = client.getDatabase(REPLICA_SET.database("tapstate_draft_decimal_revision"));
            var drafts = db.getCollection("pipeline_drafts");
            var store = new MongoPipelineDraftStore(client, drafts, db.getCollection("artifacts"));
            drafts.insertOne(new Document("_id", "integral").append("deleted", true)
                    .append("revision", Decimal128.parse("2.000")));
            drafts.insertOne(new Document("_id", "fractional").append("deleted", true)
                    .append("revision", 1.5));
            assertThat(store.idOccupied("integral")).contains(false);
            assertThat(store.create(draft("integral", 1, PipelineDraft.Mode.DAG)))
                    .isEqualTo(PipelineDraftMutation.CREATED);
            assertThat(store.get("integral").orElseThrow().revision()).isEqualTo(3L);
            for (Runnable readOrCreate : List.<Runnable>of(() -> store.idOccupied("fractional"),
                    () -> store.create(draft("fractional", 1, PipelineDraft.Mode.DAG)))) {
                assertThatThrownBy(readOrCreate::run)
                        .isInstanceOfSatisfying(TapstateException.class,
                                error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            }
            assertThat(drafts.find(new Document("_id", "fractional")).first().getDouble("revision"))
                    .isEqualTo(1.5);
        }
    }

    @Test
    void persistsTopLevelSettingsAndMigratesLegacyWizardReadModeOnRead() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            var db = client.getDatabase(REPLICA_SET.database("tapstate_draft_sync_settings_it"));
            var drafts = db.getCollection("pipeline_drafts");
            var artifacts = db.getCollection("artifacts");
            drafts.drop();
            artifacts.drop();
            var store = new MongoPipelineDraftStore(client, drafts, artifacts);

            var settings = new PipelineDraft.Settings(
                    io.tapstate.core.model.ReadMode.CDC_ONLY,
                    "2026-12-14T08:00:00Z",
                    Map.of("crm", "latest", "crm_hist", "2026-12-14T10:00:00+08:00"));
            var dag = new PipelineDraft("dag-settings", 1, 1, PipelineDraft.Mode.DAG, "DAG", "",
                    new PipelineDraft.Graph(List.of(), List.of(), new PipelineDraft.Viewport(0, 0, 1)),
                    null, null, null, null, Instant.EPOCH, Instant.EPOCH, "author", settings);
            assertThat(store.create(dag)).isEqualTo(PipelineDraftMutation.CREATED);
            assertThat(store.get("dag-settings")).contains(dag);

            // Seed a legacy pre-settings wizard document directly in MongoDB and verify read-time lift.
            drafts.insertOne(new Document("_id", "legacy-wizard-snap")
                    .append("schemaVersion", 1)
                    .append("revision", 1L)
                    .append("mode", "wizard")
                    .append("name", "Legacy")
                    .append("wizard", new Document("readMode", "snapshot_only"))
                    .append("createdAt", java.util.Date.from(Instant.EPOCH))
                    .append("updatedAt", java.util.Date.from(Instant.EPOCH))
                    .append("updatedBy", "legacy"));
            var lifted = store.get("legacy-wizard-snap").orElseThrow();
            assertThat(lifted.settings()).isEqualTo(new PipelineDraft.Settings(
                    io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY, null, Map.of()));
            assertThat(lifted.effectiveSettings().readMode()).isEqualTo(io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY);
        }
    }

    @Test
    void watchRevisionsSeesConcurrentCreateWithoutGap() throws Exception {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl());
             var pool = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var database = client.getDatabase(REPLICA_SET.database("tapstate_draft_watch_race_it"));
            var drafts = database.getCollection("pipeline_drafts");
            var artifacts = database.getCollection("artifacts");
            drafts.drop();
            artifacts.drop();
            var store = new MongoPipelineDraftStore(client, drafts, artifacts, new ModelWatchTiming(250, 0));
            for (int i = 0; i < 60; i++) {
                String id = "race-" + i;
                var gate = new java.util.concurrent.CyclicBarrier(2);
                var writer = pool.submit(() -> {
                    gate.await();
                    assertThat(store.create(draft(id, 1, PipelineDraft.Mode.DAG))).isEqualTo(PipelineDraftMutation.CREATED);
                    return null;
                });
                var reader = pool.<Boolean>submit(() -> {
                    gate.await();
                    try (var feed = store.watchRevisions()) {
                        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(2).toNanos();
                        while (System.nanoTime() < deadline) {
                            for (var notice : feed.poll()) {
                                if (id.equals(notice.pipelineId())) return true;
                            }
                        }
                        return false;
                    }
                });
                writer.get();
                assertThat(reader.get()).as("missed concurrent create on iteration %d (%s)", i, id).isTrue();
            }
        }
    }

    private static Fixture fixture(MongoClient client, String databaseName) {
        var database = client.getDatabase(REPLICA_SET.database(databaseName));
        var drafts = database.getCollection("pipeline_drafts");
        var artifacts = database.getCollection("artifacts");
        drafts.drop();
        artifacts.drop();
        return new Fixture(new MongoPipelineDraftStore(client, drafts, artifacts), artifacts);
    }

    private record Fixture(MongoPipelineDraftStore store, com.mongodb.client.MongoCollection<Document> artifacts) {

        /** A draft created and published, so draft and definition are in step; answers the definition's hash. */
        String published(String id) {
            assertThat(store.create(draft(id, 1, PipelineDraft.Mode.DAG))).isEqualTo(PipelineDraftMutation.CREATED);
            Resource artifact = artifact(id);
            String hash = CanonicalHash.of(artifact);
            assertThat(store.publish(new PipelineDraft.Publication(id, 1, null, artifact, hash,
                    Instant.parse("2026-09-21T01:00:00Z"), "publisher"))).isEqualTo(PipelineDraftMutation.PUBLISHED);
            return hash;
        }
    }

    private static Resource changedArtifact(String id) {
        return new PipelineResource(id, new io.tapstate.core.model.Metadata(Map.of(), "changed"),
                List.of(SourceRef.bare("crm")), List.of(), null, null, null, Map.of());
    }

    private static PipelineDraft renamed(PipelineDraft draft, String base) {
        return new PipelineDraft(draft.pipelineId(), draft.schemaVersion(), draft.revision() + 1, draft.mode(),
                "changed with the definition", draft.description(), draft.graph(), draft.wizard(), base,
                draft.publishedDraftRevision(), draft.publishedArtifactHash(), draft.createdAt(), draft.updatedAt(),
                draft.updatedBy());
    }

    private static PipelineDraft draft(String id, long revision, PipelineDraft.Mode mode) {
        return draft(id, revision, mode, revision == 1 ? null : "artifact-hash", null, null);
    }

    private static PipelineDraft draft(String id, long revision, PipelineDraft.Mode mode,
            String baseArtifactHash, Long publishedDraftRevision, String publishedArtifactHash) {
        Instant now = Instant.parse("2026-09-21T00:00:00Z");
        boolean dag = mode == PipelineDraft.Mode.DAG;
        PipelineDraft.Graph graph = dag
                ? new PipelineDraft.Graph(List.of(), List.of(), new PipelineDraft.Viewport(0, 0, 1)) : null;
        PipelineDraft.Wizard wizard = dag ? null : new PipelineDraft.Wizard(
                new PipelineDraft.Root(id, "crm", "orders", List.of(), List.of()), List.of(), List.of(), null);
        return new PipelineDraft(id, 1, revision, mode, id, "", graph, wizard,
                baseArtifactHash, publishedDraftRevision, publishedArtifactHash, now, now, "author");
    }

    private static Resource artifact(String id) {
        return new PipelineResource(id, null, List.of(SourceRef.bare("crm")), List.of(), null, null, null,
                Map.of());
    }
}
