package io.tapstate.adapters.mongostore;

import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.ReplaceOptions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.ArtifactWrite;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.spi.store.PipelineDraftStore;
import io.tapstate.spi.store.PipelineDraftSummary;
import org.bson.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Private draft saves keep their own CAS; publication joins the existing configuration artifact transaction. */
final class MongoConfigurationDraftStore implements PipelineDraftStore {
    private static final String DELETED = "deleted";
    private static final String DRAFT_SLOT = "draft";
    private static final int MAX_COMMIT_ATTEMPTS = 3;
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder()
            .readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private static final Logger LOG = Logger.getLogger(MongoConfigurationDraftStore.class.getName());
    private final MongoClient client;
    private final MongoDatabase database;
    private final MongoCollection<Document> drafts;
    private final MongoCollection<Document> versions;
    private final MongoConfigurationArtifactStore artifacts;
    private final EncryptedDraftCodec codec;

    private final ModelWatchTiming watchTiming;
    private MongoAiConversationStore conversations;

    @Override public Optional<io.tapstate.spi.store.AiConversationStore> conversations() {
        return Optional.ofNullable(conversations);
    }

    void attach(MongoAiConversationStore store) {
        if (conversations != null) throw new IllegalStateException("Conversation storage already bound");
        conversations = Objects.requireNonNull(store);
    }

    PipelineDraftSummary conversationDraft(ClientSession session, String id) {
        Document row = drafts.find(session, new Document("_id", id))
                .projection(new Document("_id", 1).append("formatVersion", 1).append("revision", 1)
                        .append(DELETED, 1).append("updatedAt", 1).append("summary", 1)).first();
        return row == null || deleted(row) ? null : codec.summaryProjection(row);
    }

    MongoConfigurationDraftStore(MongoClient client, MongoDatabase database, SourceConfigCipherProvider ciphers,
            MongoConfigurationArtifactStore artifacts) {
        this(client, database, ciphers, artifacts, ModelWatchTiming.DEFAULT);
    }

    MongoConfigurationDraftStore(MongoClient client, MongoDatabase database, SourceConfigCipherProvider ciphers,
            MongoConfigurationArtifactStore artifacts, ModelWatchTiming watchTiming) {
        this.watchTiming = watchTiming;
        this.client = Objects.requireNonNull(client, "client");
        this.database = Objects.requireNonNull(database, "database");
        this.drafts = SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database).withReadConcern(ReadConcern.MAJORITY)
                .withWriteConcern(WriteConcern.MAJORITY.withJournal(true));
        this.versions = SystemCollections.CONFIGURATION_VERSION.on(database);
        this.artifacts = Objects.requireNonNull(artifacts, "artifacts");
        this.codec = new EncryptedDraftCodec(ciphers);
    }

    static void prepareIndexes(MongoDatabase database) {
        StoreIo.run(() -> {
            for (var index : SystemCollections.CONFIG_PIPELINE_DRAFTS.indexes()) {
                IndexEnsure.createIfAbsent(SystemCollections.CONFIG_PIPELINE_DRAFTS.on(database), index);
            }
        });
    }

    void verify() {
        StoreIo.run(() -> {
            try (var cursor = drafts.find().iterator()) {
                while (cursor.hasNext()) codec.verify(cursor.next());
            }
        });
    }

    @Override public io.tapstate.spi.store.SchemaStore.PublicationFeed watchSourceDefinitions() {
        return MongoSchemaPublicationFeed.definitions(SystemCollections.SOURCES.on(database), watchTiming);
    }

    @Override public io.tapstate.spi.store.SchemaStore.PublicationFeed watchPipelineDefinitions() {
        return MongoSchemaPublicationFeed.definitions(SystemCollections.PIPELINES.on(database), watchTiming);
    }

    @Override public RevisionFeed watchRevisions() {
        return new MongoDraftRevisionFeed(client, drafts, watchTiming);
    }

    @Override public Optional<Long> deletedRevision(String id) {
        return transaction(session -> Optional.ofNullable(drafts.find(session,
                new Document("_id", id).append(DELETED, true)).first()).map(codec::tombstoneRevision));
    }

    @Override public Optional<PipelineDraft> get(String id) {
        Objects.requireNonNull(id, "id");
        return StoreIo.call(() -> {
            Document row = drafts.find(new Document("_id", id)).first();
            return row == null || deleted(row) ? Optional.empty() : Optional.of(codec.decode(row));
        });
    }

    @Override public Optional<PipelineDraftSummary> findSummary(String id) {
        Objects.requireNonNull(id, "id");
        return StoreIo.call(() -> {
            Document row = drafts.find(new Document("_id", id))
                    .projection(new Document("_id", 1).append("formatVersion", 1).append("revision", 1)
                            .append(DELETED, 1).append("updatedAt", 1).append("summary", 1))
                    .first();
            return row == null || deleted(row) ? Optional.empty() : Optional.of(codec.summaryProjection(row));
        });
    }

    @Override public Optional<Boolean> idOccupied(String id) {
        Objects.requireNonNull(id, "id");
        return Optional.of(StoreIo.call(() -> {
            var kinds = artifacts.artifactIdCollections();
            var stages = occupancyStages(id, kinds);
            Document result = MongoValidationClaimObservation.lacksSnapshotRead(client)
                    ? transaction(session -> MongoStartConfigRead.snapshot(database, session, stages))
                    : MongoStartConfigRead.snapshot(database, stages);
            return occupied(result, id, kinds.size());
        }));
    }

    private static List<Document> occupancyStages(String id, List<String> kinds) {
        var stages = MongoStartConfigRead.root();
        stages.add(new Document("$project", new Document("_id", 1)));
        // Every authoring kind shares the create-only ID namespace.
        for (int i = 0; i < kinds.size(); i++) {
            stages.add(occupancyLookup(kinds.get(i), artifactSlot(i), id, new Document("_id", 1)));
        }
        var deleted = new Document("$eq", List.of("$" + DELETED, true));
        var draftHeader = new Document("_id", 1).append(DELETED, deleted)
                .append("tombstone", new Document("$cond", List.of(deleted, MongoStartConfigRead.boundedValue(), false)));
        stages.add(occupancyLookup(SystemCollections.CONFIG_PIPELINE_DRAFTS.collectionName(), DRAFT_SLOT, id, draftHeader));
        return stages;
    }

    private boolean occupied(Document result, String id, int kinds) {
        if (result == null) throw unreadableIdObservation(id);
        for (int i = 0; i < kinds; i++) {
            if (!result.getList(artifactSlot(i), Document.class).isEmpty()) return true;
        }
        var found = result.getList(DRAFT_SLOT, Document.class);
        if (found.isEmpty()) return false;
        var draft = found.getFirst();
        if (!Boolean.TRUE.equals(draft.get(DELETED))) return true;
        if (!(draft.get("tombstone") instanceof Document tombstone)) throw unreadableIdObservation(id);
        codec.tombstoneRevision(tombstone);
        return false;
    }

    private static String artifactSlot(int index) {
        return "artifact" + index;
    }

    private static Document occupancyLookup(String collection, String field, String id, Document projection) {
        return new Document("$lookup", new Document("from", collection).append("as", field)
                .append("pipeline", List.of(new Document("$match", new Document("_id", id)),
                        new Document("$project", projection))));
    }

    private static TapstateException unreadableIdObservation(String id) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", id, "field", "identity"), null);
    }

    @Override public List<PipelineDraft> list() { return list(0, Integer.MAX_VALUE); }
    @Override public List<PipelineDraft> list(int offset, int limit) {
        return browse(offset, limit, false, codec::decode);
    }
    @Override public List<PipelineDraftSummary> listSummaries() { return listSummaries(0, Integer.MAX_VALUE); }
    @Override public List<PipelineDraftSummary> listSummaries(int offset, int limit) {
        return browse(offset, limit, true, codec::summaryProjection);
    }

    private <T> List<T> browse(int offset, int limit, boolean summary, Function<Document, T> read) {
        if (offset < 0 || limit < 1) throw new IllegalArgumentException("draft page offset must be non-negative and limit must be positive");
        return StoreIo.call(() -> {
            var query = drafts.find(new Document("deleted", new Document("$ne", true)))
                    .sort(new Document("_id", 1)).skip(offset).limit(limit);
            if (summary) query = query.projection(new Document("_id", 1).append("formatVersion", 1).append("revision", 1)
                    .append("deleted", 1).append("updatedAt", 1).append("summary", 1));
            List<T> result = new ArrayList<>();
            try (var cursor = query.iterator()) {
                while (cursor.hasNext()) {
                    Document row = cursor.next();
                    try { result.add(read.apply(row)); }
                    catch (TapstateException invalid) {
                        if (invalid.code() != IoError.DOCUMENT_UNREADABLE) throw invalid;
                        LOG.log(Level.WARNING, "Skipping unreadable Pipeline draft {0}", row.get("_id") instanceof String id ? id : "<invalid>");
                    }
                }
            }
            return List.copyOf(result);
        });
    }

    @Override public PipelineDraftMutation create(PipelineDraft draft) {
        return createWithDraft(draft).mutation();
    }

    @Override public Created createWithDraft(PipelineDraft draft) {
        PipelineDraft captured = codec.capture(Objects.requireNonNull(draft, "draft"));
        return transaction(session -> {
            Document current = drafts.find(session, new Document("_id", captured.pipelineId())).first();
            PipelineDraft candidate = captured;
            if (current != null) {
                if (!deleted(current)) { codec.summary(current); return new Created(PipelineDraftMutation.ALREADY_EXISTS, null); }
                candidate = withRevision(captured, codec.tombstoneRevision(current) + 1);
            }
            Document encoded = codec.encode(candidate, session);
            drafts.replaceOne(session, new Document("_id", candidate.pipelineId()), encoded, new ReplaceOptions().upsert(true));
            return new Created(PipelineDraftMutation.CREATED, candidate);
        });
    }

    @Override public PipelineDraftMutation replace(String id, long expectedRevision, PipelineDraft replacement) {
        return replaceGuarded(id, expectedRevision, replacement.baseArtifactHash(), replacement);
    }
    @Override public PipelineDraftMutation rebase(String id, long expectedRevision, String expectedBaseArtifactHash, PipelineDraft replacement) {
        return replaceGuarded(id, expectedRevision, expectedBaseArtifactHash, replacement);
    }
    private PipelineDraftMutation replaceGuarded(String id, long expectedRevision, String expectedBase, PipelineDraft replacement) {
        Objects.requireNonNull(id, "id");
        PipelineDraft captured = codec.capture(Objects.requireNonNull(replacement, "replacement"));
        if (!id.equals(captured.pipelineId()) || captured.revision() != expectedRevision + 1) {
            throw new IllegalArgumentException("replacement must match the id and increment the draft revision by one");
        }
        return transaction(session -> replaceInSession(session, id, expectedRevision, expectedBase, captured,
                value -> codec.encode(value, session)));
    }

    PipelineDraftMutation reviewed(ClientSession session, PipelineDraft draft, SourceConfigCipher transactionKey) {
        return replaceInSession(session, draft.pipelineId(), draft.revision() - 1,
                draft.baseArtifactHash(), codec.capture(draft), value -> codec.encodeWithTransactionKey(value, transactionKey));
    }

    private PipelineDraftMutation replaceInSession(ClientSession session, String id, long expectedRevision,
                                                   String expectedBase, PipelineDraft captured,
                                                   Function<PipelineDraft, Document> encode) {
        Document row = drafts.find(session, new Document("_id", id)).first();
        if (row == null || deleted(row)) return PipelineDraftMutation.NOT_FOUND;
        var current = codec.summary(row);
        if (current.mode() != captured.mode()) return PipelineDraftMutation.MODE_CONFLICT;
        if (current.revision() != expectedRevision || !Objects.equals(current.baseArtifactHash(), expectedBase)
                || !Objects.equals(current.publishedDraftRevision(), captured.publishedDraftRevision())
                || !Objects.equals(current.publishedArtifactHash(), captured.publishedArtifactHash())) return PipelineDraftMutation.REVISION_CONFLICT;
        drafts.replaceOne(session, new Document("_id", id).append("revision", expectedRevision).append("deleted", false),
                encode.apply(captured));
        return PipelineDraftMutation.REPLACED;
    }

    @Override public PipelineDraftMutation delete(String id, long expectedRevision) {
        Objects.requireNonNull(id, "id");
        if (expectedRevision < 1) throw new IllegalArgumentException("expected revision must be positive");
        Date deletedAt = new Date();
        return transaction(session -> {
            Document row = drafts.find(session, new Document("_id", id)).first();
            if (row == null || deleted(row)) return PipelineDraftMutation.NOT_FOUND;
            var current = codec.summary(row);
            if (current.revision() != expectedRevision) return PipelineDraftMutation.REVISION_CONFLICT;
            if (current.mode() == PipelineDraft.Mode.WIZARD && conversations == null) {
                // Serialize with first use on another node, even if this store predates activation.
                codec.cipherForWrite(session);
                var schema = SystemCollections.SCHEMA_MIGRATIONS.on(database).find(session, new Document("_id", "config")).first();
                MongoAiConversationSchema.installedBaseVersion(schema);
                if (schema.containsKey(MongoAiConversationSchema.FIELD)) throw MongoAiConversationSchema.refused();
            } else {
                codec.verifyKeyForDeletion(session);
                if (current.mode() == PipelineDraft.Mode.WIZARD) conversations.retire(session, id);
            }
            drafts.replaceOne(session, new Document("_id", id).append("revision", expectedRevision).append("deleted", false),
                    new Document("_id", id).append("formatVersion", 1).append("revision", expectedRevision)
                            .append("deleted", true).append("updatedAt", deletedAt));
            return PipelineDraftMutation.DELETED;
        });
    }

    @Override public PipelineDraftMutation publish(PipelineDraft.Publication publication) {
        return publishWithGeneration(publication).mutation();
    }

    @Override public Published publishWithGeneration(PipelineDraft.Publication publication) {
        Objects.requireNonNull(publication, "publication");
        if (!(publication.artifact() instanceof PipelineResource)) throw new IllegalArgumentException("draft publication requires a Pipeline");
        var captured = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(publication.artifact()));
        if (!publication.publishedArtifactHash().equals(CanonicalHash.of(captured))) {
            throw new IllegalArgumentException("publication hash must match the captured Pipeline");
        }
        try {
            return publicationTransaction(publication.pipelineId(), session -> {
                Document row = drafts.find(session, new Document("_id", publication.pipelineId())).first();
                if (row == null || deleted(row)) return new Published(PipelineDraftMutation.NOT_FOUND, 0);
                PipelineDraft current = codec.decode(row);
                if (current.revision() != publication.expectedDraftRevision()) return new Published(PipelineDraftMutation.REVISION_CONFLICT, 0);
                long generation = artifacts.publishPipelineInTransaction(session, captured, publication.expectedArtifactHash(),
                        publication.workspacePreconditions());
                if (generation == 0) return new Published(PipelineDraftMutation.ARTIFACT_CONFLICT, 0);
                var published = new PipelineDraft(current.pipelineId(), current.schemaVersion(), current.revision(), current.mode(),
                        current.name(), current.description(), current.graph(), current.wizard(), publication.publishedArtifactHash(),
                        publication.expectedDraftRevision(), publication.publishedArtifactHash(), current.createdAt(), publication.publishedAt(), publication.updatedBy(),
                        current.settings());
                drafts.replaceOne(session, new Document("_id", current.pipelineId()).append("revision", current.revision()).append("deleted", false),
                        codec.encode(published, session));
                return new Published(PipelineDraftMutation.PUBLISHED, generation);
            });
        } catch (MongoConfigurationArtifactStore.Refused conflict) {
            return new Published(PipelineDraftMutation.ARTIFACT_CONFLICT, 0);
        }
    }

    @Override public PipelineDraftMutation changeDefinition(PipelineDraft.DefinitionChange change) {
        Objects.requireNonNull(change, "change");
        if (!(change.artifact() instanceof PipelineResource) || !change.pipelineId().equals(change.artifact().id())) {
            throw new IllegalArgumentException("definition change requires the same Pipeline id");
        }
        var captured = (PipelineResource) new DslParser().parse(new CanonicalWriter().write(change.artifact()));
        if (!change.artifactHash().equals(CanonicalHash.of(captured))) {
            throw new IllegalArgumentException("definition change hash must match the captured Pipeline");
        }
        try {
            return publicationTransaction(change.pipelineId(), session -> {
                var observed = artifacts.getInTransaction(session, change.pipelineId());
                if (observed.isEmpty() || !(observed.orElseThrow() instanceof PipelineResource)
                        || !change.expectedArtifactHash().equals(CanonicalHash.of(observed.orElseThrow()))) {
                    return PipelineDraftMutation.ARTIFACT_CONFLICT;
                }
                Document row = drafts.find(session, new Document("_id", change.pipelineId())).first();
                PipelineDraft current = row == null || deleted(row) ? null : codec.decode(row);
                PipelineDraft candidate = null;
                if (current != null && change.expectedArtifactHash().equals(current.baseArtifactHash())) {
                    candidate = codec.capture(Objects.requireNonNull(change.draftChange().apply(current), "changed draft"));
                    if (!candidate.equals(current) && (!current.pipelineId().equals(candidate.pipelineId())
                            || candidate.revision() != current.revision() + 1
                            || !change.artifactHash().equals(candidate.baseArtifactHash()))) {
                        throw new IllegalArgumentException("changed draft must retain its id and advance its revision and base");
                    }
                }
                ArtifactWrite write = ArtifactWrite.replaceOnly(captured, change.expectedArtifactHash())
                        .guardedBy(change.workspacePreconditions());
                ConfigurationVersion.advance(session, versions, client);
                artifacts.writeAllInTransaction(session, List.of(write));
                if (candidate != null && !candidate.equals(current)
                        && drafts.replaceOne(session, new Document("_id", current.pipelineId())
                                        .append("revision", current.revision()).append("deleted", false),
                                codec.encode(candidate, session)).getMatchedCount() != 1) {
                    throw new DefinitionConflict();
                }
                return PipelineDraftMutation.REPLACED;
            });
        } catch (MongoConfigurationArtifactStore.Refused | DefinitionConflict conflict) {
            return PipelineDraftMutation.ARTIFACT_CONFLICT;
        }
    }

    private static final class DefinitionConflict extends RuntimeException {
        private DefinitionConflict() { super(null, null, false, false); }
    }

    private boolean deleted(Document row) {
        if (!Boolean.TRUE.equals(row.get("deleted"))) return false;
        codec.tombstoneRevision(row); return true;
    }
    private <T> T publicationTransaction(String pipelineId, Function<ClientSession, T> action) {
        return transaction(session -> {
            T result = action.apply(session);
            // Commit explicitly so withTransaction still retries transient body failures but skips its own commit loop.
            for (int attempt = 0; attempt < MAX_COMMIT_ATTEMPTS; attempt++) {
                try {
                    session.commitTransaction();
                    return result;
                } catch (MongoException error) {
                    if (!error.hasErrorLabel(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL)) throw error;
                }
            }
            throw StoreIo.pipelineCommitOutcomeUnknown(pipelineId);
        });
    }

    private <T> T transaction(Function<ClientSession, T> action) {
        return StoreIo.call(() -> {
            try (var session = client.startSession()) {
                return session.withTransaction(() -> action.apply(session), TRANSACTION);
            }
        });
    }
    private static PipelineDraft withRevision(PipelineDraft draft, long revision) {
        return new PipelineDraft(draft.pipelineId(), draft.schemaVersion(), revision, draft.mode(), draft.name(), draft.description(),
                draft.graph(), draft.wizard(), draft.baseArtifactHash(), draft.publishedDraftRevision(), draft.publishedArtifactHash(),
                draft.createdAt(), draft.updatedAt(), draft.updatedBy(), draft.settings());
    }
}
