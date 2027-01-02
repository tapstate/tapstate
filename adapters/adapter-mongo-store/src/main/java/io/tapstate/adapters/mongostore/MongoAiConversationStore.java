package io.tapstate.adapters.mongostore;

import com.mongodb.ErrorCategory;
import com.mongodb.MongoWriteException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.ReplaceOptions;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.AiConversationStore;
import io.tapstate.spi.store.FirstAdminStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.spi.store.PipelineDraftSummary;
import org.bson.Document;
import org.bson.types.ObjectId;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

import static io.tapstate.adapters.mongostore.SystemCollections.*;

/** A CONFIG snapshot never escapes the callback. Only access keys and bounded indexes are plaintext. */
final class MongoAiConversationStore implements AiConversationStore {
    private static final TransactionOptions OPTIONS = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private static final ReplaceOptions UPSERT = new ReplaceOptions().upsert(true);
    private static final long TOMBSTONE_RETENTION_MILLIS = 90_000_000L;
    private static final String CIPHER_SCOPE = "builder/";
    private static final String ID = "_id";
    private static final String FORMAT = "formatVersion";
    private static final String DELETED = "deleted";
    private static final String CLEANED = "cleaned";
    private static final String ACTIVE = "active";
    private static final String BYTES = "bytes";
    private static final String RETIRED = "retired";
    private static final String RETIRED_PREFIX = "retired/";
    private static final String ACTIVITY = "activity";
    private static final String CLIENT_KEY = "clientKey";
    private static final String CREATE_KEY = "createKey";
    private static final String DATA = "data";
    private static final String SCOPE = "scope";
    private static final String OWNER_PROOF = "ownerProof";
    private static final String ACCOUNT = "account";
    private static final String WORKSPACE = "workspace";
    private static final String TURN = "turn";
    private static final String ATTEMPT = "attempt";
    private static final String CONVERSATION = "conversation";
    private static final String SEQ = "seq";
    private static final String VERSION = "version";
    private static final String LEASE = "leaseUntil";
    private static final String EPOCH = "epoch";
    private final MongoClient client;
    private final MongoDatabase db;
    private final SourceConfigCipherProvider keys;
    private final String cluster;
    private final MongoFirstAdminStore admin;
    private final MongoConfigurationDraftStore drafts;
    private RecoveryCursor<ObjectId> recovery;
    private RecoveryCursor<String> cleanupRecovery;
    private RecoveryCursor<String> retirementRecovery;

    /** A failed sweep must revisit repaired entries even while new entries keep arriving. */
    private record RecoveryCursor<T>(T after, T through) {
        Document page() {
            var range = new Document("$lte", through);
            if (after != null) range.append("$gt", after);
            return new Document(ID, range);
        }

        RecoveryCursor<T> advance(T visited) {
            return visited == null || visited.equals(through) ? null : new RecoveryCursor<>(visited, through);
        }
    }

    MongoAiConversationStore(MongoClient client, MongoDatabase db, SourceConfigCipherProvider keys,
                             String cluster, MongoFirstAdminStore admin, MongoConfigurationDraftStore drafts) {
        this.client = client;
        this.db = db;
        this.keys = keys;
        this.cluster = cluster;
        this.admin = admin;
        this.drafts = drafts;
    }

    @Override public Optional<String> localAccount(String subject) {
        return admin.load().filter(s -> s.phase() == FirstAdminStore.Phase.COMPLETE && subject.equals(s.username()))
                .map(s -> hash(cluster, s.scope().installationId(), s.scope().operationId(), s.scope().generation()));
    }

    private static String hash(Object... fields) {
        try {
            byte[] value = JsonWriter.write(List.of(fields)).getBytes(StandardCharsets.UTF_8);
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    private static Document id(String key) { return new Document(ID, key); }
    private static TapstateException invalid() { return MongoAiConversationSchema.refused(); }

    void retire(ClientSession session, String pipeline) {
        // Order first binding insertion and deletion without invalidating published preflights.
        ConfigurationVersion.requireWritable(session, CONFIGURATION_VERSION.on(db), client);
        var key = keys.current();
        if (!keys.fenceWrite(new SourceConfigWriteScope(session), key.activeKeyId())) throw invalid();
        var table = AI_PIPELINE_BINDINGS.on(db);
        var row = table.findOneAndDelete(session, id(hash(cluster, pipeline)));
        if (row != null) {
            String epoch = text(row, EPOCH);
            var live = AI_CONVERSATIONS.on(db).find(session, new Document(EPOCH, epoch).append(DELETED, false))
                    .projection(new Document(SCOPE, 1).append(WORKSPACE, 1).append(ACCOUNT, 1)
                            .append(EPOCH, 1).append(OWNER_PROOF, 1)).first();
            if (live != null) {
                var owner = Owner.verified(live, key.providerSecrets());
                if (!owner.scope().equals(hash(owner.account(), pipeline, epoch))) throw unreadable(row, EPOCH);
            }
            table.insertOne(session, id(RETIRED_PREFIX + epoch).append(FORMAT, 1).append(EPOCH, epoch)
                    .append(RETIRED, true));
        }
    }

    @Override public <T> T read(Scope scope, Function<Read, T> action) {
        return inSession(scope, false, null, () -> {}, action::apply);
    }
    @Override public <T> T create(Scope scope, Runnable requireActive, Function<Write, T> action) {
        return inSession(scope, true, new Creation(), requireActive, action);
    }
    @Override public <T> T write(Scope scope, Runnable requireActive, Function<Write, T> action) {
        return inSession(scope, true, null, requireActive, action);
    }

    // A retried create may join another first writer's epoch, but must not bind to a
    // replacement Wizard. Re-creation advances the retained revision even if timestamps match.
    private static final class Creation {
        private Long revision;

        boolean matches(PipelineDraftSummary draft) {
            if (draft == null || draft.mode() != PipelineDraft.Mode.WIZARD) return false;
            if (revision == null) revision = draft.revision();
            return revision == draft.revision();
        }
    }

    private <T> T inSession(Scope scope, boolean write, Creation creation, Runnable requireActive,
                            Function<Write, T> action) {
        return StoreIo.call(() -> {
            try (var session = client.startSession()) {
                return session.withTransaction(() -> {
                    requireActive.run();
                    var key = keys.current();
                    var schema = SCHEMA_MIGRATIONS.on(db).find(session, id("config")).first();
                    if (!MongoAiConversationSchema.ready(schema, cluster, key.activeKeyId())) throw invalid();
                    var fence = new SourceConfigWriteScope(session);
                    if (!keys.verifyKeyInTransaction(fence, key.activeKeyId())) throw invalid();
                    var snapshot = openSnapshot(session, scope, key, write, creation, schema);
                    var result = action.apply(snapshot);
                    // Visibility may need the connector catalog while capture holds it and writes
                    // the same key row. Fence only after visibility, including for reviewed drafts.
                    // A competing key write retries the transaction and both authorization checks.
                    requireActive.run();
                    if (snapshot.writeStarted && !keys.fenceWrite(fence, key.activeKeyId())) throw invalid();
                    return result;
                }, OPTIONS);
            }
        });
    }

    private Snapshot openSnapshot(ClientSession session, Scope actor, SourceConfigCipher key,
                                  boolean write, Creation creation, Document schema) {
        var draft = drafts.conversationDraft(session, actor.pipelineId());
        if (creation != null && !creation.matches(draft)) draft = null;
        var binding = id(hash(cluster, actor.pipelineId()));
        var bindings = AI_PIPELINE_BINDINGS.on(db);
        var row = draft == null ? null : bindings.find(session, binding).first();
        if (row != null && (!Integer.valueOf(1).equals(row.get(FORMAT))
                || !(row.get(EPOCH) instanceof String epoch) || epoch.isBlank())) throw invalid();

        boolean wizard = draft != null && draft.mode() == PipelineDraft.Mode.WIZARD;
        boolean bind = creation != null && wizard && row == null;
        String bindingEpoch = row == null ? null : row.getString(EPOCH);
        if (bind) bindingEpoch = UUID.randomUUID().toString();
        var owner = Owner.forActor(cluster, actor, bindingEpoch);
        var snapshot = new Snapshot(session, draft, key, owner, schema, write && wizard,
                () -> ConfigurationVersion.requireWritable(session, CONFIGURATION_VERSION.on(db), client));
        if (bind) {
            snapshot.requireWrite();
            bindings.insertOne(session, binding.append(FORMAT, 1).append(EPOCH, bindingEpoch));
        }
        return snapshot;
    }

    private void markDeleted(ClientSession session, Document match, long now) {
        var update = new Document("$set", new Document(DELETED, true).append(CLEANED, false).append(ACTIVITY, now))
                .append("$unset", new Document(DATA, "").append(VERSION, ""));
        if (AI_CONVERSATIONS.on(db).updateOne(session, match, update).getMatchedCount() != 1) throw invalid();
    }

    @Override public synchronized boolean maintain(long now, Function<Expired, Interruption> interrupt) {
        return StoreIo.call(() -> {
            var scan = new ExpirationScan(recovery);
            try (var session = client.startSession()) {
                boolean changed = session.withTransaction(() -> scan.run(session, now, interrupt), OPTIONS);
                recovery = scan.nextPage();
                return changed || scan.visited != null;
            } catch (TapstateException error) {
                recoverMaintenance(scan, now, error);
                throw error;
            }
        });
    }

    private void recoverMaintenance(ExpirationScan scan, long now, TapstateException error) {
        if (scan.expiring) {
            // Expiry rolled back the transaction. Preserve the original diagnostic and
            // let unrelated deletion and retirement proceed in a separate transaction.
            try { clean(now); }
            catch (TapstateException cleanupError) { error.addSuppressed(cleanupError); }
            recovery = recovery == null ? startRecovery() : scan.nextPage();
        } else if (cleanupRecovery != null && recovery == null) {
            // An expired attempt on the damaged tombstone can also head the lease index.
            recovery = startRecovery();
        }
    }

    private RecoveryCursor<ObjectId> startRecovery() {
        var last = AI_ATTEMPTS.on(db).find().sort(new Document(ID, -1)).projection(new Document(ID, 1)).first();
        return last == null ? null : new RecoveryCursor<>(null, last.getObjectId(ID));
    }

    /** A corrupt earliest lease must not starve later accounts. The normal path uses the
     * lease index. Recovery walks a fixed ID range, fetching payloads only for expired rows. */
    private final class ExpirationScan {
        private final RecoveryCursor<ObjectId> cursor;
        private ObjectId visited;
        private boolean expiring;

        ExpirationScan(RecoveryCursor<ObjectId> cursor) { this.cursor = cursor; }

        RecoveryCursor<ObjectId> nextPage() {
            return cursor == null ? null : cursor.advance(visited);
        }

        boolean run(ClientSession session, long now, Function<Expired, Interruption> interrupt) {
            // Driver retries restart the same page. A failed candidate is skipped until the next sweep.
            visited = null;
            expiring = false;
            var candidate = select(session, now);
            if (candidate.isEmpty()) return clean(session, now, null);
            var selected = candidate.orElseThrow();
            var key = maintenanceKey(session);
            clean(session, now, key);
            expiring = true;
            var conversation = text(selected, CONVERSATION);
            var scope = text(selected, SCOPE);
            var row = AI_CONVERSATIONS.on(db).find(session, id(conversation)).first();
            if (row == null) throw unreadable(selected, CONVERSATION);
            // Resolve metadata before decoding either payload. Only a genuine tombstone
            // can defer expiry to deletion; a broken binding enters bounded recovery.
            if (!scope.equals(text(row, SCOPE))) throw unreadable(selected, SCOPE);
            if (!pendingDeletion(row)) maintenance(session, key, row).expire(row, selected, interrupt);
            return true;
        }

        private Optional<Document> select(ClientSession session, long now) {
            var attempts = AI_ATTEMPTS.on(db);
            if (cursor == null) {
                // Exclude only settled and future leases. A positive numeric range would
                // silently skip missing, negative and nonnumeric values instead of diagnosing them.
                var eligible = new Document(LEASE, new Document("$ne", 0L).append("$not", new Document("$gt", now)));
                return Optional.ofNullable(attempts.find(session, eligible).sort(new Document(LEASE, 1)).first());
            }
            var page = attempts.find(session, cursor.page()).sort(new Document(ID, 1))
                    .projection(new Document(ID, 1).append(LEASE, 1)).limit(64);
            for (var row : page) {
                visited = row.getObjectId(ID);
                if (!(row.get(LEASE) instanceof Long lease) || (lease != 0 && lease <= now)) {
                    return Optional.ofNullable(attempts.find(session, new Document(ID, visited)).first());
                }
            }
            return Optional.empty();
        }
    }

    private SourceConfigCipher maintenanceKey(ClientSession session) {
        var key = keys.current();
        var schema = SCHEMA_MIGRATIONS.on(db).find(session, id("config")).first();
        var fence = new SourceConfigWriteScope(session);
        if (!MongoAiConversationSchema.ready(schema, cluster, key.activeKeyId())
                || !keys.verifyKeyInTransaction(fence, key.activeKeyId())) throw invalid();
        ConfigurationVersion.requireWritable(session, CONFIGURATION_VERSION.on(db), client);
        if (!keys.fenceWrite(fence, key.activeKeyId())) throw invalid();
        return key;
    }

    private boolean clean(long now) {
        try (var session = client.startSession()) {
            return session.withTransaction(() -> clean(session, now, null), OPTIONS);
        }
    }

    private boolean clean(ClientSession session, long now, SourceConfigCipher fencedKey) {
        var bindings = AI_PIPELINE_BINDINGS.on(db);
        var heads = AI_CONVERSATIONS.on(db);
        Document retirement = selectRetirement(session);
        // Include malformed cleanup flags in the existing retirement index range.
        var deleted = heads.find(session, new Document(DELETED, true).append(CLEANED, new Document("$ne", true)))
                .sort(new Document(CLEANED, 1).append(ACTIVITY, 1)).first();
        // A flipped live header lacks the cleanup flag and sorts ahead of queued deletions.
        // Prefer one real pending deletion before reporting the damaged header via expiry or the next pass.
        if (deleted != null && deleted.containsKey(DATA) && !deleted.containsKey(CLEANED)) {
            var pending = heads.find(session, new Document(DELETED, true).append(CLEANED, false))
                    .sort(new Document(ACTIVITY, 1)).first();
            if (pending != null) deleted = pending;
        }
        var aged = new Document(DELETED, true).append(CLEANED, true)
                .append(ACTIVITY, new Document("$lt", now - TOMBSTONE_RETENTION_MILLIS));
        Document obsolete = heads.find(session, aged).first();
        if (retirement == null && deleted == null && obsolete == null) {
            cleanupRecovery = null;
            return false;
        }
        var key = fencedKey == null ? maintenanceKey(session) : fencedKey;
        if (cleanupRecovery != null) {
            recoverCleanup(session, key, now);
            return true;
        }
        if (obsolete != null) cleanHeader(session, key, obsolete, now);
        if (retirement != null) {
            requireRetired(session, retirement);
            // Only payload-free pending tombstones can defer cleanup to the deletion path.
            var live = heads.find(session, new Document(EPOCH, retirement.getString(EPOCH))
                    .append("$or", List.of(new Document(DELETED, new Document("$ne", true)),
                            new Document(CLEANED, new Document("$ne", false)),
                            new Document(DATA, new Document("$exists", true)),
                            new Document(VERSION, new Document("$exists", true))))).first();
            if (live == null) bindings.deleteOne(session, retirement);
            else cleanHeader(session, key, live, now);
            advanceRetirement(retirement);
        }
        if (deleted != null) cleanHeader(session, key, deleted, now);
        return true;
    }

    private Document selectRetirement(ClientSession session) {
        var query = new Document(RETIRED, true);
        if (retirementRecovery != null) query.putAll(retirementRecovery.page());
        var marker = AI_PIPELINE_BINDINGS.on(db).find(session, query).sort(new Document(ID, 1)).first();
        if (marker == null) retirementRecovery = null;
        return marker;
    }

    private void advanceRetirement(Document marker) {
        if (retirementRecovery != null)
            retirementRecovery = retirementRecovery.advance(text(marker, ID));
    }

    private void skipDamagedRetirement(ClientSession session, Document damaged) {
        if (retirementRecovery != null) {
            advanceRetirement(damaged);
            return;
        }
        // A healthy retirement can outlive all of its headers. Recover the markers
        // themselves over a fixed range, including earlier IDs after a later repair.
        var last = AI_PIPELINE_BINDINGS.on(db).find(session, new Document(RETIRED, true)
                .append(ID, new Document("$type", "string"))).sort(new Document(ID, -1))
                .projection(new Document(ID, 1)).first();
        if (last != null) retirementRecovery = new RecoveryCursor<>(null, text(last, ID));
    }

    private void requireRetired(ClientSession session, Document marker) {
        String damage = retirementDamage(marker);
        if (damage == null && !stillBound(session, marker.getString(EPOCH))) return;
        beginCleanupRecovery(session);
        skipDamagedRetirement(session, marker);
        throw unreadable(marker, damage == null ? EPOCH : damage);
    }

    // Even a well-formed marker is not proof of retirement if another binding has this epoch.
    private boolean stillBound(ClientSession session, String epoch) {
        var other = new Document(EPOCH, epoch).append(ID, new Document("$ne", RETIRED_PREFIX + epoch));
        return AI_PIPELINE_BINDINGS.on(db).find(session, other).projection(new Document(ID, 1)).first() != null;
    }

    private static String retirementDamage(Document marker) {
        if (!Integer.valueOf(1).equals(marker.get(FORMAT))) return FORMAT;
        if (!(marker.get(EPOCH) instanceof String epoch) || epoch.isBlank()) return EPOCH;
        if (!(RETIRED_PREFIX + epoch).equals(marker.get(ID))) return ID;
        if (!Boolean.TRUE.equals(marker.get(RETIRED)) ||
                !marker.keySet().equals(Set.of(ID, EPOCH, FORMAT, RETIRED))) return RETIRED;
        return null;
    }

    private void beginCleanupRecovery(ClientSession session) {
        var last = AI_CONVERSATIONS.on(db).find(session).sort(new Document(ID, -1))
                .projection(new Document(ID, 1)).first();
        if (last != null) cleanupRecovery = new RecoveryCursor<>(null, text(last, ID));
    }

    private void expireTombstone(ClientSession session, Document row, long now) {
        // Only the compact marker written after child cleanup and quota settlement may expire.
        if (!row.keySet().equals(Set.of(ID, SCOPE, FORMAT, CREATE_KEY, ACTIVITY, DELETED, CLEANED)))
            throw unreadable(row, CLEANED);
        text(row, ID);
        text(row, SCOPE);
        text(row, CREATE_KEY);
        if (!Integer.valueOf(1).equals(row.get(FORMAT))) throw unreadable(row, FORMAT);
        if (!deleted(row)) throw unreadable(row, DELETED);
        if (number(row, ACTIVITY) < now - TOMBSTONE_RETENTION_MILLIS) AI_CONVERSATIONS.on(db).deleteOne(session, row);
    }

    private void cleanHeader(ClientSession session, SourceConfigCipher key, Document row, long now) {
        try {
            if (Boolean.TRUE.equals(row.get(CLEANED))) {
                expireTombstone(session, row, now);
                return;
            }
            var snapshot = maintenance(session, key, row);
            if (pendingDeletion(row)) snapshot.purge(row);
            else markDeleted(session, id(text(row, ID)).append(DELETED, false), now);
        } catch (TapstateException error) {
            if (error.code() == IoError.DOCUMENT_UNREADABLE) {
                // Revisit earlier IDs once, then skip each corrupt header until the next sweep.
                if (cleanupRecovery == null) {
                    beginCleanupRecovery(session);
                } else {
                    // Even at the upper bound, let the next empty page release unrelated leases.
                    cleanupRecovery = new RecoveryCursor<>(text(row, ID), cleanupRecovery.through());
                }
            }
            throw error;
        }
    }

    /** Only after an unreadable header, walk bounded metadata pages in primary-key order.
     * Check retired bindings in one batch so a corrupt epoch cannot hide other retirements. */
    private void recoverCleanup(ClientSession session, SourceConfigCipher key, long now) {
        var heads = AI_CONVERSATIONS.on(db);
        var page = heads.find(session, cleanupRecovery.page())
                .sort(new Document(ID, 1)).projection(new Document(EPOCH, 1).append(DELETED, 1)
                        .append(CLEANED, 1).append(ACTIVITY, 1))
                .limit(64).into(new ArrayList<>());
        var bindings = page.stream().filter(row -> Boolean.FALSE.equals(row.get(DELETED)))
                .map(row -> RETIRED_PREFIX + row.get(EPOCH)).distinct().toList();
        var retired = AI_PIPELINE_BINDINGS.on(db).find(session, new Document(ID, new Document("$in", bindings))
                .append(RETIRED, true)).into(new ArrayList<>()).stream()
                .filter(row -> retirementDamage(row) == null).map(row -> text(row, EPOCH))
                .collect(java.util.stream.Collectors.toSet());
        for (var row : page) {
            boolean pending = Boolean.TRUE.equals(row.get(DELETED)) && Boolean.FALSE.equals(row.get(CLEANED));
            boolean obsolete = Boolean.TRUE.equals(row.get(DELETED)) && Boolean.TRUE.equals(row.get(CLEANED))
                    && row.get(ACTIVITY) instanceof Long activity && activity < now - TOMBSTONE_RETENTION_MILLIS;
            boolean retiring = Boolean.FALSE.equals(row.get(DELETED)) && retired.contains(row.get(EPOCH));
            if (retiring && stillBound(session, text(row, EPOCH))) {
                // Check only the candidate for this batch. Leave it intact and visit the next head.
                cleanupRecovery = cleanupRecovery.advance(text(row, ID));
                return;
            }
            if (pending || obsolete || retiring) {
                cleanHeader(session, key, heads.find(session, id(text(row, ID))).first(), now);
                return;
            }
        }
        cleanupRecovery = page.size() < 64 ? null : cleanupRecovery.advance(text(page.getLast(), ID));
    }

    private static TapstateException unreadable(Document row, String field) {
        return unreadable(row, field, null);
    }

    private static TapstateException unreadable(Document row, String field, Throwable cause) {
        Object value = row.get(ID);
        String name = "builder-conversation";
        if (value instanceof String id && id.length() <= 128) name = id;
        else if (value instanceof ObjectId id) name = id.toHexString();
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", name, "field", field), cause);
    }

    private static String text(Document row, String field) {
        if (!(row.get(field) instanceof String value) || value.isBlank()) throw unreadable(row, field);
        return value;
    }

    private static long number(Document row, String field) {
        if (!(row.get(field) instanceof Long value) || value < 0) throw unreadable(row, field);
        return value;
    }

    private static int activeCount(Document row) {
        if (!(row.get(ACTIVE) instanceof Integer count) || count < 0) throw unreadable(row, ACTIVE);
        return count;
    }

    // Maintenance may defer an active lease or purge children only after markDeleted removed the live payload.
    private static boolean pendingDeletion(Document row) {
        if (!deleted(row)) return false;
        if (row.containsKey(DATA) || row.containsKey(VERSION)) throw unreadable(row, DELETED);
        if (!(row.get(CLEANED) instanceof Boolean)) throw unreadable(row, CLEANED);
        if (!Boolean.FALSE.equals(row.get(CLEANED))) throw unreadable(row, DELETED);
        return true;
    }

    private static boolean deleted(Document row) {
        if (!(row.get(DELETED) instanceof Boolean value)) throw unreadable(row, DELETED);
        return value;
    }

    /** Opaque lookup and quota keys. Maintenance recovers them without access to principal names. */
    private record Owner(String workspace, String account, String scope, String epoch) {
        static Owner forActor(String cluster, Scope actor, String epoch) {
            String workspace = hash(cluster, actor.workspace());
            String account = hash(workspace, actor.account());
            return new Owner(workspace, account, hash(account, actor.pipelineId(), epoch == null ? "" : epoch), epoch);
        }

        Document routing() {
            return new Document(WORKSPACE, workspace).append(ACCOUNT, account).append(EPOCH, epoch);
        }

        void requireMatching(Document row) {
            if (!workspace.equals(text(row, WORKSPACE))) throw unreadable(row, WORKSPACE);
            if (!account.equals(text(row, ACCOUNT))) throw unreadable(row, ACCOUNT);
            if (!epoch.equals(text(row, EPOCH))) throw unreadable(row, EPOCH);
        }

        // The title and history are removed at deletion. A bounded proof stays until quota is released.
        static Owner verified(Document row, ProviderSecretCipher cipher) {
            String scope = text(row, SCOPE);
            String id = text(row, ID);
            String proof = text(row, OWNER_PROOF);
            Document routing;
            try {
                routing = Document.parse(cipher.decrypt(CIPHER_SCOPE + scope, "owner/" + id, proof));
            } catch (TapstateException | org.bson.json.JsonParseException failure) {
                throw unreadable(row, OWNER_PROOF, failure);
            }
            var verified = new Owner(text(routing, WORKSPACE), text(routing, ACCOUNT), scope, text(routing, EPOCH));
            verified.requireMatching(row);
            return verified;
        }
    }

    private Snapshot maintenance(ClientSession session, SourceConfigCipher key, Document row) {
        if (!Integer.valueOf(1).equals(row.get(FORMAT))) throw unreadable(row, FORMAT);
        // The enclosing maintenance transaction already checked writability and fenced the key.
        return new Snapshot(session, null, key, Owner.verified(row, key.providerSecrets()), null, true, () -> {});
    }

    private final class Snapshot implements Write {
        private final ClientSession session;
        private final PipelineDraftSummary draft;
        private final Owner owner;
        private final Document schema;
        private final SourceConfigCipher sourceKey;
        private final ProviderSecretCipher cipher;
        private final boolean writable;
        private final Runnable prepareWrite;
        private boolean writeStarted;

        Snapshot(ClientSession session, PipelineDraftSummary draft, SourceConfigCipher key, Owner owner,
                 Document schema, boolean write, Runnable prepareWrite) {
            this.session = session;
            this.draft = draft;
            this.owner = owner;
            this.schema = schema;
            this.sourceKey = key;
            this.cipher = key.providerSecrets();
            this.writable = write && owner.epoch() != null;
            this.prepareWrite = prepareWrite;
        }

        @Override public PipelineDraftSummary draft() { return draft; }
        @Override public String epoch() { return owner.epoch(); }

        @Override public Map<String,String> sourceProofs(Set<String> sourceIds) {
            if (sourceIds.isEmpty()) return Map.of();
            // Legacy sources have no stable creation identity. A configuration write can
            // include a delete/recreate, so expire that proof without migrating the source.
            var state = MongoSourceIdentitySchema.marker(schema, cluster, sourceKey.activeKeyId());
            if (state != null && state.phase() != MongoSourceIdentitySchema.Phase.READY)
                throw MongoSourceIdentitySchema.unavailable(sourceIds.iterator().next());
            String legacy = state == null ? "config-" + ConfigurationVersion.read(session, CONFIGURATION_VERSION.on(db)) : null;
            var result = new java.util.TreeMap<String,String>();
            var projection = new Document("kind", 1).append(MongoSourceIdentitySchema.FIELD, 1);
            var query = new Document(ID, new Document("$in", List.copyOf(sourceIds)));
            for (var row : SOURCES.on(db).find(session, query).projection(projection)) {
                if (legacy != null) {
                    if (row.containsKey(MongoSourceIdentitySchema.FIELD) || !"source".equals(row.get("kind")))
                        throw MongoSourceIdentitySchema.unreadable("header");
                    result.put(row.getString(ID), legacy);
                } else {
                    var binding = MongoSourceIdentity.read(row).binding();
                    result.put(binding.sourceId(), binding.incarnation());
                }
            }
            return result;
        }
        @Override public String seal(String purpose, String value) {
            return cipher.encrypt(CIPHER_SCOPE + owner.scope(), purpose, value);
        }
        @Override public String unseal(String purpose, String value) {
            return cipher.decrypt(CIPHER_SCOPE + owner.scope(), purpose, value);
        }

        private void expire(Document row, Document expired, Function<Expired, Interruption> interrupt) {
            Header h = head(row);
            var attempt = attempt(h.id(), text(expired, TURN), text(expired, ATTEMPT)).orElseThrow();
            var next = interrupt.apply(new Expired(h, attempt));
            if (!next.header().id().equals(h.id()) || next.header().version() != h.version() + 1
                    || !next.attempt().turn().equals(attempt.turn()) || !next.attempt().id().equals(attempt.id())
                    || next.attempt().leaseUntil() != 0 || next.releaseBytes() < 0) throw invalid();
            // The authenticated live row must cover settlement before any terminal writes.
            if (activeCount(row) < 1) throw unreadable(row, ACTIVE);
            if (number(row, BYTES) < next.releaseBytes()) throw unreadable(row, BYTES);
            try { append(h.id(), next.terminal()); }
            catch (MongoWriteException error) {
                if (error.getError().getCategory() != ErrorCategory.DUPLICATE_KEY) throw error;
                // A conflicting terminal sequence must enter the same bounded recovery as corrupt payloads.
                throw unreadable(expired, SEQ);
            }
            save(h.id(), next.attempt());
            reserve(h.id(), -1, -next.releaseBytes());
            update(next.header(), h.version());
        }

        private void purge(Document deleted) {
            String conversation = text(deleted, ID);
            int active = activeCount(deleted);
            long bytes = number(deleted, BYTES);
            String createKey = text(deleted, CREATE_KEY);
            long activity = number(deleted, ACTIVITY);
            for (var name : List.of(AI_PARTS, AI_ATTEMPTS, AI_TURNS, AI_ACTIONS)) {
                var records = table(name);
                var ids = records.find(session, child(conversation)).projection(new Document(ID, 1))
                        .limit(64).map(d -> d.get(ID)).into(new ArrayList<>());
                if (!ids.isEmpty()) {
                    records.deleteMany(session, child(conversation).append(ID, new Document("$in", ids)));
                    return;
                }
            }
            adjust(owner.account(), -active, -bytes, 4, 256L << 20);
            adjust(owner.workspace(), -active, -bytes, 32, 2L << 30);
            var marker = filter().append(ID, conversation).append(FORMAT, 1)
                    .append(CREATE_KEY, createKey).append(ACTIVITY, activity)
                    .append(DELETED, true).append(CLEANED, true);
            if (table(AI_CONVERSATIONS).replaceOne(session, filter().append(ID, conversation)
                    .append(DELETED, true).append(CLEANED, false), marker).getMatchedCount() != 1) throw invalid();
        }

        private Document filter() { return new Document(SCOPE, owner.scope()); }
        private Document child(String conversation) { return filter().append(CONVERSATION, conversation); }
        private Document attemptKey(String conversation, String turn, String attempt) {
            return child(conversation).append(TURN, turn).append(ATTEMPT, attempt);
        }
        private MongoCollection<Document> table(SystemCollections name) { return name.on(db); }
        private void requireWrite() {
            if (!writable) throw invalid();
            if (!writeStarted) {
                prepareWrite.run();
                writeStarted = true;
            }
        }
        private String readPayload(Document d, String purpose) {
            if (!Integer.valueOf(1).equals(d.get(FORMAT))) throw unreadable(d, FORMAT);
            if (!owner.scope().equals(d.get(SCOPE))) throw unreadable(d, SCOPE);
            if (!(d.get(DATA) instanceof String data)) throw unreadable(d, DATA);
            try {
                return unseal(purpose, data);
            } catch (TapstateException failure) {
                if (failure.code() != IoError.DOCUMENT_UNREADABLE) throw failure;
                throw unreadable(d, DATA, failure);
            }
        }
        private Document payload(Document d, String purpose, String data) {
            requireWrite();
            if (data.getBytes(StandardCharsets.UTF_8).length > 1024 * 1024)
                throw new TapstateException(IoError.DOCUMENT_TOO_LARGE, Map.of("id", "builder-conversation"), null);
            return d.append(FORMAT, 1).append(DATA, seal(purpose, data));
        }

        private Header head(Document d) {
            String name = text(d, ID);
            deleted(d);
            owner.requireMatching(d);
            return new Header(name, text(d, CREATE_KEY), number(d, VERSION),
                    number(d, ACTIVITY), readPayload(d, "header/" + name));
        }
        private Document headRow(Header h) {
            return payload(filter().append(CREATE_KEY, h.createKey())
                    .append(VERSION, h.version()).append(ACTIVITY, h.activity()).append(DELETED, false),
                    "header/" + h.id(), h.data());
        }
        @Override public List<Header> list(long before, String last, int limit) {
            if (owner.epoch() == null) return List.of();
            var query = filter().append(DELETED, false);
            if (last != null) query.append("$or", List.of(new Document(ACTIVITY, new Document("$lt", before)),
                    new Document(ACTIVITY, before).append(ID, new Document("$lt", last))));
            return table(AI_CONVERSATIONS).find(session, query).sort(new Document(ACTIVITY, -1).append(ID, -1))
                    .limit(limit).map(this::head).into(new ArrayList<>());
        }
        private Optional<Document> one(SystemCollections collection, Document query) {
            return owner.epoch() == null ? Optional.empty() : Optional.ofNullable(table(collection).find(session, query).first());
        }
        @Override public Optional<Header> header(String id) {
            return one(AI_CONVERSATIONS, filter().append(ID, id).append(DELETED, false)).map(this::head);
        }
        private Header includingTombstone(Document d) {
            if (!deleted(d)) return head(d);
            number(d, ACTIVITY);
            return new Header(text(d, ID), text(d, CREATE_KEY), 0, 0, null);
        }
        @Override public Optional<Header> deletionTarget(String id) {
            return one(AI_CONVERSATIONS, filter().append(ID, id)).map(this::includingTombstone);
        }
        @Override public Optional<Header> created(String key) {
            return one(AI_CONVERSATIONS, filter().append(CREATE_KEY, key)).map(this::includingTombstone);
        }
        @Override public void create(Header h) {
            var row = headRow(h).append(ID, h.id());
            var routing = owner.routing();
            row.putAll(routing);
            row.append(OWNER_PROOF, seal("owner/" + h.id(), routing.toJson()));
            table(AI_CONVERSATIONS).insertOne(session, row);
            reserve(h.id(), 0, 4096);
        }
        @Override public void update(Header h, long previous) {
            var match = filter().append(ID, h.id()).append(VERSION, previous).append(DELETED, false);
            if (table(AI_CONVERSATIONS).updateOne(session, match, new Document("$set", headRow(h))).getMatchedCount() != 1) throw invalid();
        }
        @Override public void delete(Header h) {
            requireWrite();
            var match = filter().append(ID, h.id()).append(VERSION, h.version()).append(DELETED, false);
            markDeleted(session, match, System.currentTimeMillis());
        }

        private Turn readTurn(Document d) {
            return new Turn(text(d, ID), number(d, SEQ), text(d, CLIENT_KEY),
                    readPayload(d, "turn/" + text(d, ID)));
        }
        private Document turnRow(String conversation, Turn turn) {
            return payload(child(conversation).append(ID, turn.id()).append(CLIENT_KEY, turn.clientKey())
                    .append(SEQ, turn.seq()), "turn/" + turn.id(), turn.data());
        }
        @Override public Optional<Turn> submitted(String conversation, String key) {
            return one(AI_TURNS, child(conversation).append(CLIENT_KEY, key)).map(this::readTurn);
        }
        @Override public Optional<Turn> turn(String conversation, String id) {
            return one(AI_TURNS, child(conversation).append(ID, id)).map(this::readTurn);
        }
        @Override public List<Turn> turns(String conversation, long before, int limit) {
            return table(AI_TURNS).find(session, child(conversation).append(SEQ, new Document("$lt", before)))
                    .sort(new Document(SEQ, -1)).limit(limit).map(this::readTurn).into(new ArrayList<>());
        }
        @Override public void append(String conversation, Turn turn) {
            table(AI_TURNS).insertOne(session, turnRow(conversation, turn));
        }
        @Override public void select(String conversation, Turn turn) {
            if (table(AI_TURNS).replaceOne(session, child(conversation).append(ID, turn.id()),
                    turnRow(conversation, turn)).getMatchedCount() != 1) throw invalid();
        }
        private String attemptPurpose(String turn, String attempt) {
            return "attempt/" + turn + "/" + attempt;
        }
        @Override public List<Turn> byIds(String conversation, List<String> ids) {
            if (ids.isEmpty()) return List.of();
            var query = child(conversation).append(ID, new Document("$in", ids));
            return table(AI_TURNS).find(session, query).limit(ids.size()).map(this::readTurn).into(new ArrayList<>());
        }

        private Document refs(List<Ref> batch) {
            return new Document("$or", batch.stream().map(ref ->
                    attemptKey(ref.conversation(), ref.turn(), ref.attempt())).toList());
        }

        private Ref ref(Document row) {
            return new Ref(row.getString(CONVERSATION), row.getString(TURN), row.getString(ATTEMPT));
        }

        @Override public Map<Ref, Attempt> attempts(List<Ref> refs) {
            if (refs.isEmpty()) return Map.of();
            var result = new java.util.HashMap<Ref, Attempt>();
            table(AI_ATTEMPTS).find(session, refs(refs)).limit(refs.size()).forEach(d -> {
                var ref = ref(d);
                result.put(ref, new Attempt(ref.turn(), ref.attempt(), number(d, LEASE),
                        readPayload(d, attemptPurpose(ref.turn(), ref.attempt()))));
            });
            return result;
        }

        @Override public Map<Ref, List<Part>> initialParts(List<Ref> refs, int through) {
            if (refs.isEmpty()) return Map.of();
            var result = new java.util.HashMap<Ref, List<Part>>();
            var filter = refs(refs).append(SEQ, new Document("$lte", through));
            table(AI_PARTS).find(session, filter).limit(through * refs.size()).forEach(d -> {
                var ref = ref(d);
                result.computeIfAbsent(ref, ignored -> new ArrayList<>()).add(readPart(d, ref.turn(), ref.attempt()));
            });
            result.values().forEach(parts -> parts.sort(java.util.Comparator.comparingLong(Part::seq)));
            return result;
        }

        @Override public Optional<Attempt> attempt(String conversation, String turn, String attempt) {
            return one(AI_ATTEMPTS, attemptKey(conversation, turn, attempt)).map(d ->
                    new Attempt(turn, attempt, number(d, LEASE), readPayload(d, attemptPurpose(turn, attempt))));
        }
        @Override public void save(String conversation, Attempt attempt) {
            var key = attemptKey(conversation, attempt.turn(), attempt.id());
            var row = new Document(key).append(LEASE, attempt.leaseUntil());
            table(AI_ATTEMPTS).replaceOne(session, key, payload(row, attemptPurpose(attempt.turn(), attempt.id()),
                    attempt.data()), UPSERT);
        }
        @Override public void append(String conversation, Part part) {
            var row = attemptKey(conversation, part.turn(), part.attempt()).append(SEQ, part.seq());
            table(AI_PARTS).insertOne(session, payload(row, attemptPurpose(part.turn(), part.attempt())
                    + "/" + part.seq(), part.data()));
        }
        @Override public List<Part> parts(String conversation, String turn, String attempt, long after, long through, int limit) {
            var query = attemptKey(conversation, turn, attempt).append(SEQ, new Document("$gt", after).append("$lte", through));
            return table(AI_PARTS).find(session, query).sort(new Document(SEQ, 1)).limit(limit)
                    .map(d -> readPart(d, turn, attempt)).into(new ArrayList<>());
        }

        private Part readPart(Document row, String turn, String attempt) {
            long seq = number(row, SEQ);
            return new Part(turn, attempt, seq, readPayload(row, attemptPurpose(turn, attempt) + "/" + seq));
        }
        @Override public Optional<String> receipt(String conversation, String key) {
            return one(AI_ACTIONS, child(conversation).append("actionKey", key))
                    .map(d -> readPayload(d, "action/" + conversation + "/" + key));
        }
        @Override public void recordReceipt(String conversation, String key, String receipt) {
            reserve(conversation, 0, AiConversationStore.receiptBytes(key, receipt));
            table(AI_ACTIONS).insertOne(session, payload(child(conversation).append("actionKey", key),
                    "action/" + conversation + "/" + key, receipt));
        }
        @Override public void reserve(String conversation, int attempts, long bytes) {
            requireWrite();
            var delta = new Document(ACTIVE, attempts).append(BYTES, bytes);
            if (table(AI_CONVERSATIONS).updateOne(session, filter().append(ID, conversation).append(DELETED, false),
                    new Document("$inc", delta)).getMatchedCount() != 1) throw invalid();
            adjust(owner.account(), attempts, bytes, 4, 256L << 20);
            adjust(owner.workspace(), attempts, bytes, 32, 2L << 30);
        }
        private void adjust(String owner, int delta, long bytes, int maxActive, long maxBytes) {
            var table = table(AI_USAGE_LIMITS);
            var current = table.find(session, id(owner)).first();
            if (current != null && !Integer.valueOf(1).equals(current.get(FORMAT))) throw invalid();
            int active = (current == null ? 0 : activeCount(current)) + delta;
            long used = (current == null ? 0L : number(current, BYTES)) + bytes;
            if (active < 0 || used < 0) throw invalid();
            if (active > maxActive)
                throw new TapstateException(IoError.CONVERSATION_REPLY_LIMIT, Map.of(), null);
            if (used > maxBytes)
                throw new TapstateException(IoError.CONVERSATION_HISTORY_LIMIT, Map.of(), null);
            table.replaceOne(session, id(owner), id(owner).append(FORMAT, 1)
                    .append(ACTIVE, active).append(BYTES, used), UPSERT);
        }
        @Override public PipelineDraftMutation replaceDraft(PipelineDraft replacement) {
            requireWrite();
            if (!replacement.pipelineId().equals(draft.pipelineId())) throw invalid();
            return drafts.reviewed(session, replacement, sourceKey);
        }
    }
}
