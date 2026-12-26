package io.tapstate.adapters.mongostore;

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
import java.util.UUID;
import java.util.function.Function;

import static io.tapstate.adapters.mongostore.SystemCollections.*;

/** A CONFIG snapshot never escapes the callback. Only access keys and bounded indexes are plaintext. */
final class MongoAiConversationStore implements AiConversationStore {
    private static final TransactionOptions OPTIONS = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private static final ReplaceOptions UPSERT = new ReplaceOptions().upsert(true);
    private static final String ID = "_id";
    private static final String FORMAT = "formatVersion";
    private static final String DELETED = "deleted";
    private static final String ACTIVITY = "activity";
    private static final String CLIENT_KEY = "clientKey";
    private static final String CREATE_KEY = "createKey";
    private static final String DATA = "data";
    private static final String SCOPE = "scope";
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
    private RecoveryCursor recovery;

    /** Failure recovery visits a fixed, finite ID range in bounded metadata pages. */
    private record RecoveryCursor(ObjectId after, ObjectId through) {}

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
        if (!keys.fenceWrite(new SourceConfigWriteScope(session), keys.current().activeKeyId())) throw invalid();
        var table = AI_PIPELINE_BINDINGS.on(db);
        var row = table.findOneAndDelete(session, id(hash(cluster, pipeline)));
        if (row != null) {
            String epoch = row.getString(EPOCH);
            table.insertOne(session, id("retired/" + epoch).append(FORMAT, 1).append(EPOCH, epoch)
                    .append("retired", true));
        }
    }

    @Override public <T> T read(Scope scope, Function<Read, T> action) {
        return inSession(scope, false, false, () -> {}, action::apply);
    }
    @Override public <T> T create(Scope scope, Runnable requireActive, Function<Write, T> action) {
        return inSession(scope, true, true, requireActive, action);
    }
    @Override public <T> T write(Scope scope, Runnable requireActive, Function<Write, T> action) {
        return inSession(scope, true, false, requireActive, action);
    }

    private <T> T inSession(Scope scope, boolean write, boolean create, Runnable requireActive, Function<Write, T> action) {
        return StoreIo.call(() -> {
            try (var session = client.startSession()) {
                return session.withTransaction(() -> {
                    requireActive.run();
                    var key = keys.current();
                    var schema = SCHEMA_MIGRATIONS.on(db).find(session, id("config")).first();
                    if (!MongoAiConversationSchema.ready(schema, cluster, key.activeKeyId())) throw invalid();
                    var fence = new SourceConfigWriteScope(session);
                    if (!keys.verifyKeyInTransaction(fence, key.activeKeyId())) throw invalid();
                    var snapshot = openSnapshot(session, scope, key, write, create);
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
                                  boolean write, boolean create) {
        var draft = drafts.conversationDraft(session, actor.pipelineId());
        var binding = id(hash(cluster, actor.pipelineId()));
        var bindings = AI_PIPELINE_BINDINGS.on(db);
        var row = bindings.find(session, binding).first();
        if (row != null && (!Integer.valueOf(1).equals(row.get(FORMAT))
                || !(row.get(EPOCH) instanceof String epoch) || epoch.isBlank())) throw invalid();

        boolean wizard = draft != null && draft.mode() == PipelineDraft.Mode.WIZARD;
        boolean bind = write && create && wizard && row == null;
        String bindingEpoch = row == null ? null : row.getString(EPOCH);
        if (bind) bindingEpoch = UUID.randomUUID().toString();
        var owner = Owner.forActor(cluster, actor, bindingEpoch);
        var snapshot = new Snapshot(session, draft, key, owner, write && wizard,
                () -> ConfigurationVersion.requireWritable(session, CONFIGURATION_VERSION.on(db), client));
        if (bind) {
            snapshot.requireWrite();
            bindings.insertOne(session, binding.append(FORMAT, 1).append(EPOCH, bindingEpoch));
        }
        return snapshot;
    }

    private void markDeleted(ClientSession session, Document match, long now) {
        var update = new Document("$set", new Document(DELETED, true).append("cleaned", false).append(ACTIVITY, now))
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
                if (scan.expiring) {
                    // Expiry rolled back the transaction. Preserve the original diagnostic and
                    // let unrelated deletion and retirement proceed in a separate transaction.
                    try { clean(now); }
                    catch (TapstateException cleanupError) { error.addSuppressed(cleanupError); }
                    recovery = recovery == null ? startRecovery() : scan.nextPage();
                }
                throw error;
            }
        });
    }

    private RecoveryCursor startRecovery() {
        var last = AI_ATTEMPTS.on(db).find().sort(new Document(ID, -1)).projection(new Document(ID, 1)).first();
        return last == null ? null : new RecoveryCursor(null, last.getObjectId(ID));
    }

    /** A corrupt earliest lease must not starve later accounts. The normal path uses the
     * lease index. Recovery walks a fixed ID range, fetching payloads only for expired rows. */
    private final class ExpirationScan {
        private final RecoveryCursor cursor;
        private ObjectId visited;
        private boolean expiring;

        ExpirationScan(RecoveryCursor cursor) { this.cursor = cursor; }

        RecoveryCursor nextPage() {
            return cursor == null || visited == null || visited.equals(cursor.through())
                    ? null : new RecoveryCursor(visited, cursor.through());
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
            if (!deleted(row)) maintenance(session, key, row).expire(row, selected, interrupt);
            return true;
        }

        private Optional<Document> select(ClientSession session, long now) {
            var attempts = AI_ATTEMPTS.on(db);
            if (cursor == null) {
                var expired = new Document(LEASE, new Document("$gt", 0L).append("$lte", now));
                return Optional.ofNullable(attempts.find(session, expired).sort(new Document(LEASE, 1)).first());
            }
            var range = new Document("$lte", cursor.through());
            if (cursor.after() != null) range.append("$gt", cursor.after());
            var page = attempts.find(session, new Document(ID, range)).sort(new Document(ID, 1))
                    .projection(new Document(ID, 1).append(LEASE, 1)).limit(64);
            for (var row : page) {
                visited = row.getObjectId(ID);
                if (row.get(LEASE) instanceof Long lease && lease > 0 && lease <= now) {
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
        Document retirement = bindings.find(session, new Document("retired", true)).first();
        var deleted = heads.find(session, new Document(DELETED, true).append("cleaned", false))
                .sort(new Document(ACTIVITY, 1)).first();
        var aged = new Document(DELETED, true).append("cleaned", true)
                .append(ACTIVITY, new Document("$lt", now - 90_000_000L));
        Document obsolete = heads.find(session, aged).first();
        if (retirement == null && deleted == null && obsolete == null) return false;
        var key = fencedKey == null ? maintenanceKey(session) : fencedKey;
        if (retirement != null) {
            var live = heads.find(session, new Document(EPOCH, retirement.getString(EPOCH))
                    .append(DELETED, false)).first();
            if (live == null) bindings.deleteOne(session, retirement);
            else markDeleted(session, id(live.getString(ID)).append(DELETED, false), now);
        }
        if (obsolete != null) heads.deleteOne(session, id(obsolete.getString(ID)).append("cleaned", true));
        if (deleted != null) maintenance(session, key, deleted).purge(deleted);
        return true;
    }

    private static TapstateException unreadable(Document row, String field) {
        Object value = row.get(ID);
        String name = value instanceof String id && id.length() <= 128 ? id
                : value instanceof ObjectId id ? id.toHexString() : "builder-conversation";
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", name, "field", field), null);
    }

    private static String text(Document row, String field) {
        if (!(row.get(field) instanceof String value) || value.isBlank()) throw unreadable(row, field);
        return value;
    }

    private static long number(Document row, String field) {
        if (!(row.get(field) instanceof Long value) || value < 0) throw unreadable(row, field);
        return value;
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

        static Owner persisted(Document row) {
            return new Owner(text(row, "workspace"), text(row, "account"), text(row, SCOPE), text(row, EPOCH));
        }
    }

    private Snapshot maintenance(ClientSession session, SourceConfigCipher key, Document row) {
        // The enclosing maintenance transaction already checked writability and fenced the key.
        return new Snapshot(session, null, key, Owner.persisted(row), true, () -> {});
    }

    private final class Snapshot implements Write {
        private final ClientSession session;
        private final PipelineDraftSummary draft;
        private final Owner owner;
        private final SourceConfigCipher sourceKey;
        private final ProviderSecretCipher cipher;
        private final boolean writable;
        private final Runnable prepareWrite;
        private boolean writeStarted;

        Snapshot(ClientSession session, PipelineDraftSummary draft, SourceConfigCipher key, Owner owner,
                 boolean write, Runnable prepareWrite) {
            this.session = session;
            this.draft = draft;
            this.owner = owner;
            this.sourceKey = key;
            this.cipher = key.providerSecrets();
            this.writable = write && owner.epoch() != null;
            this.prepareWrite = prepareWrite;
        }

        @Override public PipelineDraftSummary draft() { return draft; }
        @Override public String epoch() { return owner.epoch(); }
        @Override public String seal(String purpose, String value) {
            return cipher.encrypt("builder/" + owner.scope(), purpose, value);
        }
        @Override public String unseal(String purpose, String value) {
            return cipher.decrypt("builder/" + owner.scope(), purpose, value);
        }

        private void expire(Document row, Document expired, Function<Expired, Interruption> interrupt) {
            Header h = head(row);
            var attempt = attempt(h.id(), text(expired, TURN), text(expired, ATTEMPT)).orElseThrow();
            var next = interrupt.apply(new Expired(h, attempt));
            if (!next.header().id().equals(h.id()) || next.header().version() != h.version() + 1
                    || !next.attempt().turn().equals(attempt.turn()) || !next.attempt().id().equals(attempt.id())
                    || next.attempt().leaseUntil() != 0 || next.releaseBytes() < 0) throw invalid();
            append(h.id(), next.terminal());
            save(h.id(), next.attempt());
            reserve(h.id(), -1, -next.releaseBytes());
            update(next.header(), h.version());
        }

        private void purge(Document deleted) {
            String conversation = deleted.getString(ID);
            for (var name : List.of(AI_PARTS, AI_ATTEMPTS, AI_TURNS, AI_ACTIONS)) {
                var records = table(name);
                var ids = records.find(session, child(conversation)).projection(new Document(ID, 1))
                        .limit(64).map(d -> d.get(ID)).into(new ArrayList<>());
                if (!ids.isEmpty()) {
                    records.deleteMany(session, child(conversation).append(ID, new Document("$in", ids)));
                    return;
                }
            }
            int active = deleted.getInteger("active");
            long bytes = deleted.getLong("bytes");
            adjust(owner.account(), -active, -bytes, 4, 256L << 20);
            adjust(owner.workspace(), -active, -bytes, 32, 2L << 30);
            var marker = filter().append(ID, conversation).append(FORMAT, 1)
                    .append(CREATE_KEY, deleted.getString(CREATE_KEY)).append(ACTIVITY, deleted.getLong(ACTIVITY))
                    .append(DELETED, true).append("cleaned", true);
            if (table(AI_CONVERSATIONS).replaceOne(session, filter().append(ID, conversation)
                    .append(DELETED, true).append("cleaned", false), marker).getMatchedCount() != 1) throw invalid();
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
            if (!Integer.valueOf(1).equals(d.get(FORMAT)) || !owner.scope().equals(d.get(SCOPE))) throw invalid();
            if (!(d.get(DATA) instanceof String data)) throw unreadable(d, DATA);
            return unseal(purpose, data);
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
            return new Header(name, text(d, CREATE_KEY), number(d, VERSION),
                    number(d, ACTIVITY), readPayload(d, "header/" + name));
        }
        private Document headRow(Header h) {
            return payload(filter().append(EPOCH, owner.epoch()).append("account", owner.account()).append("workspace", owner.workspace())
                    .append(CREATE_KEY, h.createKey())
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
            table(AI_CONVERSATIONS).insertOne(session, headRow(h).append(ID, h.id()));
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
            return new Turn(d.getString(ID), d.getLong(SEQ), d.getString(CLIENT_KEY),
                    readPayload(d, "turn/" + d.getString(ID)));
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
                result.put(ref, new Attempt(ref.turn(), ref.attempt(), d.getLong(LEASE),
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
                long seq = d.getLong(SEQ);
                String purpose = attemptPurpose(ref.turn(), ref.attempt()) + "/" + seq;
                result.computeIfAbsent(ref, ignored -> new ArrayList<>()).add(
                        new Part(ref.turn(), ref.attempt(), seq, readPayload(d, purpose)));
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
            return table(AI_PARTS).find(session, query).sort(new Document(SEQ, 1)).limit(limit).map(d ->
                    new Part(turn, attempt, d.getLong(SEQ), readPayload(d, attemptPurpose(turn, attempt)
                            + "/" + d.getLong(SEQ)))).into(new ArrayList<>());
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
            var delta = new Document("active", attempts).append("bytes", bytes);
            if (table(AI_CONVERSATIONS).updateOne(session, filter().append(ID, conversation).append(DELETED, false),
                    new Document("$inc", delta)).getMatchedCount() != 1) throw invalid();
            adjust(owner.account(), attempts, bytes, 4, 256L << 20);
            adjust(owner.workspace(), attempts, bytes, 32, 2L << 30);
        }
        private void adjust(String owner, int delta, long bytes, int maxActive, long maxBytes) {
            var table = table(AI_USAGE_LIMITS);
            var current = table.find(session, id(owner)).first();
            if (current != null && !Integer.valueOf(1).equals(current.get(FORMAT))) throw invalid();
            int active = (current == null ? 0 : current.getInteger("active")) + delta;
            long used = (current == null ? 0L : current.getLong("bytes")) + bytes;
            if (active < 0 || used < 0) throw invalid();
            if (active > maxActive)
                throw new TapstateException(IoError.CONVERSATION_REPLY_LIMIT, Map.of(), null);
            if (used > maxBytes)
                throw new TapstateException(IoError.CONVERSATION_HISTORY_LIMIT, Map.of(), null);
            table.replaceOne(session, id(owner), id(owner).append(FORMAT, 1)
                    .append("active", active).append("bytes", used), UPSERT);
        }
        @Override public PipelineDraftMutation replaceDraft(PipelineDraft replacement) {
            requireWrite();
            if (!replacement.pipelineId().equals(draft.pipelineId())) throw invalid();
            return drafts.reviewed(session, replacement, sourceKey);
        }
    }
}
