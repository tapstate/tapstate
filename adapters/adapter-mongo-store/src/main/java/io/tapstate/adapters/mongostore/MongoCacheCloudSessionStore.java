package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CloudSessionIdentity;
import io.tapstate.spi.store.CloudSessionRecord;
import io.tapstate.spi.store.CloudSessionStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.StorageBinding;
import org.bson.Document;

import java.time.Instant;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/** Managed sessions and revocation-first markers stay separate but compete in the same cache transaction. */
final class MongoCacheCloudSessionStore implements CloudSessionStore {
    private static final FindOneAndUpdateOptions AFTER = new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER);
    private static final Set<String> LOGIN = Set.of("_id", "formatVersion", "origin", "issuer", "organizationId", "clusterId", "jwtId",
            "secretHash", "userId", "scope", "revoked", "createdAt", "lastUsedAt", "idleExpiresAt");
    private static final Set<String> DENIAL = Set.of("_id", "formatVersion", "issuer", "organizationId", "clusterId", "jwtId", "revokedAt");
    private final MongoCacheIdentity facts;
    private final MongoCollection<Document> sessions;
    private final MongoCollection<Document> revocations;
    private final MongoReadBudget budget;

    MongoCacheCloudSessionStore(MongoCacheIdentity facts, MongoDatabase database, MongoReadBudget budget) {
        this.budget = budget;
        this.facts = Objects.requireNonNull(facts, "facts");
        if (facts.scope().mode() != StorageBinding.Mode.CLOUD) throw new IllegalArgumentException("Cloud sessions require a managed cache scope");
        this.sessions = SystemCollections.CLOUD_SESSIONS.on(database);
        this.revocations = SystemCollections.CLOUD_REVOCATIONS.on(database);
    }

    @Override public boolean create(CloudSessionRecord record) {
        Objects.requireNonNull(record, "record");
        Document captured = MongoCloudSessionStore.toDocument(record).append("formatVersion", 1);
        captured.put("_id", key(record.identity(), record.jwtId()));
        return transaction(session -> {
            facts.fence(session);
            if (!local(record.identity()) || denied(session, record.identity(), record.jwtId())) return false;
            if (sessions.find(session, new Document("_id", key(record.identity(), record.jwtId()))).first() != null) return false;
            sessions.insertOne(session, captured);
            return true;
        });
    }

    @Override public Optional<CloudSessionRecord> find(CloudSessionIdentity identity, String jwtId) {
        String key = key(identity, jwtId);
        return transaction(session -> {
            facts.requireReady(session);
            if (!local(identity)) return Optional.empty();
            return Optional.ofNullable(sessions.find(session, new Document("_id", key)).first()).map(row -> decode(identity, jwtId, row));
        });
    }

    @Override public Optional<CloudSessionRecord> authenticate(CloudSessionIdentity identity, String jwtId, String hash, Instant now, Instant idleExpiresAt) {
        requireMutation(hash, now); Objects.requireNonNull(idleExpiresAt, "idleExpiresAt"); key(identity, jwtId);
        if (budget != null) return authenticateRequest(identity, jwtId, hash, now, idleExpiresAt, null);
        return transaction(session -> {
            facts.fence(session);
            if (!local(identity) || denied(session, identity, jwtId)) return Optional.empty();
            Document filter = context(identity, jwtId).append("secretHash", hash).append("revoked", false)
                    .append("idleExpiresAt", new Document("$gt", now.toEpochMilli()));
            Document update = new Document("$max", new Document("lastUsedAt", now.toEpochMilli()).append("idleExpiresAt", idleExpiresAt.toEpochMilli()));
            return Optional.ofNullable(sessions.findOneAndUpdate(session, filter, update, AFTER)).map(row -> decode(identity, jwtId, row));
        });
    }

    @Override public Optional<CloudSessionRecord> authenticate(CloudSessionIdentity identity, String jwtId, String hash,
            Instant now, Instant idleExpiresAt, Instant createdAfter) {
        requireMutation(hash, now); Objects.requireNonNull(idleExpiresAt, "idleExpiresAt");
        Objects.requireNonNull(createdAfter, "createdAfter"); key(identity, jwtId);
        if (!createdAfter.isBefore(now)) return Optional.empty();
        if (budget != null) return authenticateRequest(identity, jwtId, hash, now, idleExpiresAt, createdAfter);
        long nowMillis = now.toEpochMilli();
        long createdAfterMillis = createdAfter.toEpochMilli();
        long absoluteTtlMillis = Math.subtractExact(nowMillis, createdAfterMillis);
        return transaction(session -> {
            facts.fence(session);
            if (!local(identity) || denied(session, identity, jwtId)) return Optional.empty();
            Document filter = context(identity, jwtId).append("secretHash", hash).append("revoked", false)
                    .append("idleExpiresAt", new Document("$gt", nowMillis))
                    .append("createdAt", new Document("$gt", createdAfterMillis));
            List<Document> update = absoluteBoundedUpdate(nowMillis, idleExpiresAt, absoluteTtlMillis);
            return Optional.ofNullable(sessions.findOneAndUpdate(session, filter, update, AFTER)).map(row -> decode(identity, jwtId, row));
        });
    }

    private static final String MATCH_STAGE = "$match";
    private static final String LIMIT_STAGE = "$limit";
    private static final String LOOKUP_STAGE = "$lookup";
    private static final String PIPELINE_FIELD = "pipeline";

    /** Read-only identity check plus per-session touch; concurrent requests never contend on cache_identity. */
    private Optional<CloudSessionRecord> authenticateRequest(CloudSessionIdentity identity, String jwtId,
            String hash, Instant now, Instant expires, Instant createdAfter) {
        return transaction(session -> {
            if (!local(identity)) {
                facts.requireReady(session);
                return Optional.empty();
            }
            String id = key(identity, jwtId);
            var joined = sessions.aggregate(session, List.of(
                    new Document(MATCH_STAGE, new Document("_id", id)),
                    new Document("$project", new Document("_id", 0).append("record", "$$ROOT")),
                    lookupOne(revocations.getNamespace().getCollectionName(), id, "requestRevocation", 1),
                    lookupOne(SystemCollections.CACHE_SCHEMA_MIGRATIONS.collectionName(), "auth", "requestSchema", 2),
                    lookupOne(SystemCollections.CACHE_IDENTITY.collectionName(), "cluster", "requestIdentity", 2))).first();
            if (joined == null) {
                facts.requireReady(session);
                return Optional.empty();
            }
            var identities = joined.getList("requestIdentity", Document.class);
            var schema = joined.getList("requestSchema", Document.class);
            facts.requireRequestReady(
                    identities.size() == 1 ? identities.getFirst() : null,
                    schema.size() == 1 ? schema.getFirst() : null);
            var denial = joined.getList("requestRevocation", Document.class);
            if (!denial.isEmpty() && denied(denial.getFirst(), identity, jwtId)) return Optional.empty();
            CloudSessionRecord existing = decode(identity, jwtId, joined.get("record", Document.class));
            long nowMillis = now.toEpochMilli();
            Document filter = context(identity, jwtId).append("secretHash", hash).append("revoked", false)
                    .append("idleExpiresAt", new Document("$gt", nowMillis));
            Document updated;
            if (createdAfter != null) {
                if (!existing.createdAt().isAfter(createdAfter)) return Optional.empty();
                long createdAfterMillis = createdAfter.toEpochMilli();
                filter.append("createdAt", new Document("$gt", createdAfterMillis));
                long absoluteTtlMillis = Math.subtractExact(nowMillis, createdAfterMillis);
                // Clamp idleExpiresAt to createdAt + absoluteTtl even when the stored value was higher.
                updated = sessions.findOneAndUpdate(session, filter,
                        absoluteBoundedUpdate(nowMillis, expires, absoluteTtlMillis), AFTER);
            } else {
                Document update = new Document("$max", new Document("lastUsedAt", nowMillis)
                        .append("idleExpiresAt", expires.toEpochMilli()));
                updated = sessions.findOneAndUpdate(session, filter, update, AFTER);
            }
            return Optional.ofNullable(updated).map(row -> decode(identity, jwtId, row));
        });
    }

    private static List<Document> absoluteBoundedUpdate(long nowMillis, Instant idleExpiresAt, long absoluteTtlMillis) {
        return List.of(new Document("$set", new Document()
                .append("lastUsedAt", new Document("$max", List.of("$lastUsedAt", nowMillis)))
                .append("idleExpiresAt", new Document("$min", List.of(
                        new Document("$max", List.of("$idleExpiresAt", idleExpiresAt.toEpochMilli())),
                        new Document("$add", List.of("$createdAt", absoluteTtlMillis)))))));
    }

    private static Document lookupOne(String collection, String id, String alias, int limit) {
        return new Document(LOOKUP_STAGE, new Document("from", collection)
                .append(PIPELINE_FIELD, List.of(new Document(MATCH_STAGE, new Document("_id", id)), new Document(LIMIT_STAGE, limit)))
                .append("as", alias));
    }

    @Override public boolean logout(CloudSessionIdentity identity, String jwtId, String hash, Instant now) {
        requireMutation(hash, now); key(identity, jwtId);
        return transaction(session -> {
            facts.fence(session);
            if (!local(identity)) return false;
            Document matched = sessions.findOneAndUpdate(session, context(identity, jwtId).append("secretHash", hash),
                    new Document("$set", new Document("revoked", true)), AFTER);
            if (matched == null) return false;
            decode(identity, jwtId, matched);
            deny(session, identity, jwtId, now);
            return true;
        });
    }

    @Override public void invalidate(CloudSessionIdentity identity, String jwtId, Instant now) {
        Objects.requireNonNull(now, "now"); key(identity, jwtId);
        transaction(session -> {
            facts.fence(session);
            if (!local(identity)) throw MongoCacheIdentity.fenced();
            deny(session, identity, jwtId, now);
            sessions.updateOne(session, context(identity, jwtId), new Document("$set", new Document("revoked", true)));
            return null;
        });
    }

    private boolean denied(ClientSession session, CloudSessionIdentity identity, String jwtId) {
        Document row = revocations.find(session, new Document("_id", key(identity, jwtId))).first();
        return denied(row, identity, jwtId);
    }
    private boolean denied(Document row, CloudSessionIdentity identity, String jwtId) {
        if (row == null) return false;
        if (!row.keySet().equals(DENIAL) || !Integer.valueOf(1).equals(row.get("formatVersion"))
                || !identity.issuer().equals(row.get("issuer")) || !identity.organizationId().equals(row.get("organizationId"))
                || !identity.clusterId().equals(row.get("clusterId")) || !jwtId.equals(row.get("jwtId")) || !(row.get("revokedAt") instanceof Long)) throw unreadable();
        return true;
    }
    private void deny(ClientSession session, CloudSessionIdentity identity, String jwtId, Instant now) {
        if (denied(session, identity, jwtId)) return;
        revocations.insertOne(session, new Document("_id", key(identity, jwtId)).append("formatVersion", 1)
                .append("issuer", identity.issuer()).append("organizationId", identity.organizationId()).append("clusterId", identity.clusterId())
                .append("jwtId", jwtId).append("revokedAt", now.toEpochMilli()));
    }
    private CloudSessionRecord decode(CloudSessionIdentity identity, String jwtId, Document row) {
        Set<String> fields = new HashSet<>(LOGIN); if (row.containsKey("clusterContext")) fields.add("clusterContext");
        if (!row.keySet().equals(fields) || !Integer.valueOf(1).equals(row.get("formatVersion")) || !key(identity, jwtId).equals(row.get("_id"))) throw unreadable();
        Document payload = new Document(row); payload.remove("formatVersion"); payload.put("_id", MongoCloudSessionStore.sessionKey(identity, jwtId));
        return MongoCloudSessionStore.toRecord(payload).orElseThrow(MongoCacheCloudSessionStore::unreadable);
    }
    private Document context(CloudSessionIdentity identity, String jwtId) {
        return new Document("_id", key(identity, jwtId)).append("origin", "cloud").append("issuer", identity.issuer())
                .append("organizationId", identity.organizationId()).append("clusterId", identity.clusterId()).append("jwtId", jwtId);
    }
    private String key(CloudSessionIdentity identity, String jwtId) {
        String logical = Base64.getUrlEncoder().withoutPadding().encodeToString(MongoCloudSessionStore.sessionKey(identity, jwtId).getData());
        return JsonWriter.write(List.of("cache-auth", facts.scope().cacheIncarnation(), facts.scope().authGeneration(), logical));
    }
    private boolean local(CloudSessionIdentity identity) { return facts.scope().clusterId().equals(identity.clusterId()); }
    private static void requireMutation(String hash, Instant now) {
        if (hash == null || hash.isBlank()) throw new IllegalArgumentException("session secret hash must not be blank");
        Objects.requireNonNull(now, "now");
    }
    private <T> T transaction(Function<ClientSession, T> operation) {
        return budget == null ? facts.transaction(operation) : facts.transaction(budget, operation);
    }
    private static TapstateException unreadable() { return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "cloud-session", "field", "session"), null); }
}
