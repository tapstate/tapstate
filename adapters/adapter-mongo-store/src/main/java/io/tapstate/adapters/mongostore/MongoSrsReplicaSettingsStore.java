package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsReplicaSettingsStore;
import org.bson.Document;

import java.util.Map;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/** Replica enablement and row-key writes compete with pipeline dependency publication in CONFIG. */
final class MongoSrsReplicaSettingsStore implements SrsReplicaSettingsStore {
    static final String SCHEMA_FIELD = "srsReplicaSettings";
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder()
            .readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private static final TransactionOptions PREPARATION = TransactionOptions.builder()
            .readConcern(ReadConcern.LOCAL).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private final MongoClient client;
    private final MongoDatabase database;
    private final Runnable requireActive;
    private final MongoConfigurationArtifactStore artifacts;

    MongoSrsReplicaSettingsStore(MongoClient client, MongoDatabase database, Runnable requireActive,
            MongoConfigurationArtifactStore artifacts) {
        this.client = client;
        this.database = database;
        this.requireActive = requireActive;
        this.artifacts = artifacts;
    }

    void prepare() {
        // MongoDB requires local read concern for transactional collection creation.
        transaction(PREPARATION, session -> {
            var schema = SystemCollections.SCHEMA_MIGRATIONS.on(database);
            var id = new Document("_id", "config");
            var current = schema.find(session, id).first();
            if (current == null) throw unreadable();
            if (Integer.valueOf(1).equals(current.get(SCHEMA_FIELD))) return null;
            if (current.containsKey(SCHEMA_FIELD)) throw unreadable();
            ConfigurationVersion.advanceForPublication(session, SystemCollections.CONFIGURATION_VERSION.on(database), client);
            SystemCollections.SRS_REPLICA_SETTINGS.prepareCollectionOn(database, session);
            if (schema.updateOne(session, id, new Document("$set", new Document(SCHEMA_FIELD, 1))).getMatchedCount() != 1) throw unreadable();
            return null;
        });
    }

    @Override public Optional<Settings> get(Identity identity) {
        return transaction(session -> read(session, identity));
    }

    @Override public long configurationRevision() {
        return transaction(session -> ConfigurationVersion.read(session, SystemCollections.CONFIGURATION_VERSION.on(database)));
    }

    @Override public Map<Identity, Settings> getAll(List<Identity> identities) {
        if (identities.isEmpty()) return Map.of();
        return transaction(session -> {
            var result = new java.util.HashMap<Identity, Settings>();
            var ids = identities.stream().map(MongoSrsReplicaSettingsStore::id).toList();
            for (var row : SystemCollections.SRS_REPLICA_SETTINGS.on(database).find(session,
                    new Document("_id", new Document("$in", ids)))) {
                var setting = decode(row);
                result.put(setting.identity(), setting);
            }
            return Map.copyOf(result);
        });
    }

    @Override public List<Settings> enabled(String sourceId, String binding) {
        return list(sourceBinding(sourceId, binding).append("enabled", true));
    }

    @Override public List<Settings> configured(String sourceId, String binding) {
        return list(sourceBinding(sourceId, binding));
    }

    private List<Settings> list(Document filter) {
        return transaction(session -> List.copyOf(SystemCollections.SRS_REPLICA_SETTINGS.on(database).find(session, filter)
                .map(MongoSrsReplicaSettingsStore::decode).into(new java.util.ArrayList<>())));
    }

    @Override public long countEnabled(String sourceId, String binding) {
        return transaction(session -> SystemCollections.SRS_REPLICA_SETTINGS.on(database)
                .countDocuments(session, sourceBinding(sourceId, binding).append("enabled", true)));
    }

    @Override public Map<String, Long> countEnabled(Map<String, String> captureBySource) {
        if (captureBySource.isEmpty()) return Map.of();
        var selected = captureBySource.entrySet().stream()
                .map(entry -> sourceBinding(entry.getKey(), entry.getValue())).toList();
        var pipeline = List.of(new Document("$match", new Document("enabled", true).append("$or", selected)),
                new Document("$group", new Document("_id", "$_id.sourceId").append("count", new Document("$sum", 1L))));
        return transaction(session -> {
            var counts = new java.util.HashMap<String, Long>();
            for (var row : SystemCollections.SRS_REPLICA_SETTINGS.on(database).aggregate(session, pipeline)) {
                counts.put(row.getString("_id"), row.get("count", Number.class).longValue());
            }
            return Map.copyOf(counts);
        });
    }

    private static Document sourceBinding(String sourceId, String binding) {
        var low = new Document("sourceId", sourceId).append("captureBinding", binding).append("database", new org.bson.BsonMinKey());
        var high = new Document("sourceId", sourceId).append("captureBinding", binding).append("database", new org.bson.BsonMaxKey());
        return new Document("_id", new Document("$gte", low).append("$lte", high));
    }

    @Override public Optional<Settings> compareAndSave(Identity identity, long expectedConfigurationRevision, boolean enabled, RowKey key) {
        return transaction(session -> {
            var versions = SystemCollections.CONFIGURATION_VERSION.on(database);
            if (ConfigurationVersion.read(session, versions) != expectedConfigurationRevision) return Optional.empty();
            if (enabled) {
                var source = artifacts.getInTransaction(session, identity.sourceId())
                        .filter(io.tapstate.core.model.SourceResource.class::isInstance)
                        .map(io.tapstate.core.model.SourceResource.class::cast).orElse(null);
                if (source == null || !source.srsEnabled() || source.mode() == io.tapstate.core.model.SourceMode.SNAPSHOT) return Optional.empty();
            }
            var before = read(session, identity).orElse(null);
            if (before == null && !enabled) return Optional.empty();
            if (before != null && before.enabled() == enabled && before.rowKey().equals(key)) return Optional.of(before);
            long version = before == null ? 1 : before.rowKey().equals(key) ? before.keyVersion() : Math.incrementExact(before.keyVersion());
            var settings = new Settings(identity, enabled, key, version);
            ConfigurationVersion.advanceForPublication(session, versions, client);
            var rows = SystemCollections.SRS_REPLICA_SETTINGS.on(database);
            var row = new Document("_id", id(identity)).append("formatVersion", 1).append("everEnabled", true)
                    .append("enabled", enabled).append("keyKind", key.kind().name()).append("keyFields", key.fields())
                    .append("keyVersion", version);
            if (before == null) rows.insertOne(session, row);
            else if (rows.replaceOne(session, new Document("_id", id(identity)), row).getMatchedCount() != 1) throw unreadable();
            return Optional.of(settings);
        });
    }

    @Override public Optional<Settings> requestRebuild(Settings original, long expectedConfigurationRevision) {
        return transaction(session -> {
            var versions = SystemCollections.CONFIGURATION_VERSION.on(database);
            if (!original.enabled() || ConfigurationVersion.read(session, versions) != expectedConfigurationRevision
                    || !read(session, original.identity()).filter(original::equals).isPresent()) return Optional.empty();
            var identity = original.identity();
            var version = Math.incrementExact(original.keyVersion());
            ConfigurationVersion.advanceForPublication(session, versions, client);
            var row = new Document("_id", id(identity)).append("keyVersion", original.keyVersion());
            if (SystemCollections.SRS_REPLICA_SETTINGS.on(database).updateOne(session, row,
                    new Document("$set", new Document("keyVersion", version))).getMatchedCount() != 1) throw unreadable();
            return Optional.of(new Settings(identity, true, original.rowKey(), version));
        });
    }

    private Optional<Settings> read(ClientSession session, Identity identity) {
        var row = SystemCollections.SRS_REPLICA_SETTINGS.on(database).find(session, new Document("_id", id(identity))).first();
        return Optional.ofNullable(row).map(MongoSrsReplicaSettingsStore::decode);
    }

    private static Settings decode(Document row) {
        try {
            if (!row.keySet().equals(Set.of("_id", "formatVersion", "everEnabled", "enabled", "keyKind", "keyFields", "keyVersion"))
                    || !Integer.valueOf(1).equals(row.get("formatVersion")) || !Boolean.TRUE.equals(row.get("everEnabled"))
                    || !(row.get("enabled") instanceof Boolean enabled) || !(row.get("keyVersion") instanceof Long version)) throw unreadable();
            var key = new RowKey(KeyKind.valueOf(row.getString("keyKind")), row.getList("keyFields", String.class));
            var id = row.get("_id", Document.class);
            var identity = new Identity(id.getString("sourceId"), id.getString("captureBinding"), id.getString("database"),
                    id.getString("schema"), id.getString("table"));
            if (!id.equals(id(identity))) throw unreadable();
            return new Settings(identity, enabled, key, version);
        } catch (IllegalArgumentException | ClassCastException | NullPointerException invalid) {
            throw unreadable();
        }
    }

    static void refuseSourceShutdown(ClientSession session, MongoDatabase database, String source) {
        var low = new Document("sourceId", source).append("captureBinding", new org.bson.BsonMinKey());
        var high = new Document("sourceId", source).append("captureBinding", new org.bson.BsonMaxKey());
        var range = new Document("_id", new Document("$gte", low).append("$lte", high)).append("enabled", true);
        var tables = new java.util.TreeSet<String>();
        for (var row : SystemCollections.SRS_REPLICA_SETTINGS.on(database).find(session, range)
                .projection(new Document("_id.table", 1)).limit(32)) {
            tables.add(row.get("_id", Document.class).getString("table"));
        }
        if (!tables.isEmpty()) throw new TapstateException(StoreError.SRS_HAS_ENABLED_REPLICAS,
                Map.of("id", source, "tables", List.copyOf(tables)), null);
    }

    private static Document id(Identity identity) {
        return new Document("sourceId", identity.sourceId()).append("captureBinding", identity.binding())
                .append("database", identity.database()).append("schema", identity.schema()).append("table", identity.table());
    }

    private <T> T transaction(Function<ClientSession, T> operation) {
        return transaction(TRANSACTION, operation);
    }

    private <T> T transaction(TransactionOptions options, Function<ClientSession, T> operation) {
        requireActive.run();
        return StoreIo.call(() -> {
            try (var session = client.startSession()) {
                return session.withTransaction(() -> {
                    requireActive.run();
                    T value = operation.apply(session);
                    requireActive.run();
                    return value;
                }, options);
            }
        });
    }

    private static TapstateException unreadable() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "srs-replica-settings", "field", "setting"), null);
    }
}
