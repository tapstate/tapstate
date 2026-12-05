package io.tapstate.adapters.mongostore;

import com.mongodb.ErrorCategory;
import com.mongodb.MongoException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.UpdateOptions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.DraftModelStore;
import io.tapstate.spi.store.IoError;
import org.bson.Document;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/** BSON document keys keep edit snapshots out of runtime history and its pipeline-prefix cleanup. */
final class MongoDraftModelStore implements DraftModelStore {
    private static final int KEYS_PER_QUERY = 128;
    private final MongoCacheMetadataAccess cache;
    private final MongoClient legacy;
    private final MongoCollection<Document> rows;

    MongoDraftModelStore(MongoCacheMetadataAccess cache) {
        this.cache = Objects.requireNonNull(cache);
        this.legacy = null;
        this.rows = cache.collection;
    }

    MongoDraftModelStore(MongoClient client, MongoCollection<Document> rows) {
        this.cache = null;
        this.legacy = Objects.requireNonNull(client);
        this.rows = Objects.requireNonNull(rows);
    }

    @Override public void put(String pipelineId, Snapshot model) {
        Document key = key(pipelineId, model.modelId());
        var body = new Document("node", model.node()).append("stream", model.stream()).append("table", model.targetTable())
                .append("input", model.inputFingerprint()).append("rule", model.ruleVersion()).append("model", model.modelJson());
        var expected = new Document("_id", key).append("editModel", body);
        if (cache != null) expected = cache.stamp(expected);
        Document stored = expected;
        var filter = new Document("_id", key);
        try {
            access(true, session -> {
                var result = rows.updateOne(session, filter, new Document("$setOnInsert", stored), new UpdateOptions().upsert(true));
                if (result.getMatchedCount() > 0 && !stored.equals(rows.find(session, filter).first())) throw invalid(pipelineId);
                return null;
            });
        } catch (RuntimeException failure) {
            // Concurrent first submissions can both observe a missing key before the unique insert.
            if (!duplicate(failure)) throw failure;
            if (!model.equals(get(pipelineId, Set.of(model.modelId())).get(model.modelId()))) throw invalid(pipelineId);
        }
    }

    private static boolean duplicate(RuntimeException failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof MongoException mongo && ErrorCategory.fromErrorCode(mongo.getCode()) == ErrorCategory.DUPLICATE_KEY) {
                return true;
            }
        }
        return false;
    }

    @Override public Map<String, Snapshot> get(String pipelineId, Set<String> modelIds) {
        if (modelIds.isEmpty()) return Map.of();
        var requested = new LinkedHashMap<Document, String>();
        for (String id : modelIds) requested.put(key(pipelineId, id), id);
        return access(false, session -> {
            var result = new LinkedHashMap<String, Snapshot>();
            var keys = new ArrayList<>(requested.keySet());
            for (int i = 0; i < keys.size(); i += KEYS_PER_QUERY) {
                List<Document> page = keys.subList(i, Math.min(i + KEYS_PER_QUERY, keys.size()));
                var filter = new Document("_id", new Document("$in", page));
                try (var cursor = rows.find(session, filter).batchSize(64).iterator()) {
                    while (cursor.hasNext()) {
                        var row = cursor.next();
                        var id = requested.get(row.get("_id"));
                        if (id == null || cache != null && !cache.inScope(row, id)) throw invalid(pipelineId);
                        result.put(id, decode(pipelineId, id, row));
                    }
                }
            }
            return Map.copyOf(result);
        });
    }

    private static Snapshot decode(String pipeline, String id, Document row) {
        try {
            var data = row.get("editModel", Document.class);
            return new Snapshot(id, data.getString("node"), data.getString("stream"), data.getString("table"),
                    data.getString("input"), data.getInteger("rule"), data.getString("model"));
        } catch (IllegalArgumentException | ClassCastException | NullPointerException error) {
            throw invalid(pipeline);
        }
    }

    private Document key(String pipelineId, String id) {
        var key = new Document("kind", "editModel").append("pipeline", Objects.requireNonNull(pipelineId))
                .append("id", Objects.requireNonNull(id));
        return cache == null ? key : key.append("owner", cache.scopeDocument());
    }

    private <T> T access(boolean write, Function<ClientSession, T> operation) {
        if (cache != null) return write ? cache.write(operation) : cache.read(operation);
        return StoreIo.call(() -> {
            try (var session = legacy.startSession()) { return operation.apply(session); }
        });
    }

    private static TapstateException invalid(String pipelineId) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", pipelineId, "field", "editModel"), null);
    }
}
