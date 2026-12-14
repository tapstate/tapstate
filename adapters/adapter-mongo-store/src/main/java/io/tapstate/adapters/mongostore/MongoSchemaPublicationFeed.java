package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SchemaStore;
import org.bson.Document;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Project only document IDs from source definitions or completed discovery publications. */
final class MongoSchemaPublicationFeed implements SchemaStore.PublicationFeed {
    private static final int BATCH = 128;
    private final MongoChangeStreamCursor<ChangeStreamDocument<Document>> changes;
    private final MongoCacheMetadataAccess cache;

    private final ModelWatchTiming timing;

    MongoSchemaPublicationFeed(MongoCollection<Document> collection, MongoCacheMetadataAccess cache, ModelWatchTiming timing) {
        this(collection, cache, timing, publications(cache));
    }

    static MongoSchemaPublicationFeed definitions(MongoCollection<Document> collection, ModelWatchTiming timing) {
        // In the legacy shared artifact collection a delete carries only the ID. Consumers
        // intersect these IDs with their subscribed sources before reading any definition.
        var writes = new Document("operationType", new Document("$in", List.of("insert", "replace", "update", "delete")))
                .append("documentKey._id", new Document("$type", "string"));
        return new MongoSchemaPublicationFeed(collection, null, timing, writes);
    }

    private static Document publications(MongoCacheMetadataAccess cache) {
        var published = new Document("operationType", "replace")
                .append("fullDocument.modelVersion", MongoSchemaStore.RESOLVED_TYPES)
                .append("fullDocument.connectorId", new Document("$type", "string"))
                .append("fullDocument.generation", new Document("$type", "string"));
        if (cache != null) published.append("fullDocument.cacheScope", cache.scopeDocument());
        return published;
    }

    private MongoSchemaPublicationFeed(MongoCollection<Document> collection, MongoCacheMetadataAccess cache,
            ModelWatchTiming timing, Document filter) {
        this.timing = timing;
        this.cache = cache;
        if (cache != null) cache.read(session -> null);
        var stages = List.of(new Document("$match", filter),
                new Document("$project", new Document("_id", 1).append("operationType", 1).append("documentKey", 1)));
        changes = StoreIo.call(() -> collection.withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary())
                .watch(stages).batchSize(BATCH).maxAwaitTime(timing.awaitMillis(), TimeUnit.MILLISECONDS).cursor());
    }

    @Override public List<String> poll() {
        var signals = StoreIo.call(() -> {
            var sources = new LinkedHashSet<String>();
            int events = 0;
            do {
                var event = changes.tryNext();
                if (event == null) {
                    if (changes.getServerCursor() == null) throw unavailable();
                    break;
                }
                var key = event.getDocumentKey();
                if (key == null || !key.isString("_id")) throw unavailable();
                sources.add(key.getString("_id").getValue());
                events++;
            } while (events < BATCH && changes.available() > 0);
            return List.copyOf(sources);
        });
        if (signals.isEmpty()) timing.idle();
        if (cache != null && !signals.isEmpty()) cache.read(session -> null);
        return signals;
    }

    private static TapstateException unavailable() {
        return new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "source discovery feed invalidated"), null);
    }

    @Override public void close() { StoreIo.run(changes::close); }
}
