package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraftStore.RevisionFeed;
import org.bson.Document;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Committed CONFIG revisions are the durable work source. Subscribing first closes the gap during the initial scan. */
final class MongoDraftRevisionFeed implements RevisionFeed {
    private static final int PAGE_SIZE = 128;
    private static final Document HEADER = new Document("_id", 1).append("revision", 1).append("deleted", 1);
    private final MongoCollection<Document> drafts;
    private final MongoChangeStreamCursor<ChangeStreamDocument<Document>> changes;
    private String after;
    private boolean scanning = true;

    private final ModelWatchTiming timing;

    MongoDraftRevisionFeed(MongoCollection<Document> collection, ModelWatchTiming timing) {
        this.timing = timing;
        drafts = collection.withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary());
        var projection = new Document("_id", 1).append("operationType", 1).append("documentKey", 1)
                .append("fullDocument.revision", 1).append("fullDocument.deleted", 1)
                .append("updateDescription.updatedFields.deleted", 1);
        changes = StoreIo.call(() -> drafts.watch(List.of(new Document("$project", projection)))
                .batchSize(PAGE_SIZE).maxAwaitTime(timing.awaitMillis(), TimeUnit.MILLISECONDS).cursor());
    }

    @Override public List<Notice> poll() {
        if (scanning) return StoreIo.call(this::scanPage);
        var notices = StoreIo.call(this::nextChanges);
        if (notices.isEmpty()) timing.idle();
        return notices;
    }

    private List<Notice> scanPage() {
        var ids = new Document("$type", "string");
        if (after != null) ids.append("$gt", after);
        var filter = new Document("_id", ids);
        var page = new ArrayList<Notice>();
        try (var cursor = drafts.find(filter).projection(HEADER).sort(new Document("_id", 1))
                .limit(PAGE_SIZE).batchSize(PAGE_SIZE).iterator()) {
            while (cursor.hasNext()) {
                var row = cursor.next();
                after = row.getString("_id");
                page.add(new Notice(after, revision(row), Boolean.TRUE.equals(row.get("deleted"))));
            }
        }
        scanning = page.size() == PAGE_SIZE;
        return List.copyOf(page);
    }

    private List<Notice> nextChanges() {
        var page = new ArrayList<Notice>();
        do {
            var event = changes.tryNext();
            if (event == null) {
                if (changes.getServerCursor() == null) throw unavailable();
                break;
            }
            var key = event.getDocumentKey();
            if (key == null) throw unavailable();
            if (!key.isString("_id")) continue;
            var body = event.getFullDocument();
            boolean deleted = switch (event.getOperationType()) {
                case DELETE -> true;
                case INSERT, REPLACE -> body != null && Boolean.TRUE.equals(body.get("deleted"));
                case UPDATE -> {
                    var update = event.getUpdateDescription();
                    var fields = update == null ? null : update.getUpdatedFields();
                    yield fields != null && org.bson.BsonBoolean.TRUE.equals(fields.get("deleted"));
                }
                default -> throw unavailable();
            };
            page.add(new Notice(key.getString("_id").getValue(), revision(body), deleted));
        } while (page.size() < PAGE_SIZE && changes.available() > 0);
        return List.copyOf(page);
    }

    private static Long revision(Document row) {
        return row != null && row.get("revision") instanceof Long revision && revision > 0 ? revision : null;
    }

    private static TapstateException unavailable() {
        return new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "draft revision stream invalidated"), null);
    }

    @Override public void close() { StoreIo.run(changes::close); }
}
