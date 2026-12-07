package io.tapstate.adapters.mongostore;

import com.mongodb.ClientSessionOptions;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraftStore.RevisionFeed;
import org.bson.BsonTimestamp;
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
    private final BsonTimestamp startAt;
    private ClientSession scanSession;
    private String after;
    private boolean scanning = true;

    private final ModelWatchTiming timing;

    MongoDraftRevisionFeed(MongoClient client, MongoCollection<Document> collection, ModelWatchTiming timing) {
        this.timing = timing;
        drafts = collection.withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary());
        var projection = new Document("_id", 1).append("operationType", 1).append("documentKey", 1)
                .append("clusterTime", 1)
                .append("fullDocument.revision", 1).append("fullDocument.deleted", 1)
                .append("updateDescription.updatedFields.deleted", 1);
        // Anchor the change stream at a captured operationTime and scan causally at or after it so no
        // concurrent write can fall between the initial scan snapshot and the change stream start point.
        scanSession = StoreIo.call(() -> client.startSession(
                ClientSessionOptions.builder().causallyConsistent(true).build()));
        try {
            Document ping = StoreIo.call(() -> client.getDatabase(collection.getNamespace().getDatabaseName())
                    .withReadPreference(ReadPreference.primary())
                    .runCommand(scanSession, new Document("ping", 1)));
            startAt = ping.get("operationTime") instanceof BsonTimestamp timestamp ? timestamp : null;
            var watch = drafts.watch(List.of(new Document("$project", projection)))
                    .batchSize(PAGE_SIZE).maxAwaitTime(timing.awaitMillis(), TimeUnit.MILLISECONDS);
            if (startAt != null) watch.startAtOperationTime(startAt);
            changes = StoreIo.call(watch::cursor);
        } catch (RuntimeException failure) {
            try {
                closeScanSession();
            } catch (RuntimeException suppressed) {
                failure.addSuppressed(suppressed);
            }
            throw failure;
        }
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
        var query = scanSession == null ? drafts.find(filter) : drafts.find(scanSession, filter);
        try (var cursor = query.projection(HEADER).sort(new Document("_id", 1))
                .limit(PAGE_SIZE).batchSize(PAGE_SIZE).iterator()) {
            while (cursor.hasNext()) {
                var row = cursor.next();
                after = row.getString("_id");
                page.add(new Notice(after, revision(row), Boolean.TRUE.equals(row.get("deleted"))));
            }
        }
        scanning = page.size() == PAGE_SIZE;
        if (!scanning) closeScanSession();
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
            // startAtOperationTime is inclusive; the causal initial scan already covers every write <= startAt.
            var eventTime = event.getClusterTime();
            if (startAt != null && eventTime != null && eventTime.compareTo(startAt) <= 0) continue;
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
        } while (page.size() < PAGE_SIZE && (changes.available() > 0 || page.isEmpty()));
        return List.copyOf(page);
    }

    private static Long revision(Document row) {
        return row != null && row.get("revision") instanceof Long revision && revision > 0 ? revision : null;
    }

    private static TapstateException unavailable() {
        return new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "draft revision stream invalidated"), null);
    }

    private void closeScanSession() {
        ClientSession active = scanSession;
        scanSession = null;
        if (active != null) StoreIo.run(active::close);
    }

    @Override public void close() {
        try {
            StoreIo.run(changes::close);
        } finally {
            closeScanSession();
        }
    }
}
