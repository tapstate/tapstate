package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoDatabase;
import com.mongodb.client.cursor.TimeoutMode;
import org.bson.Document;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;

/** Reads complete collection descriptions without query operators restricted by managed deployments. */
final class MongoCollectionMetadata {
    private MongoCollectionMetadata() {}

    static List<Document> matching(MongoDatabase database, Collection<String> names) {
        return matching(database, names, false);
    }

    static List<Document> matching(MongoDatabase database, Collection<String> names, boolean bounded) {
        Set<String> required = Set.copyOf(names);
        if (required.isEmpty()) return List.of();
        return read(database, bounded, required);
    }

    /** Recovery needs a complete inventory, including unexpected namespaces. */
    static List<Document> inventory(MongoDatabase database) {
        return read(database, true, null);
    }

    private static List<Document> read(MongoDatabase database, boolean bounded, Set<String> required) {
        var result = new ArrayList<Document>();
        // Retain only requested descriptions while consuming every cursor batch and preserving type/options.
        var collections = database.listCollections();
        if (bounded) collections.timeoutMode(TimeoutMode.CURSOR_LIFETIME);
        try (var cursor = collections.iterator()) {
            while (cursor.hasNext()) {
                Document row = cursor.next();
                if (required == null || row.get("name") instanceof String name && required.contains(name)) result.add(row);
            }
        }
        return result;
    }
}
