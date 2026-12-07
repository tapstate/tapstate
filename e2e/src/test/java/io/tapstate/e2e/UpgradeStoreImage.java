package io.tapstate.e2e;

import com.mongodb.client.MongoDatabase;
import org.bson.Document;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/** Compare catalog definitions separately from document content in upgrade witnesses. */
final class UpgradeStoreImage {
    private UpgradeStoreImage() {}

    static Map<String, List<String>> catalog(MongoDatabase database) {
        var indexes = new TreeMap<String, List<String>>();
        for (String name : database.listCollectionNames()) {
            var definitions = database.getCollection(name).listIndexes().into(new ArrayList<>());
            definitions.sort(Comparator.comparing(index -> index.getString("name")));
            // BSON field order inside the key document distinguishes compound index definitions.
            indexes.put(name, definitions.stream().map(Document::toJson).toList());
        }
        return indexes;
    }

    static Document configVersion(MongoDatabase database) {
        var row = database.getCollection("schema_migrations").find(new Document("_id", "config")).first();
        assertThat(row).as("the native CONFIG version record").isNotNull();
        return row;
    }

    static Map<String, Object> snapshot(MongoDatabase database) {
        var result = new LinkedHashMap<String, Object>();
        // The connector catalog contains GridFS files; stream the content through mongod's hash.
        result.put("collections", database.runCommand(new Document("dbHash", 1)).get("collections"));
        result.put("indexes", catalog(database));
        return result;
    }
}
