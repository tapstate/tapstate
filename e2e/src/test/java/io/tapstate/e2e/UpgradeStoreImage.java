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

    static Map<String, CollectionDefinition> catalog(MongoDatabase database) {
        var catalog = new TreeMap<String, CollectionDefinition>();
        for (Document collection : database.listCollections()) {
            String name = collection.getString("name");
            String type = collection.getString("type");
            // Views have definition options and no indexes of their own.
            var definitions = "view".equals(type) ? new ArrayList<Document>()
                    : database.getCollection(name).listIndexes().into(new ArrayList<>());
            definitions.sort(Comparator.comparing(index -> index.getString("name")));
            // BSON field order inside the key document distinguishes compound index definitions.
            catalog.put(name, new CollectionDefinition(type,
                    collection.get("options", new Document()), definitions.stream().map(Document::toJson).toList()));
        }
        return catalog;
    }

    record CollectionDefinition(String type, Document options, List<String> indexes) {}


    static Document configVersion(MongoDatabase database) {
        var row = database.getCollection("schema_migrations").find(new Document("_id", "config")).first();
        assertThat(row).as("the native CONFIG version record").isNotNull();
        return row;
    }

    static Map<String, Object> snapshot(MongoDatabase database) {
        var result = new LinkedHashMap<String, Object>();
        // The connector catalog contains GridFS files; stream the content through mongod's hash.
        result.put("collections", database.runCommand(new Document("dbHash", 1)).get("collections"));
        result.put("catalog", catalog(database));
        return result;
    }
}
