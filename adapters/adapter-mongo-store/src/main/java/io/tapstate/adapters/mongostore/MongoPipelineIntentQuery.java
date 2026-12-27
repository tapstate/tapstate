package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import org.bson.Document;

/** Dispatch, ID listing and candidate scans must exclude the same tombstones. */
final class MongoPipelineIntentQuery {
    private MongoPipelineIntentQuery() { }

    static FindIterable<Document> live(MongoCollection<Document> intents, ClientSession session) {
        return intents.find(session, new Document("deleted", new Document("$ne", true)));
    }
}
