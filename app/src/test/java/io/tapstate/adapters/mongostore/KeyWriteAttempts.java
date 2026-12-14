package io.tapstate.adapters.mongostore;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.BiConsumer;
import org.bson.Document;

import static org.assertj.core.api.Assertions.assertThat;

/** Captures synchronous caller attempts, including rejected writes, without recording command bodies. */
public final class KeyWriteAttempts implements AutoCloseable {
    private static final Set<String> WRITES = Set.of("update", "findAndModify", "insert", "delete");
    private final BiConsumer<String, String> previous = MongoCommandObservation.COLLECTIONS.get();
    private final List<String> writes = new ArrayList<>();

    public KeyWriteAttempts() {
        MongoCommandObservation.COLLECTIONS.set((command, collection) -> {
            if (WRITES.contains(command) && SystemCollections.CLUSTER_KEYS.collectionName().equals(collection)) {
                writes.add(command);
            }
            if (previous != null) previous.accept(command, collection);
        });
    }

    public void assertNoWrites() {
        assertThat(writes).as("caller attempted CONFIG key writes").isEmpty();
    }

    public static void exercise(MongoConnection connection, String operation) {
        var keys = SystemCollections.CLUSTER_KEYS.on(connection.database());
        var filter = new Document("_id", "cluster");
        var noChange = new Document("$inc", new Document("sourceWriteFence", 0L));
        switch (operation) {
            case "update" -> keys.updateOne(filter, noChange);
            case "findAndModify" -> keys.findOneAndUpdate(filter, noChange);
            default -> throw new IllegalArgumentException(operation);
        }
    }

    public static void reject(MongoConnection connection, String operation) {
        var keys = SystemCollections.CLUSTER_KEYS.on(connection.database());
        var filter = new Document("_id", "cluster");
        var invalid = new Document("$inc", new Document("keyId", 1L));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> {
            if (operation.equals("update")) keys.updateOne(filter, invalid);
            else keys.findOneAndUpdate(filter, invalid);
        }).isInstanceOfSatisfying(com.mongodb.MongoException.class, e -> assertThat(e.getCode()).isEqualTo(14));
    }

    public static void abort(MongoConnection connection, String operation) {
        var keys = SystemCollections.CLUSTER_KEYS.on(connection.database());
        var filter = new Document("_id", "cluster");
        try (var session = connection.client().startSession()) {
            session.startTransaction();
            var increment = new Document("$inc", new Document("sourceWriteFence", 1L));
            if (operation.equals("update")) {
                assertThat(keys.updateOne(session, filter, increment).getModifiedCount()).isOne();
            } else {
                assertThat(keys.findOneAndUpdate(session, filter, increment) != null).isTrue();
            }
            session.abortTransaction();
        }
    }

    @Override public void close() {
        if (previous == null) MongoCommandObservation.COLLECTIONS.remove();
        else MongoCommandObservation.COLLECTIONS.set(previous);
    }
}
