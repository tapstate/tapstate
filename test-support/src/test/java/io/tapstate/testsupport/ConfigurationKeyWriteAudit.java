package io.tapstate.testsupport;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.OperationType;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.bson.Document;

/** Attributes committed key fence changes to the same transaction's alert writes. */
public final class ConfigurationKeyWriteAudit implements AutoCloseable {
    private static final Set<String> ALERT_COLLECTIONS = Set.of("alert_rules", "alert_receivers",
            "alert_subscriptions", "alert_silences", "alert_instances", "alert_episodes",
            "alert_transitions", "alert_notification_schedules", "alert_delivery_intents",
            "alert_target_limits", "alert_test_quotas", "alert_node_lifecycles");
    private final MongoDatabase database;
    private final MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor;
    private final List<ChangeStreamDocument<Document>> events = new ArrayList<>();
    private final Document original;
    private final long initialAlertFence;
    private final org.bson.BsonTimestamp started;

    public ConfigurationKeyWriteAudit(MongoDatabase database) {
        this.database = database;
        started = operationTime();
        original = snapshot(started, "cluster_keys", "cluster");
        initialAlertFence = alertFence(started);
        cursor = database.watch().startAtOperationTime(started).maxAwaitTime(100, TimeUnit.MILLISECONDS).cursor();
    }

    public void verify(String phase) {
        var finished = operationTime();
        var current = snapshot(finished, "cluster_keys", "cluster");
        assertThat(current).as("%s retains its original key", phase).isNotNull();
        assertThat(stable(current).equals(stable(original)))
                .as("%s retains all key material and unknown fields", phase).isTrue();
        long before = fence(original), after = fence(current);
        assertThat(after).as("%s does not rewind the key fence", phase).isGreaterThanOrEqualTo(before);
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (true) {
            assertThat(System.nanoTime()).as("%s completes a bounded audit", phase).isLessThan(deadline);
            assertThat(events.size()).as("%s audit remains within its event budget", phase).isLessThan(10000);
            var event = cursor.tryNext();
            if (event != null) {
                events.add(event);
                if (event.getClusterTime().compareTo(finished) > 0) break;
                continue;
            }
            break;
        }
        var observed = events.stream().filter(event -> event.getClusterTime().compareTo(started) > 0
                && event.getClusterTime().compareTo(finished) <= 0).toList();
        var transactions = new HashMap<String, Set<String>>();
        for (var event : observed) {
            if (event.getLsid() != null && event.getTxnNumber() != null) {
                transactions.computeIfAbsent(transaction(event), ignored -> new HashSet<>()).add(collection(event));
            }
        }
        // A maintenance candidate can disappear after discovery. The coordinator still
        // advances both fences in the transaction even if no alert row changes.
        var alertTransactions = new HashSet<String>();
        long expectedAlert = initialAlertFence;
        for (var event : observed) {
            if (!"configuration_version".equals(collection(event))) continue;
            assertThat(event.getOperationType()).isEqualTo(OperationType.UPDATE);
            assertThat(event.getDocumentKey()).isEqualTo(new org.bson.BsonDocument("_id", new org.bson.BsonString("configuration")));
            var description = event.getUpdateDescription();
            if (!description.getUpdatedFields().containsKey("alertWriteFence")) continue;
            assertThat(description.getRemovedFields()).isEmpty();
            assertThat(description.getUpdatedFields().keySet()).containsExactly("alertWriteFence");
            assertThat(description.getUpdatedFields().getInt64("alertWriteFence").getValue())
                    .as("%s advances the alert fence by one", phase).isEqualTo(++expectedAlert);
            assertThat(event.getLsid()).isNotNull();
            assertThat(event.getTxnNumber()).isNotNull();
            assertThat(alertTransactions.add(transaction(event))).as("one alert fence per transaction").isTrue();
        }
        assertThat(expectedAlert).isEqualTo(alertFence(finished));
        var keyCounts = new HashMap<String, Integer>();
        for (var event : observed) if ("cluster_keys".equals(collection(event))
                && event.getLsid() != null && event.getTxnNumber() != null) {
            keyCounts.merge(transaction(event), 1, Integer::sum);
        }
        long expected = before;
        int attributed = 0;
        for (var event : observed) {
            if (!"cluster_keys".equals(collection(event))) continue;
            assertThat(event.getOperationType()).as("%s never replaces, inserts or deletes a key", phase)
                    .isEqualTo(OperationType.UPDATE);
            long value = updatedFence(event);
            assertThat(event.getDocumentKey()).isEqualTo(new org.bson.BsonDocument("_id", new org.bson.BsonString("cluster")));
            assertThat(event.getUpdateDescription().getRemovedFields()).isEmpty();
            assertThat(event.getUpdateDescription().getUpdatedFields().keySet()).containsExactly("sourceWriteFence");
            assertThat(value).as("%s increments each committed fence by exactly one", phase).isEqualTo(++expected);
            assertThat(event.getLsid()).as("%s key fence is transactional", phase).isNotNull();
            assertThat(event.getTxnNumber()).isNotNull();
            assertThat(keyCounts.get(transaction(event))).as("%s has one key increment per transaction", phase).isEqualTo(1);
            var writes = transactions.get(transaction(event));
            assertThat(alertTransactions.remove(transaction(event)))
                    .as("%s key write belongs to a transaction that advances the alert fence", phase).isTrue();
            assertThat(writes).allSatisfy(name -> assertThat(name.equals("cluster_keys")
                    || name.equals("configuration_version") || ALERT_COLLECTIONS.contains(name))
                    .as("%s transaction contains only alert storage writes", phase).isTrue());
            System.out.printf("KEY_WRITE_TRANSACTION phase=%s collections=%s%n", phase, new java.util.TreeSet<>(writes));
            attributed++;
        }
        assertThat(expected).as("%s accounts for every observed fence increment", phase).isEqualTo(after);
        System.out.printf("KEY_WRITE_AUDIT phase=%s committedAlertFences=%d delta=%d%n", phase, attributed, after - before);
    }

    private org.bson.BsonTimestamp operationTime() {
        var time = database.runCommand(new Document("hello", 1)).get("operationTime", org.bson.BsonTimestamp.class);
        assertThat(time).as("replica set supplies the audit boundary").isNotNull();
        return time;
    }
    private long alertFence(org.bson.BsonTimestamp time) {
        var row = snapshot(time, "configuration_version", "configuration");
        assertThat(row.get("alertWriteFence")).isInstanceOf(Long.class);
        return row.getLong("alertWriteFence");
    }

    private Document snapshot(org.bson.BsonTimestamp time, String collection, String id) {
        var result = database.runCommand(new Document("find", collection)
                .append("filter", new Document("_id", id))
                .append("readConcern", new Document("level", "snapshot").append("atClusterTime", time))
                .append("limit", 1).append("singleBatch", true));
        var rows = result.get("cursor", Document.class).getList("firstBatch", Document.class);
        assertThat(rows.size()).as("the audit snapshot has the expected row").isEqualTo(1);
        return rows.getFirst();
    }

    private static String transaction(ChangeStreamDocument<Document> event) {
        return event.getLsid().toJson() + "/" + event.getTxnNumber();
    }
    private static String collection(ChangeStreamDocument<Document> event) {
        return event.getNamespace() == null ? "" : event.getNamespace().getCollectionName();
    }
    private static long updatedFence(ChangeStreamDocument<Document> event) {
        var value = event.getUpdateDescription().getUpdatedFields().get("sourceWriteFence");
        assertThat(value).as("key update retains a typed fence").isInstanceOf(org.bson.BsonInt64.class);
        return value.asInt64().getValue();
    }
    private static long fence(Document row) {
        assertThat(row.get("sourceWriteFence")).as("persisted fence is a nonnegative long").isInstanceOf(Long.class);
        long value = row.getLong("sourceWriteFence");
        assertThat(value).isNotNegative();
        return value;
    }
    private static Document stable(Document row) {
        var result = new Document(row);
        result.remove("sourceWriteFence");
        return result;
    }
    @Override public void close() { cursor.close(); }
}
