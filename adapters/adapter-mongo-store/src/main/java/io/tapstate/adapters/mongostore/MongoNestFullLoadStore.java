package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.SrsConsumerProgress;
import io.tapstate.spi.store.SrsConsumerRun;
import org.bson.Document;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** The original shared-log handoff is fixed before the first root row can be read. */
public final class MongoNestFullLoadStore {
    private static final int MAX_PENDING = 128;
    private static final int MAX_BATCH_BYTES = 48 * 1024;
    private static final SystemCollections PROGRESS = SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS;
    private static final SystemCollections REPLAY = SystemCollections.CACHE_NEST_FULL_LOAD_REPLAY;
    private final MongoCachePipelineAccess access;
    private final SrsConsumerRun run;
    private final Document id;

    MongoNestFullLoadStore(MongoCachePipelineAccess access, SrsConsumerRun run, String step, String root) {
        this.access = access;
        this.run = run;
        id = new Document("scope", MongoPipelinePreparationFacts.scope(access.scope))
                .append("step", step).append("source", run.sourceId()).append("root", root);
    }

    public record Replica(long generation, long keyVersion) {}

    /** A key is the lossless typed encoding of both the source root and the view match value. */
    public long register(String target, String field, List<String> keys) {
        var distinct = List.copyOf(keys);
        if (distinct.isEmpty() || distinct.size() > 16 || new HashSet<>(distinct).size() != distinct.size()) {
            throw new IllegalArgumentException("expected a distinct root wave");
        }
        return access.metadataTransaction(PROGRESS, true, session -> {
            var progress = progress(session);
            var pending = pending(session, progress);
            if (pending.size() >= MAX_PENDING) return 0L;
            long ordinal = Math.incrementExact(progress.getLong("registered"));
            var row = new Document("_id", batchId(ordinal)).append("formatVersion", 1)
                    .append("writer", WorkloadClaimDocuments.stored(run.originalClaim()))
                    .append("epoch", progress.get("binding", Document.class).getLong("epoch"))
                    .append("action", "UPSERT").append("target", target).append("field", field)
                    .append("keys", distinct).append("state", false)
                    .append("dispatched", List.of()).append("confirmed", List.of());
            if (row.toJson().length() > MAX_BATCH_BYTES) throw access.unreadable("nest-load-batch-size");
            REPLAY.on(access.database).insertOne(session, row);
            pending.put(ordinal, row);
            progress.put("registered", ordinal);
            publish(session, progress, pending);
            return ordinal;
        });
    }

    public void stateConfirmed(long ordinal) {
        access.metadataTransaction(PROGRESS, true, session -> {
            var progress = progress(session);
            var rows = pending(session, progress);
            var row = rows.get(ordinal);
            if (row == null || !owned(row)) throw access.unreadable("nest-load-state");
            row.put("state", true);
            update(session, row);
            publish(session, progress, rows);
            return null;
        });
    }

    public void dispatch(String target, String field, List<String> keys) {
        targetReceipt(target, field, keys, false);
    }

    public void targetConfirmed(String target, String field, List<String> keys) {
        targetReceipt(target, field, keys, true);
    }

    private void targetReceipt(String target, String field, List<String> keys, boolean confirmed) {
        if (keys.isEmpty()) return;
        access.metadataTransaction(PROGRESS, true, session -> {
            var progress = progress(session);
            var rows = pending(session, progress);
            var outstanding = new HashSet<>(keys);
            if (outstanding.size() != keys.size()) throw access.unreadable("nest-load-target");
            for (var row : rows.values()) {
                if (!owned(row) || !target.equals(row.get("target")) || !field.equals(row.get("field"))) continue;
                var matched = row.getList("keys", String.class).stream().filter(outstanding::contains).toList();
                if (matched.isEmpty()) continue;
                var property = confirmed ? "confirmed" : "dispatched";
                var values = new ArrayList<>(row.getList(property, String.class));
                if (matched.stream().anyMatch(values::contains)
                        || confirmed && !row.getList("dispatched", String.class).containsAll(matched)) {
                    throw access.unreadable("nest-load-target");
                }
                values.addAll(matched);
                values.sort(String::compareTo);
                row.put(property, values);
                outstanding.removeAll(matched);
                update(session, row);
            }
            if (!outstanding.isEmpty()) throw access.unreadable("nest-load-target");
            publish(session, progress, rows);
            return null;
        });
    }

    private boolean owned(Document row) {
        return WorkloadClaimDocuments.stored(run.originalClaim()).equals(row.get("writer"));
    }

    private Document batchId(long ordinal) { return new Document(id).append("ordinal", ordinal); }

    private Document progress(ClientSession session) {
        var progress = PROGRESS.on(access.database).find(session, new Document("_id", id)).first();
        if (progress == null || !Integer.valueOf(1).equals(progress.get("formatVersion"))) {
            throw access.unreadable("nest-load-progress");
        }
        return progress;
    }

    private Map<Long, Document> pending(ClientSession session, Document progress) {
        var expected = progress.getList("pending", String.class);
        var result = new LinkedHashMap<Long, Document>();
        long settled = progress.getLong("attemptThrough");
        if (expected.size() > MAX_PENDING || settled < 0 || progress.getLong("registered") - settled != expected.size()) {
            throw access.unreadable("nest-load-prefix");
        }
        if (expected.isEmpty()) return result;
        var keys = new ArrayList<Document>();
        for (int i = 1; i <= expected.size(); i++) keys.add(batchId(settled + i));
        var actual = new TreeMap<Long, Document>();
        for (var row : REPLAY.on(access.database).find(session, new Document("_id", new Document("$in", keys)))) {
            actual.put(row.get("_id", Document.class).getLong("ordinal"), row);
        }
        for (int i = 0; i < expected.size(); i++) {
            long ordinal = settled + i + 1;
            var row = actual.get(ordinal);
            if (row == null || !expected.get(i).equals(digest(row))) throw access.unreadable("nest-load-replay");
            result.put(ordinal, row);
        }
        return result;
    }

    private static String digest(Document row) { return CanonicalHash.ofText(row.toJson()); }

    private void update(ClientSession session, Document row) {
        if (REPLAY.on(access.database).replaceOne(session, new Document("_id", row.get("_id")), row).getMatchedCount() != 1) {
            throw access.unreadable("nest-load-replay");
        }
    }

    private void publish(ClientSession session, Document progress, Map<Long, Document> rows) {
        var retired = new ArrayList<Document>();
        var iter = rows.entrySet().iterator();
        while (iter.hasNext()) {
            var entry = iter.next();
            var row = entry.getValue();
            if (!row.getBoolean("state") || !new HashSet<>(row.getList("confirmed", String.class))
                    .equals(new HashSet<>(row.getList("keys", String.class)))) break;
            progress.put("attemptThrough", entry.getKey());
            reconcileInherited(session, progress, row.getString("target"), row.getString("field"),
                    new HashSet<>(row.getList("keys", String.class)));
            retired.add(batchId(entry.getKey()));
            iter.remove();
        }
        if (!retired.isEmpty() && REPLAY.on(access.database).deleteMany(session,
                new Document("_id", new Document("$in", retired))).getDeletedCount() != retired.size()) {
            throw access.unreadable("nest-load-replay");
        }
        var inherited = progress.getList("inherited", Document.class);
        progress.put("settled", inherited.isEmpty() ? progress.getLong("attemptThrough")
                : inherited.getFirst().getLong("ordinal") - 1);
        long revision = progress.getLong("revision");
        progress.put("revision", Math.incrementExact(revision));
        progress.put("pending", rows.values().stream().map(MongoNestFullLoadStore::digest).toList());
        if (PROGRESS.on(access.database).replaceOne(session, new Document("_id", id).append("revision", revision),
                progress).getMatchedCount() != 1) throw MongoCachePipelineAccess.fenced();
    }

    // The current claim fences an old registration that never reached dispatch. An acknowledged
    // effect without state stays in the original replay record until the same key is covered again.
    private void inherit(ClientSession session, Document progress, Map<Long, Document> rows) {
        var inherited = new ArrayList<>(progress.getList("inherited", Document.class));
        for (var entry : rows.entrySet()) {
            var row = entry.getValue();
            var confirmed = row.getList("confirmed", String.class);
            if (owned(row)) throw access.unreadable("nest-load-writer");
            if (!confirmed.isEmpty() && !row.getBoolean("state")) {
                inherited.add(new Document("ordinal", entry.getKey()).append("digest", digest(row))
                        .append("remaining", confirmed));
            } else {
                remove(session, entry.getKey());
            }
        }
        if (inherited.size() > MAX_PENDING) throw access.unreadable("nest-load-recovery-limit");
        progress.put("inherited", inherited);
        progress.put("attemptThrough", progress.getLong("registered"));
        publish(session, progress, new LinkedHashMap<>());
    }

    private void remove(ClientSession session, long ordinal) {
        if (REPLAY.on(access.database).deleteOne(session, new Document("_id", batchId(ordinal))).getDeletedCount() != 1) {
            throw access.unreadable("nest-load-replay");
        }
    }

    private Document inheritedRow(ClientSession session, Document entry) {
        var row = REPLAY.on(access.database).find(session, new Document("_id", batchId(entry.getLong("ordinal")))).first();
        if (row == null || !digest(row).equals(entry.get("digest"))
                || !row.getList("confirmed", String.class).containsAll(entry.getList("remaining", String.class))) {
            throw access.unreadable("nest-load-replay");
        }
        return row;
    }

    /** Only a same-identity view can retire an old effect using a later source-key operation. */
    public java.util.Set<String> recoveryKeys(String target, String field) {
        return access.metadataTransaction(PROGRESS, false, session -> {
            var keys = new HashSet<String>();
            for (var entry : progress(session).getList("inherited", Document.class)) {
                var original = inheritedRow(session, entry);
                if (!target.equals(original.get("target")) || !field.equals(original.get("field"))) {
                    throw access.unreadable("nest-load-target");
                }
                keys.addAll(entry.getList("remaining", String.class));
            }
            return java.util.Set.copyOf(keys);
        });
    }

    /** CDC is state-first. Its successful target receipt still needs the actual consumer ACK. */
    public void changesConfirmed(String target, String field, Map<String, Long> through) {
        access.metadataTransaction(PROGRESS, true, session -> {
            var progress = progress(session);
            var rows = pending(session, progress);
            for (var entry : progress.getList("inherited", Document.class)) {
                var original = inheritedRow(session, entry);
                if (!target.equals(original.get("target")) || !field.equals(original.get("field"))) {
                    throw access.unreadable("nest-load-target");
                }
                var receipts = new Document(entry.get("changes", new Document()));
                for (var key : entry.getList("remaining", String.class)) {
                    var sequence = through.get(key);
                    if (sequence != null && sequence >= 0) {
                        receipts.merge(CanonicalHash.ofText(key), sequence, (a, b) -> Math.min((Long) a, (Long) b));
                    }
                }
                entry.put("changes", receipts);
            }
            publish(session, progress, rows);
            return null;
        });
    }

    /** Poll only when a previous attempt left a possible effect without its assembly state. */
    public boolean retireChanges(SrsConsumerProgress consumer) {
        if (!run.context().equals(consumer.context()) || consumer.membershipRevision() != run.membershipRevision()) {
            throw MongoCachePipelineAccess.fenced();
        }
        var root = id.getString("root");
        if (!consumer.cursor().snapshotCompletedTables().contains(root)) return false;
        var position = consumer.cursor().sinkAckedByTable().get(root);
        if (position == null || position.order() == null || position.order().seq() < 0) return false;
        long acknowledged = Math.min(position.order().seq(), consumer.ringDoneThrough().getOrDefault(root, -1L));
        return access.metadataTransaction(PROGRESS, true, session -> {
            var progress = progress(session);
            var rows = pending(session, progress);
            var retained = new ArrayList<Document>();
            for (var entry : progress.getList("inherited", Document.class)) {
                inheritedRow(session, entry);
                var receipts = entry.get("changes", new Document());
                var remaining = entry.getList("remaining", String.class).stream().filter(key -> {
                    var through = receipts.getLong(CanonicalHash.ofText(key));
                    return through == null || through > acknowledged;
                }).toList();
                if (remaining.isEmpty()) remove(session, entry.getLong("ordinal"));
                else retained.add(entry.append("remaining", remaining));
            }
            progress.put("inherited", retained);
            publish(session, progress, rows);
            return retained.isEmpty();
        });
    }

    private void reconcileInherited(ClientSession session, Document progress, String target, String field,
            java.util.Set<String> keys) {
        var inherited = progress.getList("inherited", Document.class);
        if (inherited.isEmpty()) return;
        var retained = new ArrayList<Document>();
        for (var entry : inherited) {
            var remaining = new ArrayList<>(entry.getList("remaining", String.class));
            if (remaining.removeAll(keys)) {
                var original = inheritedRow(session, entry);
                if (!target.equals(original.get("target")) || !field.equals(original.get("field"))) {
                    throw access.unreadable("nest-load-target");
                }
                if (remaining.isEmpty()) {
                    remove(session, entry.getLong("ordinal"));
                    continue;
                }
                entry.put("remaining", remaining);
            }
            retained.add(entry);
        }
        progress.put("inherited", retained);
    }

    public boolean pin(String capture, SrsConsumerProgress consumer, Map<String, Replica> replicas) {
        var pin = consumer.snapshot();
        if (!consumer.context().equals(run.context()) || consumer.membershipRevision() != run.membershipRevision()
                || pin == null || !pin.models().keySet().containsAll(replicas.keySet())
                || !pin.models().containsKey(id.getString("root"))) throw MongoCachePipelineAccess.fenced();
        var tables = new TreeMap<>(pin.models()).entrySet().stream().map(entry -> {
            var key = entry.getValue();
            var replica = replicas.get(entry.getKey());
            return new Document("table", key.table()).append("captureEpoch", key.captureEpoch())
                    .append("modelVersion", key.modelVersion())
                    .append("generation", replica == null ? null : replica.generation())
                    .append("keyVersion", replica == null ? null : replica.keyVersion());
        }).toList();
        var binding = new Document("chain", run.miningChainId()).append("capture", capture)
                .append("epoch", pin.snapshotEpoch()).append("tables", tables);
        var floors = tables.stream().map(table -> {
            var name = table.getString("table");
            var floor = consumer.ringDoneThrough().get(name);
            if (floor == null) throw access.unreadable("nest-load-floor");
            return new Document("table", name).append("through", floor);
        }).toList();
        var anchor = new Document("_id", new Document(id).append("ordinal", 0L)).append("formatVersion", 1)
                .append("binding", binding);
        return access.metadataTransaction(PROGRESS, true, session -> {
            var progress = PROGRESS.on(access.database);
            var replay = REPLAY.on(access.database);
            var existing = progress.find(session, new Document("_id", id)).first();
            var witness = replay.find(session, new Document("_id", anchor.get("_id"))).first();
            if (existing == null && witness == null) {
                if (consumer.cursor().snapshotCompletedTables().contains(id.getString("root"))) {
                    throw access.unreadable("nest-load-progress");
                }
                progress.insertOne(session, new Document("_id", id).append("formatVersion", 1)
                        .append("binding", binding).append("cutoffs", floors).append("revision", 0L)
                        .append("registered", 0L).append("settled", 0L).append("pending", List.of())
                        .append("attemptThrough", 0L).append("inherited", List.of()));
                replay.insertOne(session, new Document(anchor).append("cutoffs", floors));
            } else if (existing == null || !Integer.valueOf(1).equals(existing.get("formatVersion"))
                    || !binding.equals(existing.get("binding"))
                    || !new Document(anchor).append("cutoffs", existing.get("cutoffs")).equals(witness)
                    || !consumer.cursor().snapshotCompletedTables().contains(id.getString("root"))
                            && !floors.equals(existing.get("cutoffs"))) {
                throw access.unreadable("nest-load-progress");
            } else {
                var batches = pending(session, existing);
                for (var row : batches.values()) {
                    if (!row.get("dispatched").equals(row.get("confirmed"))) throw access.unreadable("nest-load-writer");
                }
                for (var entry : existing.getList("inherited", Document.class)) inheritedRow(session, entry);
                if (batches.values().stream().anyMatch(row -> !owned(row))) {
                    inherit(session, existing, batches);
                }
            }
            return existing != null && !existing.getList("inherited", Document.class).isEmpty();
        });
    }
}
