package io.tapstate.adapters.mongostore;

import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Collation;
import com.mongodb.client.model.DeleteOptions;
import com.mongodb.client.model.UpdateOptions;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.Op;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.SrsCdcCapabilityRange;
import io.tapstate.spi.store.WorkloadClaimFence;
import org.bson.Document;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Supplemental evidence for a physical ring, independent of checkpoint and recovery authority. */
final class MongoSrsCdcCapabilities {
    private static final int FORMAT = 1;
    private static final Collation EXACT = Collation.builder().locale("simple").build();
    private static final int MAX_FRAGMENTS = 128;
    private static final String THROUGH = "through";
    private static final String RANGES = "ranges";
    private static final String ENABLED = "enabled";
    private static final String CAPABILITIES = "capabilities";
    private static final String FORMAT_VERSION = "formatVersion";
    private final MongoDatabase database;
    private final MongoCollection<Document> collection;
    private final MongoCollection<Document> schemaHandle;
    private final CacheBusinessScope scope;
    private volatile boolean prepared;

    MongoSrsCdcCapabilities(MongoDatabase database, CacheBusinessScope scope) {
        this.scope = scope;
        this.database = database;
        schemaHandle = SystemCollections.SRS_CDC_CAPABILITIES.on(database);
        collection = schemaHandle.withReadConcern(ReadConcern.MAJORITY)
                .withWriteConcern(WriteConcern.MAJORITY.withJournal(true));
    }

    boolean prepared() { return prepared; }

    synchronized boolean prepare() {
        if (!prepared) {
            try {
                var table = SystemCollections.SRS_CDC_CAPABILITIES;
                for (var description : MongoCollectionMetadata.matching(database, List.of(table.collectionName()))) {
                    if (!"collection".equals(description.get("type"))) return false;
                    var options = description.get("options", Document.class);
                    if (options != null && (Boolean.TRUE.equals(options.get("capped")) || options.containsKey("timeseries")
                            || options.get("collation") instanceof Document collation && !"simple".equals(collation.get("locale")))) {
                        return false;
                    }
                }
                for (var index : table.indexes()) {
                    var existing = IndexEnsure.existing(schemaHandle, index);
                    if (existing == null) IndexEnsure.createIfAbsent(schemaHandle, index);
                    else if (!index.keyDocument().equals(existing.get("key")) || existing.containsKey("collation")) return false;
                }
                prepared = true;
            } catch (MongoException unavailable) {
                return false;
            }
        }
        return true;
    }

    void declare(ClientSession session, String ring, long epoch, WorkloadClaimFence fence,
            long durableThrough, Map<Op, CdcEventCapability> capabilities) {
        var encoded = new Document();
        for (Op op : List.of(Op.UPDATE, Op.DELETE)) {
            var capability = capabilities.get(op);
            if (capability != null && !capability.equals(CdcEventCapability.UNKNOWN)) {
                encoded.put(op.symbol(), new Document("emission", capability.emission().name())
                        .append("before", capability.before().name()));
            }
        }
        var id = key(ring, epoch, fence);
        // A second reader with the same physical authority has no distinct persisted identity.
        // Freeze its prior coverage, including when the new probe returns no evidence.
        Document isExisting = e("$eq", "$" + FORMAT_VERSION, FORMAT);
        var initialized = new Document(FORMAT_VERSION, choose(isExisting, "$" + FORMAT_VERSION, FORMAT))
                .append(ENABLED, choose(isExisting, false, !encoded.isEmpty()))
                .append(THROUGH, choose(isExisting, "$" + THROUGH, durableThrough))
                .append(RANGES, choose(isExisting, "$" + RANGES, List.of()))
                .append(CAPABILITIES, choose(isExisting, "$" + CAPABILITIES, new Document("$literal", encoded)));
        var filter = new Document("_id", id);
        collection.updateOne(session, filter, List.of(new Document("$set", initialized)),
                new UpdateOptions().collation(EXACT).upsert(!encoded.isEmpty()));
    }

    void append(ClientSession session, String ring, long epoch, WorkloadClaimFence fence, long first, long last,
            boolean allNew) {
        if (allNew) extend(session, ring, epoch, fence, first, last);
        else subtractReplacement(session, ring, epoch, fence, first, last);
    }

    private void extend(ClientSession session, String ring, long epoch, WorkloadClaimFence fence, long first, long last) {
        // Require adjacency with the last proven append (or the original durable boundary at declaration).
        // A legacy or degraded append leaves a permanent hole for this ambiguous writer identity.
        var filter = new Document("_id", key(ring, epoch, fence)).append(FORMAT_VERSION, FORMAT)
                .append(ENABLED, true).append(THROUGH, first - 1L);
        var span = new Document("first", first).append("last", last);
        var lastSpan = e("$arrayElemAt", "$" + RANGES, -1);
        var join = new Document("$let", new Document("vars", new Document("prior", lastSpan))
                .append("in", choose(e("$eq", "$$prior.last", first - 1L),
                        new Document("$concatArrays", List.of(
                                e("$slice", "$" + RANGES, e("$subtract", e("$size", "$" + RANGES), 1)),
                                List.of(new Document("first", "$$prior.first").append("last", last)))),
                        e("$concatArrays", "$" + RANGES, List.of(span)))));
        collection.updateOne(session, filter, List.of(new Document("$set",
                new Document(THROUGH, last).append(RANGES, join))), new UpdateOptions().collation(EXACT));
    }

    private void subtractReplacement(ClientSession session, String ring, long epoch, WorkloadClaimFence fence,
            long first, long last) {
        var filter = new Document("_id", key(ring, epoch, fence)).append(FORMAT_VERSION, FORMAT);
        var left = new Document("first", "$$this.first").append("last", first - 1L);
        var right = last == Long.MAX_VALUE ? List.of()
                : List.of(new Document("first", last + 1L).append("last", "$$this.last"));
        var subtract = choose(e("$or", e("$lt", "$$this.last", first), e("$gt", "$$this.first", last)),
                List.of("$$this"), e("$concatArrays",
                        choose(e("$lt", "$$this.first", first), List.of(left), List.of()),
                        choose(e("$gt", "$$this.last", last), right, List.of())));
        var remaining = new Document("$reduce", new Document("input", "$" + RANGES)
                .append("initialValue", List.of()).append("in", e("$concatArrays", "$$value", subtract)));
        var bounded = e("$slice", remaining, MAX_FRAGMENTS);
        collection.updateOne(session, filter, List.of(new Document("$set",
                new Document(RANGES, bounded).append(ENABLED, false))), new UpdateOptions().collation(EXACT));
    }

    boolean disable(WorkloadClaimFence fence, long epoch) {
        var enabled = new Document("_id.cacheIncarnation", scope.cacheIncarnation())
                .append("_id.fence", WorkloadClaimDocuments.stored(fence)).append("_id.epoch", epoch)
                .append(ENABLED, true);
        try {
            collection.updateMany(enabled, new Document("$set", new Document(ENABLED, false)),
                    new UpdateOptions().collation(EXACT));
            return true;
        } catch (MongoException unavailable) {
            try {
                // A reader with no published grant needs no shared write to disable it.
                return collection.find(enabled).collation(EXACT).projection(new Document("_id", 1)).first() == null;
            } catch (MongoException unreadable) {
                return false;
            }
        }
    }

    List<SrsCdcCapabilityRange> ranges(String ring, long first, long last) {
        var filter = ringKey(ring).append(THROUGH, new Document("$gte", first)).append(FORMAT_VERSION, FORMAT)
                .append(RANGES, new Document("$elemMatch", new Document("last", new Document("$gte", first))
                        .append("first", new Document("$lte", last))));
        var result = new ArrayList<SrsCdcCapabilityRange>();
        try (var rows = collection.find(filter).collation(EXACT).hintString("srs_capability_range").iterator()) {
            while (rows.hasNext()) decode(rows.next(), ring, first, last, result);
        } catch (MongoException unavailable) {
            // Previously returned evidence is still valid; the unread suffix has no proof.
        }
        result.sort(Comparator.comparingLong(SrsCdcCapabilityRange::first));
        return List.copyOf(result);
    }

    void trim(String ring, long through, WorkloadClaimFence fence) {
        try {
            var filter = ringKey(ring).append(FORMAT_VERSION, FORMAT);
            collection.updateMany(filter, new Document("$pull", new Document(RANGES,
                    new Document("last", new Document("$lte", through)))), new UpdateOptions().collation(EXACT));
            filter.append(RANGES, List.of()).append("_id.fence", new Document("$ne", WorkloadClaimDocuments.stored(fence)));
            collection.deleteMany(filter, new DeleteOptions().collation(EXACT));
        } catch (MongoException unavailable) {
            // Queries intersect evidence with the durable bounds even while cleanup is unavailable.
        }
    }

    private void decode(Document row, String ring, long first, long last, List<SrsCdcCapabilityRange> result) {
        if (!Integer.valueOf(FORMAT).equals(row.get(FORMAT_VERSION)) || !(row.get(THROUGH) instanceof Long provenThrough)
                || !(row.get("_id") instanceof Document id)
                || !id.keySet().equals(Set.of("cacheIncarnation", "ring", "epoch", "fence"))
                || !scope.cacheIncarnation().equals(id.get("cacheIncarnation")) || !ring.equals(id.get("ring"))
                || !(id.get("epoch") instanceof Long epoch) || epoch < 1
                || !(id.get("fence") instanceof Document storedFence)
                || !(row.get(CAPABILITIES) instanceof Document encoded)
                || !(row.get(RANGES) instanceof List<?> spans)) return;
        WorkloadClaimFence fence;
        try {
            fence = WorkloadClaimDocuments.readCapture(storedFence);
        } catch (io.tapstate.core.common.TapstateException malformed) {
            return;
        }
        if (!scope.clusterId().equals(fence.key().clusterId())) return;
        var evidence = decodeEvidence(encoded);
        if (evidence.isEmpty()) return;
        for (Object span : spans) {
            if (span instanceof Document range && range.get("first") instanceof Long lo
                    && range.get("last") instanceof Long hi && lo >= 0 && lo <= hi && hi <= provenThrough && lo <= last && hi >= first) {
                result.add(new SrsCdcCapabilityRange(Math.max(first, lo), Math.min(last, hi), epoch, fence, evidence));
            }
        }
    }

    record Active(WorkloadClaimFence fence, Map<Op, CdcEventCapability> evidence) {}

    List<Active> active(ClientSession session, String ring, long epoch, long through) {
        var filter = ringKey(ring).append("_id.epoch", epoch).append(THROUGH, through)
                .append(FORMAT_VERSION, FORMAT).append(ENABLED, true);
        var result = new ArrayList<Active>();
        for (var row : collection.find(session, filter).collation(EXACT).hintString("srs_capability_range").limit(2)) {
            if (!(row.get("_id") instanceof Document key) || !ring.equals(key.get("ring"))
                    || !scope.cacheIncarnation().equals(key.get("cacheIncarnation"))
                    || !(key.get("fence") instanceof Document stored)
                    || !(row.get(CAPABILITIES) instanceof Document encoded)) continue;
            result.add(new Active(WorkloadClaimDocuments.readCapture(stored), decodeEvidence(encoded)));
        }
        return result;
    }

    private static Map<Op, CdcEventCapability> decodeEvidence(Document encoded) {
        var evidence = new EnumMap<Op, CdcEventCapability>(Op.class);
        for (Op op : List.of(Op.UPDATE, Op.DELETE)) {
            if (encoded.get(op.symbol()) instanceof Document capability
                    && capability.keySet().equals(Set.of("emission", "before"))
                    && capability.get("emission") instanceof String emission
                    && capability.get("before") instanceof String before) {
                try {
                    evidence.put(op, new CdcEventCapability(CdcEventCapability.Emission.valueOf(emission),
                            CdcEventCapability.BeforeImage.valueOf(before)));
                } catch (IllegalArgumentException malformed) {
                    // A malformed operation cannot erase an independently decoded operation.
                }
            }
        }
        return Map.copyOf(evidence);
    }

    private Document key(String ring, long epoch, WorkloadClaimFence fence) {
        return new Document("cacheIncarnation", scope.cacheIncarnation()).append("ring", ring)
                .append("epoch", epoch).append("fence", WorkloadClaimDocuments.stored(fence));
    }

    private Document ringKey(String ring) {
        return new Document("_id.cacheIncarnation", scope.cacheIncarnation()).append("_id.ring", ring);
    }

    private static Document choose(Object condition, Object yes, Object no) {
        return e("$cond", condition, yes, no);
    }

    private static Document e(String operation, Object... arguments) {
        return new Document(operation, List.of(arguments));
    }
}
