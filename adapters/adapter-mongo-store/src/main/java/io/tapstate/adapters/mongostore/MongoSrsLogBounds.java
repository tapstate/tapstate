package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsLogBounds;
import org.bson.Document;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * One ring's bounds as two documents of {@code srs_log_bounds}. The head carries the largest written sequence
 * and the local append fence; the tail carries the retired prefix and its event-time evidence. Appends write only
 * the head and trims write only the tail, so neither aborts the other's transaction. A ring has both documents or
 * neither; one without the other is unreadable.
 */
final class MongoSrsLogBounds {
    static final String LARGEST_SEQUENCE = "largestSequence";
    static final String TRIMMED_THROUGH = "trimmedThrough";
    static final String MAX_TRIMMED_EVENT_TIME = "maxTrimmedEventTime";
    static final String TRIMMED_TIME_COMPLETE = "trimmedTimeComplete";
    static final String LAST_RETIRED_TIME = "lastRetiredTime";
    private static final String HEAD_PREFIX = "srs-log-bounds:";
    // Not an extension of the head prefix: a head-prefix range, such as the append fence's, never selects a tail.
    private static final String TAIL_PREFIX = "srs-log-tail:";

    private MongoSrsLogBounds() {}

    static String headId(String ring) { return HEAD_PREFIX + ring; }

    static String tailId(String ring) { return TAIL_PREFIX + ring; }

    static Document headKey(String ring) { return new Document("_id", headId(ring)); }

    static Document tailKey(String ring) { return new Document("_id", tailId(ring)); }

    /** The head and tail ids of every ring. */
    static List<String> ids(Collection<String> rings) {
        var ids = new ArrayList<String>(2 * rings.size());
        for (String ring : rings) {
            ids.add(headId(ring));
            ids.add(tailId(ring));
        }
        return ids;
    }

    /** Matches the head and tail of every ring whose name starts with {@code ringPrefix}. */
    static Document prefixFilter(String ringPrefix) {
        return new Document("_id", new Document("$in", List.of(
                Pattern.compile("^" + Pattern.quote(headId(ringPrefix))), Pattern.compile("^" + Pattern.quote(tailId(ringPrefix))))));
    }

    /** The documents of a ring that has never been written, created together. */
    static List<Document> initial(String ring, Document appendFence) {
        var head = headKey(ring).append(LARGEST_SEQUENCE, -1L);
        if (appendFence != null) head.append(MongoSrsAppendFences.FIELD, appendFence);
        return List.of(head, emptyTail(ring));
    }

    static Document emptyTail(String ring) { return tailKey(ring).append(TRIMMED_THROUGH, -1L); }

    /** One ring's bounds through exact {@code _id} point reads; null when the ring has neither document. */
    static SrsLogBounds read(Function<Document, Document> find, String ring) {
        return decode(exact(find.apply(headKey(ring)), headId(ring)), exact(find.apply(tailKey(ring)), tailId(ring)));
    }

    /** A collating collection can answer an exact {@code _id} filter with another ring's document. */
    private static Document exact(Document row, String id) {
        if (row != null && !id.equals(row.get("_id"))) throw unreadable();
        return row;
    }

    /** One ring's bounds in one query of this session; null when the ring has neither document. */
    static SrsLogBounds read(ClientSession session, MongoCollection<Document> bounds, String ring) {
        var pairs = new Pairs(List.of(ring));
        for (var row : bounds.find(session, new Document("_id", new Document("$in", pairs.ids()))).limit(3)) {
            if (!pairs.add(row)) throw unreadable();
        }
        return pairs.bounds().get(ring);
    }

    /**
     * As above, sharing the rows of {@code facts} when the caller has them. A pair they lack is fetched in one query that
     * {@code facts} keep when it finds exactly both documents; otherwise the query above decides, with its own checks.
     * Like that query, two rows need no liveness check between them.
     */
    static SrsLogBounds read(MongoSrsReadFacts facts, ClientSession session, MongoDatabase database, String ring) {
        var bounds = SystemCollections.SRS_LOG_BOUNDS.on(database);
        if (facts == null || !facts.prefetchExactIds(SystemCollections.SRS_LOG_BOUNDS, ids(List.of(ring)), () -> {}))
            return read(session, bounds, ring);
        return read(filter -> MongoSrsReadFacts.find(facts, session, database, SystemCollections.SRS_LOG_BOUNDS, filter), ring);
    }

    /** Whether either document of the ring is stored, so that a half pair also counts as a used ring. */
    static boolean anyStored(ClientSession session, MongoCollection<Document> bounds, String ring) {
        return bounds.find(session, new Document("_id", new Document("$in", List.of(headId(ring), tailId(ring)))))
                .projection(new Document("_id", 1)).first() != null;
    }

    /** Null when both are absent; a pair with only one document is unreadable. */
    static SrsLogBounds decode(Document head, Document tail) {
        if (head == null && tail == null) return null;
        if (head == null || tail == null || !validHead(head) || !validTail(tail)) throw unreadable();
        return bounds(head.getLong(LARGEST_SEQUENCE), tail);
    }

    /**
     * The retired prefix of a stored tail, without its ring's head. The tail is checked as decode checks it, against
     * the smallest largest sequence it allows; comparing it with the head needs both documents from one snapshot.
     */
    static long trimmedThrough(Document tail) {
        if (!validTail(tail)) throw unreadable();
        return bounds(Math.max(-1L, tail.getLong(TRIMMED_THROUGH)), tail).trimmedThrough();
    }

    private static SrsLogBounds bounds(long largest, Document tail) {
        long trimmed = tail.getLong(TRIMMED_THROUGH);
        try {
            if (tail.containsKey(MAX_TRIMMED_EVENT_TIME)) {
                return new SrsLogBounds(largest, trimmed, tail.getLong(MAX_TRIMMED_EVENT_TIME), tail.getBoolean(TRIMMED_TIME_COMPLETE));
            }
            return new SrsLogBounds(largest, trimmed);
        } catch (IllegalArgumentException invalid) { throw unreadable(); }
    }

    private static boolean validHead(Document head) {
        var keys = head.keySet();
        return head.get(LARGEST_SEQUENCE) instanceof Long && (keys.equals(Set.of("_id", LARGEST_SEQUENCE))
                || keys.equals(Set.of("_id", LARGEST_SEQUENCE, MongoSrsAppendFences.FIELD))
                        && MongoSrsAppendFences.validStamp(head.get(MongoSrsAppendFences.FIELD)));
    }

    private static boolean validTail(Document tail) {
        var keys = new HashSet<>(tail.keySet());
        if (keys.remove(LAST_RETIRED_TIME) && tail.get(LAST_RETIRED_TIME) != null
                && !(tail.get(LAST_RETIRED_TIME) instanceof Long)) return false;
        if (keys.contains(MAX_TRIMMED_EVENT_TIME) || keys.contains(TRIMMED_TIME_COMPLETE)) {
            if (!(tail.get(MAX_TRIMMED_EVENT_TIME) instanceof Long)
                    || !(tail.get(TRIMMED_TIME_COMPLETE) instanceof Boolean)) return false;
            keys.remove(MAX_TRIMMED_EVENT_TIME);
            keys.remove(TRIMMED_TIME_COMPLETE);
        }
        return keys.equals(Set.of("_id", TRIMMED_THROUGH)) && tail.get(TRIMMED_THROUGH) instanceof Long;
    }

    static TapstateException unreadable() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "srs-log", "field", "bounds"), null);
    }

    /** Collects the documents of a known set of rings, refusing one of another ring and a repeated one. */
    static final class Pairs {
        private final Map<String, String> headRings = new HashMap<>();
        private final Map<String, String> tailRings = new HashMap<>();
        private final Map<String, Document> heads = new HashMap<>();
        private final Map<String, Document> tails = new HashMap<>();

        Pairs(Collection<String> rings) {
            for (String ring : rings) {
                headRings.put(headId(ring), ring);
                tailRings.put(tailId(ring), ring);
            }
        }

        List<String> ids() {
            var ids = new ArrayList<String>(headRings.keySet());
            ids.addAll(tailRings.keySet());
            return ids;
        }

        boolean add(Document row) {
            Object id = row.get("_id");
            String ring = headRings.get(id);
            if (ring != null) return heads.putIfAbsent(ring, row) == null;
            ring = tailRings.get(id);
            return ring != null && tails.putIfAbsent(ring, row) == null;
        }

        /** Whether every ring has both of its documents. */
        boolean complete() { return heads.size() == headRings.size() && tails.size() == tailRings.size(); }

        /** The bounds of every ring with both documents; a ring with only one is unreadable. */
        Map<String, SrsLogBounds> bounds() {
            var rings = new HashSet<>(heads.keySet());
            rings.addAll(tails.keySet());
            var result = new HashMap<String, SrsLogBounds>();
            for (String ring : rings) result.put(ring, decode(heads.get(ring), tails.get(ring)));
            return Map.copyOf(result);
        }
    }
}
