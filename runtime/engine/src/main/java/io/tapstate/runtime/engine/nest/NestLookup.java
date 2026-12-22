package io.tapstate.runtime.engine.nest;

import com.hazelcast.partition.PartitionAware;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Where the rows one level points at are kept: one entry per row, keyed by what identifies that row, and
 * holding the row's fields and nothing else. It is not a second copy of anything - it is the only copy
 * this tree keeps of that table, which is why a row referred to by ten thousand documents is stored once.
 *
 * <p>It is deliberately not a {@link NestVertex}. A vertex holds assembly - what has been gathered under
 * one key of it, and what is still waiting - and is read and written by the one processor that owns the
 * partition. This holds no assembly at all, is written by one vertex and read by another, and takes no
 * parking area because nothing here ever moves between documents.
 *
 * <p>{@code partitionKey} names the columns on the referred-to row that identify it, in the order the
 * embed's {@code on} map wrote them. The level pointing at it reads the matching columns of its own row in
 * that same order, so the two sides build the same key without either having to know the other's table.
 *
 * <p>The next three components describe the other side of the reference - the level doing the pointing -
 * and are here because that level's rows are delivered a second time, to record which of them point at
 * what. {@code referrerAlias} is the stream they arrive on, {@code referenceFields} the columns of their
 * own rows holding the reference, and {@code referrerIdentity} what identifies one of them. That second
 * delivery leaves from where the first one does and never passes through the vertex assembling documents,
 * which is what keeps the graph free of a cycle.
 *
 * <p>{@code referrerPathId} and {@code touchOrdinal} are the address word of an edit is sent to: the level
 * doing the pointing, whose vertex is where that word lands, and which of its inbound edges carries it.
 * Both are settled while the tree is compiled, so nothing on a member works out where to send to - a graph
 * drawn from one answer and read with another would deliver every word to the wrong handling.
 *
 * <p>{@code alternative} marks a lookup that files rows under one of an embed's {@code orOn} alternatives
 * rather than under what identifies them. Such a key is an ordinary column: it can be null on many rows and
 * it can be edited. A null never matches - it is neither filed nor registered, so the rows sharing it do not
 * all wake each other - and an edit is followed by taking the row out from under the value it left, which
 * needs the earlier row and is only done where the source sends one. {@code rowIdentity} names what does
 * identify a row there, so a departure removes the entry only while it still holds that same row.
 *
 * <p><b>Taking a record back out needs the row an update replaces, and that is a requirement on the
 * source rather than a switch here.</b> Recording where a row points needs only the row; knowing which
 * entry to take it out of needs where it pointed before, which is on the earlier row and nowhere else. So
 * the pointing stream's rows are delivered a second time for every referenced embed, keyed by what they
 * pointed at before, and a source that sends no earlier row is refused rather than quietly leaving the
 * record to grow.
 */
public record NestLookup(
        List<String> pathId,
        String alias,
        String name,
        String mapName,
        List<String> partitionKey,
        String referrerAlias,
        List<String> referenceFields,
        List<String> referrerIdentity,
        List<String> referrerPathId,
        int touchOrdinal,
        boolean alternative,
        List<String> rowIdentity) implements Serializable {

    /**
     * How many buckets the identities pointing at one row are spread over.
     *
     * <p>Sized so a row sitting on the fanout limit still leaves an order of magnitude of headroom inside
     * any single entry, while a row pointed at three times costs three entries rather than sixty-four -
     * an empty bucket is never written, so a generous count costs nothing at the small end, and that is
     * what allows it to be generous. Reads count bounded groups of pages before walking
     * the occupied buckets in stable order.
     *
     * <p><b>A constant rather than a setting, and that is a decision rather than an omission.</b> A bucket
     * number is computed when an identity is filed and computed again when it is looked for, so changing
     * the count changes every number: what was written under the old one is not wrong, it is unreachable,
     * and nothing reports that. A knob whose every turn silently abandons the index is worse than no knob,
     * so what could have been configured is fixed here for the life of the namespace instead.
     */
    public static final int BUCKETS = 64;

    /**
     * What a row that has been deleted is left filed as, rather than taking the entry out.
     *
     * <p><b>Absent and gone have to be different answers, because the document does different things with
     * them.</b> Either way the field is not rendered - there is nothing to render - but a document pointing
     * at a row that has not arrived waits, and one pointing at a row that has been deleted goes. Take the
     * entry out and the two become one reading, and whichever meaning it is given is wrong for the other
     * half: documents sent without a row that was merely late, or documents held for ever on a row whose
     * arrival is in the past.
     *
     * <p>An empty row says it, needing no second kind of value in the namespace. Nothing else can be one: a
     * row is filed under the columns identifying it, read off the row itself, so a live one always carries
     * at least those - and a row whose identifying columns are all absent is filed under a key of nulls,
     * which no document ever asks for.
     */
    public static Map<String, Object> gone() {
        return new LinkedHashMap<>();
    }

    /** A lookup filing rows under what identifies them, which is every lookup not made for an alternative. */
    public NestLookup(List<String> pathId, String alias, String name, String mapName, List<String> partitionKey,
            String referrerAlias, List<String> referenceFields, List<String> referrerIdentity,
            List<String> referrerPathId, int touchOrdinal) {
        this(pathId, alias, name, mapName, partitionKey, referrerAlias, referenceFields, referrerIdentity,
                referrerPathId, touchOrdinal, false, List.of());
    }

    public NestLookup {
        Objects.requireNonNull(alias, "alias");
        rowIdentity = rowIdentity == null ? List.of() : List.copyOf(rowIdentity);
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(mapName, "mapName");
        Objects.requireNonNull(referrerAlias, "referrerAlias");
        pathId = List.copyOf(pathId);
        partitionKey = List.copyOf(partitionKey);
        referenceFields = List.copyOf(referenceFields);
        referrerIdentity = List.copyOf(referrerIdentity);
        referrerPathId = List.copyOf(referrerPathId);
        if (partitionKey.isEmpty()) {
            throw new IllegalArgumentException("lookup " + name + " has nothing to key rows by");
        }
        if (referenceFields.size() != partitionKey.size()) {
            throw new IllegalArgumentException("lookup " + name + " keys rows by " + partitionKey.size()
                    + " column(s) but reads the reference out of " + referenceFields.size());
        }
        if (referrerIdentity.isEmpty()) {
            throw new IllegalArgumentException(
                    "lookup " + name + " has nothing to identify the rows pointing at it by");
        }
    }

    /** Persist the selected row identity, relation and fields required for a later departure. */
    public Map<String, Object> selection(Map<String, Object> row, List<String> replicaKey) {
        if (row.isEmpty() || alternative && rowIdentity.isEmpty()) return row;
        var projection = new LinkedHashMap<String, Object>();
        for (String field : replicaKey) projection.put(field, row.get(field));
        for (String field : rowIdentity) projection.put(field, row.get(field));
        for (String field : partitionKey) projection.put(field, row.get(field));
        return projection;
    }

    /** A current replica row can have moved since this relation selected it. */
    public boolean matchesRelation(Object relation, Map<String, Object> row) {
        return relation.equals(NestKeys.valuesOf(row, partitionKey, mapName));
    }

    /** Compare independent identities only within one bounded replica observation. */
    public void checkSelection(Map<String, Object> held, Map<String, Object> incoming,
            List<String> physicalKey, String table) {
        if (alternative || held == null || held.isEmpty() || physicalKey.isEmpty()) return;
        var previous = NestKeys.valuesOf(held, physicalKey, mapName);
        var next = NestKeys.valuesOf(incoming, physicalKey, mapName);
        if (previous.contains(null) || next.contains(null) || previous.equals(next)) return;
        throw new io.tapstate.core.common.TapstateException(NestError.ROW_KEY_COLLISION, Map.of(
                "alias", alias, "table", table, "path", NestTopology.render(pathId),
                "fields", String.join(", ", partitionKey)), null);
    }

    /**
     * The namespace holding which identities point at each row, beside the one holding the rows
     * themselves. Suffixed off the same name for the reason parking is: the two belong to one level and
     * are taken down together, so deriving one from the other is what stops a rename leaving half of it
     * standing under a name nothing looks at again.
     */
    public String referencesMapName() {
        return mapName + ".refs";
    }

    /**
     * Which bucket the identity {@code referrer} is filed in. Taken off the text of the identity rather
     * than off its own hash: these entries outlive the process that wrote them, so the same identity has
     * to reach the same bucket on the member filing it, on the member reading it back, and after a restart
     * on a different build. A string's hash is specified to the bit and answers the same everywhere; the
     * hash of a list of whatever a source happened to put in a column is not.
     */
    public static int bucketOf(List<Object> referrer) {
        return Math.floorMod(spread(String.valueOf(referrer).hashCode()), BUCKETS);
    }

    /**
     * Stirs a hash so that every bit of it reaches the few this is taken apart by. A string's own hash
     * carries most of its information high up, and identities that are consecutive numbers - which is what
     * most tables key on - come out of it in clusters: measured over a hundred thousand of them, the
     * fullest bucket held 2.25 times its share before this and 1.06 times after. The headroom the bucket
     * count was chosen for is measured against the even share, so a hash that misses it by twice spends
     * that headroom before anything else does.
     *
     * <p>Written out rather than reached for, because it has to answer the same on every build for as long
     * as the entries live: this is arithmetic on a specified hash and stays put, where a library's
     * spreading function is free to change and would silently re-file the whole index if it did.
     */
    private static int spread(int hash) {
        int mixed = hash ^ (hash >>> 16);
        mixed *= 0x85ebca6b;
        mixed ^= mixed >>> 13;
        mixed *= 0xc2b2ae35;
        return mixed ^ (mixed >>> 16);
    }

    /** The entry one bucket of the identities pointing at {@code referenced} is filed under. */
    public static At bucketKey(List<Object> referenced, int bucket) {
        return new At(referenced, bucket);
    }

    /**
     * Where one bucket of the identities pointing at a row is kept: that row's own key, and which bucket.
     *
     * <p><b>Placed by the row it belongs to rather than by its own bucket number.</b> Every bucket of a row
     * is read by the processor that row was routed to, so buckets scattered by their own hash are fetched
     * from across the cluster to answer a change that arrived locally - on every edit of the pointed-at
     * row, and again on every row that starts or stops pointing at it. Saying which key places this hands
     * all of them to the member already holding the row, and costs nothing: the placement is read off the
     * key before it is serialized, so no caller has to know about it and no entry has to be told twice.
     *
     * <p><b>The identity is copied into one kind of list on the way in, and that is load-bearing.</b> What
     * places an entry is the bytes its key serializes to, not its equality, so the same identity arriving
     * once as a fixed list and once as a wrapped one would be two entries on two partitions - and both
     * would look right from every angle except a count of what the row is pointed at by. The flat key this
     * replaced got that for free by building its own list; holding a caller's, this has to do it.
     *
     * <p>Named in the layer behind the map exactly as that flat key was - the values, then the bucket, then
     * the letters naming their kinds - so nothing already written under one has to be found again.
     */
    public record At(List<Object> referenced, int bucket) implements PartitionAware<List<Object>>, Serializable {

        private static final long serialVersionUID = 1L;

        public At {
            referenced = Collections.unmodifiableList(new ArrayList<>(referenced));
        }

        @Override
        public List<Object> getPartitionKey() {
            return referenced;
        }

        /**
         * The flat key this replaced: the identity's values with the bucket number after them.
         *
         * <p>Kept because it is how the layer behind the map names this entry. A name is built by naming
         * the kind of every value in a key and there is no kind for a key nested inside another, so a
         * name taken off this record directly would be refused - and it would be refused the first time a
         * bucket had to be read back from the cold layer rather than when it was written. Flattening also
         * stays injective, because the number of columns identifying a row is fixed for a namespace,
         * which makes the last value the bucket in every key of it.
         */
        List<Object> flattened() {
            List<Object> flat = new ArrayList<>(referenced.size() + 1);
            flat.addAll(referenced);
            flat.add(bucket);
            return Collections.unmodifiableList(flat);
        }
    }
}
