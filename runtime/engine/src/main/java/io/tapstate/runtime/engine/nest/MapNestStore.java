package io.tapstate.runtime.engine.nest;

import com.hazelcast.map.EntryProcessor;
import com.hazelcast.map.IMap;
import com.hazelcast.map.LocalMapStats;
import io.tapstate.runtime.engine.ProtectedMap;
import java.io.Serializable;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * A nest store over one distributed map - the map the vertex's own name resolves to.
 *
 * <p>What this buys over keeping the entries in the store object is that the entries stop belonging to the
 * object. A processor is built again on every restart and once per parallel instance, and each of those
 * builds its own store; when the name is what identifies the state, all of them address the same entries and
 * a restart resumes instead of beginning empty.
 *
 * <p>Two of the three calls deliberately use the form that does not hand back what was there before.
 * A write returns the previous value if asked, and the previous value here is a whole document that nobody
 * reads - asking for it would pay a full serialization of it on every single write. The same holds for
 * removal. Reading the map is the only place a value is meant to travel.
 *
 * <p><b>A write is carried to its key rather than put across the map.</b> Putting a state serializes the
 * whole assembled document every time; handing it to the key it belongs to serializes none of it, because
 * the key is on the member the write is made from and what travels is a reference. Measured on both:
 * carried, a write costs nothing that grows with the document, where a put costs one full copy of it and
 * so grows with every row the document has ever absorbed. The single exception is a write onto a key a
 * read has just found nothing under, where the copy buys back a round trip nothing reads - see the write
 * that takes that word.
 *
 * <p>It is a whole state that is carried, not a description of what changed in it, so a write still
 * replaces what was there in one step: nothing is left half-applied by a write that fails partway. Getting
 * to no copy at all would mean the state never leaving its partition, which is a different shape of
 * operator than this one.
 *
 * <p>This holds a live map and is therefore built on the member that will use it, never carried to one. It
 * is left plainly non-serializable rather than hiding the field, so that carrying one fails loudly at the
 * moment it is carried instead of arriving with its state silently gone.
 */
final class MapNestStore<S> implements NestStore<S> {

    private static final long serialVersionUID = 1L;

    /** Waits out the cluster refusing an operation on it, one operation at a time, as every operator state does. */
    private final ProtectedMap<Object, S> map;
    private final NestStateStats stats;
    private final NestStateGauge gauge;
    // The member rebuilds these writers with the live map when a processor is created.
    private final transient NestStateMapStore rootWriter;
    private final transient NestStateMapStore resolverWriter;
    private boolean keyPublisherBound;
    private long publishedGroups;
    private long publishedWeight;
    private long publishedEvictions;

    MapNestStore(IMap<Object, S> map) {
        this(map, null, NestStateGauge.NONE);
    }

    MapNestStore(IMap<Object, S> map, NestStateStats stats, NestStateGauge gauge) {
        this(map, stats, gauge, null);
    }

    MapNestStore(IMap<Object, S> map, NestStateStats stats, NestStateGauge gauge, NestStateMapStore rootWriter) {
        this(map, stats, gauge, rootWriter, null);
    }

    MapNestStore(IMap<Object, S> map, NestStateStats stats, NestStateGauge gauge, NestStateMapStore rootWriter,
            NestStateMapStore resolverWriter) {
        this.rootWriter = rootWriter;
        this.resolverWriter = resolverWriter;
        this.map = ProtectedMap.of(Objects.requireNonNull(map, "map"));
        this.stats = stats;
        this.gauge = Objects.requireNonNull(gauge, "gauge");
    }

    boolean batchesRoots() { return rootWriter != null; }

    // Only the durable store runs on the I/O thread. Both the protected map and Jet metrics
    // belong to the processor, which publishes the replacement after the write completes.
    void persistSnapshot(Map<Object, ?> states, Map<Object, byte[]> encoded) {
        rootWriter.storeStates(states, encoded);
    }

    void publishSnapshot(Map<Object, S> states) {
        states.keySet().forEach(ignored -> countWrite());
        map.setAll(states);
        publishReading();
    }

    @Override public boolean batchesResolverState() { return resolverWriter != null; }

    @Override
    public S load(Object key) {
        countAccess();
        if (stats != null) stats.readKeys(map.getName(), 1);
        S state = map.get(key);
        publishReading();
        return state;
    }

    /**
     * One reach for however many keys were asked for, which is what makes resolving a document's references
     * cost the same whether it holds one or two hundred. {@code getAll} is the map's own batch: it groups
     * the keys by the member owning them and asks each once, so this is one trip per member rather than one
     * per key - and where the entries are not resident, the layer behind the map is asked for the whole
     * missing set at once too.
     *
     * <p>Counted as a single access for the same reason it is made as one. Counting per key would report a
     * batch of two hundred as two hundred reaches and hide the very thing the batch was for.
     */
    @Override
    public Map<Object, S> loadAll(Collection<Object> keys) {
        if (keys.isEmpty()) {
            return Map.of();
        }
        countAccess();
        Set<Object> distinct = new LinkedHashSet<>(keys);
        if (stats != null) stats.readKeys(map.getName(), distinct.size());
        Map<Object, S> loaded = map.getAll(distinct);
        publishReading();
        return loaded;
    }

    /**
     * Leaves the namespace's current readings, after whatever changed them. Every state operation does it,
     * rather than a sample taken on a clock: how full the state is only ever changes when one of these
     * runs, so a reading left by the last of them is current for as long as no further one happens - where
     * a clock would leave a burst that filled the state and then went quiet reported at whatever it held
     * before the burst, which is the one moment an alarm on it needed to fire.
     *
     * <p>Affordable per operation because none of the four costs a round trip. The count of keys is the
     * map's own local reckoning rather than its cluster-wide size, which is a field read instead of an
     * operation - and on a member holding all of a pipeline's partitions the two are the same number.
     */
    private void publishReading() {
        if (stats == null) {
            return;
        }
        String namespace = map.getName();
        NestStateStats.Counted counted = stats.counted(namespace);
        LocalMapStats local = map.getLocalMapStats();
        gauge.reading(namespace, local.getOwnedEntryCount(), counted.accesses(), counted.backfills(),
                counted.backfillNanos() / 1_000_000L, counted.pendingHighWater());
        if (!keyPublisherBound) {
            stats.publishKeys(namespace, gauge.keyPublisher(namespace));
            keyPublisherBound = true;
        } else stats.refreshKeys(namespace);
        long weighed = stats.weightObservations(namespace);
        if (weighed != publishedWeight) {
            var weight = stats.weight(namespace);
            if (weight != null) {
                gauge.weightReading(namespace, weight);
                publishedWeight = weighed;
            }
        }
        long evictions = local.getEvictionCount();
        if (stats.commitGroups(namespace) != publishedGroups || evictions != publishedEvictions) {
            var commits = stats.commits(namespace);
            if (commits != null) {
                gauge.commitReading(namespace, commits, evictions);
                publishedGroups = commits.groups();
                publishedEvictions = evictions;
            }
        }
    }

    /**
     * Counts documents this level sent, per namespace rather than per store for the reason {@link #holding}
     * gives, and leaves the reading at once: the count changes only here, and a document is the moment a
     * reader watching a load wants it to move.
     */
    @Override
    public void folded(long nanos) {
        if (stats != null) {
            stats.folded(map.getName(), nanos);
        }
    }

    @Override
    public void rendered(long documents) {
        if (stats != null && documents > 0) {
            String namespace = map.getName();
            stats.rendered(namespace, documents);
            var counted = stats.counted(namespace);
            gauge.rootsReading(namespace, counted.rootsRendered(), counted.countingSinceMillis());
        }
    }

    /**
     * Keeps the deepest a key of this namespace has been reported holding, for the next reading to carry
     * out. Counted per namespace rather than per store: a vertex runs as several instances over one name,
     * and a mark held by whichever instance saw it would report the queue of one of them as the level's.
     */
    @Override
    public void holding(long pending) {
        if (stats != null) {
            stats.holding(map.getName(), pending);
        }
    }

    @Override
    public void save(Object key, S state) {
        countWrite();
        if (rootWriter == null) {
            map.executeOnKey(key, new Carried<>(state));
        } else {
            rootWriter.store(key, state);
            map.set(key, state);
        }
        publishReading();
    }

    /**
     * The same write onto a key a read has just found nothing under, put across the map rather than carried
     * to it. <b>It is the one place a put is the cheaper of the two</b>, and what decides it is what a
     * carried write is handed: an entry processor is given the current entry, so on a key that is not
     * resident the substrate fetches it from the layer behind the map before the processor runs - and this
     * processor overwrites what it is handed without reading it. Measured, a root row arriving where nothing
     * was held cost two trips behind the map in the one event, of which the second carried nothing anybody
     * read.
     *
     * <p>A put makes no such fetch, and pays one serialization and one deserialization of the state for it.
     * That trade is a loss on an ordinary write, which is why it is banned everywhere else: a document grows
     * with every row it has ever absorbed, and writes happen per event where first touches do not. It is not
     * a loss here. Nothing was held under this key, so the state being written holds only what the drain
     * that reached it brought - the smallest this key's state will be - and what the copy replaces is a
     * round trip to another process.
     *
     * <p>Both forms replace whatever is under the key, so a caller wrong about the word pays a copy it did
     * not need or a trip it could have avoided, and never a value.
     */
    @Override
    public void save(Object key, S state, boolean nothingHeldThere) {
        if (!nothingHeldThere || rootWriter != null) {
            save(key, state);
            return;
        }
        countWrite();
        map.set(key, state);
        publishReading();
    }

    /** Callers bound independent replacement waves; owned subtree handovers keep their carried writes. */
    @Override
    public void saveAll(Map<Object, S> states, Set<Object> firstFilings) {
        saveAllEncoded(states, firstFilings, Map.of());
    }

    @Override
    public void saveAllEncoded(Map<Object, S> states, Set<Object> firstFilings, Map<Object, byte[]> encoded) {
        if (states.isEmpty()) return;
        if (states.size() == 1) {
            Map.Entry<Object, S> only = states.entrySet().iterator().next();
            if (rootWriter != null && encoded.containsKey(only.getKey())) {
                countWrite();
                rootWriter.storeStates(states, encoded);
                map.set(only.getKey(), only.getValue());
                publishReading();
            } else {
                save(only.getKey(), only.getValue(), firstFilings.contains(only.getKey()));
            }
            return;
        }
        states.keySet().forEach(ignored -> countWrite());
        if (resolverWriter != null) {
            storeAndPublishResolverBatch(states);
            publishReading();
            return;
        }
        if (rootWriter != null) rootWriter.storeStates(states, encoded);
        map.setAll(states);
        publishReading();
    }

    private void storeAndPublishResolverBatch(Map<Object, S> states) {
        resolverWriter.storeResolverStates(states);
        // Publish only after the durable transaction, without invoking MapStore a second time.
        for (var state : states.entrySet()) {
            map.putTransient(state.getKey(), state.getValue());
        }
    }

    /**
     * Grows the set at its own key rather than across the map, the same way a state is written: what
     * travels is the one element being added, so registering a row costs the same whether it is the first
     * to point at that row or the thousandth. One reach, not the read-then-write pair the default is.
     */
    boolean addToHead(Object key, Set<Object> additions) {
        countWrite();
        boolean accepted = map.executeOnKey(key, new AddToHead<>(additions));
        publishReading();
        return accepted;
    }

    private record AddToHead<S>(Set<Object> additions) implements EntryProcessor<Object, S, Boolean> {
        @Override @SuppressWarnings("unchecked")
        public Boolean process(Map.Entry<Object, S> entry) {
            Set<Object> held = (Set<Object>) entry.getValue();
            if (held instanceof NestReferencePages.Split) return false;
            var grown = held == null ? new LinkedHashSet<>() : new LinkedHashSet<>(held);
            if (!grown.addAll(additions)) return true;
            if (!NestReferencePages.fits(grown)) return false;
            entry.setValue((S) grown);
            return true;
        }

        @Override public EntryProcessor<Object, S, Boolean> getBackupProcessor() { return null; }
    }

    @Override
    public void add(Object key, Object element) {
        countWrite();
        map.executeOnKey(key, new Grown<>(element));
        publishReading();
    }

    @Override
    public void addAll(Map<Object, Set<Object>> additions) {
        if (additions.isEmpty()) return;
        Map<Object, Set<Object>> snapshot = new LinkedHashMap<>();
        additions.forEach((key, elements) -> snapshot.put(key,
                Collections.unmodifiableSet(new LinkedHashSet<>(elements))));
        snapshot.keySet().forEach(ignored -> countWrite());
        // ADD-only union is idempotent across a partial protected retry. The lookup owns these keys
        // and cannot handle a later removal while this synchronous operation is still in progress.
        Map<Object, EntryProcessor<Object, S, Void>> mutations = new LinkedHashMap<>();
        snapshot.forEach((key, elements) -> mutations.put(key, new GrownBatch<>(Map.of(key, elements))));
        map.executeOnKeys(mutations);
        publishReading();
    }

    /**
     * Shrinks the set at its own key, the mirror of {@link #add} and one reach like it. The default reads
     * the set back to find out whether it holds the element - which is the read-then-write pair this whole
     * namespace is shaped to avoid, and it carries every identity in the set to do it.
     */
    @Override
    public void remove(Object key, Object element) {
        countWrite();
        map.executeOnKey(key, new Shrunk<>(element));
        publishReading();
    }

    @Override
    public void remove(Object key) {
        countWrite();
        if (rootWriter != null) rootWriter.delete(key);
        map.delete(key);
        publishReading();
    }

    /**
     * Asked of the map rather than remembered, and asked of its own local reckoning rather than of the
     * cluster: the local number is a field read where the cluster-wide one is an operation, and on a member
     * holding all of a pipeline's partitions the two are the same number anyway.
     *
     * <p><b>It counts what is resident, which is every key there is only while nothing is evicted.</b> That
     * is how these maps are configured and so it is exact as they stand. A namespace switched over to
     * evicting - trading speed for capacity - stops being counted completely by this: entries that have
     * gone to the layer behind the map are not resident and are not in the number, so what comes back is
     * how much is being held rather than how much exists. Anything reading this as a total has to know that
     * about the namespace it is reading it for.
     */
    @Override
    public long count() {
        return map.getLocalMapStats().getOwnedEntryCount();
    }

    /**
     * Counts one reach for the state, whichever kind it is. A write counts as much as a read because a
     * write can miss as thoroughly: a state carried to a key that is not in memory sends the substrate to
     * the layer behind first, exactly as a read does, so a ratio taken over reads alone would report more of
     * the reading served from memory than ever was. That is still true of every carried write; the one it
     * stopped being true of is the write onto a key a read has just found nothing under, which is put across
     * the map for exactly this reason and makes no trip at all.
     */
    private void countWrite() {
        countAccess();
        if (stats != null) stats.writeKeys(map.getName(), 1);
    }

    private void countAccess() {
        if (stats != null) stats.access(map.getName());
    }

    /**
     * Puts a state where its key already is. It answers nothing on purpose: whatever it answered would be
     * serialized on the way back, which is the cost being avoided in the first place.
     *
     * <p>It has no backup form. These maps keep no replica - the state is rebuildable from the source and
     * from what stands behind the map - so there is no second copy for one to be applied to.
     */
    private static final class Carried<S> implements EntryProcessor<Object, S, Void>, Serializable {

        private static final long serialVersionUID = 1L;

        private final S state;

        Carried(S state) {
            this.state = state;
        }

        @Override
        public Void process(Map.Entry<Object, S> entry) {
            entry.setValue(state);
            return null;
        }

        @Override
        public EntryProcessor<Object, S, Void> getBackupProcessor() {
            return null;
        }
    }

    /**
     * Adds one element to the set at a key, where the set already is. It answers nothing for the reason
     * {@link Carried} does not, and it has no backup form for the same reason either.
     *
     * <p>The set is replaced rather than mutated in place. What an entry processor is handed on an
     * object-format map is the stored instance itself, so adding to it directly would change what other
     * readers hold without the entry ever being written back - correct only by accident, and only until
     * the format or the layer behind the map changes underneath it.
     */
    private static final class Grown<S> implements EntryProcessor<Object, S, Void>, Serializable {

        private static final long serialVersionUID = 1L;

        private final Object element;

        Grown(Object element) {
            this.element = element;
        }

        @Override
        public Void process(Map.Entry<Object, S> entry) {
            grow(entry, Collections.singleton(element));
            return null;
        }

        @Override
        public EntryProcessor<Object, S, Void> getBackupProcessor() {
            return null;
        }
    }

    @SuppressWarnings("unchecked")
    private static <S> void grow(Map.Entry<Object, S> entry, Collection<?> additions) {
        Set<Object> held = (Set<Object>) entry.getValue();
        Set<Object> grown = held == null ? new LinkedHashSet<>() : new LinkedHashSet<>(held);
        if (grown.addAll(additions)) entry.setValue((S) grown);
    }

    private static final class GrownBatch<S> implements EntryProcessor<Object, S, Void>, Serializable {
        private static final long serialVersionUID = 1L;
        private final LinkedHashMap<Object, Set<Object>> additions = new LinkedHashMap<>();

        GrownBatch(Map<Object, Set<Object>> additions) {
            this.additions.putAll(additions);
        }

        @Override public Void process(Map.Entry<Object, S> entry) {
            grow(entry, additions.get(entry.getKey()));
            return null;
        }

        @Override public EntryProcessor<Object, S, Void> getBackupProcessor() {
            return null;
        }
    }

    /**
     * Takes one element out of the set at a key, and takes the entry with it once it holds nothing. The
     * same copy-then-replace as {@link Grown} and for the same reason, and it answers nothing and has no
     * backup form for the reasons {@link Carried} does not.
     */
    private static final class Shrunk<S> implements EntryProcessor<Object, S, Void>, Serializable {

        private static final long serialVersionUID = 1L;

        private final Object element;

        Shrunk(Object element) {
            this.element = element;
        }

        @Override
        @SuppressWarnings("unchecked")
        public Void process(Map.Entry<Object, S> entry) {
            Set<Object> held = (Set<Object>) entry.getValue();
            if (held == null || !held.contains(element)) {
                return null;
            }
            Set<Object> left = new LinkedHashSet<>(held);
            left.remove(element);
            entry.setValue(left.isEmpty() ? null : (S) left);
            return null;
        }

        @Override
        public EntryProcessor<Object, S, Void> getBackupProcessor() {
            return null;
        }
    }
}
