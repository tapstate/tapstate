package io.tapstate.runtime.engine.nest;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.MapLoaderLifecycleSupport;
import com.hazelcast.map.MapStore;
import io.tapstate.spi.store.KeyedStateStore;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

/**
 * The cold layer under one vertex's state map: what the map reads through to when a key it is asked for
 * is not in memory, and writes through to as that key is handled.
 *
 * <p>One of these serves one map, and its map name is the namespace it files under - so two vertices
 * cannot answer each other's keys in the store any more than they can in memory, and dropping one
 * pipeline's state does not touch another's.
 *
 * <p><b>It never lists its keys.</b> {@link #loadAllKeys()} answers with nothing, and the answer is an
 * empty collection rather than null: the substrate reads null as a fault while the map is starting, not
 * as an empty load, so the two differ by a crash. Listing them would be worse than useless - the map
 * would load the whole keyspace on the way up in order to serve the first event, which is the warm-up
 * this layer exists to remove. The port beneath offers no way to enumerate either, so this is the only
 * answer available rather than one that has to be remembered.
 */
final class NestStateMapStore implements MapStore<Object, Object>, MapLoaderLifecycleSupport {

    private final String namespace;
    private final String database;
    private final boolean scoped;

    /**
     * The layer this files under, and where a trip made here is counted. Neither can be handed in: the
     * substrate builds this rather than the code that wires the map, so both arrive at {@link #init},
     * which is the one thing the substrate offers a store built this way. Measured: a store reached
     * through a factory is <em>not</em> given the member by the awareness interface, only by this one,
     * and the difference is silent - counters that are simply never written.
     */
    private KeyedStateStore store;
    private NestStateIo stateIo;

    private NestStateStats stats;
    private NestStateIo.Committed committed = NestStateIo.Committed.NONE;

    NestStateMapStore(String namespace) {
        this(namespace, null);
    }

    NestStateMapStore(String namespace, String database) {
        this(namespace, database, false);
    }

    NestStateMapStore(String namespace, String database, boolean scoped) {
        this.scoped = scoped;
        this.namespace = Objects.requireNonNull(namespace, "namespace");
        this.database = database;
    }

    @Override
    public void init(HazelcastInstance member, Properties properties, String mapName) {
        boolean required = scoped || io.tapstate.runtime.engine.OperatorMapBindings.required(properties);
        var bindings = io.tapstate.runtime.engine.OperatorMapBindings.resolve(member, required);
        if (bindings != null) this.store = required ? bindings.initializingNest(namespace, database) : bindings.nest(namespace, database);
        else {
            var stores = NestStateMapStoreFactory.boundTo(member);
            String resolved = database == null ? stores.defaultDatabase() : database;
            this.store = stores.inDatabase(resolved).state();
        }
        bindIo(member, bindings);
    }

    static NestStateMapStore rootWriter(HazelcastInstance member, String namespace, Properties properties) {
        var bindings = io.tapstate.runtime.engine.OperatorMapBindings.resolve(member, true);
        if (!bindings.isRootNestState(namespace)) throw new IllegalStateException("root batch writer requires a root state map");
        String database = properties.getProperty(NestMaps.STATE_DATABASE_PROPERTY);
        var writer = new NestStateMapStore(namespace, database, true);
        writer.store = bindings.nest(namespace, database);
        writer.bindIo(member, bindings);
        return writer;
    }

    static NestStateMapStore resolverWriter(HazelcastInstance member, String namespace, Properties properties) {
        var bindings = io.tapstate.runtime.engine.OperatorMapBindings.resolve(member, true);
        var writer = new NestStateMapStore(namespace, properties.getProperty(NestMaps.STATE_DATABASE_PROPERTY), true);
        writer.store = bindings.nest(namespace, writer.database);
        if (!(writer.store instanceof io.tapstate.spi.store.NestReleaseStore releases)
                || !releases.supportsReleaseBatches()) return null;
        writer.bindIo(member, bindings);
        return writer;
    }

    private void bindIo(HazelcastInstance member, io.tapstate.runtime.engine.OperatorMapBindings bindings) {
        this.stats = NestStateStats.of(member);
        NestStateStats counted = this.stats;
        this.committed = new NestStateIo.Committed() {
            @Override
            public void group(long keys, long roundTrips, long nanos) {
                counted.committed(namespace, keys, roundTrips, nanos);
            }

            @Override
            public void sizes(java.util.Collection<byte[]> written) {
                counted.wrote(namespace, written);
            }
        };
        this.stateIo = new NestStateIo(store, namespace, bindings == null ? null : () -> bindings.isRootNestState(namespace), committed);
    }

    @Override
    public void destroy() {
    }

    /**
     * The state under {@code key}, from the layer behind the map. Every call is by definition a key that
     * was not in memory, which is what makes this the one place a miss can be counted at all: the map
     * serves a hit and a filled miss identically, so nothing above here can tell them apart.
     */
    @Override
    public Object load(Object key) {
        long began = System.nanoTime();
        String name = NestStateKeys.nameOf(key);
        byte[] bytes = stateIo.load(name);
        Object state = bytes == null ? null : decodeState(namespace, bytes);
        if (stats != null) {
            stats.backfill(namespace, System.nanoTime() - began);
            stats.coldKeys(namespace, 1);
        }
        return state;
    }

    /**
     * The keys of {@code keys} that the store has, asked for in one reach. It is only ever called with keys
     * the map already named, so it stays work over named keys and never becomes a scan.
     *
     * <p><b>One trip, and counted as one.</b> This used to ask the store per key, which made a batch read
     * cost as many trips as it had keys while every count above here still said one reach - the shape a
     * batch that has quietly become a loop always has. Measured on the two paths that use it, a batch of
     * forty identities cost forty trips and a wake-up reading sixty-four buckets cost twenty-nine.
     *
     * <p>The keys are carried both ways: the store is asked with the names the keys render to, and what
     * comes back is put under the key objects the caller passed, because that is what the map above files
     * entries by.
     */
    @Override
    public Map<Object, Object> loadAll(Collection<Object> keys) {
        if (keys.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> byName = new LinkedHashMap<>();
        for (Object key : keys) {
            byName.put(NestStateKeys.nameOf(key), key);
        }
        long began = System.nanoTime();
        Map<String, byte[]> found = stateIo.loadAll(byName.keySet());
        if (stats != null) {
            stats.backfill(namespace, System.nanoTime() - began);
            stats.coldKeys(namespace, byName.size());
        }
        Map<Object, Object> loaded = new LinkedHashMap<>();
        found.forEach((name, state) -> loaded.put(byName.get(name), decodeState(namespace, state)));
        return loaded;
    }

    /** Nothing, always - and an empty answer rather than a null one. See the class note. */
    @Override
    public Iterable<Object> loadAllKeys() {
        return List.of();
    }

    @Override
    public void store(Object key, Object value) {
        if (store instanceof io.tapstate.spi.store.NestReleaseStore releases
                && value instanceof ResolverState resolver) {
            byte[] originalKey = resolver.releases().isEmpty() ? null : toBytes(key);
            String storedKey = NestStateKeys.nameOf(key);
            byte[] bytes = toBytes(value);
            NestStateIo.commit(committed, List.of(bytes), () -> releases.saveWithRelease(namespace, storedKey, bytes, originalKey));
        } else stateIo.saveAll(Map.of(NestStateKeys.nameOf(key), toBytes(value)));
    }

    @Override
    public void storeAll(Map<Object, Object> map) {
        storeStates(map);
    }

    void storeStates(Map<?, ?> map) {
        storeStates(map, Map.of());
    }

    void storeStates(Map<?, ?> map, Map<Object, byte[]> encoded) {
        if (store instanceof io.tapstate.spi.store.NestReleaseStore
                && map.values().stream().anyMatch(ResolverState.class::isInstance)) {
            map.forEach(this::store);
            return;
        }
        Map<String, byte[]> states = new LinkedHashMap<>();
        map.forEach((key, value) -> {
            var bytes = encoded.get(key);
            states.put(NestStateKeys.nameOf(key), bytes == null ? toBytes(value) : bytes);
        });
        stateIo.saveAll(states);
    }

    void storeResolverStates(Map<?, ?> states) {
        var releases = (io.tapstate.spi.store.NestReleaseStore) store;
        var writes = new LinkedHashMap<String, io.tapstate.spi.store.NestReleaseStore.ReleaseWrite>();
        var values = new java.util.ArrayList<byte[]>(states.size());
        states.forEach((key, state) -> {
            var resolver = (ResolverState) state;
            byte[] bytes = toBytes(resolver);
            byte[] route = resolver.releases().isEmpty() ? null : toBytes(key);
            writes.put(NestStateKeys.nameOf(key), new io.tapstate.spi.store.NestReleaseStore.ReleaseWrite(bytes, route));
            values.add(bytes);
        });
        NestStateIo.commit(committed, values, () -> releases.saveAllWithRelease(namespace, writes));
    }

    @Override
    public void delete(Object key) {
        String storedKey = NestStateKeys.nameOf(key);
        NestStateIo.commit(committed, 1, () -> store.delete(namespace, storedKey));
    }

    @Override
    public void deleteAll(Collection<Object> keys) {
        keys.forEach(this::delete);
    }

    /**
     * The state as bytes. What is inside belongs to the operator that built it and is written the same
     * way it already travels between members, so the cold layer introduces no second shape that has to
     * be kept in step with the first. A state that cannot be written is a defect in the state class,
     * not something a user did, so it crashes bare.
     */
    private static byte[] toBytes(Object value) {
        if (!(value instanceof Serializable serializable)) {
            throw new IllegalArgumentException("nest state of type " + value.getClass().getName()
                    + " cannot be written to the state layer");
        }
        return StateWaveSize.encode(serializable);
    }

    static Object releaseKey(io.tapstate.spi.store.NestReleaseStore.PendingKey pending) {
        try {
            Object key = readObject(pending.routingKey());
            if (NestStateKeys.nameOf(key).equals(pending.stateKey())) return key;
        } catch (IOException | ClassNotFoundException | IllegalArgumentException malformed) {
            // Stored recovery coordinates must be readable without exposing their payload as a cause.
        }
        throw new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE,
                Map.of("id", pending.stateKey(), "field", "operator-release-key"), null);
    }

    static Object decodeState(String namespace, byte[] bytes) {
        try { return readObject(bytes); }
        catch (IOException | ClassNotFoundException malformed) {
            throw new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE,
                    Map.of("id",namespace,"field","operator-state"),null);
        }
    }

    private static Object readObject(byte[] bytes) throws IOException, ClassNotFoundException {
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            return in.readObject();
        }
    }

}
