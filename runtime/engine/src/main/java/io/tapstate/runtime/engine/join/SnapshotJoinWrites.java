package io.tapstate.runtime.engine.join;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.runtime.engine.OperatorMapBindings;
import io.tapstate.runtime.engine.ProtectedMap;
import io.tapstate.spi.store.KeyedStateStore;

import java.util.LinkedHashMap;
import java.util.Map;

/** Independent replacements under the sole snapshot writer, using the map's original CACHE binding. */
final class SnapshotJoinWrites<K, V> {
    static final int MAX_KEYS = 256;
    private static final int MAX_BYTES = 2 * 1024 * 1024;

    private final ProtectedMap<K, V> map;
    private final KeyedStateStore store;
    private final Map<String, byte[]> encoded = new LinkedHashMap<>();
    private final Map<K, V> values = new LinkedHashMap<>();
    private long bytes;

    SnapshotJoinWrites(HazelcastInstance member, ProtectedMap<K, V> map) {
        this.map = map;
        this.store = OperatorMapBindings.resolve(member, true).join(map.getName());
    }

    void add(K key, V value) {
        String id = JoinStateKeys.nameOf(key);
        byte[] payload = JoinStateEncoding.encode(map.getName(), value);
        long weight = payload.length + 3L * id.length();
        if (encoded.size() == MAX_KEYS || bytes + weight > MAX_BYTES) flush();
        encoded.put(id, payload);
        values.put(key, value);
        bytes += weight;
    }

    void flush() {
        if (encoded.isEmpty()) return;
        store.saveAll(map.getName(), encoded);
        // Publish absolute values only. A refused publication must never retry an append.
        values.forEach(map::putTransient);
        encoded.clear();
        values.clear();
        bytes = 0;
    }
}
