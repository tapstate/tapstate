package io.tapstate.runtime.engine.nest;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Synchronous commit of independent root replacements. The caller releases outputs after the batch clears. */
final class RootStateBatch {
    private static final int MAX_KEYS = 16;
    private static final long WAIT_NANOS = TimeUnit.MILLISECONDS.toNanos(30);
    static final long MAX_BYTES = 4L * 1024 * 1024 - 16L * 1024;

    private final NestStore<RootAssembly> store;
    private final LongSupplier clock;
    private final boolean reuseEncoding;
    private final Map<Object, RootAssembly> states = new LinkedHashMap<>();
    private final Map<Object, byte[]> encoded = new LinkedHashMap<>();
    private long bytes;
    private long started;

    RootStateBatch(NestStore<RootAssembly> store, LongSupplier clock) {
        this.store = store;
        this.clock = clock;
        this.reuseEncoding = store instanceof MapNestStore<?> map && map.batchesRoots();
    }

    boolean pending() {
        return !states.isEmpty();
    }

    long deadline() {
        return started + WAIT_NANOS;
    }

    boolean due() {
        return pending() && clock.getAsLong() - deadline() >= 0;
    }

    boolean contains(Object key) {
        return states.containsKey(key);
    }

    /** Commit the earlier version before looking up the same root again. */
    void beforeRead(Object key) {
        if (contains(key) || due()) flush();
    }

    void add(Object key, RootAssembly state) {
        long arrival = clock.getAsLong();
        byte[] prepared = reuseEncoding ? StateWaveSize.encode(state) : null;
        long weight = (prepared == null ? StateWaveSize.of(state) : prepared.length) + 1024L;
        if (pending() && bytes + weight > MAX_BYTES) {
            // Settle the current replacement too so the caller can emit all queued output in order.
            flush();
            if (prepared == null) store.save(key, state);
            else store.saveAllEncoded(Map.of(key, state), Set.of(), Map.of(key, prepared));
            return;
        }
        if (!pending()) started = arrival;
        states.put(key, state);
        if (prepared != null) encoded.put(key, prepared);
        bytes += weight;
        if (states.size() == MAX_KEYS || bytes >= MAX_BYTES || due()) flush();
    }

    void flush() {
        if (!pending()) return;
        store.saveAllEncoded(states, Set.of(), encoded);
        states.clear();
        encoded.clear();
        bytes = 0;
    }
}
