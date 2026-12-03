package io.tapstate.runtime.engine.nest;

import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.engine.ReplayFloor;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;

/** In-memory scheduling for already offered releases. Durable state still owns recovery. */
final class ReleaseSweep {
    private final Set<Object> ready = new LinkedHashSet<>();
    private final Map<Object, Map<String, SourceOrder>> blocked = new LinkedHashMap<>();
    private final Map<String, NavigableMap<SourceOrder, Set<Object>>> byChain = new LinkedHashMap<>();

    void register(Object key) {
        remove(key);
        ready.add(key);
    }

    void await(Object key, Check check) {
        if (check.deferred) {
            register(key);
        } else if (!check.blockers.isEmpty()) {
            blocked.put(key, check.blockers);
            check.blockers.forEach((chain, order) -> byChain.computeIfAbsent(chain, ignored -> new TreeMap<>())
                    .computeIfAbsent(order, ignored -> new LinkedHashSet<>()).add(key));
        }
    }

    boolean pending() {
        return !ready.isEmpty() || !byChain.isEmpty();
    }

    List<Object> takeReady(ReplayFloor floor) {
        byChain.forEach((chain, waiting) -> floor.of(chain).ifPresent(order ->
                waiting.headMap(order, false).values().forEach(ready::addAll)));
        List<Object> keys = List.copyOf(ready);
        keys.forEach(this::remove);
        return keys;
    }

    void remove(Object key) {
        ready.remove(key);
        var held = blocked.remove(key);
        if (held == null) return;
        held.forEach((chain, order) -> {
            var waiting = byChain.get(chain);
            var keys = waiting.get(order);
            keys.remove(key);
            if (keys.isEmpty()) waiting.remove(order);
            if (waiting.isEmpty()) byChain.remove(chain);
        });
    }

    static final class Check {
        // Each release contributes its first blocking chain. For several releases on the same
        // chain, the earliest boundary is when any of them could first become reclaimable.
        private final Map<String, SourceOrder> blockers = new LinkedHashMap<>();
        private boolean deferred;

        void block(String chain, SourceOrder order) {
            blockers.merge(chain, order, (first, second) -> first.compareTo(second) <= 0 ? first : second);
        }

        void defer() { deferred = true; }
    }
}
