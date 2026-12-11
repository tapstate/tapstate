package io.tapstate.runtime.engine.nest;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import io.tapstate.spi.store.NestReleaseStore;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static io.tapstate.runtime.engine.nest.NestFixtures.at;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NestStateMapStoreReleaseTest {
    @Test
    @SuppressWarnings("unchecked")
    void aResolverBatchPublishesOnlyAfterItsStateAndReleaseMarkersCommit() {
        var cold = new ReleaseStore();
        var writer = open(cold);
        var published = new LinkedHashMap<Object, Object>();
        var hot = (IMap<Object, ResolverState>) Proxy.newProxyInstance(IMap.class.getClassLoader(),
                new Class<?>[]{IMap.class}, (proxy, method, args) -> {
                    assertThat(method.getName()).isEqualTo("putTransient");
                    assertThat(cold.releaseBatches).isEqualTo(1);
                    assertThat(cold.pendingReleases("nest.release", null)).hasSize(1);
                    published.put(args[0], args[1]);
                    return null;
                });
        var store = new MapNestStore<>(hot, null, NestStateGauge.NONE, null, writer);
        var key = List.of("pending");
        var waiting = new ResolverState();
        waiting.retainRelease(at(1), Map.of(), List.of(), 1);
        var states = Map.<Object, ResolverState>of(key, waiting, List.of("ordinary"), new ResolverState());
        Set<Object> firstFilings = Set.of();

        cold.refuseBatch = true;
        assertThatThrownBy(() -> store.saveAll(states, firstFilings))
                .isInstanceOf(IllegalStateException.class).hasMessage("resolver batch refused");
        assertThat(published).isEmpty();
        assertThat(cold.pendingReleases("nest.release", null)).isEmpty();

        cold.refuseBatch = false;
        store.saveAll(states, firstFilings);
        assertThat(published).containsExactlyInAnyOrderEntriesOf(states);
        assertThat(cold.releaseBatches).isEqualTo(1);
        assertThat(NestStateMapStore.releaseKey(cold.pendingReleases("nest.release", null).getFirst()))
                .isEqualTo(key);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void resolverReplacementKeepsItsRecoveryMarkerUntilTheHandoffIsEmpty(boolean batch) {
        var cold = new ReleaseStore();
        var map = open(cold);
        var key = List.of("pending");
        var state = new ResolverState();
        state.retainRelease(at(1), Map.of(), List.of(), 1);
        replace(map, key, state, batch);
        assertThat(((ResolverState) map.load(key)).releases()).hasSize(1);
        var pending = cold.pendingReleases("nest.release", null);
        assertThat(pending).hasSize(1);
        assertThat(NestStateMapStore.releaseKey(pending.getFirst())).isEqualTo(key);
        replace(map, key, new ResolverState(), batch);
        assertThat(((ResolverState) map.load(key)).releases()).isEmpty();
        assertThat(cold.pendingReleases("nest.release", null)).isEmpty();
        assertThat(cold.releaseWrites).isEqualTo(2);
    }

    @Test
    void temporalKeysFindTheirStateAndPendingHandoffAfterReopeningTheColdMap() {
        var cold = new ReleaseStore();
        var first = open(cold);
        var date = LocalDate.parse("2026-11-30");
        var time = LocalTime.parse("12:34:56.123456789");
        var local = LocalDateTime.of(date, time);
        var instant = Instant.parse("2026-11-30T12:34:56.123456789Z");
        var key = List.of(7L, date, time, local, instant);
        var anotherKey = List.of(7L, date, time, local, instant.plusNanos(1));
        var state = new ResolverState();
        state.retainRelease(at(1), Map.of(), List.of(), 1);
        first.store(key, state);
        first.store(anotherKey, Map.of("other", "state"));

        var reopened = open(cold);
        assertThat(((ResolverState) reopened.load(key)).releases()).hasSize(1);
        assertThat(reopened.loadAll(List.of(key, anotherKey))).containsOnlyKeys(key, anotherKey)
                .containsEntry(anotherKey, Map.of("other", "state"));
        assertThat(cold.pendingReleases("nest.release", null)).singleElement().satisfies(
                pending -> assertThat(NestStateMapStore.releaseKey(pending)).isEqualTo(key));
    }

    private static NestStateMapStore open(ReleaseStore cold) {
        var context = new ConcurrentHashMap<String, Object>();
        var member = (HazelcastInstance) Proxy.newProxyInstance(HazelcastInstance.class.getClassLoader(),
                new Class<?>[]{HazelcastInstance.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getUserContext")) return context;
                    throw new AssertionError("unexpected operation: " + method.getName());
                });
        NestStateMapStoreFactory.bindTo(member, cold);
        var map = new NestStateMapStore("nest.release");
        map.init(member, new Properties(), "nest.release");
        return map;
    }

    private static void replace(NestStateMapStore map, Object key, ResolverState state, boolean batch) {
        if (batch) map.storeAll(Map.of(key, state, "ordinary", Map.of("opaque", "state")));
        else map.store(key, state);
    }

    private static final class ReleaseStore implements NestReleaseStore {
        private final Map<String, byte[]> rows = new LinkedHashMap<>();
        private final Map<String, byte[]> markers = new LinkedHashMap<>();
        private int releaseWrites;
        private int releaseBatches;
        private boolean refuseBatch;

        @Override public void saveAllWithRelease(String namespace, Map<String, ReleaseWrite> batch) {
            if (refuseBatch) throw new IllegalStateException("resolver batch refused");
            batch.forEach((key, write) -> saveWithRelease(namespace, key, write.state(), write.routingKey()));
            releaseBatches++;
        }

        @Override public void saveWithRelease(String namespace, String key, byte[] state, byte[] routingKey) {
            releaseWrites++;
            rows.put(key, state);
            if (routingKey == null) markers.remove(key);
            else markers.put(key, routingKey);
        }
        @Override public List<PendingKey> pendingReleases(String namespace, String afterKey) {
            return markers.entrySet().stream().map(entry -> new PendingKey(entry.getKey(), entry.getValue())).toList();
        }
        @Override public Optional<byte[]> load(String namespace, String key) { return Optional.ofNullable(rows.get(key)); }
        @Override public void save(String namespace, String key, byte[] state) { rows.put(key, state); markers.remove(key); }
        @Override public Optional<byte[]> saveIfAbsent(String namespace, String key, byte[] state) {
            return Optional.ofNullable(rows.putIfAbsent(key, state));
        }
        @Override public void delete(String namespace, String key) { rows.remove(key); markers.remove(key); }
        @Override public void dropNamespace(String namespace) { rows.clear(); markers.clear(); }
        @Override public long count(String namespace) { return rows.size(); }
    }
}
