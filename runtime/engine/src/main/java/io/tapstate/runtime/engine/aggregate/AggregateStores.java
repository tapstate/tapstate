package io.tapstate.runtime.engine.aggregate;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.runtime.engine.OperatorMapBindings;
import io.tapstate.runtime.engine.OperatorMapCoordinates.AggregateStore;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.spi.store.OrderedStateStore;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Where an aggregate vertex gets its two stores, on the member that runs it. Carried in the job, so it
 * holds coordinates and never a store.
 */
@FunctionalInterface
public interface AggregateStores extends Serializable {

    /** The store of one side of {@code step}, opened under the execution this job was built for. */
    OrderedStateStore open(HazelcastInstance member, String step, AggregateStore kind);

    /**
     * The stores this execution was bound to: each resolves through the member's installed bindings, so
     * a vertex of an execution that has been replaced is refused where it asks, and every later
     * operation of a store it already holds is refused as well.
     */
    static AggregateStores bound(OperatorRunManifest manifest) {
        Objects.requireNonNull(manifest, "manifest");
        return (member, step, kind) -> OperatorMapBindings.resolve(member, true)
                .aggregate(manifest.forStep(manifest.pipelineId(), step).aggregate(kind).mapName());
    }

    /**
     * In-memory stores discarded as soon as the processor closes. Used by bounded previews so an
     * aggregate step can compute sample groups without persisting state or touching durable storage.
     */
    static AggregateStores ephemeral() {
        return (member, step, kind) -> new EphemeralOrderedStateStore();
    }

    /** Sorted in-memory store honoring the {@link OrderedStateStore} contract for a single bounded run. */
    final class EphemeralOrderedStateStore implements OrderedStateStore {
        private static final Limit PREVIEW_LIMIT = new Limit(10_000, 16L * 1024 * 1024);

        private final TreeMap<byte[], byte[]> entries = new TreeMap<>(Arrays::compareUnsigned);

        @Override
        public synchronized List<byte[]> loadAll(List<byte[]> keys) {
            List<byte[]> states = new ArrayList<>(keys.size());
            for (byte[] key : keys) {
                byte[] state = entries.get(key);
                states.add(state == null ? null : state.clone());
            }
            return states;
        }

        @Override
        public synchronized void commit(List<Entry> saves, List<byte[]> deletes) {
            long bytes = 0;
            TreeMap<byte[], Boolean> seen = new TreeMap<>(Arrays::compareUnsigned);
            for (Entry save : saves) {
                bytes += save.key().length + save.state().length;
                if (seen.put(save.key(), true) != null) {
                    throw new IllegalArgumentException("a key appears twice in one commit");
                }
            }
            for (byte[] delete : deletes) {
                bytes += delete.length;
                if (seen.put(delete, true) != null) {
                    throw new IllegalArgumentException("a key appears twice in one commit");
                }
            }
            if (saves.size() + deletes.size() > PREVIEW_LIMIT.operations() || bytes > PREVIEW_LIMIT.bytes()) {
                throw new IllegalArgumentException("a commit beyond the limit");
            }
            for (Entry save : saves) {
                entries.put(save.key().clone(), save.state().clone());
            }
            for (byte[] delete : deletes) {
                entries.remove(delete);
            }
        }

        @Override
        public Limit commitLimit() {
            return PREVIEW_LIMIT;
        }

        @Override
        public synchronized Optional<Entry> first(byte[] from, byte[] to, End end) {
            if (Arrays.compareUnsigned(from, to) >= 0) {
                return Optional.empty();
            }
            var range = entries.subMap(from, true, to, false);
            var found = end == End.LOWEST ? range.firstEntry() : range.lastEntry();
            return Optional.ofNullable(found)
                    .map(entry -> new Entry(entry.getKey().clone(), entry.getValue().clone()));
        }

        @Override
        public synchronized List<Entry> scan(byte[] from, byte[] to, byte[] after, int limit) {
            if (Arrays.compareUnsigned(from, to) >= 0
                    || (after != null && Arrays.compareUnsigned(after, to) >= 0)) {
                return List.of();
            }
            boolean useFrom = after == null || Arrays.compareUnsigned(after, from) < 0;
            var range = entries.subMap(useFrom ? from : after, useFrom, to, false);
            List<Entry> page = new ArrayList<>();
            for (var entry : range.entrySet()) {
                if (page.size() == limit) {
                    break;
                }
                page.add(new Entry(entry.getKey().clone(), entry.getValue().clone()));
            }
            return page;
        }
    }
}
