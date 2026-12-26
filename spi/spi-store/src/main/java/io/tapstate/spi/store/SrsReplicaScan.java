package io.tapstate.spi.store;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/** Optional streaming counterpart of matching. One read view covers every participating table. */
public interface SrsReplicaScan extends SrsReplicaLookup {
    record Table(SrsReplicaId id, long generation, long keyVersion, long floor, boolean numericKey) {
        public Table(SrsReplicaId id, long generation, long keyVersion, long floor) {
            this(id, generation, keyVersion, floor, false);
        }

        public void requireCompatible(SrsReplicaControl held) {
            if (numericKey && held.numericVersion() != SrsReplicaControl.EXACT_NUMBERS) {
                throw new io.tapstate.core.common.TapstateException(IoError.JOIN_REPLICA_REBUILD_REQUIRED,
                        Map.of("source", id.sourceId(), "table", id.table()), null);
            }
        }

        public boolean readable(SrsReplicaControl held) {
            if (held == null || !id.equals(held.id()) || held.pendingWrite() != null
                    || !held.canRead(generation, keyVersion, floor)) return false;
            requireCompatible(held);
            return true;
        }
    }

    /** Equality prefix in physical field order. The physical row identity terminates the index. */
    record Index(Table table, List<String> fields) {
        public Index {
            fields = List.copyOf(fields);
            if (fields.size() != Set.copyOf(fields).size()
                    || fields.stream().anyMatch(key -> key.isBlank() || key.contains("$") || key.contains("\0"))) {
                throw new IllegalArgumentException("invalid replica scan fields");
            }
        }
    }

    record Budget(int rows, long bytes) {
        public Budget {
            if (rows < 1 || bytes < 1) throw new IllegalArgumentException("invalid replica scan budget");
        }
    }

    record Page(List<Map<String, Object>> rows, long bsonBytes) {
        public Page {
            rows = List.copyOf(rows);
        }
    }

    interface View {
        /** Empty equality scans the identity index. Only valid inside the snapshot callback. */
        void scan(Index index, Map<String, Object> equality, Budget budget, Consumer<Page> pages);
    }

    boolean prepare(Index index);

    /**
     * The callback may stage results but must publish only on true. False invalidates the entire
     * attempt, including any delivered pages. The store never retries a partial callback.
     */
    boolean snapshot(Set<Index> indexes, Consumer<View> read);
}
