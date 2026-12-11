package io.tapstate.runtime.srs;

import io.tapstate.spi.store.SrsReplicaId;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Restores the replica's logical source columns after a generation-checked lookup. */
public final class SrsReplicaLookup {
    private final io.tapstate.spi.store.SrsReplicaLookup store;
    private final SrsReplicaRows rows;

    public SrsReplicaLookup(io.tapstate.spi.store.SrsReplicaLookup store, SrsReplicaRows rows) {
        this.store = Objects.requireNonNull(store, "store");
        this.rows = Objects.requireNonNull(rows, "rows");
    }

    public Optional<List<Map<String, Object>>> matching(SrsReplicaId id, long generation, long keyVersion,
            long requiredSequence, List<String> indexFields, List<Map<String, Object>> equalities) {
        var physicalIndex = indexFields.stream().map(rows::lookupField).toList();
        var physicalKeys = equalities.stream().map(equality -> {
            Map<String, Object> projected = new java.util.LinkedHashMap<>();
            equality.forEach((name, value) -> {
                String field = rows.lookupField(name);
                if (projected.containsKey(field)) throw new IllegalArgumentException("duplicate physical lookup field");
                projected.put(field, value);
            });
            return projected;
        }).toList();
        return store.matching(id, generation, keyVersion, requiredSequence, physicalIndex, physicalKeys)
                .map(matches -> matches.stream().map(rows::restore).toList());
    }
}
