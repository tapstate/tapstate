package io.tapstate.runtime.srs;

import io.tapstate.core.event.Bytes;
import io.tapstate.spi.store.SrsReplicaId;
import java.util.HashMap;
import java.util.LinkedHashMap;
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

    /**
     * Fetches the rows picked by an operator's own selection rules. An unmatched selected row has no
     * entry in the result, even if another current row has the same relation key.
     */
    public Optional<Map<Object, Map<String, Object>>> selected(SrsReplicaId id, long generation,
            long keyVersion, long requiredSequence, Map<Object, Map<String, Object>> selected) {
        var identity = rows.identityField();
        Map<Object, Object> bySelection = new LinkedHashMap<>();
        selected.forEach((key, row) ->
                bySelection.put(key, rows.identity(row, SrsReplicaRows.Reason.UPDATE_KEY_UNPROVEN)));
        var predicates = bySelection.values().stream().distinct()
                .map(value -> Map.of(identity, value)).toList();
        return store.matching(id, generation, keyVersion, requiredSequence, List.of(identity), predicates)
                .map(matches -> {
                    Map<Bytes, Map<String, Object>> byIdentity = new HashMap<>();
                    for (var match : matches) byIdentity.put(identityKey(identity, match.get(identity)), rows.restore(match));
                    Map<Object, Map<String, Object>> result = new LinkedHashMap<>();
                    bySelection.forEach((key, rowIdentity) -> {
                        var row = byIdentity.get(identityKey(identity, rowIdentity));
                        if (row != null) result.put(key, row);
                    });
                    return result;
                });
    }

    private static Bytes identityKey(String field, Object value) {
        return new Bytes((byte) 0, RowKeyV1.encode(Map.of(field, value)));
    }

    public Optional<List<Map<String, Object>>> matching(SrsReplicaId id, long generation, long keyVersion,
            long requiredSequence, List<String> indexFields, List<Map<String, Object>> equalities) {
        var physicalIndex = indexFields.stream().map(rows::lookupField).toList();
        var physicalKeys = equalities.stream().map(equality -> {
            Map<String, Object> projected = new LinkedHashMap<>();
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
