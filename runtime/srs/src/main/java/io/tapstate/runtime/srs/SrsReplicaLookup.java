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
        var query = selection(selected);
        return store.matching(id, generation, keyVersion, requiredSequence, List.of(rows.identityField()), query.predicates())
                .map(matches -> restore(query, matches));
    }

    public record Selection(Map<Object, Map<String, Object>> rows, boolean budgetExceeded) {}

    /** An unavailable generation must retry, while a byte overflow can fall back to smaller pages. */
    public Optional<Selection> selectedWithin(SrsReplicaId id, long generation, long keyVersion,
            long requiredSequence, Map<Object, Map<String, Object>> selected, long maxBsonBytes) {
        var query = selection(selected);
        if (!(store instanceof io.tapstate.spi.store.SrsReplicaLookup.Bounded bounded)) {
            throw new IllegalStateException("replica store does not support bounded matching");
        }
        if (query.predicates().isEmpty()) return selected(id, generation, keyVersion, requiredSequence, selected)
                .map(rows -> new Selection(rows, false));
        return bounded.matchingWithin(id, generation, keyVersion, requiredSequence, List.of(rows.identityField()),
                        query.predicates(), query.predicates().size(), maxBsonBytes)
                .map(batch -> batch.budgetExceeded() ? new Selection(Map.of(), true)
                        : new Selection(restore(query, batch.rows()), false));
    }

    private record Query(Map<Object, Object> identities, List<Map<String, Object>> predicates) {}

    private Query selection(Map<Object, Map<String, Object>> selected) {
        Map<Object, Object> bySelection = new LinkedHashMap<>();
        selected.forEach((key, row) ->
                bySelection.put(key, rows.identity(row, SrsReplicaRows.Reason.UPDATE_KEY_UNPROVEN)));
        var predicates = bySelection.values().stream().distinct()
                .map(value -> java.util.Collections.singletonMap(rows.identityField(), value)).toList();
        return new Query(bySelection, predicates);
    }

    private Map<Object, Map<String, Object>> restore(Query query, List<Map<String, Object>> matches) {
        var identity = rows.identityField();
        Map<Bytes, Map<String, Object>> byIdentity = new HashMap<>();
        for (var match : matches) byIdentity.put(identityKey(identity, match.get(identity)), rows.restore(match));
        Map<Object, Map<String, Object>> result = new LinkedHashMap<>();
        query.identities().forEach((key, rowIdentity) -> {
            var row = byIdentity.get(identityKey(identity, rowIdentity));
            if (row != null) result.put(key, row);
        });
        return result;
    }

    private static Bytes identityKey(String field, Object value) {
        return new Bytes((byte) 0, RowKeyV1.encode(java.util.Collections.singletonMap(field, value)));
    }

    public Optional<List<Map<String, Object>>> matching(SrsReplicaId id, long generation, long keyVersion,
            long requiredSequence, List<String> indexFields, List<Map<String, Object>> equalities) {
        return store.matching(id, generation, keyVersion, requiredSequence, physicalIndex(indexFields), physicalKeys(equalities))
                .map(matches -> matches.stream().map(rows::restore).toList());
    }

    public Optional<io.tapstate.spi.store.SrsReplicaLookup.Batch> matchingWithin(SrsReplicaId id,
            long generation, long keyVersion, long requiredSequence, List<String> indexFields,
            List<Map<String, Object>> equalities, int maxRows, long maxBsonBytes) {
        if (!(store instanceof io.tapstate.spi.store.SrsReplicaLookup.Bounded bounded)) {
            throw new IllegalStateException("replica store does not support bounded matching");
        }
        return bounded.matchingWithin(id, generation, keyVersion, requiredSequence,
                        physicalIndex(indexFields), physicalKeys(equalities), maxRows, maxBsonBytes)
                .map(batch -> new io.tapstate.spi.store.SrsReplicaLookup.Batch(
                        batch.rows().stream().map(rows::restore).toList(), batch.budgetExceeded()));
    }

    private List<String> physicalIndex(List<String> indexFields) {
        return indexFields.stream().map(rows::lookupField).toList();
    }

    private List<Map<String, Object>> physicalKeys(List<Map<String, Object>> equalities) {
        return equalities.stream().map(equality -> {
            Map<String, Object> projected = new LinkedHashMap<>();
            equality.forEach((name, value) -> {
                String field = rows.lookupField(name);
                if (projected.containsKey(field)) throw new IllegalArgumentException("duplicate physical lookup field");
                projected.put(field, value);
            });
            return projected;
        }).toList();
    }
}
