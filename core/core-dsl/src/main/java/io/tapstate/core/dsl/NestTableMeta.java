package io.tapstate.core.dsl;

import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Pure structural metadata for a stream or table participating in a nest step: its display name,
 * primary key, unique indexes, and known field names.
 */
public record NestTableMeta(
        String name,
        List<String> primaryKey,
        List<List<String>> uniqueIndexes,
        Set<String> fields) {

    public NestTableMeta {
        Objects.requireNonNull(name, "name");
        primaryKey = primaryKey == null ? List.of() : List.copyOf(primaryKey);
        uniqueIndexes = uniqueIndexes == null ? List.of()
                : uniqueIndexes.stream().map(List::copyOf).toList();
        fields = fields == null ? Set.of() : Set.copyOf(fields);
    }

    /** Metadata without an explicit display name, useful in pure structural checks. */
    public NestTableMeta(List<String> primaryKey, List<List<String>> uniqueIndexes, Set<String> fields) {
        this("", primaryKey, uniqueIndexes, fields);
    }

    /** Adapts a discovered source table into the pure metadata view consumed by nest rules. */
    public static NestTableMeta fromDiscovered(DiscoveredTable table) {
        Objects.requireNonNull(table, "table");
        return new NestTableMeta(table.name(), table.primaryKey(), table.uniqueIndexes(),
                table.columns().keySet());
    }
}
