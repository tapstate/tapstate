package io.tapstate.spi.sink;

import java.io.Serializable;
import java.util.List;

/**
 * The resolved model of the table a sink writes to: its name and its fields in order. An immutable
 * value the sink turns into the store's own table descriptor — the fields become columns, and the
 * fields flagged {@link TargetField#primaryKey} supply the physical primary key, in field order.
 * An explicit {@code matchFields} selects the tuple used by upserts independently of table creation.
 *
 * <p>This is the write-side target model, already resolved (renames applied, primary key chosen), not
 * the source model as discovered. {@code fields} is held as an unmodifiable defensive copy; a null
 * list is normalized to empty. An empty field list leaves the target structure to the connector.
 *
 * <p>Serializable so a resolved model travels with the sink factory the engine ships onto the DAG.
 */
public record TargetTable(String name, List<TargetField> fields, List<TargetIndex> indexes,
        UnwindIdentity unwindIdentity, List<String> matchFields, String matchOriginHash,
        boolean uniqueMatchKey, boolean createMatchIndex)
        implements Serializable {

    public TargetTable(String name, List<TargetField> fields, List<TargetIndex> indexes,
            UnwindIdentity unwindIdentity, List<String> matchFields, String matchOriginHash) {
        this(name, fields, indexes, unwindIdentity, matchFields, matchOriginHash, matchFields != null, false);
    }

    public TargetTable(String name, List<TargetField> fields, List<TargetIndex> indexes,
            UnwindIdentity unwindIdentity, List<String> matchFields) {
        this(name, fields, indexes, unwindIdentity, matchFields, null, matchFields != null, false);
    }

    public TargetTable {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("target table name must be non-blank");
        }
        fields = fields == null ? List.of() : List.copyOf(fields);
        indexes = indexes == null ? List.of() : List.copyOf(indexes);
        if (matchFields != null) {
            matchFields = List.copyOf(matchFields);
            var names = fields.stream().map(TargetField::name).collect(java.util.stream.Collectors.toSet());
            if (matchFields.isEmpty() || !names.containsAll(matchFields)
                    || java.util.Set.copyOf(matchFields).size() != matchFields.size()) {
                throw new IllegalArgumentException("invalid target match fields on " + name);
            }
        } else {
            uniqueMatchKey = false;
        }
    }

    public TargetTable withCreateMatchIndex(boolean createMatchIndex) {
        return new TargetTable(name, fields, indexes, unwindIdentity, matchFields, matchOriginHash,
                uniqueMatchKey, createMatchIndex);
    }

    public TargetTable(String name, List<TargetField> fields, List<TargetIndex> indexes, UnwindIdentity unwindIdentity) {
        this(name, fields, indexes, unwindIdentity, null);
    }

    /** Ordered columns used for row lookup by the writer, routing, and data preview. */
    public List<String> writeKey() {
        return matchFields != null ? matchFields : fields.stream().filter(TargetField::primaryKey).map(TargetField::name).toList();
    }

    public boolean hasDeferredDecimal() {
        return fields.stream().anyMatch(TargetField::isDeferredDecimal);
    }

    public TargetTable(String name, List<TargetField> fields, List<TargetIndex> indexes) {
        this(name, fields, indexes, null);
    }

    /** A target whose structure carries no indexes of its own - the shape a plain table write resolves to. */
    public TargetTable(String name, List<TargetField> fields) {
        this(name, fields, List.of());
    }
}
