package io.tapstate.core.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * One {@code serve.sync} element — table-model write to an external store.
 * {@code source} references a {@code kind: source} connection supplier (X18); the element
 * never carries connector/config.
 *
 * <p>The id is optional in every position. It was documented here as required whenever
 * {@code query[].backend} named it, and no such rule was ever written — nor should one be while
 * {@code backend} has no consumer at all (see {@link QueryElement}). An omitted id is generated as
 * {@code sync_<N>} from the element's position, so one is always present in the model.
 */
@Doc("One serve.sync element — a table-model write of pipeline output to an external store.")
public record SyncElement(
        @Doc("Optional id for this sync element; generated from its position when omitted.")
        String id,
        @Doc(value = "Reference to a kind: source connection supplier that provides the target connector and config.", required = true)
        String source,
        @Doc(value = "How rows are written to the target — for example upsert or append.", def = "upsert")
        WriteMode writeMode,
        @Doc("Rules for renaming the target table and columns relative to the pipeline output.")
        RenameSpec rename,
        @Doc(value = "Policy controlling how schema changes are applied to the target store.",
                def = "fail")
        DdlPolicy ddl,
        @Doc(value = "Treatment of existing target rows before a new full load; resume, recovery and CDC-only never clear rows.",
                def = "append")
        OnFullLoad onFullLoad,
        @Doc("How this node runs: its target total parallelism across the cluster and its batch.")
        ExecutionSpec execution,
        @Doc("Ordered target fields used to match rows when upserting; omitted fields retain the inferred key.")
        List<String> matchFields,
        @Doc(value = "Ordered target match fields by final physical table name; overrides match_fields for that table.",
                key = "match_fields_by_table")
        Map<String, List<String>> matchFieldsByTable,
        @Doc(value = "When true, create a matching index on the target write key during target preparation (unique when the key is proven unique, non-unique otherwise).",
                key = "create_match_index", def = "false")
        Boolean createMatchIndex,
        @Doc(value = "Whether this target receives the product-added row field that marks, for example, a stale aggregate row.",
                def = "deliver")
        InternalFields internalFields) {

    public SyncElement(String id, String source, WriteMode writeMode, RenameSpec rename, DdlPolicy ddl) {
        this(id, source, writeMode, rename, ddl, null, null, null, null, null, null);
    }

    public SyncElement(String id, String source, WriteMode writeMode, RenameSpec rename, DdlPolicy ddl,
            OnFullLoad onFullLoad) {
        this(id, source, writeMode, rename, ddl, onFullLoad, null, null, null, null, null);
    }

    public SyncElement(String id, String source, WriteMode writeMode, RenameSpec rename, DdlPolicy ddl,
            OnFullLoad onFullLoad, ExecutionSpec execution) {
        this(id, source, writeMode, rename, ddl, onFullLoad, execution, null, null, null, null);
    }

    public SyncElement(String id, String source, WriteMode writeMode, RenameSpec rename, DdlPolicy ddl,
            OnFullLoad onFullLoad, ExecutionSpec execution, List<String> matchFields,
            Map<String, List<String>> matchFieldsByTable) {
        this(id, source, writeMode, rename, ddl, onFullLoad, execution, matchFields, matchFieldsByTable, null, null);
    }

    public SyncElement(String id, String source, WriteMode writeMode, RenameSpec rename, DdlPolicy ddl,
            OnFullLoad onFullLoad, ExecutionSpec execution, List<String> matchFields,
            Map<String, List<String>> matchFieldsByTable, Boolean createMatchIndex) {
        this(id, source, writeMode, rename, ddl, onFullLoad, execution, matchFields, matchFieldsByTable,
                createMatchIndex, null);
    }

    public SyncElement(String id, String source, WriteMode writeMode, RenameSpec rename, DdlPolicy ddl,
            OnFullLoad onFullLoad, ExecutionSpec execution, InternalFields internalFields) {
        this(id, source, writeMode, rename, ddl, onFullLoad, execution, null, null, null, internalFields);
    }

    public SyncElement {
        Objects.requireNonNull(source, "source");
        matchFields = immutableList(matchFields);
        if (matchFieldsByTable != null) {
            Map<String, List<String>> copy = new LinkedHashMap<>();
            matchFieldsByTable.forEach((table, fields) -> copy.put(table, immutableList(fields)));
            matchFieldsByTable = Collections.unmodifiableMap(copy);
        }
    }

    public boolean hasMatchFields() {
        return matchFields != null || matchFieldsByTable != null;
    }

    public boolean createsMatchIndex() {
        return Boolean.TRUE.equals(createMatchIndex);
    }

    /** Returns the explicit ordered selection for a final physical table, if one applies. */
    public Optional<List<String>> matchFieldsForTable(String finalPhysicalTable) {
        if (finalPhysicalTable != null && matchFieldsByTable != null
                && matchFieldsByTable.containsKey(finalPhysicalTable)) {
            return Optional.ofNullable(matchFieldsByTable.get(finalPhysicalTable));
        }
        return Optional.ofNullable(matchFields);
    }

    private static List<String> immutableList(List<String> values) {
        return values == null ? null : Collections.unmodifiableList(new ArrayList<>(values));
    }
}
