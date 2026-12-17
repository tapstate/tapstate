package io.tapstate.adapters.pdk;

import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetIndex;
import io.tapstate.spi.sink.TargetTable;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import java.util.ArrayList;
import java.util.List;

import java.util.LinkedHashMap;

/**
 * Builds a PDK {@link TapTable} descriptor from a resolved tapstate {@link TargetTable}: each target
 * field becomes a typed column, and the primary-key fields become the key an upsert matches on, in
 * field order. The descriptor is what a connector reads to create the table and to coerce each row
 * value to its column type.
 *
 * <p>A key field is given a primary-key position in field order, which both marks it as a key and
 * fixes the key's column order — set through the position, never the flag alone, so the derived key is
 * ordered rather than lost.
 */
final class TargetTapTable {

    private TargetTapTable() {
    }

    static TapTable build(TargetTable target) {
        return build(target, null);
    }

    static TapTable buildForWrite(TargetTable target) {
        return build(target, target.matchFields());
    }

    private static TapTable build(TargetTable target, List<String> matchFields) {
        TapTable table = bare(target.name());
        boolean nonUniqueMatch = target.matchFields() != null && !target.uniqueMatchKey();
        int keyPos = 1;
        for (TargetField field : target.fields()) {
            if (field.isDeferredDecimal()) {
                int selected = matchFields == null ? -1 : matchFields.indexOf(field.name());
                if (selected < 0) {
                    // A flexible target prepares the table without a declaration for this column.
                    continue;
                }
                // Keep the selected match-field key position on the write descriptor without declaring a fixed type.
                TapField deferredKey = new TapField(field.name(), null);
                deferredKey.primaryKeyPos(selected + 1);
                table.add(deferredKey);
                continue;
            }
            TapField column = new TapField(field.name(), field.type());
            var number = field.numericType();
            if (field.inferredType() == io.tapstate.core.common.TapstateType.DECIMAL && number == null) {
                number = PdkTypeMapping.declaredDecimal(field.type());
            }
            if (field.inferredType() == io.tapstate.core.common.TapstateType.DECIMAL
                    && (number == null || number.precision() == null
                    || number.scale() == null || number.minValue() == null
                    || number.maxValue() == null)) {
                throw new IllegalArgumentException("decimal field '" + field.name() + "' in table '" + target.name()
                        + "' requires declared precision, scale and bounds; rediscover the source schema. "
                        + "Computed decimal columns have no declared numeric metadata");
            }
            if (field.inferredType() != null) {
                var restored = PdkTypeMapping.targetType(field.inferredType(), number, field.stringType());
                if (number != null && restored instanceof io.tapdata.entity.schema.type.TapNumber
                        && PdkTypeMapping.resolve(restored).type() != field.inferredType()) {
                    throw new IllegalArgumentException("numeric metadata for field '" + field.name() + "' in table '"
                            + target.name() + "' disagrees with its inferred type " + field.inferredType()
                            + "; rediscover the source schema");
                }
                column.tapType(restored);
            }
            if (matchFields != null) {
                int selected = matchFields.indexOf(field.name());
                if (selected >= 0) column.primaryKeyPos(selected + 1);
            } else if (field.primaryKey() && !nonUniqueMatch) {
                column.primaryKeyPos(keyPos++);
            }
            table.add(column);
        }
        return table;
    }

    /**
     * The create-index event for a target's declared indexes, or null when it declares none. Null rather
     * than an empty event: an empty one still asks the connector to do work it was never given, and a
     * store that treats "create these zero indexes" as a real request is entitled to.
     *
     * <p>Index fields are ascending. A target index states which columns it covers and whether they are
     * unique; per-column direction is not something the write side can express yet, so the projection
     * picks the one order a range scan over a key can rely on rather than inventing a default per store.
     */
    static TapCreateIndexEvent createIndexEvent(TargetTable target) {
        return createIndexEvent(target, false);
    }

    static TapCreateIndexEvent createIndexEvent(TargetTable target, boolean newlyCreated) {
        boolean nonUniqueMatch = target.matchFields() != null && !target.uniqueMatchKey();
        List<String> primaryKey = nonUniqueMatch ? List.of() : target.fields().stream()
                .filter(TargetField::primaryKey).map(TargetField::name).toList();
        List<TapIndex> indexes = new ArrayList<>();
        for (TargetIndex index : target.indexes()) {
            if (nonUniqueMatch && index.unique()) {
                continue;
            }
            if (!newlyCreated || !index.unique() || !index.fields().equals(primaryKey)) {
                indexes.add(buildTapIndex(index.fields(), index.unique()));
            }
        }
        appendMatchIndex(target, primaryKey, newlyCreated, indexes);
        return indexes.isEmpty() ? null : new TapCreateIndexEvent().indexList(indexes);
    }

    private static void appendMatchIndex(TargetTable target, List<String> primaryKey,
            boolean newlyCreated, List<TapIndex> indexes) {
        if (!target.createMatchIndex()) {
            return;
        }
        List<String> writeKey = target.writeKey();
        if (writeKey.isEmpty()) {
            return;
        }
        boolean unique = target.matchFields() == null || target.uniqueMatchKey();
        boolean coveredByNewPk = newlyCreated && unique && writeKey.equals(primaryKey);
        boolean coveredByDeclared = indexes.stream().anyMatch(index ->
                index.getIndexFields().stream().map(TapIndexField::getName).toList().equals(writeKey)
                        && (!unique || Boolean.TRUE.equals(index.getUnique())));
        if (!coveredByNewPk && !coveredByDeclared) {
            indexes.add(buildTapIndex(writeKey, unique));
        }
    }

    private static TapIndex buildTapIndex(List<String> fields, boolean unique) {
        TapIndex tapIndex = new TapIndex().unique(unique);
        for (String field : fields) {
            tapIndex.indexField(new TapIndexField().name(field).fieldAsc(true));
        }
        return tapIndex;
    }

    /**
     * A descriptor naming a table and declaring no columns, for a stream no model was resolved for.
     *
     * <p>The column map is created here rather than left to the first column that is added. A connector
     * reads the key off a descriptor before it writes anything, and a descriptor whose map was never
     * created answers that read by throwing - inside the connector, where the cause reads as a failure to
     * write rather than as a model that was never resolved. Declaring no columns is the contract for this
     * case; being unable to say so is not.
     */
    static TapTable bare(String name) {
        TapTable table = new TapTable(name);
        table.setNameFieldMap(new LinkedHashMap<>());
        return table;
    }
}
