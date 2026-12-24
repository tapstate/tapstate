package io.tapstate.adapters.pdk;

import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetTable;
import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/** Resolves decimal candidates separately for each row image on a flexible target. */
final class PdkDeferredDecimal {
    private PdkDeferredDecimal() {
    }

    static Map<String, TapField> fields(TargetTable target, Map<String, TapField> declared, Map<String, Object> row) {
        Map<String, TapField> resolved = null;
        for (var field : target.fields()) {
            if (!field.isDeferredDecimal()) continue;
            Object value = row == null ? null : row.get(field.name());
            if (ConvertedValue.unwrap(value) instanceof BigDecimal) {
                if (!(value instanceof ConvertedValue carried)
                        || !("TapNumberValue".equals(carried.valueKind()) || PdkValueConversions.EXACT_NUMBER.equals(carried.valueKind()))
                        || carried.typeDescription() == null
                        || !field.numericType().equals(PdkTypeMapping.numericType(
                                PdkJsonProvider.parser().fromJson(carried.typeDescription(), TapNumber.class)))) {
                    throw new IllegalArgumentException("decimal field '" + field.name() + "' in table '"
                            + target.name() + "' requires a matching source numeric descriptor");
                }
                var descriptor = new TapField(field.name(), null);
                descriptor.tapType(PdkTypeMapping.targetType(TapstateType.DECIMAL, field.numericType(), null));
                TapField base = declared.get(field.name());
                if (base != null && base.getPrimaryKeyPos() != null) {
                    descriptor.primaryKeyPos(base.getPrimaryKeyPos());
                }
                if (resolved == null) resolved = new LinkedHashMap<>(declared);
                resolved.put(field.name(), descriptor);
            } else if (declared.containsKey(field.name())) {
                if (resolved == null) resolved = new LinkedHashMap<>(declared);
                resolved.remove(field.name());
            }
        }
        return resolved == null ? declared : resolved;
    }

    /**
     * Resolves selected deferred-decimal match fields onto the write descriptor when every non-null value
     * in {@code rows} confirms the deferred decimal type; otherwise keeps the base write descriptor with
     * its key positions intact.
     */
    static TapTable writeTable(TargetTable target, TapTable baseWrite, List<Envelope> rows,
            Consumer<TapTable> resolveTypes) {
        if (target == null || target.matchFields() == null || !target.hasDeferredDecimal() || rows.isEmpty()) {
            return baseWrite;
        }
        Map<String, TargetField> confirmed = null;
        for (TargetField field : target.fields()) {
            if (!field.isDeferredDecimal() || !target.matchFields().contains(field.name())) {
                continue;
            }
            if (confirmedAsDecimal(field.name(), rows)) {
                if (confirmed == null) confirmed = new LinkedHashMap<>();
                confirmed.put(field.name(), field);
            }
        }
        if (confirmed == null) {
            return baseWrite;
        }
        TapTable resolved = TargetTapTable.bare(baseWrite.getId());
        baseWrite.getNameFieldMap().forEach((name, existing) -> resolved.add(existing));
        confirmed.forEach((name, field) -> {
            var descriptor = new TapField(name, null);
            descriptor.tapType(PdkTypeMapping.targetType(TapstateType.DECIMAL, field.numericType(), null));
            descriptor.primaryKeyPos(target.matchFields().indexOf(name) + 1);
            resolved.add(descriptor);
        });
        resolveTypes.accept(resolved);
        return resolved;
    }

    private static boolean confirmedAsDecimal(String fieldName, List<Envelope> rows) {
        boolean sawDecimal = false;
        for (Envelope row : rows) {
            for (Map<String, Object> image : List.of(
                    row.before() == null ? Map.<String, Object>of() : row.before(),
                    row.after() == null ? Map.<String, Object>of() : row.after())) {
                if (!image.containsKey(fieldName)) continue;
                Object unwrapped = ConvertedValue.unwrap(image.get(fieldName));
                if (unwrapped == null) continue;
                if (unwrapped instanceof BigDecimal) {
                    sawDecimal = true;
                } else {
                    return false;
                }
            }
        }
        return sawDecimal;
    }
}
