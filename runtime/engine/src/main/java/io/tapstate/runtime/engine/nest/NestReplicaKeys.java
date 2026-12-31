package io.tapstate.runtime.engine.nest;

import io.tapstate.core.event.ConvertedValue;
import io.tapstate.spi.sink.internal.SourceNumbers;
import java.util.LinkedHashMap;
import java.util.Map;

/** Selection-local numeric keys for Nest replica reads. */
public final class NestReplicaKeys {
    private NestReplicaKeys() {}

    // Keep the physical query and its byte charge, but do not apply the first alias's
    // proof to the shared row. Each consumer restores its own projected fields.
    static Map<String, Object> sharedRequest(Map<String, Object> selection) {
        var result = selection;
        for (var entry : selection.entrySet()) {
            if (carriedInt(entry.getValue())) {
                if (result == selection) result = new LinkedHashMap<>(selection);
                result.put(entry.getKey(), SourceNumbers.restore((ConvertedValue) entry.getValue()));
            }
        }
        return result;
    }

    public static boolean carriedInt(Object value) {
        return value instanceof ConvertedValue number && "Int32".equals(number.valueKind()) && SourceNumbers.marked(number);
    }

    // BSON stores a carried Int32 as Integer. Recover only the logical key proven by this request.
    // Keep the width through snapshot registration for the subsequent selected read.
    // Never copy a parent's column metadata onto a child.
    public static Map<String, Object> logicalKeys(Map<String, Object> row, Map<String, Object> requested,
            boolean keepWidth) {
        var result = row;
        for (var entry : requested.entrySet()) {
            var field = entry.getKey();
            if (row.get(field) instanceof Integer stored && carriedInt(entry.getValue())
                    && ConvertedValue.unwrap(entry.getValue()).equals(stored.longValue())) {
                if (result == row) result = new LinkedHashMap<>(row);
                result.put(field, keepWidth ? SourceNumbers.carry(stored) : stored.longValue());
            }
        }
        return result;
    }
}
