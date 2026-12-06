package io.tapstate.adapters.pdk;

import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.pdk.apis.entity.ExecuteResult;
import io.tapdata.pdk.apis.entity.TapExecuteCommand;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteResult;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;

/** A selected key move needs the database's modified count. The bulk callback counts submitted events. */
final class PdkMongoKeyMove {
    private PdkMongoKeyMove() {}

    static boolean changes(TargetTable target, TapUpdateRecordEvent event) {
        boolean changed = false;
        for (String field : target.matchFields()) {
            Object before = component(event.getBefore(), field);
            Object after = component(event.getAfter(), field);
            if (!before.equals(after)) changed = true;
        }
        return changed;
    }

    private static Object component(Map<String, Object> row, String field) {
        Object value = row == null ? null : row.get(field);
        if (value instanceof String || value instanceof Long) return value;
        if (value instanceof Integer || value instanceof Short || value instanceof Byte) return ((Number) value).longValue();
        throw new IllegalArgumentException("Missing or unsupported MongoDB match field: " + field);
    }

    static WriteResult execute(PdkConnector connector, TargetTable target, TapUpdateRecordEvent event) throws Throwable {
        var execute = connector.functions().getExecuteCommandFunction();
        if (execute == null) throw new IllegalStateException("Conditional MongoDB updates are unavailable");
        var filter = new LinkedHashMap<String, Object>();
        for (String field : target.matchFields()) {
            if (field.startsWith("$") || field.contains(".")) throw new IllegalArgumentException("Invalid match field: " + field);
            filter.put(field, component(event.getBefore(), field));
        }
        var values = new LinkedHashMap<>(event.getAfter());
        values.remove("_id");
        var update = new LinkedHashMap<String, Object>();
        update.put("$set", values);
        if (event.getRemovedFields() != null && !event.getRemovedFields().isEmpty()) {
            var removed = new LinkedHashMap<String, Object>();
            for (String field : event.getRemovedFields()) {
                if (target.matchFields().contains(field)) throw new IllegalArgumentException("Cannot unset match field: " + field);
                values.remove(field);
                removed.put(field, 1);
            }
            update.put("$unset", removed);
        }
        // The connector fills in its configured database and converts values in place.
        var params = new LinkedHashMap<String, Object>();
        params.put("op", "update");
        params.put("collection", target.name());
        params.put("filter", JsonWriter.write(filter));
        params.put("opObject", update);
        params.put("multi", false);
        params.put("upsert", false);
        var replies = new ArrayList<ExecuteResult<?>>(1);
        connector.requireActive();
        execute.execute(connector.context(), TapExecuteCommand.create().command("execute").params(params), replies::add);
        if (replies.size() != 1 || replies.getFirst() == null) {
            throw new IllegalStateException("Expected one conditional update receipt");
        }
        var result = replies.getFirst();
        if (result.getError() != null) throw result.getError();
        if (!(result.getResult() instanceof Long count) || count < 0 || count > 1) {
            throw new IllegalStateException("Invalid conditional update receipt");
        }
        return new WriteResult(count);
    }
}
