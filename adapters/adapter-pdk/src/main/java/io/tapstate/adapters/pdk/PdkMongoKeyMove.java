package io.tapstate.adapters.pdk;

import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.pdk.apis.entity.ExecuteResult;
import io.tapdata.pdk.apis.entity.TapExecuteCommand;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteResult;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;

/** A selected key move needs the database's modified count. The bulk callback counts submitted events. */
final class PdkMongoKeyMove {
    private PdkMongoKeyMove() {}

    static boolean changes(String connectorId, TargetTable target, TapUpdateRecordEvent event) {
        boolean changed = false;
        for (String field : target.matchFields()) {
            Object before = component(connectorId, target, event.getBefore(), field);
            Object after = component(connectorId, target, event.getAfter(), field);
            if (!before.equals(after)) changed = true;
        }
        return changed;
    }

    private static Object component(String connectorId, TargetTable target, Map<String, Object> row, String field) {
        Object value = row == null ? null : row.get(field);
        if (value instanceof String || value instanceof Long) return value;
        if (value instanceof Integer || value instanceof Short || value instanceof Byte) return ((Number) value).longValue();
        throw identityFailure(connectorId, target.name(), "missing or unsupported match_fields value for field " + field);
    }

    static WriteResult execute(PdkConnector connector, TargetTable target, TapUpdateRecordEvent event) throws Throwable {
        var execute = connector.functions().getExecuteCommandFunction();
        if (execute == null) {
            throw identityFailure(connector.connectorId(), target.name(), "conditional MongoDB updates are unavailable");
        }
        var filter = new LinkedHashMap<String, Object>();
        for (String field : target.matchFields()) {
            if (!MongoIdentityKeys.validFieldName(field)) {
                throw identityFailure(connector.connectorId(), target.name(), "invalid match_fields name " + field);
            }
            filter.put(field, component(connector.connectorId(), target, event.getBefore(), field));
        }
        var values = new LinkedHashMap<>(event.getAfter());
        values.remove("_id");
        var update = new LinkedHashMap<String, Object>();
        update.put("$set", values);
        if (event.getRemovedFields() != null && !event.getRemovedFields().isEmpty()) {
            var removed = new LinkedHashMap<String, Object>();
            for (String field : event.getRemovedFields()) {
                if (values.containsKey(field)) continue;
                if (target.matchFields().contains(field)) {
                    throw identityFailure(connector.connectorId(), target.name(), "cannot unset match_fields column " + field);
                }
                removed.put(field, 1);
            }
            if (!removed.isEmpty()) update.put("$unset", removed);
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
        // This path runs only when a match_fields value actually changed with upsert disabled,
        // so count == 0 means no document matched the old key and nothing was written.
        // Do not probe or infer success from the new key: an external writer may hold that key,
        // and crash-after-commit recovery is gated fail-closed by the source key-move window
        // before replay can reach this writer. Leave acknowledgedRows at 0 so the sink fails closed.
        return new WriteResult(count);
    }

    private static TapstateException identityFailure(String connectorId, String table, String detail) {
        return new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                Map.of("connector", connectorId, "table", table, "detail", detail), null);
    }
}
