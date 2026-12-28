package io.tapstate.adapters.pdk;

import io.tapdata.entity.schema.TapTable;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/** Source discovery is authoritative for connector-specific attributes absent from the structural model. */
record PdkSourceModels(Map<String, TapTable> tables, Map<String, PdkRowSchema> declared) {
    private record Source(TapTable table, PdkRowSchema schema) {
        Source(TapTable table) { this(table, PdkRowSchema.of(table)); }
    }

    static PdkSourceModels freeze(PdkConnector connector, Map<String, TapTable> tables) {
        var entries = new LinkedHashMap<String, Supplier<Source>>();
        tables.forEach((name, table) -> entries.put(name, connector.runtimeModels.table(
                connector, table, ConnectorError.CAPTURE_FAILED, Source::new)));
        return new PdkSourceModels(new ModelView<>(entries, Source::table), new ModelView<>(entries, Source::schema));
    }
}
