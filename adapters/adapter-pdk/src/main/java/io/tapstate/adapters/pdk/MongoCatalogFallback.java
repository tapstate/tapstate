package io.tapstate.adapters.pdk;

import java.util.List;
import java.util.Map;

/**
 * Fallback reader for MongoDB collection catalog metadata when a server rejects
 * {@code $listCatalog} due to managed-tier command restrictions or least-privilege roles.
 *
 * <p>Implementations must remain strictly read-only, avoid leaking credentials in logs or
 * exceptions, and return the normalized {@code metadata}/{@code shardFieldType} row shape
 * consumed by {@link PdkSinkKeyConstraints} (or an empty list whenever complete safety
 * metadata cannot be proven).
 */
@FunctionalInterface
public interface MongoCatalogFallback {

    /**
     * Reads normalized catalog rows for {@code table} using the target connector settings.
     *
     * @param connectionSettings target connection settings from the active connector context
     * @param table target collection name
     * @return a single normalized catalog row when proven, or an empty list to fail closed
     */
    List<Map<Object, Object>> read(Map<String, Object> connectionSettings, String table);
}
