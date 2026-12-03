package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.SrsLogDetails;
import io.tapstate.spi.store.StorePort;
import io.tapstate.spi.store.DataBrowser;
import io.tapstate.spi.store.SrsManagementViews;
import io.tapstate.spi.store.SrsReplicaSettingsStore;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** On-demand statistics for a table belonging to the requested saved Source and capture. */
public final class SourceLogQueryService {
    private final StorePort store;
    private final DataBrowser browser;

    public SourceLogQueryService(StorePort store) { this(store, null); }

    public SourceLogQueryService(StorePort store, DataBrowser browser) {
        this.store = java.util.Objects.requireNonNull(store);
        this.browser = browser;
    }

    public List<SrsManagementViews.Source> sources(int offset, int limit) { return store.srsManagement().sources(offset, limit); }
    public Optional<SrsManagementViews.Source> source(String id) { return store.srsManagement().source(id); }
    public List<SrsManagementViews.Table> tables(String source, String capture, int offset, int limit) {
        return store.srsManagement().tables(source, capture, offset, limit);
    }
    public Optional<SrsManagementViews.Replica> replica(String source, String capture, String table) {
        return store.srsManagement().replica(source, capture, table, browser);
    }
    public Optional<SrsManagementViews.Replica> updateReplica(String source, String capture, String table,
            boolean enabled, SrsReplicaSettingsStore.RowKey key, Long expectedKeyVersion) {
        return store.srsManagement().update(source, capture, table, enabled, key, expectedKeyVersion, browser);
    }

    public Optional<SrsManagementViews.Replica> rebuildReplica(String source, String capture, String table,
            long expectedKeyVersion, long expectedGeneration, long configurationRevision) {
        return store.srsManagement().rebuild(source, capture, table, expectedKeyVersion, expectedGeneration, configurationRevision, browser);
    }

    public Optional<SrsLogDetails> detail(String source, String capture, String table, int days) {
        if (capture.isBlank() || table.isBlank() || table.length() > 512 || days != 7 && days != 14 && days != 30) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "A capture, table and a UTC range of 7, 14 or 30 days are required"), null);
        }
        return store.srsLogDetails(source, capture, table, days);
    }
}
