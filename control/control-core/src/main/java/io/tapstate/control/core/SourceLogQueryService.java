package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.SrsManagementViews;
import io.tapstate.spi.store.SrsReplicaSettingsStore;
import io.tapstate.spi.store.StorePort;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** On-demand statistics for a table belonging to the requested saved Source and capture. */
public final class SourceLogQueryService {
    private final StorePort store;
    private final ReplicaAccess replicas;

    /** Source management operations bound to the runtime browser by the application. */
    public interface ReplicaAccess {
        Optional<SrsManagementViews.Replica> read(String source, String capture, String table);
        Optional<SrsManagementViews.Replica> update(String source, String capture, String table,
                boolean enabled, SrsReplicaSettingsStore.RowKey key, Long expectedKeyVersion);
        Optional<SrsManagementViews.Replica> rebuild(String source, String capture, String table,
                long expectedKeyVersion, long expectedGeneration, long configurationRevision);
    }

    public SourceLogQueryService(StorePort store, ReplicaAccess replicas) {
        this.store = Objects.requireNonNull(store);
        this.replicas = Objects.requireNonNull(replicas);
    }

    public List<SourceLogViews.Source> sources(int offset, int limit) {
        return store.srsManagement().sources(offset, limit).stream().map(SourceLogViews.Source::from).toList();
    }

    public Optional<SourceLogViews.Source> source(String id) {
        return store.srsManagement().source(id).map(SourceLogViews.Source::from);
    }

    public List<SourceLogViews.Table> tables(String source, String capture, int offset, int limit) {
        return store.srsManagement().tables(source, capture, offset, limit).stream().map(SourceLogViews.Table::from).toList();
    }

    public Optional<SourceLogViews.Replica> replica(String source, String capture, String table) {
        return replicas.read(source, capture, table).map(SourceLogViews.Replica::from);
    }

    public Optional<SourceLogViews.Replica> updateReplica(String source, String capture, String table,
            boolean enabled, SourceLogViews.RowKey key, Long expectedKeyVersion) {
        return replicas.update(source, capture, table, enabled, key == null ? null : key.toStore(), expectedKeyVersion)
                .map(SourceLogViews.Replica::from);
    }

    public Optional<SourceLogViews.Replica> rebuildReplica(String source, String capture, String table,
            long expectedKeyVersion, long expectedGeneration, long configurationRevision) {
        return replicas.rebuild(source, capture, table, expectedKeyVersion, expectedGeneration, configurationRevision)
                .map(SourceLogViews.Replica::from);
    }

    public Optional<SourceLogViews.GapPage> gaps(String source, String capture, String table, Long before, int limit) {
        if (capture.isBlank() || table.isBlank() || table.length() > 512 || before != null && before < 0
                || limit < 1 || limit > 512)
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "Expected a capture, table, nonnegative cursor and a limit from 1 to 512"), null);
        return store.srsLogGaps(source, capture, table, before, limit + 1).map(rows -> {
            var page = rows.stream().limit(limit).map(SourceLogViews.Gap::from).toList();
            return new SourceLogViews.GapPage(page, rows.size() > limit ? page.getLast().first() : null);
        });
    }

    public Optional<SourceLogViews.Details> detail(String source, String capture, String table, int days) {
        if (capture.isBlank() || table.isBlank() || table.length() > 512 || days != 7 && days != 14 && days != 30) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "A capture, table and a UTC range of 7, 14 or 30 days are required"), null);
        }
        return store.srsLogDetails(source, capture, table, days).map(SourceLogViews.Details::from);
    }
}
