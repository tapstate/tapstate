package io.tapstate.spi.store;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Read views and CONFIG commands for a verified Source replica binding. */
public interface SrsManagementViews {
    SrsManagementViews UNAVAILABLE = new SrsManagementViews() {};

    enum LogState { STARTING, RUNNING, STOPPING, STOPPED, FAILED, UNKNOWN }
    enum ReplicaState { EXCLUDED, WAITING_FOR_KEY, WAITING_FOR_WRITER, DISABLED, BUILDING, CATCHING_UP, READY, FAILED }

    record Source(String id, String capture, boolean logsEnabled, LogState logState, String retention, long enabledReplicas,
            io.tapstate.core.lifecycle.ObservationFailure failure) {}
    record Table(String table, boolean included, ReplicaState replicaState, Long appliedThrough, Long lastDurableTime,
            Long catchUpThrough, boolean rebuildOnEnable, io.tapstate.core.lifecycle.ObservationFailure failure) {}
    record Replica(String table, String capture, ReplicaState state, SrsReplicaSettingsStore.RowKey rowKey,
            Long keyVersion, Long appliedThrough, Long catchUpThrough, boolean rebuildOnEnable, String collection,
            DataBrowserTableInfo statistics, int dependents, List<String> actions,
            io.tapstate.core.lifecycle.ObservationFailure failure, Long generation, long configurationRevision) {}

    default List<Source> sources(int offset, int limit) { return List.of(); }
    default Optional<Source> source(String id) { return Optional.empty(); }
    default List<Table> tables(String source, String capture, int offset, int limit) { return List.of(); }
    default Optional<Replica> replica(String source, String capture, String table, DataBrowser browser) { return Optional.empty(); }
    default Set<String> dependents(String source, String capture, String table) { return Set.of(); }

    default Optional<Replica> update(String source, String capture, String table, boolean enabled,
            SrsReplicaSettingsStore.RowKey key, Long expectedKeyVersion, DataBrowser browser) { return Optional.empty(); }

    default Optional<Replica> rebuild(String source, String capture, String table, long expectedKeyVersion,
            long expectedGeneration, long configurationRevision, DataBrowser browser) { return Optional.empty(); }
}
