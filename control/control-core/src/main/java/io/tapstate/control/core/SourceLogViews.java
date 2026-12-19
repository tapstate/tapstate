package io.tapstate.control.core;

import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.spi.store.DataBrowserTableInfo;
import io.tapstate.spi.store.SrsLogDetails;
import io.tapstate.spi.store.SrsManagementViews;
import io.tapstate.spi.store.SrsReplicaSettingsStore;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Source log and replica data exposed by the control plane. */
public final class SourceLogViews {
    private SourceLogViews() {}

    /** Decimal strings preserve the full signed 64-bit sequence range in browser clients. */
    public record Gap(String first, String last, String count, Long beforeTime, Long afterTime,
                      long recordedAt, String reason) {
        static Gap from(io.tapstate.spi.store.SrsLogStore.Gap value) {
            return new Gap(Long.toString(value.first()), Long.toString(value.last()),
                    Long.toString(value.last() - value.first() + 1), value.beforeTime(), value.afterTime(),
                    value.recordedAt(), value.reason());
        }
    }

    public record GapPage(List<Gap> ranges, String next) {}

    public record Details(String collection, Long collectionRows, Long collectionBytes, Long firstReadable,
            Long largestWritten, Long firstEventTime, Long lastEventTime, Long lastDurableTime,
            Map<LocalDate, Long> dailyCounts, ObservationFailure failure) {
        static Details from(SrsLogDetails value) {
            return new Details(value.collection(), value.collectionRows(), value.collectionBytes(), value.firstReadable(),
                    value.largestWritten(), value.firstEventTime(), value.lastEventTime(), value.lastDurableTime(),
                    value.dailyCounts(), value.failure());
        }
    }

    public record Source(String id, String capture, boolean logsEnabled, String logState, String retention,
            long enabledReplicas, ObservationFailure failure) {
        static Source from(SrsManagementViews.Source value) {
            return new Source(value.id(), value.capture(), value.logsEnabled(), value.logState().name(), value.retention(),
                    value.enabledReplicas(), value.failure());
        }
    }

    public record Table(String table, boolean included, String replicaState, Long appliedThrough, Long lastDurableTime,
            Long catchUpThrough, boolean rebuildOnEnable, ObservationFailure failure) {
        static Table from(SrsManagementViews.Table value) {
            return new Table(value.table(), value.included(), value.replicaState().name(), value.appliedThrough(),
                    value.lastDurableTime(), value.catchUpThrough(), value.rebuildOnEnable(), value.failure());
        }
    }

    public enum KeyKind { DISCOVERED, SELECTED, KEYLESS }

    public record RowKey(KeyKind kind, List<String> fields) {
        public RowKey {
            fields = new SrsReplicaSettingsStore.RowKey(storeKind(kind), fields).fields();
        }

        private static SrsReplicaSettingsStore.KeyKind storeKind(KeyKind kind) {
            return SrsReplicaSettingsStore.KeyKind.valueOf(Objects.requireNonNull(kind, "kind").name());
        }

        SrsReplicaSettingsStore.RowKey toStore() {
            return new SrsReplicaSettingsStore.RowKey(storeKind(kind), fields);
        }

        static RowKey from(SrsReplicaSettingsStore.RowKey value) {
            return value == null ? null : new RowKey(KeyKind.valueOf(value.kind().name()), value.fields());
        }
    }

    public record Replica(String table, String capture, String state, RowKey rowKey, Long keyVersion,
            Long appliedThrough, Long catchUpThrough, boolean rebuildOnEnable, String collection, Statistics statistics,
            int dependents, List<String> actions, ObservationFailure failure, Long generation, long configurationRevision) {
        static Replica from(SrsManagementViews.Replica value) {
            return new Replica(value.table(), value.capture(), value.state().name(), RowKey.from(value.rowKey()),
                    value.keyVersion(), value.appliedThrough(), value.catchUpThrough(), value.rebuildOnEnable(),
                    value.collection(), Statistics.from(value.statistics()), value.dependents(), value.actions(),
                    value.failure(), value.generation(), value.configurationRevision());
        }
    }

    public record Statistics(Long numOfRows, Long storageSize, Long avgObjSize) {
        static Statistics from(DataBrowserTableInfo value) {
            return value == null ? null : new Statistics(value.numOfRows(), value.storageSize(), value.avgObjSize());
        }
    }
}
