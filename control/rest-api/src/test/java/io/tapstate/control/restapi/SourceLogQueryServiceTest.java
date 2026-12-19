package io.tapstate.control.restapi;

import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.SourceLogQueryService;
import io.tapstate.control.core.SourceLogViews;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.spi.store.DataBrowserTableInfo;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsLogDetails;
import io.tapstate.spi.store.SrsManagementViews;
import io.tapstate.spi.store.SrsReplicaSettingsStore;
import io.tapstate.spi.store.StorePort;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SourceLogQueryServiceTest {
    private final StorePort store = mock(StorePort.class);
    private final SrsManagementViews management = mock(SrsManagementViews.class);
    private final SourceLogQueryService.ReplicaAccess replicas = mock(SourceLogQueryService.ReplicaAccess.class);
    private final SourceLogQueryService service = new SourceLogQueryService(store, replicas);

    @Test void gapCursorPreservesLongSequencesAndTheExactCapture() {
        var newest = new io.tapstate.spi.store.SrsLogStore.Gap(9007199254740993L, 9007199254740995L, 10L, 9L, 15, "ack");
        var older = new io.tapstate.spi.store.SrsLogStore.Gap(2, 100001, null, 5L, 8, "expiry");
        when(store.srsLogGaps("input", "capture", "orders", null, 2)).thenReturn(Optional.of(List.of(newest, older)));
        var page = service.gaps("input", "capture", "orders", null, 1).orElseThrow();
        assertThat(page.next()).isEqualTo("9007199254740993");
        assertThat(page.ranges()).singleElement().satisfies(row -> {
            assertThat(row.count()).isEqualTo("3");
            assertThat(row.beforeTime()).isEqualTo(10);
            assertThat(row.afterTime()).isEqualTo(9);
        });
        assertThat(service.gaps("input", "other", "orders", null, 1)).isEmpty();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> service.gaps("input", "capture", "orders", -1L, 1))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class);
    }

    @Test
    void preservesExactSourceTableAndLogFactsInTheControlView() {
        var delayed = new ObservationFailure(IoError.SRS_TO_DIRECT_SOURCE_WINDOW_EXPIRED.code(), Map.of("node", "input"));
        var source = new SrsManagementViews.Source("input", "capture-a", true,
                SrsManagementViews.LogState.RUNNING, "3d", 1, delayed);
        var table = new SrsManagementViews.Table("orders", true, SrsManagementViews.ReplicaState.CATCHING_UP,
                12L, null, 15L, true, null);
        var daily = Map.of(LocalDate.of(2026, 12, 9), 0L);
        var log = new SrsLogDetails("srs_events", 17L, 300L, 11L, 27L, 100L, 900L, null, daily, delayed);
        when(store.srsManagement()).thenReturn(management);
        when(management.sources(3, 10)).thenReturn(List.of(source));
        when(management.source("input")).thenReturn(Optional.of(source));
        when(management.tables("input", "capture-a", 1, 7)).thenReturn(List.of(table));
        when(store.srsLogDetails("input", "capture-a", "orders", 30)).thenReturn(Optional.of(log));

        var sourceView = new SourceLogViews.Source("input", "capture-a", true, "RUNNING", "3d", 1, delayed);
        assertThat(service.sources(3, 10)).containsExactly(sourceView);
        assertThat(service.source("input")).contains(sourceView);
        assertThat(service.source("missing")).isEmpty();
        assertThat(service.tables("input", "capture-a", 1, 7)).containsExactly(
                new SourceLogViews.Table("orders", true, "CATCHING_UP", 12L, null, 15L, true, null));
        assertThat(service.detail("input", "capture-a", "orders", 30)).contains(
                new SourceLogViews.Details("srs_events", 17L, 300L, 11L, 27L, 100L, 900L, null, daily, delayed));
        assertThat(service.detail("input", "capture-a", "unknown", 14)).isEmpty();
    }

    @Test
    void forwardsOrderedKeysAndBothExpectedVersionsToTheBoundReplicaOperations() {
        var rowKey = new SourceLogViews.RowKey(SourceLogViews.KeyKind.SELECTED, List.of("name", "tenant"));
        var storedKey = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.SELECTED, List.of("name", "tenant"));
        var stats = new DataBrowserTableInfo(9L, null, 25L);
        var ready = new SrsManagementViews.Replica("orders", "capture-a", SrsManagementViews.ReplicaState.READY,
                storedKey, 2L, 19L, 19L, false, "srs_replica", stats, 1, List.of("rebuild"), null, 3L, 7L);
        when(replicas.read("input", "capture-a", "orders")).thenReturn(Optional.of(ready));
        when(replicas.update("input", "capture-a", "orders", true, storedKey, 1L)).thenReturn(Optional.of(ready));
        when(replicas.rebuild("input", "capture-a", "orders", 2L, 3L, 7L)).thenReturn(Optional.of(ready));
        var expected = new SourceLogViews.Replica("orders", "capture-a", "READY", rowKey,
                2L, 19L, 19L, false, "srs_replica", new SourceLogViews.Statistics(9L, null, 25L), 1,
                List.of("rebuild"), null, 3L, 7L);

        assertThat(service.replica("input", "capture-a", "orders")).contains(expected);
        assertThat(service.updateReplica("input", "capture-a", "orders", true, rowKey, 1L)).contains(expected);
        assertThat(service.rebuildReplica("input", "capture-a", "orders", 2L, 3L, 7L)).contains(expected);
        assertThat(service.updateReplica("input", "capture-a", "missing", false, null, null)).isEmpty();
        verify(replicas).update("input", "capture-a", "missing", false, null, null);
        assertThat(new SourceLogViews.RowKey(SourceLogViews.KeyKind.KEYLESS, List.of()).fields()).isEmpty();
        assertThatThrownBy(() -> new SourceLogViews.RowKey(SourceLogViews.KeyKind.SELECTED, List.of("name", "name")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusesUnsupportedLogRangesBeforeReadingTheStore() {
        for (var input : List.of("", "x".repeat(513))) {
            assertThatThrownBy(() -> service.detail("input", "capture-a", input, 7))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        }
        assertThatThrownBy(() -> service.detail("input", " ", "orders", 7))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> service.detail("input", "capture-a", "orders", 8))
                .isInstanceOf(TapstateException.class);
        org.mockito.Mockito.verifyNoInteractions(store);
    }
}
