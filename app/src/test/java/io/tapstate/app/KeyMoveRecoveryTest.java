package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Op;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.store.*;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class KeyMoveRecoveryTest {
    @Test
    void aRetainedRingSequenceCannotBorrowTheCheckpointsCaptureEpoch() {
        var scope = new PipelineIntentScope("cluster", 1, "incarnation", "flow", 1);
        var claim = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "flow"),
                new WorkloadOwner("node", "boot"), 1, 1, 0);
        var stream = new PipelineKeyMoveWindows.Stream("channel", "input", "orders", null);
        var range = new PipelineKeyMoveWindows.Range(3, 7, 12);
        var observed = new PipelineKeyMoveWindows.Window(scope, 98, new ExecutionFence(scope, claim).operatorExecutionKey(),
                UUID.randomUUID(), Map.of(stream, range));
        var through = new SourceOrder(3, 12);
        var writers = new SrsConsumerWriterRun(1, claim, "run", Map.of("orders", List.of("a")),
                Map.of("orders", Map.of("a", new WriterProgress(through, null))));
        var consumer = mock(SrsConsumerProgress.class);
        var cursor = mock(ConsumerOffset.class);
        when(consumer.cursor()).thenReturn(cursor);
        when(consumer.writerRun()).thenReturn(writers);
        when(consumer.membershipRevision()).thenReturn(1L);
        when(consumer.ringDoneThrough()).thenReturn(Map.of("orders", 100L));
        var views = mock(SrsStoreViews.class);
        var chains = mock(SrsChainStore.class);
        var consumers = mock(SrsConsumerStore.class);
        var chain = mock(SrsChainState.class);
        var table = new SrsTableCheckpoint(new SrsModelKey("channel", "orders", "incarnation", 3, 1), 12);
        when(chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new ChainPosition(through, "capture"), Map.of("orders", table)));
        when(chains.load("channel")).thenReturn(java.util.Optional.of(chain));
        when(consumers.progress(any())).thenReturn(java.util.Optional.of(consumer));
        var log = spy(new InMemorySrsLogStore());
        String ring = SrsRingbuffer.ringName("channel", "orders");
        log.store(ring, 12, record(3, null));
        when(views.srs(any(), any())).thenReturn(new SrsStores(chains, mock(SrsModelStore.class), log, consumers));
        var windows = mock(PipelineKeyMoveWindows.class);
        when(windows.retire(any(), anyMap(), anyMap())).thenAnswer(call ->
                range.coveredBy(call.<Map<PipelineKeyMoveWindows.Stream, SourceOrder>>getArgument(1).get(stream)) &&
                range.coveredBy(call.<Map<PipelineKeyMoveWindows.Stream, SourceOrder>>getArgument(2).get(stream)));
        when(cursor.sinkAckedByTable()).thenReturn(Map.of("orders", new ChainPosition(new SourceOrder(2, 100), null)));
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).isFalse();
        when(consumer.ringDoneThrough()).thenReturn(Map.of("orders", 12L));
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).isFalse();
        when(cursor.sinkAckedByTable()).thenReturn(Map.of("orders", new ChainPosition(through, null)));
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).isTrue();

        var advanced = new SrsTableCheckpoint(table.model(), 15);
        when(chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 15), "next"),
                Map.of("orders", advanced)));
        log.store(ring, 13, record(3, null));
        log.store(ring, 15, record(3, "next"));
        clearInvocations(log);
        assertThat(KeyMoveRecovery.retireLive(windows, observed, views, () -> {})).isTrue();
        verifyNoInteractions(log);
        clearInvocations(windows);
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).as("missing sequence 14").isFalse();
        log.store(ring, 14, record(0, null));
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).as("unverified epoch").isFalse();
        log.store(ring, 14, record(4, null));
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).as("foreign epoch").isFalse();
        log.store(ring, 14, record(3, null));
        log.store(ring, 12, record(3, "different"));
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).as("different token").isFalse();
        verifyNoInteractions(windows);
        log.trim(ring, 12);
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).as("only confirmed prefix trimmed").isTrue();
        var backlog = new SrsTableCheckpoint(table.model(), 300);
        when(chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 300), "end"),
                Map.of("orders", backlog)));
        for (long seq = 16; seq <= 300; seq++) log.store(ring, seq, record(3, null));
        log.store(ring, 301, record(0, null));
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).as("fixed checkpoint").isTrue();
        clearInvocations(windows);
        doAnswer(call -> {
            log.trim(ring, 13);
            return call.callRealMethod();
        }).when(log).readBatch(eq(ring), longThat(first -> first > 12), anyInt());
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).as("trim during scan").isFalse();
        verifyNoInteractions(windows);
    }

    private static final class StoppedLog {
        final InMemorySrsLogStore log = new InMemorySrsLogStore();
        final String ring = SrsRingbuffer.ringName("channel", "orders");
        final SrsChainStore chains = mock(SrsChainStore.class);
        final SrsStores stores = new SrsStores(chains, mock(SrsModelStore.class), log, mock(SrsConsumerStore.class));
        final SrsChainState chain = mock(SrsChainState.class);
        final SrsModelKey model = new SrsModelKey("channel", "orders", "cache", 3, 1);
        final SrsConsumerProgress consumer = mock(SrsConsumerProgress.class);
        final ConsumerOffset cursor = mock(ConsumerOffset.class);

        StoppedLog() {
            when(chain.miningChainId()).thenReturn("channel");
            when(chain.epoch()).thenReturn(3L);
            when(chains.load("channel")).thenReturn(java.util.Optional.of(chain));
            when(consumer.context()).thenReturn(new SrsConsumerContext(new SrsConsumerKey("channel", "flow", "input"), 1));
            when(consumer.cursor()).thenReturn(cursor);
        }

        void verify() {
            KeyMoveRecovery.requireStoppedLogs(stores, List.of(consumer), () -> {}, (source, token) -> {});
        }
    }

    @Test
    void stoppedConsumerRequiresTheExactConfirmationAndTheEntireUnreadSuffix() {
        var f = new StoppedLog();
        when(f.chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 19), "end"),
                Map.of("orders", new SrsTableCheckpoint(f.model, 14))));
        when(f.cursor.sinkAckedByTable()).thenReturn(Map.of("orders", new ChainPosition(new SourceOrder(3, 12), "t12")));
        f.log.store(f.ring, 12, record(3, "t12"));
        f.log.store(f.ring, 14, record(3, "t14"));
        assertThatThrownBy(f::verify).isInstanceOf(TapstateException.class);
        f.log.store(f.ring, 13, record(2, "t13"));
        assertThatThrownBy(f::verify).isInstanceOf(TapstateException.class);
        f.log.store(f.ring, 13, record(3, "t13"));
        f.verify();
        f.log.store(f.ring, 12, record(3, "other"));
        assertThatThrownBy(f::verify).isInstanceOf(TapstateException.class);
        f.log.trim(f.ring, 12);
        f.verify();
        f.log.trim(f.ring, 13);
        assertThatThrownBy(f::verify).isInstanceOf(TapstateException.class);
    }

    @Test
    void trimmingAnEarlierTableAfterItsLastBatchInvalidatesTheWholeComparison() {
        var f = new StoppedLog();
        var items = new SrsModelKey("channel", "items", "cache", 3, 1);
        when(f.chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 19), "end"),
                Map.of("orders", new SrsTableCheckpoint(f.model, 13), "items", new SrsTableCheckpoint(items, 13))));
        var cursor = new java.util.LinkedHashMap<String, ChainPosition>();
        for (var table : List.of("orders", "items")) {
            cursor.put(table, new ChainPosition(new SourceOrder(3, 12), "t12"));
            var ring = SrsRingbuffer.ringName("channel", table);
            f.log.store(ring, 12, record(3, "t12"));
            f.log.store(ring, 13, record(3, "t13"));
        }
        when(f.cursor.sinkAckedByTable()).thenReturn(cursor);
        var log = spy(f.log);
        doAnswer(call -> {
            log.trim(f.ring, 13);
            return call.callRealMethod();
        }).when(log).readBatch(eq(SrsRingbuffer.ringName("channel", "items")), anyLong(), anyInt());
        var stores = new SrsStores(f.chains, f.stores.models(), log, f.stores.consumers());
        assertThatThrownBy(() -> KeyMoveRecovery.requireStoppedLogs(stores, List.of(f.consumer), () -> {}, (source, token) -> {}))
                .isInstanceOf(TapstateException.class);
        verify(log, times(2)).readBatch(anyString(), anyLong(), anyInt());
    }

    @Test
    void retentionDuringCandidateDeliveryInvalidatesTheScanWithoutRereadingTheBacklog() {
        var f = new StoppedLog();
        when(f.chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 19), "end"),
                Map.of("orders", new SrsTableCheckpoint(f.model, 13))));
        when(f.cursor.sinkAckedByTable()).thenReturn(Map.of("orders", new ChainPosition(new SourceOrder(3, 12), "t12")));
        f.log.store(f.ring, 12, record(3, "t12"));
        f.log.store(f.ring, 13, record(3, "t13"));
        var log = spy(f.log);
        var stores = new SrsStores(f.chains, f.stores.models(), log, f.stores.consumers());
        var check = KeyMoveRecovery.requireStoppedLogs(stores, List.of(f.consumer), () -> {}, (source, token) -> {});
        log.trim(f.ring, 12);
        check.run();
        log.trim(f.ring, 13);
        assertThatThrownBy(check::run).isInstanceOf(TapstateException.class);
        verify(log, times(1)).readBatch(anyString(), anyLong(), anyInt());
    }

    @Test
    void recheckRequiresTheSourceLogAtTheVerifiedEndEvenWhenTheChainHasAdvanced() {
        var f = new StoppedLog();
        var tables = Map.of("orders", new SrsTableCheckpoint(f.model, 12));
        when(f.chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 19), "end"), tables));
        when(f.cursor.sinkAckedByTable()).thenReturn(Map.of("orders", new ChainPosition(new SourceOrder(3, 12), "t12")));
        f.log.store(f.ring, 12, record(3, "t12"));
        var calls = new java.util.ArrayList<String>();
        var recheck = KeyMoveRecovery.requireStoppedLogs(f.stores, List.of(f.consumer), () -> {}, (source, token) -> {
            calls.add(source + "/" + token);
            if (calls.size() == 2) throw ThreeLayerStorePort.refused();
        });
        assertThat(calls).containsExactly("input/end");
        when(f.chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 20), "later"), tables));
        assertThatThrownBy(recheck::run).isInstanceOf(TapstateException.class);
        assertThat(calls).containsExactly("input/end", "input/end");
    }

    @Test
    void aNewCaptureOwnerCannotUseThePreviousEpochCheckpointDuringHandoff() {
        var f = new StoppedLog();
        var confirmed = new ChainPosition(new SourceOrder(3, 12), "t12");
        var checkpoint = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 19), "end"),
                Map.of("orders", new SrsTableCheckpoint(f.model, 12)));
        when(f.chain.checkpoint()).thenReturn(checkpoint);
        when(f.cursor.sinkAckedByTable()).thenReturn(Map.of("orders", confirmed));
        f.log.store(f.ring, 12, record(3, "t12"));
        var recheck = KeyMoveRecovery.requireStoppedLogs(f.stores, List.of(f.consumer), () -> {}, (source, token) -> {});

        // openServingEpoch advances the chain before the new reader publishes its first checkpoint.
        assertThatThrownBy(() -> KeyMoveRecovery.requireStoppedLogs(f.stores, List.of(f.consumer), () -> {},
                (source, token) -> when(f.chain.epoch()).thenReturn(4L))).isInstanceOf(TapstateException.class);
        assertThatThrownBy(recheck::run).isInstanceOf(TapstateException.class);
        assertThatThrownBy(f::verify).isInstanceOf(TapstateException.class);
    }

    @Test
    void newArrivalsCanAdvanceTheSameChainButCannotReplaceItsCheckpointOrTableModel() {
        var f = new StoppedLog();
        var old = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 19), "end"),
                Map.of("orders", new SrsTableCheckpoint(f.model, 12)));
        when(f.cursor.sinkAckedByTable()).thenReturn(Map.of("orders", new ChainPosition(new SourceOrder(3, 12), "t12")));
        f.log.store(f.ring, 12, record(3, "t12"));
        var advanced = new ChainPosition(new SourceOrder(3, 20), "next");
        var replacement = new SrsModelKey("channel", "orders", "cache", 4, 1);
        for (var changed : List.of(new SrsCaptureCheckpoint(advanced, Map.of("orders", new SrsTableCheckpoint(replacement, 12))),
                new SrsCaptureCheckpoint(new ChainPosition(old.position().order(), "other"), old.tables()),
                new SrsCaptureCheckpoint(advanced, Map.of("orders", new SrsTableCheckpoint(f.model, 11))))) {
            when(f.chain.checkpoint()).thenReturn(old, changed);
            assertThatThrownBy(f::verify).isInstanceOf(TapstateException.class);
        }
        f.log.store(f.ring, 13, record(3, "t13"));
        when(f.chain.checkpoint()).thenReturn(old,
                new SrsCaptureCheckpoint(advanced, Map.of("orders", new SrsTableCheckpoint(f.model, 13))));
        f.verify();
    }

    @Test
    void sharedCaptureMustBridgeEveryNewSequenceBeforeAcceptingTheNextCheckpoint() {
        var f = new StoppedLog();
        when(f.cursor.sinkAckedByTable()).thenReturn(Map.of("orders", new ChainPosition(new SourceOrder(3, 12), "t12")));
        when(f.chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 19), "end"),
                Map.of("orders", new SrsTableCheckpoint(f.model, 12))));
        f.log.store(f.ring, 12, record(3, "t12"));
        var log = spy(f.log);
        var stores = new SrsStores(f.chains, f.stores.models(), log, f.stores.consumers());
        var calls = new java.util.ArrayList<String>();
        var verify = KeyMoveRecovery.requireStoppedLogs(stores, List.of(f.consumer), () -> {}, (source, token) -> {
            calls.add(token);
            if (token.equals("expired")) throw ThreeLayerStorePort.refused();
        });
        var next = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 20), "next"),
                Map.of("orders", new SrsTableCheckpoint(f.model, 15)));
        when(f.chain.checkpoint()).thenReturn(next);
        log.store(f.ring, 15, record(3, "t15"));
        assertThatThrownBy(verify::run).isInstanceOf(TapstateException.class);
        log.store(f.ring, 13, record(2, "t13"));
        log.store(f.ring, 14, record(3, "t14"));
        assertThatThrownBy(verify::run).isInstanceOf(TapstateException.class);
        log.store(f.ring, 13, record(3, "t13"));
        verify.run();
        assertThat(calls).endsWith("end", "next");
        var later = Map.of("orders", new SrsTableCheckpoint(f.model, 16));
        log.store(f.ring, 16, record(3, "t16"));
        when(f.chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(next.position(), later));
        assertThatThrownBy(verify::run).isInstanceOf(TapstateException.class);
        when(f.chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 21), "expired"), later));
        assertThatThrownBy(verify::run).isInstanceOf(TapstateException.class);
        assertThat(calls).endsWith("end", "expired");
        when(f.chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 21), "ok"), later));
        verify.run();
        verify(log).readBatch(f.ring, 12L, 1);
        verify(log, times(3)).readBatch(f.ring, 13L, 3);
        verify(log, times(2)).readBatch(f.ring, 16L, 1);
        when(f.chain.checkpoint()).thenReturn(next);
        assertThatThrownBy(verify::run).isInstanceOf(TapstateException.class);
    }

    @Test
    void aPinnedSnapshotMustStillHaveSequenceZeroWhenTheFirstChangeHasArrived() {
        var f = new StoppedLog();
        var seam = new ChainPosition(SourceOrder.snapshotRow(3), "anchor");
        when(f.cursor.sinkAckedByTable()).thenReturn(Map.of("orders", seam));
        when(f.chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(seam, Map.of("orders", new SrsTableCheckpoint(f.model, -1))));
        assertThatThrownBy(f::verify).isInstanceOf(TapstateException.class);
        when(f.consumer.snapshot()).thenReturn(new SrsSnapshotPin(3, "anchor", Map.of("orders", f.model)));
        f.verify();
        when(f.chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(3, 8), "end"),
                Map.of("orders", new SrsTableCheckpoint(f.model, 0))));
        assertThatThrownBy(f::verify).isInstanceOf(TapstateException.class);
        f.log.store(f.ring, 0, record(3, "first"));
        f.verify();
        f.log.trim(f.ring, 0);
        assertThatThrownBy(f::verify).isInstanceOf(TapstateException.class);
    }

    private static SrsLogRecord record(long epoch, String token) {
        return new SrsLogRecord(token, Op.INSERT, 1, null, Map.of("id", 7), 1, epoch);
    }

    @Test
    void restartCanRetireACoveredPrivateIntervalOnlyWithTheOriginalCompleteRosterAndToken() {
        var scope = new PipelineIntentScope("cluster", 1, "incarnation", "flow", 1);
        var claim = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "flow"),
                new WorkloadOwner("node", "boot"), 1, 1, 0);
        var stream = new PipelineKeyMoveWindows.Stream("channel", "input", "orders", "producer");
        var through = new SourceOrder(2, 12);
        var range = new PipelineKeyMoveWindows.Range(2, 7, 12);
        var observed = new PipelineKeyMoveWindows.Window(scope, 98, new ExecutionFence(scope, claim).operatorExecutionKey(),
                UUID.randomUUID(), Map.of(stream, range));
        var state = mock(DirectChannelProgress.class);
        var views = mock(SrsStoreViews.class);
        var privateChannels = mock(DirectChannelStore.class);
        var cursor = mock(ConsumerOffset.class);
        when(views.directChannels(eq(new CacheBusinessScope("cluster", 1, "incarnation")), any())).thenReturn(privateChannels);
        when(privateChannels.load(new DirectChannelContext(scope, "channel", "input", "producer"))).thenReturn(state);
        when(state.cursor()).thenReturn(cursor);
        var receipt = new WriterProgress(through, null);
        var roster = Map.of("orders", List.of("a", "b"));
        var windows = mock(PipelineKeyMoveWindows.class);
        when(windows.retire(any(), anyMap(), anyMap())).thenAnswer(call -> {
            Map<PipelineKeyMoveWindows.Stream, SourceOrder> resume = call.getArgument(1);
            Map<PipelineKeyMoveWindows.Stream, SourceOrder> settled = call.getArgument(2);
            return range.coveredBy(resume.get(stream)) && range.coveredBy(settled.get(stream));
        });
        when(state.writerRun()).thenReturn(new DirectWriterRun(2, claim, new WriterRun("g1", roster,
                Map.of("orders", Map.of("a", receipt, "b", receipt)), null)));
        when(cursor.sinkAcked()).thenReturn(new ChainPosition(new SourceOrder(2, 6), "batch-start"));
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).isFalse();
        when(cursor.sinkAcked()).thenReturn(new ChainPosition(through, "batch-end"));
        when(state.writerRun()).thenReturn(new DirectWriterRun(2, claim, new WriterRun("g1", roster,
                Map.of("orders", Map.of("a", receipt)), null)));
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).isFalse();
        when(state.writerRun()).thenReturn(new DirectWriterRun(2, claim, new WriterRun("g1", roster,
                Map.of("orders", Map.of("a", receipt, "b", receipt)), null)));
        assertThat(KeyMoveRecovery.retire(windows, observed, views, () -> {})).isTrue();
    }
}
