package io.tapstate.runtime.srs;

import com.hazelcast.ringbuffer.ReadResultSet;
import com.hazelcast.ringbuffer.Ringbuffer;
import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.capture.CaptureBatch;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.store.SrsModelKey;
import io.tapstate.spi.store.SrsReplicaControl;
import io.tapstate.spi.store.SrsReplicaControlStore;
import io.tapstate.spi.store.SrsReplicaId;
import io.tapstate.spi.store.SrsTableCheckpoint;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SrsReplicaTableRunTest {
    private static final String OWNER = "job";
    private static final SrsModelKey MODEL = new SrsModelKey("chain", "orders", "cache", 1, 0);
    private static final SrsReplicaId ID = new SrsReplicaId(new CacheBusinessScope("cluster", 1, "cache"),
            "source", "capture", "sales", "", "orders");

    @Test
    void snapshotProjectionFailureRetainsTheTableDiagnosticBeforeAnyWrite() {
        var fixture = new Fixture(initial());
        fixture.snapshot.add(row(1));
        var projection = new SrsReplicaRows("orders", List.of("missing"), "_id", "source_id");
        fixture.snapshotRows = projection::snapshot;
        try (var run = fixture.run(-1)) {
            assertThatThrownBy(run::pump).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SRS_REPLICA_INSERT_AFTER_INCOMPLETE);
                assertThat(failure.args()).containsEntry("source", ID.sourceId()).containsEntry("table", ID.table())
                        .containsEntry("fields", "missing").containsEntry("sequence", -1L);
                assertThat(failure.getCause()).isInstanceOf(SrsReplicaRows.Failure.class);
                assertThatThrownBy(run::pump).isSameAs(failure);
            });
            assertThat(fixture.target.rows).isEmpty();
            assertThat(run.control().pendingWrite()).isNull();
        }
    }

    @Test
    void idleReplicaChecksLocalShutdownEvenWhenTheRingIsEmpty() throws Exception {
        var fixture = new Fixture(initial());
        var stopped = new TapstateException(io.tapstate.spi.store.IoError.STORE_UNAVAILABLE, Map.of(), null);
        var member = Hazelcast.newHazelcastInstance(replicaMemberConfig());
        try {
            var job = SrsReplicaJob.submit(member, Map.of(MODEL.table(), () -> fixture.run(-1)), () -> { throw stopped; });
            await(() -> job.failure(MODEL.table()).isPresent());
            assertThat(job.failure(MODEL.table())).contains(stopped);
            assertThat(fixture.store.current.writer()).isNull();
            assertThat(fixture.target.writeCalls).isZero();
            job.job().cancel();
        } finally {
            member.shutdown();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"writer", "generation", "deadline", "pause", "handoff"})
    void idleReplicaRechecksAuthorityBeforeReadingOrRelinquishing(String wake) {
        var fixture = new Fixture(initial());
        var run = fixture.run(-1);
        run.pump().toCompletableFuture().join();
        run.pump().toCompletableFuture().join();
        long now = System.nanoTime();
        assertThat(run.idle(now, () -> {})).isTrue();
        var released = fixture.store.current.release(OWNER);
        var successor = wake.equals("generation")
                ? released.startBuild(OWNER, 1, new SrsTableCheckpoint(MODEL, -1)) : released.resume("other", 1);
        fixture.store.current = successor;
        if (wake.equals("deadline")) {
            assertThat(run.idle(now + TimeUnit.SECONDS.toNanos(2), () -> {})).isFalse();
        } else if (wake.equals("writer") || wake.equals("generation")) {
            fixture.change(0, new SrsItem(null, Op.INSERT, 1, null, Map.of("id", 1), 0, null, 1));
            assertThat(run.idle(now, () -> {})).isFalse();
        }
        assertThatThrownBy(() -> {
            switch (wake) {
                case "pause" -> run.pause();
                case "handoff" -> run.handoff("next");
                default -> run.pump();
            }
        }).isInstanceOfSatisfying(TapstateException.class, failure ->
                assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.WORKLOAD_CLAIM_FENCED));
        assertThatThrownBy(run::close).isInstanceOf(TapstateException.class);
        assertThat(fixture.store.current).isEqualTo(successor);
        assertThat(fixture.hotReads).isEmpty();
        assertThat(fixture.coldReads).isEmpty();
        assertThat(fixture.target.writeCalls).isZero();
    }

    @Test
    void quietTablePublishesAfterItsBoundedScanAndEmptyReplayRange() {
        var fixture = new Fixture(initial());
        fixture.snapshot.add(row(1));
        var run = fixture.run(-1);
        assertThat(run.pump().toCompletableFuture().join().phase()).isEqualTo(SrsReplicaControl.Phase.BUILDING);
        assertThat(run.pump().toCompletableFuture().join().phase()).isEqualTo(SrsReplicaControl.Phase.READY);
        assertThat(fixture.target.rows).containsExactlyEntriesOf(Map.of(1, row(1).after()));
        assertThat(fixture.snapshotClosed).isTrue();
        assertThat(run.control().acknowledgedThrough()).isEqualTo(-1);
        run.close();
        assertThat(fixture.store.current.writer()).isNull();
    }

    @Test
    void anEmptyTableStaysReadyWithoutInventingAReplayPosition() {
        var fixture = new Fixture(initial());
        var run = fixture.run(-1);
        run.pump().toCompletableFuture().join();
        assertThat(run.pump().toCompletableFuture().join().phase()).isEqualTo(SrsReplicaControl.Phase.READY);
        assertThat(run.pump().toCompletableFuture().join().phase()).isEqualTo(SrsReplicaControl.Phase.READY);
        assertThat(fixture.target.rows).isEmpty();
        assertThat(run.control().acknowledgedThrough()).isEqualTo(-1);
        assertThat(fixture.coldReads).isEmpty();
        assertThat(fixture.hotReads).isEmpty();
        run.close();
    }

    @Test
    void coldReplayContinuesAtTheSameHotSequenceAndConvergesAfterADelete() {
        var fixture = new Fixture(initial());
        fixture.snapshot.addAll(List.of(row(1), row(2)));
        fixture.change(0, new SrsItem(null, Op.DELETE, 1, Map.of("id", 1), null, 0, null, 1));
        fixture.change(1, new SrsItem(null, Op.INSERT, 2, null, Map.of("id", 3), 0, null, 1));
        fixture.change(2, new SrsItem(null, Op.INSERT, 3, null, Map.of("id", 4), 0, null, 1));
        fixture.hotHead = 2;
        var run = fixture.run(2);
        while (run.control().phase() != SrsReplicaControl.Phase.READY) run.pump().toCompletableFuture().join();

        assertThat(run.control().acknowledgedThrough()).isEqualTo(2);
        assertThat(fixture.target.rows).containsOnlyKeys(2, 3, 4);
        assertThat(fixture.coldReads).containsExactly(0L, 1L);
        assertThat(fixture.hotReads).containsExactly(2L);
        var handedOff = run.handoff("original-vertex");
        assertThat(handedOff.nextSequence()).isEqualTo(3);
        assertThat(handedOff.collection()).isEqualTo(initial().collection());
        assertThat(fixture.store.current.writer()).isEqualTo("original-vertex");
    }

    @Test
    void rebuildClearsTheOriginalCollectionBeforeOpeningTheSnapshot() {
        var previous = initial().finishScan(OWNER, new SrsTableCheckpoint(MODEL, -1)).publishReady(OWNER)
                .release(OWNER).startBuild(OWNER, 1, new SrsTableCheckpoint(MODEL, -1));
        var fixture = new Fixture(previous);
        fixture.target.rows.put(9, Map.of("id", 9));
        fixture.snapshot.add(row(2));
        var run = fixture.run(-1);
        run.pump().toCompletableFuture().join();
        run.pump().toCompletableFuture().join();

        assertThat(fixture.clearCalled).isTrue();
        assertThat(fixture.target.rows).containsOnlyKeys(2);
        assertThat(run.control().collection()).isEqualTo(previous.collection());
    }

    @Test
    void aNewGenerationAfterAnInterruptedClearRebuildsInPlaceAndFencesTheOldWriter() {
        var anchor = new SrsTableCheckpoint(MODEL, -1);
        var interrupted = initial().release(OWNER).startBuild("old", 1, anchor);
        var next = interrupted.release("old").startBuild(OWNER, 1, anchor);
        var fixture = new Fixture(next);
        assertThat(next.collection()).isEqualTo(interrupted.collection());
        assertThat(next.generation()).isEqualTo(interrupted.generation() + 1);
        assertThat(fixture.store.replace(interrupted, interrupted.beginWrite("old",
                new SrsReplicaControl.Write("late-clear", -1)))).isFalse();
        fixture.target.rows.put(9, Map.of("id", 9));
        fixture.snapshot.add(row(2));
        try (var run = fixture.run(-1)) {
            for (int i = 0; i < 4 && run.control().phase() != SrsReplicaControl.Phase.READY; i++)
                run.pump().toCompletableFuture().join();
            assertThat(run.control().phase()).isEqualTo(SrsReplicaControl.Phase.READY);
            assertThat(fixture.clearCalled).isTrue();
            assertThat(fixture.target.rows).containsOnlyKeys(2);
        }
    }

    @Test
    void resumedCatchUpNeverOpensTheSnapshotAndAnUnknownWriteNeverClears() {
        var catchingUp = initial().finishScan(OWNER, new SrsTableCheckpoint(MODEL, -1));
        var fixture = new Fixture(catchingUp);
        fixture.forbidSnapshot = true;
        var run = fixture.run(-1);
        assertThat(run.pump().toCompletableFuture().join().phase()).isEqualTo(SrsReplicaControl.Phase.READY);
        assertThat(fixture.clearCalled).isFalse();

        var clearing = run.control().release(OWNER).startBuild(OWNER, 1, new SrsTableCheckpoint(MODEL, -1));
        var pending = clearing.beginWrite(OWNER, new SrsReplicaControl.Write("unknown-clear", -1));
        var blocked = new Fixture(pending);
        assertThatThrownBy(() -> blocked.run(-1).pump()).isInstanceOf(TapstateException.class);
        assertThat(blocked.clearCalled).isFalse();
        assertThat(blocked.snapshotOpened).isFalse();
    }

    @Test
    void expiredDurableReplayNeverAppliesTheSameSequenceStillInTheHotRing() {
        var catchUp = initial().finishScan(OWNER, new SrsTableCheckpoint(MODEL, 0));
        var fixture = new Fixture(catchUp);
        fixture.change(0, new SrsItem(null, Op.INSERT, 1, null, Map.of("id", 7), 0, null, 1));
        fixture.trimmedThrough = 0;
        var run = fixture.run(0);
        assertThatThrownBy(run::pump).isInstanceOfSatisfying(TapstateException.class, failure ->
                assertThat(failure.code()).isEqualTo(CaptureError.SRS_RESUME_WINDOW_EXPIRED));
        assertThat(fixture.target.writeCalls).isZero();
        assertThat(fixture.store.current).isEqualTo(catchUp);
        assertThat(fixture.hotReads).isEmpty();
        run.close();
    }

    @Test
    void anOutOfScopeSnapshotRowFailsTheRunBeforeWritingOrPublishing() {
        var fixture = new Fixture(initial());
        fixture.snapshot.add(Envelope.read(0, "items", Map.of("id", 3), null));
        var run = fixture.run(-1);
        assertThatThrownBy(run::pump).isInstanceOf(TapstateException.class);
        assertThatThrownBy(run::pump).isInstanceOf(TapstateException.class);
        assertThat(fixture.target.writeCalls).isZero();
        assertThat(fixture.store.current).isEqualTo(initial());
        run.close();
        assertThat(fixture.snapshotClosed).isTrue();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aJetVertexCanYieldAndResumeTheSameTableAtItsDurableNextSequence(boolean commitBeforeLostReply) throws Exception {
        var member = Hazelcast.newHazelcastInstance(replicaMemberConfig());
        try {
            var fixture = new Fixture(initial());
            fixture.snapshot.add(row(1));
            var job = SrsReplicaJob.submit(member, Map.of(MODEL.table(), () -> fixture.run(-1)));
            await(() -> fixture.store.current.phase() == SrsReplicaControl.Phase.READY);
            var held = job.handoff(MODEL.table(), "successor").get(10, TimeUnit.SECONDS);
            assertThat(held.nextSequence()).isZero();
            fixture.change(0, new SrsItem(null, Op.DELETE, 1, Map.of("id", 1), null, 0, null, 1));
            fixture.forbidSnapshot = true;
            fixture.store.failNextAcknowledgement.set(commitBeforeLostReply);
            job.attach(MODEL.table(), () -> fixture.run(-1, "successor"));
            await(() -> fixture.store.current.acknowledgedThrough() == 0);
            fixture.change(1, new SrsItem(null, Op.INSERT, 2, null, Map.of("id", 2), 0, null, 1));
            await(() -> fixture.store.current.acknowledgedThrough() == 1);
            assertThat(fixture.target.rows).containsOnlyKeys(2);
            assertThat(fixture.target.writeCalls).isEqualTo(3);
            assertThat(fixture.store.current.generation()).isEqualTo(held.generation());
            assertThat(job.failure(MODEL.table())).isEmpty();
            var paused = job.pause(MODEL.table()).get(10, TimeUnit.SECONDS);
            assertThat(paused.writer()).isNull();
            assertThat(paused.nextSequence()).isEqualTo(2);
            assertThat(paused.collection()).isEqualTo(held.collection());
            job.job().cancel();
        } finally {
            member.shutdown();
        }
    }

    @Test
    void failedAsyncWriteRetainsItsTypedCauseOnTheIdleVertex() throws Exception {
        var fixture = new Fixture(initial());
        fixture.snapshot.add(row(1));
        var cause = new TapstateException(io.tapstate.spi.store.IoError.SRS_CONSUMER_UNAVAILABLE,
                Map.of("chain", "chain"), null);
        var rejection = new io.tapstate.spi.sink.SinkWriteNotApplied(cause);
        fixture.target.rejection = rejection;
        var member = Hazelcast.newHazelcastInstance(replicaMemberConfig());
        try {
            var job = SrsReplicaJob.submit(member, Map.of(MODEL.table(), () -> fixture.run(-1)));
            await(() -> job.failure(MODEL.table()).isPresent());
            assertThat(job.job().getFuture()).isNotDone();
            assertThat(fixture.store.current.pendingWrite()).isNull();
            assertThat(fixture.store.current.writer()).isNull();
            assertThat(job.retryableRejection(MODEL.table())).isEmpty();
            assertThat(job.failure(MODEL.table()).orElseThrow()).isSameAs(rejection).hasCause(cause);
            job.job().cancel();
        } finally {
            member.shutdown();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aSettledReplayRejectionGetsOneRetryPerAcknowledgedPosition(boolean catchingUp) throws Exception {
        var fixture = new Fixture(initial().finishScan(OWNER, new SrsTableCheckpoint(MODEL, catchingUp ? 0 : -1)));
        var member = Hazelcast.newHazelcastInstance(replicaMemberConfig());
        try {
            var job = SrsReplicaJob.submit(member, Map.of(MODEL.table(), () -> fixture.run(-1)));
            if (!catchingUp) await(() -> fixture.store.current.phase() == SrsReplicaControl.Phase.READY);
            fixture.forbidSnapshot = true;
            var rejection = new io.tapstate.spi.sink.SinkWriteNotApplied(new TapstateException(
                    io.tapstate.spi.store.IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", "chain"), null));
            fixture.target.rejection = rejection;
            fixture.change(0, new SrsItem(null, Op.INSERT, 1, null, Map.of("id", 1), 0, null, 1));
            await(() -> job.retryableRejection(MODEL.table()).isPresent());
            var first = job.retryableRejection(MODEL.table()).orElseThrow();
            assertThat(first.phase()).isEqualTo(catchingUp ? SrsReplicaControl.Phase.CATCHING_UP : SrsReplicaControl.Phase.READY);
            assertThat(first.nextSequence()).isZero();
            assertThat(first.writer()).isNull();
            fixture.target.rejection = null;
            fixture.store.current = first.resume("retry", 1);
            job.attach(MODEL.table(), () -> fixture.run(-1, "retry"));
            await(() -> fixture.store.current.acknowledgedThrough() == 0);
            assertThat(fixture.target.rows).containsOnlyKeys(1);
            fixture.target.rejection = rejection;
            fixture.change(1, new SrsItem(null, Op.INSERT, 2, null, Map.of("id", 2), 0, null, 1));
            await(() -> job.retryableRejection(MODEL.table()).isPresent());
            var second = job.retryableRejection(MODEL.table()).orElseThrow();
            assertThat(second.nextSequence()).isOne();
            fixture.store.current = second.resume("retry-next", 1);
            job.attach(MODEL.table(), () -> fixture.run(-1, "retry-next"));
            await(() -> job.failure(MODEL.table()).isPresent());
            assertThat(job.retryableRejection(MODEL.table())).isEmpty();
            assertThat(job.failure(MODEL.table())).contains(rejection);
            assertThat(fixture.store.current.nextSequence()).isOne();
            assertThat(fixture.store.current.generation()).isEqualTo(first.generation());
            assertThat(fixture.target.rows).containsOnlyKeys(1);
            job.job().cancel();
        } finally {
            member.shutdown();
        }
    }

    @Test
    void theOriginalJetVertexResumesAfterTheCommittedHandoffResponseIsLost() throws Exception {
        var member = Hazelcast.newHazelcastInstance(replicaMemberConfig());
        try {
            String home = "a".repeat(64);
            String rebuild = "b".repeat(64);
            String grantWriter = "handoff:return-to-home";
            var placed = SrsReplicaControl.reserved(ID, ID.shortName(0), 1)
                    .place(new SrsReplicaControl.Placement(home, rebuild))
                    .startBuild(OWNER, 1, new SrsTableCheckpoint(MODEL, -1));
            var fixture = new Fixture(placed);
            fixture.snapshot.add(row(1));
            fixture.change(0, new SrsItem(null, Op.INSERT, 1, null, Map.of("id", 2), 0, null, 1));
            var homeSlots = new HashMap<String, Supplier<SrsReplicaTableRun>>();
            homeSlots.put(MODEL.table(), null);
            var originalJob = SrsReplicaJob.submit(member, homeSlots);
            var rebuildJob = SrsReplicaJob.submit(member, Map.of(MODEL.table(), () -> fixture.run(0)));
            await(() -> fixture.store.current.phase() == SrsReplicaControl.Phase.READY);
            var before = fixture.store.current;
            assertThat(before.acknowledgedThrough()).isZero();
            assertThat(before.placement()).isEqualTo(new SrsReplicaControl.Placement(home, rebuild));

            fixture.store.loseNextTransferResponse.set(true);
            assertThatThrownBy(() -> rebuildJob.handoff(MODEL.table(), grantWriter).get(10, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasRootCauseMessage("handoff response lost after the control commit");
            var grant = fixture.store.current;
            assertThat(grant).isEqualTo(before.transfer(OWNER, grantWriter, 0));
            assertThat(grant.handoffPending()).isTrue();
            assertThat(grant.placement()).isEqualTo(new SrsReplicaControl.Placement(home, home));
            assertThat(grant.nextSequence()).isOne();

            var accepted = grant.acceptHandoff("home-writer");
            assertThat(fixture.store.replace(grant, accepted)).isTrue();
            assertThat(fixture.store.replace(grant, grant.acceptHandoff("other-writer"))).isFalse();
            fixture.forbidSnapshot = true;
            fixture.change(1, new SrsItem(null, Op.DELETE, 2, Map.of("id", 1), null, 0, null, 1));
            fixture.change(2, new SrsItem(null, Op.INSERT, 3, null, Map.of("id", 3), 0, null, 1));
            originalJob.attach(MODEL.table(), () -> fixture.run(0, "home-writer"));
            await(() -> fixture.store.current.acknowledgedThrough() == 2);
            assertThat(fixture.hotReads).containsExactly(0L, 1L, 2L);
            assertThat(fixture.target.rows).containsOnlyKeys(2, 3);
            assertThat(fixture.target.writeCalls).isEqualTo(4);
            assertThat(fixture.store.current.writer()).isEqualTo("home-writer");
            assertThat(fixture.store.current.generation()).isEqualTo(grant.generation());
            assertThat(fixture.store.current.collection()).isEqualTo(grant.collection());
        } finally {
            member.shutdown();
        }
    }

    private static Config replicaMemberConfig() {
        var config = new Config().setClusterName("replica-table-" + System.nanoTime());
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        return config;
    }

    private static Envelope row(int id) {
        return new Envelope(Op.READ, 1, "orders", null, Map.of("id", id), null);
    }

    private static void await(java.util.function.BooleanSupplier ready) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!ready.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(20);
        assertThat(ready.getAsBoolean()).isTrue();
    }

    private static SrsReplicaControl initial() {
        return SrsReplicaControl.reserved(ID, ID.shortName(0), 1)
                .startBuild(OWNER, 1, new SrsTableCheckpoint(MODEL, -1));
    }

    private static final class Fixture {
        private final Control store;
        private final Target target = new Target();
        private final List<Envelope> snapshot = new ArrayList<>();
        private final ConcurrentSkipListMap<Long, SrsItem> changes = new ConcurrentSkipListMap<>();
        private final List<Long> coldReads = new ArrayList<>();
        private final List<Long> hotReads = new ArrayList<>();
        private final AtomicBoolean clearCalled = new AtomicBoolean();
        private final AtomicBoolean snapshotOpened = new AtomicBoolean();
        private final AtomicBoolean snapshotClosed = new AtomicBoolean();
        private long hotHead;
        private long trimmedThrough = -1;
        private boolean forbidSnapshot;
        private java.util.function.UnaryOperator<Envelope> snapshotRows = java.util.function.UnaryOperator.identity();

        private Fixture(SrsReplicaControl control) { store = new Control(control); }
        private void change(long sequence, SrsItem item) { changes.put(sequence, item); }

        /** A hot run read from {@code first} to the tail, at most {@code max} records, each counted as a hot read. */
        private ReadResultSet<SrsItem> readMany(long first, int max) {
            var available = new ArrayList<>(changes.tailMap(first).entrySet());
            var run = available.subList(0, Math.min(max, available.size()));
            run.forEach(entry -> hotReads.add(entry.getKey()));
            return new ReadResultSet<>() {
                @Override public int readCount() { return run.size(); }
                @Override public SrsItem get(int index) { return run.get(index).getValue(); }
                @Override public long getSequence(int index) { return run.get(index).getKey(); }
                @Override public int size() { return run.size(); }
                @Override public long getNextSequenceToReadFrom() {
                    return run.isEmpty() ? first : run.getLast().getKey() + 1;
                }
                @Override public Iterator<SrsItem> iterator() {
                    return run.stream().map(Map.Entry::getValue).iterator();
                }
            };
        }

        private SrsReplicaTableRun run(long catchUpThrough) {
            return run(catchUpThrough, OWNER);
        }

        @SuppressWarnings("unchecked")
        private SrsReplicaTableRun run(long catchUpThrough, String owner) {
            Ringbuffer<SrsItem> backing = (Ringbuffer<SrsItem>) Proxy.newProxyInstance(
                    Ringbuffer.class.getClassLoader(), new Class<?>[]{Ringbuffer.class}, (proxy, method, args) -> switch (method.getName()) {
                        case "getName" -> SrsRingbuffer.ringName("chain", "orders");
                        case "headSequence" -> hotHead;
                        case "tailSequence" -> changes.isEmpty() ? -1L : changes.lastKey();
                        case "readOne" -> { long sequence = (Long) args[0]; hotReads.add(sequence); yield changes.get(sequence); }
                        case "readManyAsync" -> CompletableFuture.completedFuture(readMany((Long) args[0], (Integer) args[2]));
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
            SrsLogStore log = new SrsLogStore() {
                @Override public void store(String ring, long seq, SrsLogRecord record) { throw new UnsupportedOperationException(); }
                @Override public void storeAll(String ring, long seq, List<SrsLogRecord> records) { throw new UnsupportedOperationException(); }
                @Override public Optional<SrsLogRecord> load(String ring, long seq) {
                    coldReads.add(seq);
                    var item = changes.get(seq);
                    return Optional.ofNullable(item).map(value -> new SrsLogRecord(null, value.op(), value.ts(),
                            value.before(), value.after(), value.schemaVer(), 1));
                }
                @Override public long largestSequence(String ring) { return changes.isEmpty() ? -1 : changes.lastKey(); }
                @Override public SrsLogBounds bounds(String ring) { return new SrsLogBounds(largestSequence(ring), trimmedThrough); }
                @Override public void trim(String ring, long through) { throw new UnsupportedOperationException(); }
            };
            return new SrsReplicaTableRun(store, store.current, owner, target, () -> {
                if (forbidSnapshot) throw new AssertionError("resume opened a snapshot");
                if (store.current.generation() > 1) assertThat(clearCalled).isTrue();
                snapshotOpened.set(true);
                Iterator<Envelope> rows = snapshot.iterator();
                return new CaptureBatch() {
                    @Override public Optional<SourcePosition> seam() { return Optional.of(new SourcePosition("start")); }
                    @Override public boolean hasNext() { return rows.hasNext(); }
                    @Override public Envelope next() { return rows.next(); }
                    @Override public void close() { snapshotClosed.set(true); }
                };
            }, () -> {
                assertThat(store.current.pendingWrite()).isNotNull();
                clearCalled.set(true);
                target.rows.clear();
            }, () -> new SrsTableCheckpoint(MODEL, catchUpThrough), new SrsRingbuffer(backing), log,
                    SrsEventModelVerifier.NONE, snapshotRows,
                    (control, events) -> events.stream().map(event -> {
                        var item = event.item();
                        return List.of(new Envelope(item.op(), item.ts(), "orders", item.before(), item.after(), null));
                    }).toList(), 1);
        }
    }

    private static final class Control implements SrsReplicaControlStore {
        private volatile SrsReplicaControl current;
        private final java.util.concurrent.atomic.AtomicReference<Boolean> failNextAcknowledgement =
                new java.util.concurrent.atomic.AtomicReference<>();
        private final AtomicBoolean loseNextTransferResponse = new AtomicBoolean();
        private Control(SrsReplicaControl current) { this.current = current; }
        @Override public Optional<SrsReplicaControl> load(SrsReplicaId id) { return Optional.of(current); }
        @Override public SrsReplicaControl reserveFirst(SrsReplicaId id, long keyVersion) { throw new UnsupportedOperationException(); }
        @Override public boolean replace(SrsReplicaControl original, SrsReplicaControl replacement) {
            if (!original.equals(current)) return false;
            if (original.pendingWrite() != null && replacement.pendingWrite() == null) {
                Boolean committed = failNextAcknowledgement.getAndSet(null);
                if (committed != null) {
                    if (committed) current = replacement;
                    return false;
                }
            }
            current = replacement;
            if (replacement.handoffPending() && loseNextTransferResponse.compareAndSet(true, false)) {
                throw new IllegalStateException("handoff response lost after the control commit");
            }
            return true;
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void aPendingPauseOrHandoffRetriesTheCompletedWriteAcknowledgement(boolean handoff, boolean committed) throws Exception {
        var member = Hazelcast.newHazelcastInstance(replicaMemberConfig());
        try {
            var fixture = new Fixture(initial());
            var job = SrsReplicaJob.submit(member, Map.of(MODEL.table(), () -> fixture.run(-1)));
            try {
                await(() -> fixture.store.current.phase() == SrsReplicaControl.Phase.READY);
                fixture.target.delayed = new CompletableFuture<>();
                fixture.change(0, new SrsItem(null, Op.INSERT, 1, null, Map.of("id", 1), 0, null, 1));
                await(() -> fixture.target.writeCalls == 1 && fixture.store.current.pendingWrite() != null);
                var receipt = handoff ? job.handoff(MODEL.table(), "successor") : job.pause(MODEL.table());
                assertThat(receipt).isNotDone();
                fixture.store.failNextAcknowledgement.set(committed);
                fixture.change(1, new SrsItem(null, Op.INSERT, 2, null, Map.of("id", 2), 0, null, 1));
                fixture.target.delayed.complete(new WriteResult(1));
                var drained = receipt.get(10, TimeUnit.SECONDS);
                assertThat(drained.pendingWrite()).isNull();
                assertThat(drained.nextSequence()).isEqualTo(1);
                assertThat(drained.writer()).isEqualTo(handoff ? "successor" : null);
                assertThat(fixture.target.writeCalls).isOne();
                assertThat(fixture.target.rows).containsOnlyKeys(1);
            } finally { job.job().cancel(); }
        } finally { member.shutdown(); }
    }

    private static final class Target implements SinkWriter {
        private final Map<Integer, Map<String, Object>> rows = new TreeMap<>();
        private volatile RuntimeException rejection;
        private volatile int writeCalls;
        private volatile CompletableFuture<WriteResult> delayed;
        @Override public CompletableFuture<WriteResult> write(List<Envelope> records) {
            var failure = rejection;
            if (failure != null) return CompletableFuture.failedFuture(failure);
            writeCalls++;
            for (var event : records) {
                if (event.op() == Op.DELETE) rows.remove((Integer) event.before().get("id"));
                else rows.put((Integer) event.after().get("id"), event.after());
            }
            return delayed == null ? CompletableFuture.completedFuture(new WriteResult(records.size())) : delayed;
        }
        @Override public void close() { }
    }
}
