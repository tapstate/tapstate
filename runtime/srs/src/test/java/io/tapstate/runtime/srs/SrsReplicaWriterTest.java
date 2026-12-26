package io.tapstate.runtime.srs;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.SinkWriteNotApplied;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.SrsModelKey;
import io.tapstate.spi.store.SrsReplicaControl;
import io.tapstate.spi.store.SrsReplicaControlStore;
import io.tapstate.spi.store.SrsReplicaId;
import io.tapstate.spi.store.SrsReplicaScan;
import io.tapstate.spi.store.SrsTableCheckpoint;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SrsReplicaWriterTest {
    private static final String OWNER = "original-job";
    private static final SrsReplicaId ID = new SrsReplicaId(new CacheBusinessScope("cluster", 1, "cache"),
            "source", "capture", "app", "", "orders");
    private static final SrsTableCheckpoint ANCHOR = new SrsTableCheckpoint(
            new SrsModelKey("chain", "orders", "cache", 1, 0), 4);

    @Test
    void acknowledgesAKeyMoveOnlyAfterItsOrderedDeleteAndInsert() {
        var store = new Control(catchingUp());
        var target = new Target(store);
        var writer = new SrsReplicaWriter(store, target, OWNER);
        var deleted = new Envelope(Op.DELETE, 1, "orders", Map.of("key", "old"), null, null);
        var inserted = new Envelope(Op.INSERT, 1, "orders", null, Map.of("key", "new"), null);

        var completion = writer.replay(store.current, 5, List.of(List.of(deleted, inserted))).toCompletableFuture();
        assertThat(target.calls).containsExactly(List.of(deleted));
        assertThat(store.current.acknowledgedThrough()).isEqualTo(4);
        assertThat(store.current.pendingWrite()).isNotNull();

        target.replies.getFirst().complete(new WriteResult(1));
        assertThat(target.calls).containsExactly(List.of(deleted), List.of(inserted));
        assertThat(completion).isNotDone();
        assertThat(store.current.acknowledgedThrough()).isEqualTo(4);

        target.replies.getLast().complete(new WriteResult(1));
        assertThat(completion.join().acknowledgedThrough()).isEqualTo(5);
        assertThat(store.current.pendingWrite()).isNull();
    }

    @Test
    void lostOrIncompletePdkResultDoesNotAcknowledgeOrReleaseTheWriter() {
        var store = new Control(catchingUp());
        var target = new Target(store);
        var writer = new SrsReplicaWriter(store, target, OWNER);
        var inserted = new Envelope(Op.INSERT, 1, "orders", null, Map.of("key", "new"), null);

        var completion = writer.replay(store.current, 5, List.of(List.of(inserted))).toCompletableFuture();
        target.replies.getFirst().complete(new WriteResult(0, 0));

        assertThatThrownBy(completion::join).isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(TapstateException.class);
        assertThat(store.current.acknowledgedThrough()).isEqualTo(4);
        assertThat(store.current.pendingWrite()).isNotNull();
        assertThatThrownBy(() -> store.current.release(OWNER)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void settledNoWriteReleasesOnlyTheExactIntentWithoutAdvancingTheAck() {
        var store = new Control(catchingUp());
        var target = new Target(store);
        var writer = new SrsReplicaWriter(store, target, OWNER);
        var insert = Envelope.insert(1, "orders", Map.of("key", "new"), null);
        var completion = writer.replay(store.current, 5, List.of(List.of(insert))).toCompletableFuture();
        target.replies.getFirst().completeExceptionally(rejected());
        assertThatThrownBy(completion::join).hasCauseInstanceOf(SinkWriteNotApplied.class);
        assertThat(store.current.acknowledgedThrough()).isEqualTo(4);
        assertThat(store.current.pendingWrite()).isNull();
        assertThat(store.current.writer()).isEqualTo(OWNER);
    }

    @Test
    void rejectionOfOneSinkCallCannotClearAnIntentWithEarlierWrites() {
        var store = new Control(catchingUp());
        var target = new Target(store);
        var writer = new SrsReplicaWriter(store, target, OWNER);
        var delete = Envelope.delete(1, "orders", Map.of("key", "old"), null);
        var insert = Envelope.insert(1, "orders", Map.of("key", "new"), null);
        var completion = writer.replay(store.current, 5, List.of(List.of(delete, insert))).toCompletableFuture();
        target.replies.getFirst().complete(new WriteResult(1));
        target.replies.getLast().completeExceptionally(rejected());
        assertThatThrownBy(completion::join).hasCauseInstanceOf(SinkWriteNotApplied.class);
        assertThat(store.current.acknowledgedThrough()).isEqualTo(4);
        assertThat(store.current.pendingWrite()).isNotNull();
    }

    @Test
    void firstGroupRejectionReleasesAnIntentContainingALaterKeyMove() {
        var store = new Control(catchingUp());
        var target = new Target(store);
        var writer = new SrsReplicaWriter(store, target, OWNER);
        var before = Envelope.insert(1, "orders", Map.of("key", "first"), null);
        var delete = Envelope.delete(2, "orders", Map.of("key", "old"), null);
        var insert = Envelope.insert(2, "orders", Map.of("key", "new"), null);
        var completion = writer.replay(store.current, 5,
                List.of(List.of(before), List.of(delete, insert))).toCompletableFuture();
        target.replies.getFirst().completeExceptionally(rejected());
        assertThatThrownBy(completion::join).hasCauseInstanceOf(SinkWriteNotApplied.class);
        assertThat(target.calls).containsExactly(List.of(before));
        assertThat(store.current.acknowledgedThrough()).isEqualTo(4);
        assertThat(store.current.pendingWrite()).isNull();
    }

    private static SinkWriteNotApplied rejected() {
        return new SinkWriteNotApplied(new TapstateException(CaptureError.SRS_NOT_RECOVERABLE,
                Map.of("chain", "capture"), null));
    }

    @Test
    void staleControlNeverStartsThePdkCall() {
        var original = catchingUp();
        var store = new Control(original.release(OWNER).resume("successor-job", 1));
        var target = new Target(store);
        var writer = new SrsReplicaWriter(store, target, OWNER);
        var inserted = new Envelope(Op.INSERT, 1, "orders", null, Map.of("key", "new"), null);

        assertThatThrownBy(() -> writer.replay(original, 5, List.of(List.of(inserted))))
                .isInstanceOf(TapstateException.class);
        assertThat(target.calls).isEmpty();
    }

    @Test
    void retrySettlesACompletedPdkWriteWhenItsFirstAckDidNotCommit() {
        var store = new Control(catchingUp());
        var target = new Target(store);
        var writer = new SrsReplicaWriter(store, target, OWNER);
        var inserted = new Envelope(Op.INSERT, 1, "orders", null, Map.of("key", "new"), null);
        var batch = List.of(List.of(inserted));

        var completion = writer.replay(store.current, 5, batch).toCompletableFuture();
        store.failNextReplacement = true;
        target.replies.getFirst().complete(new WriteResult(1));
        assertThatThrownBy(completion::join).hasCauseInstanceOf(TapstateException.class);
        assertThat(store.current.acknowledgedThrough()).isEqualTo(4);
        assertThat(store.current.pendingWrite()).isNotNull();

        assertThat(writer.replay(store.current, 5, batch).toCompletableFuture().join().acknowledgedThrough())
                .isEqualTo(5);
        assertThat(target.calls).containsExactly(List.of(inserted));
    }

    @Test
    void oneReplayReceiptCoversOrdinaryWritesKeyMovesAndProvedNoOpsInOrder() {
        var store = new Control(catchingUp());
        var target = new Target(store);
        var writer = new SrsReplicaWriter(store, target, OWNER);
        var before = Envelope.insert(1, "orders", Map.of("key", "first"), null);
        var delete = Envelope.delete(2, "orders", Map.of("key", "old"), null);
        var insert = Envelope.insert(2, "orders", Map.of("key", "new"), null);
        var after = Envelope.insert(3, "orders", Map.of("key", "last"), null);
        var replay = writer.replay(store.current, 5,
                List.of(List.of(before), List.of(), List.of(delete, insert), List.of(after))).toCompletableFuture();
        for (var expected : List.of(before, delete, insert, after)) {
            assertThat(target.calls.getLast()).containsExactly(expected);
            assertThat(store.current.acknowledgedThrough()).isEqualTo(4);
            target.replies.getLast().complete(new WriteResult(1));
        }
        assertThat(replay.join().acknowledgedThrough()).isEqualTo(8);
        assertThat(writer.replay(store.current, 9, List.of(List.of())).toCompletableFuture().join().acknowledgedThrough())
                .isEqualTo(9);
        assertThat(target.calls).hasSize(4);
    }

    @Test
    void acknowledgedPdkWorkCannotBeReusedForADifferentRetryBatch() {
        var store = new Control(catchingUp());
        var target = new Target(store);
        var writer = new SrsReplicaWriter(store, target, OWNER);
        var original = Envelope.insert(1, "orders", Map.of("key", "original"), null);
        var other = Envelope.insert(1, "orders", Map.of("key", "other"), null);
        var state = store.current;
        assertThatThrownBy(() -> writer.snapshot(state, List.of(original))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> writer.replay(state, 6, List.of(List.of(original)))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> writer.replay(state, 5, List.of())).isInstanceOf(IllegalArgumentException.class);
        var first = writer.replay(state, 5, List.of(List.of(original))).toCompletableFuture();
        store.failNextReplacement = true;
        target.replies.getFirst().complete(new WriteResult(1));
        assertThatThrownBy(first::join).hasCauseInstanceOf(TapstateException.class);
        var pending = store.current;
        assertThatThrownBy(() -> writer.replay(pending, 5, List.of(List.of(other))))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> writer.replay(pending, 5, List.of(List.of(original), List.of())))
                .isInstanceOf(TapstateException.class);
        assertThat(store.current).isEqualTo(pending);
        assertThat(writer.replay(pending, 5, List.of(List.of(original))).toCompletableFuture().join().acknowledgedThrough())
                .isEqualTo(5);
        assertThat(target.calls).containsExactly(List.of(original));
    }

    @Test
    void aRetriedReplayCommitsTheNumericProofWithTheAck() {
        for (String kind : List.of("TapNumberValue", "ExactNumber")) {
            var store = new Control(catchingUp());
            var target = new Target(store);
            var writer = new SrsReplicaWriter(store, target, OWNER);
            var value = new ConvertedValue(9_007_199_254_740_992d, null, kind, null, null);
            var event = Envelope.insert(1, "orders", Map.of("id", 3L, "detail", List.of(Map.of("price", value))), null);
            var rows = new SrsReplicaRows("replica", List.of("id"), "_id", "saved");
            var batch = List.of(rows.replay(event, SrsReplicaRows.Evidence.complete(1, 5)));
            var completion = writer.replay(store.current, 5, batch).toCompletableFuture();
            store.failNextReplacement = true;
            target.replies.getFirst().complete(new WriteResult(1));
            assertThatThrownBy(completion::join).hasCauseInstanceOf(TapstateException.class);
            assertThat(store.current.acknowledgedThrough()).isEqualTo(4);
            var numeric = new SrsReplicaScan.Table(ID, 1, 1, 5, true);
            assertThat(numeric.readable(store.current)).isFalse();

            var ready = writer.replay(store.current, 5, batch).toCompletableFuture().join().publishReady(OWNER);
            assertThat(target.calls).containsExactlyElementsOf(batch);
            var resumed = ready.transfer(OWNER, "second", 5).release("second").resume("third", 1);
            assertThat(new SrsReplicaScan.Table(ID, 1, 1, 5).readable(resumed)).isTrue();
            if (kind.equals("ExactNumber")) {
                assertThat(numeric.readable(resumed)).isTrue();
            } else {
                assertThat(resumed.numericVersion()).isZero();
                assertThatThrownBy(() -> numeric.readable(resumed)).isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code().code()).isEqualTo("TS0480074"));
            }
        }
    }

    private static SrsReplicaControl catchingUp() {
        return SrsReplicaControl.reserved(ID, ID.shortName(0), 1).startBuild(OWNER, 1, ANCHOR)
                .finishScan(OWNER, new SrsTableCheckpoint(ANCHOR.model(), 5));
    }

    private static final class Target implements SinkWriter {
        private final Control store;
        private final List<List<Envelope>> calls = new ArrayList<>();
        private final List<CompletableFuture<WriteResult>> replies = new ArrayList<>();

        private Target(Control store) {
            this.store = store;
        }

        @Override
        public CompletableFuture<WriteResult> write(List<Envelope> records) {
            assertThat(store.current.pendingWrite()).isNotNull();
            var reply = new CompletableFuture<WriteResult>();
            calls.add(records);
            replies.add(reply);
            return reply;
        }

        @Override public void close() { }
    }

    private static final class Control implements SrsReplicaControlStore {
        private SrsReplicaControl current;
        private boolean failNextReplacement;

        private Control(SrsReplicaControl current) {
            this.current = current;
        }

        @Override public Optional<SrsReplicaControl> load(SrsReplicaId id) { return Optional.of(current); }
        @Override public SrsReplicaControl reserveFirst(SrsReplicaId id, long keyVersion) { throw new UnsupportedOperationException(); }

        @Override
        public boolean replace(SrsReplicaControl original, SrsReplicaControl replacement) {
            if (failNextReplacement) {
                failNextReplacement = false;
                return false;
            }
            if (!current.equals(original)) return false;
            current = replacement;
            return true;
        }
    }
}
