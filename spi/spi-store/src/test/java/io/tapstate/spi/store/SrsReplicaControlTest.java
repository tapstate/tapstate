package io.tapstate.spi.store;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SrsReplicaControlTest {
    private static final CacheBusinessScope SCOPE = new CacheBusinessScope("cluster", 1, "incarnation");
    private static final SrsReplicaId REPLICA = new SrsReplicaId(SCOPE, "source", "capture", "sales", "", "orders");
    private static final SrsTableCheckpoint START = new SrsTableCheckpoint(
            new SrsModelKey("chain", "orders", "incarnation", 1, 0), 3);

    @Test
    void nameIncludesReplicaIdentityAndAnAllocationAttemptButNotAGeneration() {
        assertThat(REPLICA.shortName(0)).isEqualTo("sr_rdqcmutunevcudfck5ftvmhlum");
        assertThat(REPLICA.shortName(1)).matches("sr_[a-z2-7]{26}").isNotEqualTo(REPLICA.shortName(0));
        assertThat(new SrsReplicaId(SCOPE, "other", "capture", "sales", "", "orders").shortName(0))
                .isNotEqualTo(REPLICA.shortName(0));
        assertThat(new SrsReplicaId(SCOPE, "source", "different", "sales", null, "orders").shortName(0))
                .isNotEqualTo(REPLICA.shortName(0));
    }

    @Test
    void uncertainPdkWriteDoesNotReleaseTheCollectionOrAdvanceTheAck() {
        var catchingUp = initial().startBuild("job-a", 1, START).finishScan("job-a", new SrsTableCheckpoint(START.model(), 5));
        var write = new SrsReplicaControl.Write("batch", 5);
        var pending = catchingUp.beginWrite("job-a", write);

        assertThat(pending.acknowledgedThrough()).isEqualTo(3);
        assertThatThrownBy(() -> pending.release("job-a")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> pending.startBuild("job-b", 1, START)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> pending.confirmWrite("job-b", write)).isInstanceOf(IllegalStateException.class);

        var confirmed = pending.confirmWrite("job-a", write);
        assertThat(confirmed.acknowledgedThrough()).isEqualTo(5);
        var nextGeneration = confirmed.release("job-a").startBuild("job-b", 2, START);
        assertThat(nextGeneration.collection()).isEqualTo(catchingUp.collection());
        assertThat(nextGeneration.generation()).isEqualTo(2);
        assertThat(nextGeneration.phase()).isEqualTo(SrsReplicaControl.Phase.CLEARING);
        assertThat(nextGeneration.canRead(1, 1, 3)).isFalse();

        var clear = new SrsReplicaControl.Write("clear", -1);
        var cleared = nextGeneration.beginWrite("job-b", clear).confirmWrite("job-b", clear);
        assertThat(cleared.phase()).isEqualTo(SrsReplicaControl.Phase.BUILDING);
    }

    @Test
    void handoffKeepsTheOriginalCutAndRejectsAnOldWriter() {
        var catchingUp = initial().startBuild("job-a", 1, START).finishScan("job-a", new SrsTableCheckpoint(START.model(), 5));
        assertThatThrownBy(() -> catchingUp.publishReady("job-a")).isInstanceOf(IllegalStateException.class);

        var write = new SrsReplicaControl.Write("batch", 5);
        var ready = catchingUp.beginWrite("job-a", write).confirmWrite("job-a", write).publishReady("job-a");
        assertThat(ready.canRead(1, 1, 5)).isTrue();
        assertThat(ready.canRead(1, 1, 6)).isFalse();
        assertThat(ready.canRead(1, 2, 5)).isFalse();
        assertThatThrownBy(() -> ready.transfer("job-a", "job-b", 4)).isInstanceOf(IllegalStateException.class);

        var transferred = ready.transfer("job-a", "job-b", 5);
        assertThat(transferred.nextSequence()).isEqualTo(6);
        assertThat(transferred.generation()).isEqualTo(ready.generation());
        assertThat(transferred.collection()).isEqualTo(ready.collection());
        assertThatThrownBy(() -> transferred.beginWrite("job-a", new SrsReplicaControl.Write("late", 6)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aCommittedHandoffGrantSurvivesBeforeTheHomeJobConsumesIt() {
        String home = "a".repeat(64);
        String rebuild = "b".repeat(64);
        var placement = new SrsReplicaControl.Placement(home, rebuild);
        var ready = initial().place(placement).startBuild("build", 1, START)
                .finishScan("build", START).publishReady("build");
        var committed = ready.transfer("build", "handoff:one", ready.acknowledgedThrough());
        assertThat(committed.placement()).isEqualTo(new SrsReplicaControl.Placement(home, home));
        assertThat(committed.handoffPending()).isTrue();
        assertThatThrownBy(() -> committed.beginWrite("handoff:one", new SrsReplicaControl.Write("premature", 4)))
                .isInstanceOf(IllegalStateException.class);
        var active = committed.acceptHandoff("home-writer");
        assertThat(active.writer()).isEqualTo("home-writer");
        assertThat(active.nextSequence()).isEqualTo(4);
        assertThat(active.collection()).isEqualTo(ready.collection());
        assertThatThrownBy(() -> active.acceptHandoff("second-attempt")).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void recoveryFencesOnlyAnExistingSettledV2Writer() {
        var home = "a".repeat(64);
        var original = initial().place(new SrsReplicaControl.Placement(home, home))
                .startBuild("old-process", 1, START).finishScan("old-process", START).publishReady("old-process");
        var pending = original.beginWrite("old-process", new SrsReplicaControl.Write("batch", 4));
        assertThatThrownBy(() -> pending.recoverWriter("new-process")).isInstanceOf(IllegalStateException.class);
        var recovered = original.recoverWriter("new-process");
        assertThat(recovered.placement()).isEqualTo(original.placement());
        assertThat(recovered.nextSequence()).isEqualTo(original.nextSequence());
        assertThatThrownBy(() -> recovered.beginWrite("old-process", new SrsReplicaControl.Write("stale", 4)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void onlyAnExactRejectionClearsThePendingReceiptWithoutAcknowledgingIt() {
        var ready = initial().startBuild("old", 1, START).finishScan("old", START).publishReady("old");
        var batch = new SrsReplicaControl.Write("batch", 4);
        var pending = ready.beginWrite("old", batch);
        assertThatThrownBy(() -> pending.rejectWrite("other", batch)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> pending.rejectWrite("old", null)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> pending.rejectWrite("old", new SrsReplicaControl.Write("different", 4)))
                .isInstanceOf(IllegalStateException.class);
        var rejected = pending.rejectWrite("old", batch);
        assertThat(rejected.pendingWrite()).isNull();
        assertThat(rejected.acknowledgedThrough()).isEqualTo(3);
        assertThatThrownBy(() -> rejected.confirmWrite("old", batch)).isInstanceOf(IllegalStateException.class);
        var released = rejected.release("old");
        assertThatThrownBy(() -> released.resume("new", 2)).isInstanceOf(IllegalStateException.class);
        var resumed = released.resume("new", 1);
        assertThat(resumed.nextSequence()).isEqualTo(4);
        assertThat(resumed.generation()).isEqualTo(ready.generation());
        assertThat(resumed.collection()).isEqualTo(ready.collection());
    }

    @Test
    void catchUpCannotBorrowAnotherCaptureBoundaryOrMoveBeforeTheScan() {
        var scanning = initial().startBuild("writer", 1, START);
        for (var foreign : java.util.List.of(new SrsModelKey("different", "orders", "incarnation", 1, 0),
                new SrsModelKey("chain", "items", "incarnation", 1, 0),
                new SrsModelKey("chain", "orders", "old-incarnation", 1, 0))) {
            assertThatThrownBy(() -> scanning.finishScan("writer", new SrsTableCheckpoint(foreign, 3)))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThatThrownBy(() -> scanning.finishScan("writer", new SrsTableCheckpoint(START.model(), 2)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> scanning.release("writer").resume("other", 1)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> scanning.publishReady("writer")).isInstanceOf(IllegalStateException.class);
        assertThat(scanning.finishScan("writer", START).publishReady("writer").canRead(1, 1, 3)).isTrue();
    }

    @Test
    void recoveryCannotCreateAWriterForALegacyReleasedOrPendingHandoffRecord() {
        var legacy = initial().startBuild("old", 1, START).finishScan("old", START).publishReady("old");
        assertThatThrownBy(() -> legacy.recoverWriter("new")).isInstanceOf(IllegalStateException.class);
        var home = new SrsReplicaControl.Placement("a".repeat(64), "a".repeat(64));
        var released = legacy.release("old").place(home);
        assertThat(released.place(home)).isSameAs(released);
        var unrelated = new SrsReplicaControl.Placement("b".repeat(64), "b".repeat(64));
        assertThatThrownBy(() -> released.place(unrelated)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> released.recoverWriter("new")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> released.resume("", 1)).isInstanceOf(IllegalStateException.class);
        var owned = released.resume("old", 1);
        assertThatThrownBy(() -> owned.recoverWriter("old")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> owned.recoverWriter("handoff:request")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> owned.recoverWriter("  ")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> owned.transfer("old", "", 3)).isInstanceOf(IllegalStateException.class);
        var grant = owned.transfer("old", "handoff:one", 3);
        assertThatThrownBy(() -> grant.recoverWriter("new")).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> grant.acceptHandoff("handoff:other")).isInstanceOf(IllegalStateException.class);
        assertThat(grant.acceptHandoff("new").nextSequence()).isEqualTo(4);
    }

    private static SrsReplicaControl initial() {
        return SrsReplicaControl.reserved(REPLICA, REPLICA.shortName(0), 1);
    }
}
