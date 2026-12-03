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

    private static SrsReplicaControl initial() {
        return SrsReplicaControl.reserved(REPLICA, REPLICA.shortName(0), 1);
    }
}
