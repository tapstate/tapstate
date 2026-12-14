package io.tapstate.core.lifecycle;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The desired-state shape and its invariants — the per-pipeline desired-intent unit the control side
 * writes and the converge side reads. The real Mongo serialization lives in an adapter; here the
 * record <em>is</em> the contract.
 */
class DesiredStateTest {

    @Test
    @DisplayName("a desired state carries its pipeline, target state and revision")
    void carriesItsFields() {
        DesiredState desired = new DesiredState("p1", PipelineState.RUNNING, "rev-abc");

        assertThat(desired.pipelineId()).isEqualTo("p1");
        assertThat(desired.targetState()).isEqualTo(PipelineState.RUNNING);
        assertThat(desired.revision()).isEqualTo("rev-abc");
    }

    @Test
    @DisplayName("every field is required (a null is a programmer error, not a coded one)")
    void rejectsNullFields() {
        assertThatThrownBy(() -> new DesiredState(null, PipelineState.RUNNING, "rev-abc"))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DesiredState("p1", null, "rev-abc"))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DesiredState("p1", PipelineState.RUNNING, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    @DisplayName("a consumed RUNNING intent settles at FAILED and COMPLETED unless a one-shot start is owed")
    void targetStateAtTreatsFailedLikeCompletedForConsumedAndOwedStarts() {
        var failed = new CheckpointDoc("p1", StateJson.of(PipelineState.FAILED), 4L, java.time.Instant.EPOCH);
        var completed = new CheckpointDoc("p1", StateJson.of(PipelineState.COMPLETED), 4L, java.time.Instant.EPOCH);
        var stopped = new CheckpointDoc("p1", StateJson.of(PipelineState.STOPPED), 4L, java.time.Instant.EPOCH);

        var consumed = new DesiredState("p1", PipelineState.RUNNING, "rev-1");
        assertThat(consumed.rebuildOwedAt(failed)).isFalse();
        assertThat(consumed.targetStateAt(failed)).isEqualTo(PipelineState.FAILED);
        assertThat(consumed.targetStateAt(completed)).isEqualTo(PipelineState.COMPLETED);
        assertThat(consumed.targetStateAt(stopped)).isEqualTo(PipelineState.RUNNING);

        var owedAtSameEpoch = new DesiredState("p1", PipelineState.RUNNING, "rev-1", false, "asm", true, 4L);
        assertThat(owedAtSameEpoch.rebuildOwedAt(failed)).isTrue();
        assertThat(owedAtSameEpoch.targetStateAt(failed)).isEqualTo(PipelineState.RUNNING);

        var owedBeforeTerminal = new DesiredState("p1", PipelineState.RUNNING, "rev-1", false, "asm", true, 3L);
        assertThat(owedBeforeTerminal.rebuildOwedAt(failed)).isTrue();
        assertThat(owedBeforeTerminal.targetStateAt(failed)).isEqualTo(PipelineState.RUNNING);

        var newerThanCheckpoint = new DesiredState("p1", PipelineState.RUNNING, "rev-1", false, "asm", true, 5L);
        assertThat(newerThanCheckpoint.rebuildOwedAt(failed)).isFalse();
        assertThat(newerThanCheckpoint.targetStateAt(failed)).isEqualTo(PipelineState.RUNNING);

        var alreadyExecutedStart = new DesiredState("p1", PipelineState.RUNNING, "rev-1", false, "asm", true, 2L);
        assertThat(alreadyExecutedStart.rebuildOwedAt(failed)).isFalse();
        assertThat(alreadyExecutedStart.targetStateAt(failed)).isEqualTo(PipelineState.FAILED);
    }
}
