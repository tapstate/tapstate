package io.tapstate.spi.store;

import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import java.util.List;
import java.util.Objects;

/** The exact paused execution an accepted ordinary resume is allowed to continue. */
public record PendingPipelineResume(long acceptedEpoch, long intentRevision, DesiredState intent,
        WorkloadClaimFence original, String originalRevision, long profileGeneration, long jobId, long nativeExecution,
        List<ClusterMembershipStore.NativeMember> members, boolean rebuild, long successor) {
    public PendingPipelineResume {
        Objects.requireNonNull(intent);
        Objects.requireNonNull(original);
        Objects.requireNonNull(originalRevision);
        members = List.copyOf(members);
        if (acceptedEpoch <= 0 || intentRevision <= 0 || profileGeneration <= 0 || jobId == 0 || nativeExecution == 0
                || members.isEmpty() || intent.targetState() != PipelineState.RUNNING
                || intent.rebuiltAtStateEpoch() != null || !intent.pipelineId().equals(original.key().resourceId())
                || originalRevision.isBlank() || original.executionGeneration() <= 0 || successor < 0
                || successor != 0 && successor <= original.executionGeneration()) {
            throw new IllegalArgumentException("incomplete original resume authority");
        }
    }

    public boolean matches(long epoch, long revision, DesiredState current) {
        return acceptedEpoch == epoch && intentRevision == revision && intent.equals(current);
    }

    public PendingPipelineResume withSuccessor(long execution) {
        return new PendingPipelineResume(acceptedEpoch, intentRevision, intent, original, originalRevision, profileGeneration,
                jobId, nativeExecution, members, rebuild, execution);
    }
}
