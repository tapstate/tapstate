package io.tapstate.spi.store;

/** Controlled first history insertion and load-only continuation using the original CACHE client. */
public interface CaptureCachePreparations {
    /** Control identity only; excludes checkpoint, model, cursor and row payloads. No lease grant. */
    record Control(CapturePreparation preparation,WorkloadClaimFence claim,long epoch,boolean servesTable){
        public Control {java.util.Objects.requireNonNull(preparation);java.util.Objects.requireNonNull(claim);
            if(epoch<0||epoch==Long.MAX_VALUE||claim.key().type()!=WorkloadClaimType.CAPTURE
                    ||!claim.key().clusterId().equals(preparation.scope().clusterId())||!claim.key().resourceId().equals(preparation.captureId()))throw new IllegalArgumentException("capture control coordinates disagree");}
    }
    default Control control(CapturePreparation original,String table){throw new io.tapstate.core.common.TapstateException(IoError.WORKLOAD_CLAIM_FENCED,java.util.Map.of(),null);}
    CaptureCacheState createFirst(FirstCaptureCreation original);
    CaptureCacheState load(CapturePreparation original);

    /** Read-only private starts for bindings switching away from SRS. */
    default java.util.Map<String, DirectChannelProgress> directRouteStarts(PipelineIntentScope pipeline,
            PipelinePreparationInputs requested, WorkloadClaimFence execution,
            java.util.Map<String, CaptureCacheState> captures, boolean snapshot) { return java.util.Map.of(); }

    default java.util.Set<String> commitRoutes(PipelineIntentScope pipeline, PipelinePreparationInputs requested,
            WorkloadClaimFence execution, java.util.Map<String, CaptureCacheState> captures,
            boolean snapshot) {
        return commitRoutes(pipeline, requested, execution, captures, snapshot, java.util.Map.of());
    }

    /** Commits the route only if all preopened private readers still match the translated starts. */
    default java.util.Set<String> commitRoutes(PipelineIntentScope pipeline, PipelinePreparationInputs requested,
            WorkloadClaimFence execution, java.util.Map<String, CaptureCacheState> captures,
            boolean snapshot, java.util.Map<String, DirectChannelProgress> provenDirectStarts) { return java.util.Set.of(); }
}
