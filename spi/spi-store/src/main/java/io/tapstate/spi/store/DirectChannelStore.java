package io.tapstate.spi.store;

import io.tapstate.core.event.ChainPosition;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

/** Private direct recovery operations never create a missing channel or borrow shared-SRS authority. */
public interface DirectChannelStore {
    /** Original active-window coordinates only, never cursor, pending batches or recovery proof. */
    record Control(DirectChannelContext context,long epoch,WorkloadClaimFence capture,WorkloadClaimFence pipeline,boolean selectedTable){
        public Control{java.util.Objects.requireNonNull(context);java.util.Objects.requireNonNull(capture);java.util.Objects.requireNonNull(pipeline);
            if(epoch<1||epoch==Long.MAX_VALUE||capture.key().type()!=WorkloadClaimType.CAPTURE||pipeline.key().type()!=WorkloadClaimType.PIPELINE_ACTUATION
                    ||!capture.key().resourceId().equals(context.captureId())||!pipeline.key().resourceId().equals(context.scope().pipelineId())
                    ||!capture.key().clusterId().equals(context.scope().clusterId())||!pipeline.key().clusterId().equals(context.scope().clusterId()))throw new IllegalArgumentException("private control coordinates disagree");}
    }
    default java.util.Optional<Control> control(DirectChannelContext original,String table){throw new io.tapstate.core.common.TapstateException(IoError.PIPELINE_INTENT_FENCED,java.util.Map.of(),null);}
    DirectChannelStore guardedBy(Runnable requireActive);
    DirectChannelProgress load(DirectChannelContext context);
    List<DirectBatch> pending(DirectChannelContext context,long epoch);
    OptionalLong beginCapture(DirectChannelContext context,long expectedRevision,long expectedEpoch,
                             WorkloadClaimFence originalCapture,WorkloadClaimFence originalPipeline);
    /** Publish all successor windows and their original resume anchors in one transaction. */
    default void beginRetainedCaptures(Map<String, DirectChannelProgress> stopped,
            Map<String, WorkloadClaimFence> captures, WorkloadClaimFence pipeline, SinkPreparationStore.MatchFieldChange change) {
        throw new io.tapstate.core.common.TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
    }
    default boolean confirmAnchor(DirectChannelContext context,long epoch,String sourcePosition,
                          WorkloadClaimFence originalCapture,WorkloadClaimFence originalPipeline) {
        return confirmAnchor(context,epoch,sourcePosition,null,originalCapture,originalPipeline);
    }
    boolean confirmAnchor(DirectChannelContext context,long epoch,String sourcePosition,Instant initialStartAt,
                          WorkloadClaimFence originalCapture,WorkloadClaimFence originalPipeline);
    boolean pinSnapshot(DirectChannelContext context,long expectedRevision,long snapshotEpoch,String sourcePosition,WorkloadClaimFence originalPipeline);
    boolean beginWriterRun(DirectChannelContext context,long epoch,String runId,Map<String,List<String>> expected,WorkloadClaimFence originalPipeline);
    boolean recordBatch(DirectBatch original,long expectedRecordedThrough,WorkloadClaimFence originalCapture,WorkloadClaimFence originalPipeline);
    boolean advanceWriter(DirectChannelContext context,long epoch,String runId,String table,String writer,WriterProgress report,WorkloadClaimFence originalPipeline);

    /** Returns one ordered outcome per original report after its owning store has committed. */
    default List<WriterProgressOutcome> advanceWriters(DirectChannelContext context, long epoch, String runId,
            List<WriterProgressUpdate> reports, WorkloadClaimFence originalPipeline) {
        var outcomes = new java.util.ArrayList<WriterProgressOutcome>(reports.size());
        boolean stopped = false;
        for (var report : reports) {
            boolean committed = !stopped && advanceWriter(context, epoch, runId, report.table(), report.writerId(), report.progress(), originalPipeline);
            outcomes.add(new WriterProgressOutcome(committed, null));
            if (!committed) stopped = true;
        }
        return List.copyOf(outcomes);
    }
}
