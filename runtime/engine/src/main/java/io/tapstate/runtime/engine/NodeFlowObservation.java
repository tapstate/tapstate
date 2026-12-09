package io.tapstate.runtime.engine;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.jet.core.Processor;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;

/** Business output and outbox wait observations at processors with one pending business item. */
public final class NodeFlowObservation {
    private final String logicalNode;
    private final NodeMinuteTimer timer;
    private final boolean measuresPressure;
    private long readRecords;
    private long refusedAt;
    private boolean waiting;

    private NodeFlowObservation(String logicalNode, NodeMetricReads.Mode mode) {
        this.logicalNode = logicalNode;
        this.timer = new NodeMinuteTimer(System::currentTimeMillis, System::nanoTime, mode);
        this.measuresPressure = mode.measuresWait();
    }

    public static NodeFlowObservation forSource(Processor.Context context) {
        var definition = definitionOf(context);
        if (definition == null) return null;
        String logicalNode = definition.sourceNodes().get(context.vertexName());
        return logicalNode == null ? null : new NodeFlowObservation(logicalNode, NodeMetricReads.Mode.SOURCE);
    }

    static NodeFlowObservation forMerge(Processor.Context context) {
        var merge = forWorkNode(context, context.vertexName(), PipelineNodeMetrics.NodeKind.MERGE, NodeMetricReads.Mode.MERGE);
        return merge != null ? merge : forWorkNode(context, context.vertexName(), PipelineNodeMetrics.NodeKind.NEST, NodeMetricReads.Mode.MERGE);
    }

    public static NodeFlowObservation forJoin(Processor.Context context) {
        return forWorkNode(context, context.vertexName(), PipelineNodeMetrics.NodeKind.JOIN, NodeMetricReads.Mode.WORK);
    }

    public static NodeFlowObservation forNest(Processor.Context context, String logicalNode) {
        return logicalNode == null ? null
                : forWorkNode(context, logicalNode, PipelineNodeMetrics.NodeKind.NEST, NodeMetricReads.Mode.NEST);
    }

    private static NodeFlowObservation forWorkNode(Processor.Context context, String node, PipelineNodeMetrics.NodeKind kind,
            NodeMetricReads.Mode mode) {
        var definition = definitionOf(context);
        if (definition == null) return null;
        return definition.nodes().stream().anyMatch(entry -> entry.kind() == kind && entry.id().equals(node))
                ? new NodeFlowObservation(node, mode) : null;
    }

    public static NodeFlowObservation forTransform(Processor.Context context, String logicalNode) {
        return forWorkNode(context, logicalNode, PipelineNodeMetrics.NodeKind.TRANSFORM, NodeMetricReads.Mode.EVENT);
    }

    public static NodeFlowObservation forMerge(Processor.Context context, String logicalNode) {
        return forWorkNode(context, logicalNode, PipelineNodeMetrics.NodeKind.MERGE, NodeMetricReads.Mode.MERGE);
    }

    public void recordTransform(long startedNanos, long finishedNanos, boolean succeeded, int outputs) {
        timer.finishAt(startedNanos, finishedNanos, System.currentTimeMillis(), succeeded, 1, outputs);
    }

    public void recordWork(long elapsedNanos, boolean succeeded, int businessRows) {
        timer.finishAt(0, elapsedNanos, System.currentTimeMillis(), succeeded, businessRows, 0);
    }

    private static PipelineNodeMetrics.Definition definitionOf(Processor.Context context) {
        var config = context.jobConfig();
        return config != null && config.getArgument(Engine.NODE_METRICS_DEFINITION)
                instanceof PipelineNodeMetrics.Definition definition ? definition : null;
    }

    public long startRead() {
        readRecords = 0;
        return timer.begin();
    }

    public void read(Envelope row) {
        if (row.op() != Op.DDL) readRecords++;
    }

    public void finishRead(long started) {
        if (readRecords > 0) timer.finishAt(started, System.nanoTime(), System.currentTimeMillis(), true, 0, 0);
    }

    public void offered(Envelope row, boolean accepted) {
        if (row.op() == Op.DDL) return;
        if (accepted) {
            long wait = waiting ? Math.max(0, System.nanoTime() - refusedAt) : 0;
            timer.recordEmission(System.currentTimeMillis(), waiting, wait);
            waiting = false;
        } else if (measuresPressure && !waiting) {
            refusedAt = System.nanoTime();
            waiting = true;
        }
    }

    public void stop() {
        timer.stop();
    }

    public void collect(MetricDescriptor descriptor, MetricsCollectionContext context) {
        timer.collect(logicalNode, descriptor, context);
    }
}
