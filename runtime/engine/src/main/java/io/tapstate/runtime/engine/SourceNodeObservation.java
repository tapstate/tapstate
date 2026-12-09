package io.tapstate.runtime.engine;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.jet.core.Processor;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;

/** Bounded SRS source measurements exposed through the engine's existing job collection. */
public final class SourceNodeObservation {
    private final String logicalNode;
    private final NodeMinuteTimer timer;
    private long readRecords;
    private long refusedAt;
    private boolean waiting;

    private SourceNodeObservation(String logicalNode) {
        this.logicalNode = logicalNode;
        this.timer = new NodeMinuteTimer(System::currentTimeMillis, System::nanoTime, NodeMetricReads.Mode.SOURCE);
    }

    public static SourceNodeObservation forProcessor(Processor.Context context) {
        if (context.jobConfig() == null || !(context.jobConfig().getArgument(Engine.NODE_METRICS_DEFINITION)
                instanceof PipelineNodeMetrics.Definition definition)) return null;
        String logicalNode = definition.sourceNodes().get(context.vertexName());
        return logicalNode == null ? null : new SourceNodeObservation(logicalNode);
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
        } else if (!waiting) {
            refusedAt = System.nanoTime();
            waiting = true;
        }
    }

    public void collect(MetricDescriptor descriptor, MetricsCollectionContext context) {
        timer.collect(logicalNode, descriptor, context);
    }
}
