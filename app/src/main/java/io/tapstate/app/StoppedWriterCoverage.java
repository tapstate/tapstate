package io.tapstate.app;

import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.runtime.engine.PipelineDagBuilder;
import io.tapstate.runtime.engine.SinkProcessor;
import io.tapstate.spi.store.*;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Durable writer confirmations at a stopped boundary. The capture cursor alone is not a writer receipt. */
record StoppedWriterCoverage(Map<String, DirectChannelProgress> direct, Map<String, SrsConsumerProgress> shared) {
    @Override public String toString() {
        return "StoppedWriterCoverage[direct=" + direct.size() + ", shared=" + shared.size() + "]";
    }

    static StoppedWriterCoverage capture(SrsStoreViews views, PipelineIntentScope scope, WorkloadClaimFence claim,
            PipelinePreparationInputs inputs, ServeBlock.Inline serve, Runnable guard) {
        return capture(views, scope, claim, inputs, serve, guard, false);
    }

    static StoppedWriterCoverage retainedSwitch(SrsStoreViews views, PipelineIntentScope scope, WorkloadClaimFence claim,
            PipelinePreparationInputs inputs, ServeBlock.Inline serve, Runnable guard) {
        return capture(views, scope, claim, inputs, serve, guard, true);
    }

    private static StoppedWriterCoverage capture(SrsStoreViews views, PipelineIntentScope scope, WorkloadClaimFence claim,
            PipelinePreparationInputs inputs, ServeBlock.Inline serve, Runnable guard, boolean retainedSwitch) {
        var cache = new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation());
        var vertices = new HashSet<String>();
        for (int i = 0; i < serve.sync().size(); i++) {
            if (!vertices.add(PipelineDagBuilder.serveVertex(serve.sync().get(i), i))) throw ThreeLayerStorePort.refused();
        }
        var direct = new HashMap<String, DirectChannelProgress>();
        var shared = new HashMap<String, SrsConsumerProgress>();
        var remaining = new HashMap<>(inputs.selectedTables());
        Set<String> roster = null;
        WorkloadClaimFence lastWriter = null;
        for (var channel : inputs.directChannels()) {
            var state = views.directChannels(cache, guard).load(channel.context());
            var window = state.current();
            var run = state.writerRun();
            var source = channel.context().sourceId();
            if (!channel.context().equals(state.context()) || !state.tables().equals(remaining.remove(source))
                    || window == null || window.anchor() == null || window.pendingCount() != 0
                    || state.retained() != null || state.resumeOverride() != null || state.pendingStartAt() != null
                    || run == null) throw ThreeLayerStorePort.refused();
            if (retainedSwitch && !run.commandFence().equals(window.pipelineFence())) throw ThreeLayerStorePort.refused();
            lastWriter = verifiedWriter(scope, claim, lastWriter, run.commandFence(), retainedSwitch);
            var runId = StoreBackedDagSource.runIdOf(new ExecutionFence(scope, lastWriter));
            roster = requireWriters(run.accounting(), state.cursor(), state.tables(), vertices, runId, roster);
            var boundary = state.cursor().sinkAcked().order();
            for (var point : state.cursor().sinkAckedByTable().values()) {
                if (point.order().compareTo(boundary) > 0) throw ThreeLayerStorePort.refused();
            }
            direct.put(source, state);
        }
        if (!remaining.isEmpty()) {
            var consumers = views.srs(cache, guard).consumers();
            for (var member : consumers.forPipeline(scope)) {
                if (member.detached()) continue;
                var source = member.context().key().sourceId();
                if (!member.tables().equals(remaining.remove(source))) throw ThreeLayerStorePort.refused();
                var state = consumers.progress(member.context()).orElseThrow(ThreeLayerStorePort::refused);
                var run = state.writerRun();
                if (!state.context().equals(member.context()) || state.membershipRevision() != member.revision()
                        || run == null || run.membershipRevision() != member.revision()
                        || !member.commandFence().equals(run.commandFence())) throw ThreeLayerStorePort.refused();
                lastWriter = verifiedWriter(scope, claim, lastWriter, run.commandFence(), retainedSwitch);
                var runId = StoreBackedDagSource.runIdOf(new ExecutionFence(scope, lastWriter));
                long epoch = state.cursor().snapshotEpoch();
                roster = requireWriters(run.withSnapshotEpoch(epoch == 0 ? null : epoch), state.cursor(),
                        member.tables(), vertices, runId, roster);
                for (var table : member.tables()) {
                    var point = state.cursor().sinkAckedByTable().get(table);
                    var floor = state.ringDoneThrough().get(table);
                    if (floor == null || floor >= 0 && floor > point.order().seq()
                            || point.order().seq() == SourceOrder.MAX_FRONTIER_SEQUENCE && point.token() == null
                                    && floor != SourceOrder.MAX_FRONTIER_SEQUENCE) {
                        throw ThreeLayerStorePort.refused();
                    }
                }
                shared.put(source, state);
            }
        }
        if (!remaining.isEmpty() || roster == null) throw ThreeLayerStorePort.refused();
        return new StoppedWriterCoverage(Map.copyOf(direct), Map.copyOf(shared));
    }

    private static WorkloadClaimFence verifiedWriter(PipelineIntentScope scope, WorkloadClaimFence control,
            WorkloadClaimFence previous, WorkloadClaimFence writer, boolean retainedSwitch) {
        if (!retainedSwitch) {
            if (!sameExecution(writer, control)) throw ThreeLayerStorePort.refused();
            return control;
        }
        // A failed handoff can reserve a generation without changing any subscription. All original
        // windows and memberships must still point at the very same writer and its confirmations.
        if (previous != null && !previous.equals(writer)) throw ThreeLayerStorePort.refused();
        ScopedPipelineCaptureCoordinator.requireNotLater(new ExecutionFence(scope, writer), control);
        return writer;
    }

    private static boolean sameExecution(WorkloadClaimFence writer, WorkloadClaimFence control) {
        // Inspection retires the original writer lease, preserving the execution generation.
        return writer.key().equals(control.key()) && writer.executionGeneration() == control.executionGeneration()
                && writer.claimGeneration() <= control.claimGeneration();
    }

    static Set<String> requireWriters(WriterRun run, ConsumerOffset cursor, Set<String> tables, Set<String> vertices,
            String runId, Set<String> roster) {
        if (!run.runId().equals(runId) || !run.expected().keySet().equals(tables)
                || !cursor.sinkAckedByTable().keySet().equals(tables)
                || cursor.snapshotEpoch() > 0 && !cursor.snapshotCompletedTables().containsAll(tables)) {
            throw ThreeLayerStorePort.refused();
        }
        // Every input feeds the same writers, including idle lanes.
        for (var table : tables) {
            var expected = Set.copyOf(run.expectedFor(table));
            if (roster == null) {
                roster = expected;
                var remaining = new HashSet<>(expected);
                for (var vertex : vertices) {
                    int index = 0;
                    while (remaining.remove(SinkProcessor.writerId(vertex, index))) index++;
                    if (index == 0) throw ThreeLayerStorePort.refused();
                }
                if (!remaining.isEmpty()) throw ThreeLayerStorePort.refused();
            } else if (!roster.equals(expected)) throw ThreeLayerStorePort.refused();
            var landed = WriterFrontier.landed(run, table).orElseThrow(ThreeLayerStorePort::refused);
            var confirmed = cursor.sinkAckedByTable().get(table);
            if (confirmed == null || !landed.durableThrough().equals(confirmed.order())
                    || confirmed.order().epoch() < 1) throw ThreeLayerStorePort.refused();
            if (confirmed.order().seq() == SourceOrder.SNAPSHOT_SEQ) {
                if (confirmed.token() == null || confirmed.order().epoch() != cursor.snapshotEpoch()
                        || !confirmed.token().equals(cursor.cdcStartPosition())) throw ThreeLayerStorePort.refused();
            } else if (!WriterFrontier.confirmedAt(landed).equals(confirmed)) throw ThreeLayerStorePort.refused();
            // A stopped match-key comparison requires one common cutoff across every writer.
            // Refuse fail-closed if any faster lane already durably wrote past confirmed.
            for (var writer : run.progressFor(table).values()) {
                if (writer.lastTokened() != null) requireCovered(confirmed, writer.lastTokened());
            }
        }
        return roster;
    }

    ChainPosition confirmed(String source, String table) {
        if (!direct.containsKey(source) && !shared.containsKey(source)) throw ThreeLayerStorePort.refused();
        var cursor = direct.containsKey(source) ? direct.get(source).cursor() : shared.get(source).cursor();
        return cursor.sinkAckedByTable().get(table);
    }

    static void requireCovered(ChainPosition confirmed, ChainPosition emitted) {
        if (confirmed == null || confirmed.order() == null || emitted.order() == null
                || emitted.order().epoch() < 1 || emitted.order().compareTo(confirmed.order()) > 0
                || emitted.order().equals(confirmed.order()) && emitted.token() != null
                        && !emitted.token().equals(confirmed.token())) throw ThreeLayerStorePort.refused();
    }
}
