package io.tapstate.app;

import com.hazelcast.jet.core.DAG;
import io.tapstate.core.model.BatchSpec;
import io.tapstate.runtime.engine.NodeVertices;
import io.tapstate.spi.store.ClusterCapacity;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** Reads the geometry from the drawing of a plan before capture or sink writers exist. */
final class DagCapacityInspection {
    record Sizing(int cooperativeThreads, int ringRecords, int snapshotRecords,
            java.util.OptionalLong captureRowsPerSource) {
        Sizing(int cooperativeThreads, int ringRecords, int snapshotRecords) {
            this(cooperativeThreads, ringRecords, snapshotRecords, java.util.OptionalLong.empty());
        }
    }
    record Geometry(Map<String, Integer> vertices, Set<EdgeShape> edges) { }
    record EdgeShape(String source, int sourceOrdinal, String target, int targetOrdinal, boolean distributed, long queue) { }

    private DagCapacityInspection() { }

    static Geometry geometry(DAG graph, Sizing sizing) {
        var vertices = new HashMap<String, Integer>();
        var edges = new java.util.HashSet<EdgeShape>();
        for (var vertex : graph) {
            vertices.put(vertex.getName(), vertex.determineLocalParallelism(sizing.cooperativeThreads()));
            for (var edge : graph.getOutboundEdges(vertex.getName())) {
                edges.add(new EdgeShape(edge.getSourceName(), edge.getSourceOrdinal(), edge.getDestName(),
                        edge.getDestOrdinal(), edge.isDistributed(), nextPowerOfTwo(edge.getConfig() == null
                        ? PlannedSinkResources.EDGE_QUEUE_RECORDS : edge.getConfig().getQueueSize())));
            }
        }
        return new Geometry(Map.copyOf(vertices), Set.copyOf(edges));
    }

    static ClusterCapacity demand(DAG graph, NodeVertices geometry, Set<String> sources, Set<String> sinks,
            Set<String> blocking, Map<String, BatchSpec> batches, Map<String, Long> extraRows, int members,
            int captureConnections, long captureRecords, Sizing sizing) {
        var widths = new HashMap<String, Integer>();
        var nodes = new HashMap<String, String>();
        var processorBuffers = geometry.buffers();
        geometry.byNode().forEach((node, vertices) -> vertices.forEach(vertex -> nodes.put(vertex, node)));
        graph.forEach(vertex -> widths.put(vertex.getName(), vertex.determineLocalParallelism(sizing.cooperativeThreads())));
        int defaultQueue = PlannedSinkResources.EDGE_QUEUE_RECORDS;
        long edgeRecords = 0;
        Map<String, Long> inboxes = new HashMap<>();
        for (var vertex : graph) {
            for (var edge : graph.getOutboundEdges(vertex.getName())) {
                long localSenders = widths.get(edge.getSourceName());
                long localReceivers = widths.get(edge.getDestName());
                long remoteMembers = edge.isDistributed() ? members - 1L : 0;
                long queue = nextPowerOfTwo(edge.getConfig() == null ? defaultQueue : edge.getConfig().getQueueSize());
                long queues = Math.addExact(Math.multiplyExact(localSenders, localReceivers),
                        Math.multiplyExact(remoteMembers, localSenders + localReceivers));
                edgeRecords = Math.addExact(edgeRecords, Math.multiplyExact(queues, queue));
                long inbox = Math.multiplyExact(localSenders + remoteMembers, queue);
                inboxes.merge(edge.getDestName(), inbox, Math::addExact);
            }
        }
        var result = new ClusterCapacity(0, 0, 0, captureConnections,
                Math.addExact(captureRecords, Math.multiplyExact((long) sources.size(), sizing.ringRecords())), edgeRecords);
        for (var vertex : graph) {
            String name = vertex.getName();
            String node = nodes.get(name);
            int width = widths.get(name);
            boolean writer = sinks.contains(name);
            boolean source = sources.contains(name);
            var ownedBuffer = processorBuffers.get(name);
            int batch = (node == null ? BatchSpec.DEFAULTS : batches.getOrDefault(node, BatchSpec.DEFAULTS)).effectiveMaxRecords();
            long inbox = inboxes.getOrDefault(name, 0L);
            long buffered = inbox;
            if (source) buffered = Math.addExact(buffered, 2L * sizing.snapshotRecords() + batch);
            else if (writer) buffered = Math.addExact(buffered, 2L * batch);
            else {
                long work = ownedBuffer == null ? (node == null ? 1L : extraRows.getOrDefault(node, 1L))
                        : ownedBuffer.rows(Math.max(inbox, batch));
                buffered = Math.addExact(buffered, Math.addExact(2L * batch, work));
            }
            int blocked = source || writer || ownedBuffer != null && ownedBuffer.blocking()
                    || node != null && blocking.contains(node) ? width : 0;
            result = result.plus(new ClusterCapacity(width, blocked, writer ? width : 0, writer ? width : 0,
                    Math.multiplyExact(width, buffered), Math.multiplyExact((long) width, defaultQueue)));
        }
        return result;
    }

    private static long nextPowerOfTwo(int capacity) {
        if (capacity < 1) throw new IllegalArgumentException("edge queue capacity must be positive");
        return capacity == 1 ? 1 : 2L * Integer.highestOneBit(capacity - 1);
    }
}
