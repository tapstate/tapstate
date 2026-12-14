package io.tapstate.app;

import com.hazelcast.jet.config.EdgeConfig;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Edge;
import com.hazelcast.jet.core.processor.Processors;
import io.tapstate.runtime.engine.NodeVertices;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class DagCapacityInspectionTest {
    @Test void theSamePlannedWidthAndNativeEdgeConfigurationDetermineTheReservation() {
        var graph = new DAG();
        var read = graph.newVertex("read", Processors.noopP()).localParallelism(1);
        var write = graph.newVertex("write", Processors.noopP()).localParallelism(2);
        graph.edge(Edge.between(read, write).distributed().setConfig(new EdgeConfig().setQueueSize(8)));
        var sizing = new DagCapacityInspection.Sizing(4, 16, 32);
        var geometry = DagCapacityInspection.geometry(graph, sizing);
        assertThat(geometry.vertices()).containsExactlyInAnyOrderEntriesOf(Map.of("read", 1, "write", 2));
        var demand = DagCapacityInspection.demand(graph, new NodeVertices(), Set.of("read"), Set.of("write"),
                Set.of(), Map.of(), Map.of(), 2, 2, 32, sizing);
        assertThat(demand.processors()).isEqualTo(3);
        assertThat(demand.blockingProcessors()).isEqualTo(3);
        assertThat(demand.writers()).isEqualTo(2);
        assertThat(demand.connectorInstances()).isEqualTo(4);
        assertThat(demand.edgeQueueRecords()).isEqualTo(40L + 3L * PlannedSinkResources.EDGE_QUEUE_RECORDS);
    }
}
