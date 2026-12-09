package io.tapstate.spi.store;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Countable per-member execution capacity. Unknown connector pools and connections have no fields. */
public record ClusterCapacity(long processors, long blockingProcessors, long writers,
        long connectorInstances, long bufferedRecords, long edgeQueueRecords) {
    private static final List<String> DIMENSIONS = List.of("processors", "blocking-processors", "writers",
            "connector-instances", "buffered-records", "edge-queue-records");
    public static final ClusterCapacity ZERO = new ClusterCapacity(0, 0, 0, 0, 0, 0);

    public ClusterCapacity {
        if (processors < 0 || blockingProcessors < 0 || writers < 0 || connectorInstances < 0
                || bufferedRecords < 0 || edgeQueueRecords < 0) throw new IllegalArgumentException("negative execution demand");
    }

    public Map<String, Long> amounts() {
        var amounts = new LinkedHashMap<String, Long>();
        long[] values = {processors, blockingProcessors, writers, connectorInstances, bufferedRecords, edgeQueueRecords};
        for (int index = 0; index < values.length; index++) amounts.put(DIMENSIONS.get(index), values[index]);
        return amounts;
    }

    public static ClusterCapacity of(Map<String, Long> values) {
        return new ClusterCapacity(values.get(DIMENSIONS.get(0)), values.get(DIMENSIONS.get(1)),
                values.get(DIMENSIONS.get(2)), values.get(DIMENSIONS.get(3)), values.get(DIMENSIONS.get(4)), values.get(DIMENSIONS.get(5)));
    }

    public static ClusterCapacity limits(ClusterExecutionProfile profile) {
        var values = new LinkedHashMap<String, Long>();
        for (String dimension : DIMENSIONS) {
            long ceiling = Long.parseLong(profile.inputs().get("cluster-capacity." + dimension));
            if (ceiling <= 0) throw new IllegalArgumentException("nonpositive capacity ceiling");
            values.put(dimension, ceiling);
        }
        return of(values);
    }

    public String firstExceeded(ClusterCapacity used, ClusterCapacity ceiling) {
        var occupied = used.amounts();
        var limits = ceiling.amounts();
        for (var requested : amounts().entrySet()) {
            String dimension = requested.getKey();
            if (requested.getValue() > limits.get(dimension) - occupied.get(dimension)) return dimension;
        }
        return null;
    }

    public ClusterCapacity plus(ClusterCapacity other) {
        var sum = amounts();
        other.amounts().forEach((dimension, demand) -> sum.merge(dimension, demand, Math::addExact));
        return of(sum);
    }
}
