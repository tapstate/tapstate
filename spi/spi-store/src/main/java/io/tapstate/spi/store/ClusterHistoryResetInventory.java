package io.tapstate.spi.store;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** Original CACHE namespaces and the verified loss bound to a single reset plan. */
public record ClusterHistoryResetInventory(Map<String, List<String>> namespaces, Set<String> missingResources,
        String fingerprint) {
    private static final Set<String> HISTORY = Set.of("cluster_execution_profiles", "cluster_node_registry",
            "cluster_capacity_occupancy", "cluster_recovery_queue");

    public ClusterHistoryResetInventory {
        var ordered = new TreeMap<String, List<String>>();
        namespaces.forEach((database, names) -> {
            var unique = new TreeSet<>(names);
            if (database.isBlank() || unique.isEmpty() || unique.size() != names.size()
                    || unique.stream().anyMatch(String::isBlank)) throw new IllegalArgumentException("invalid reset namespace");
            ordered.put(database, List.copyOf(unique));
        });
        namespaces = Collections.unmodifiableMap(ordered);
        missingResources = Collections.unmodifiableSet(new TreeSet<>(missingResources));
        if (namespaces.isEmpty() || missingResources.isEmpty() || !HISTORY.containsAll(missingResources)
                || fingerprint == null || !fingerprint.matches("[0-9a-f]{64}"))
            throw new IllegalArgumentException("invalid history reset inventory");
    }
}
