package io.tapstate.core.event;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;

/** Exact update operations supplied by a source whose named key is unchanged by the update. */
public record RowDelta(String stableKey, List<String> assignments, List<String> removals) {
    public RowDelta {
        Objects.requireNonNull(stableKey, "stableKey");
        assignments = List.copyOf(assignments);
        removals = List.copyOf(removals);
        var paths = new LinkedHashSet<>(assignments);
        paths.addAll(removals);
        if (stableKey.isBlank() || paths.isEmpty() || paths.size() != assignments.size() + removals.size()
                || paths.stream().anyMatch(path -> path.isBlank() || path.equals(stableKey)
                        || path.startsWith(stableKey + ".") || path.indexOf('$') >= 0
                        || path.indexOf(0) >= 0 || path.startsWith(".") || path.endsWith(".") || path.contains(".."))) {
            throw new IllegalArgumentException("invalid update delta evidence");
        }
    }
}
