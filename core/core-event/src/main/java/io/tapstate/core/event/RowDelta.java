package io.tapstate.core.event;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Exact update operations supplied by a source whose named key is unchanged by the update. */
public record RowDelta(String stableKey, List<String> assignments, List<String> removals, boolean completeImages) {
    public RowDelta(String stableKey, List<String> assignments, List<String> removals) {
        this(stableKey, assignments, removals, false);
    }

    // Only the capture reader can attest completeness. Validate that the retained record
    // still matches that attestation, never infer it from the shape of an unmarked update.
    public void validateImages(Op op, Map<String, Object> before, Map<String, Object> after) {
        if (!completeImages) return;
        if (op != Op.UPDATE || before == null || after == null || !removals.isEmpty()
                || ConvertedValue.unwrap(before.get(stableKey)) == null
                || !Objects.deepEquals(before.get(stableKey), after.get(stableKey))
                || !before.keySet().equals(after.keySet()) || after.size() != assignments.size() + 1
                || !after.keySet().containsAll(assignments)) {
            throw new IllegalArgumentException("inconsistent complete update images");
        }
    }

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
