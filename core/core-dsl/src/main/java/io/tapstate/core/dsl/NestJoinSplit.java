package io.tapstate.core.dsl;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Deterministic splitter for a nest embed's {@code on:} mapping into a routing or lookup key plus
 * any extra render-time equality predicates.
 *
 * <p>Join direction is inferred strictly from resolved keys:
 * <ul>
 *   <li>When no parent key is known, every {@code on:} pair acts as the gathering routing key with
 *       no extra predicates.</li>
 *   <li>When the parent side of {@code on:} covers every column of {@code parentKey}, the embed is
 *       gathered under the parent (preserving gathering priority on one-to-one joins); one entry is
 *       chosen per {@code parentKey} column in key order, and every remaining entry becomes an
 *       extra equality predicate in declaration order.</li>
 *   <li>Otherwise, when {@code childKey} is known and the child side of {@code on:} covers every
 *       column of {@code childKey}, the embed is a reference lookup keyed solely on
 *       {@code childKey}, with every remaining entry becoming an extra equality predicate in
 *       declaration order.</li>
 *   <li>When neither side covers its key, splitting returns empty so callers can refuse the join.</li>
 * </ul>
 */
public final class NestJoinSplit {

    private NestJoinSplit() {
    }

    /** One extra equality condition evaluated dynamically between a child row and its parent row. */
    public record MatchPredicate(String childField, String parentField) implements Serializable {

        private static final long serialVersionUID = 1L;

        public MatchPredicate {
            Objects.requireNonNull(childField, "childField");
            Objects.requireNonNull(parentField, "parentField");
        }
    }

    /** Inferred direction of a nest relation. */
    public enum Direction {
        GATHERED,
        REFERENCE
    }

    /**
     * Split outcome: the inferred direction, the ordered routing or lookup key pairs
     * ({@code childField -> parentField}), and any remaining extra equality predicates in
     * declaration order.
     */
    public record SplitResult(
            Direction direction,
            Map<String, String> keyPairs,
            List<MatchPredicate> extraPredicates) {

        public SplitResult {
            Objects.requireNonNull(direction, "direction");
            Objects.requireNonNull(keyPairs, "keyPairs");
            Objects.requireNonNull(extraPredicates, "extraPredicates");
            keyPairs = Collections.unmodifiableMap(new LinkedHashMap<>(keyPairs));
            extraPredicates = List.copyOf(extraPredicates);
        }

        public boolean isReference() {
            return direction == Direction.REFERENCE;
        }

        public List<String> childKeyFields() {
            return List.copyOf(keyPairs.keySet());
        }

        public List<String> parentKeyFields() {
            return List.copyOf(keyPairs.values());
        }
    }

    /** Whether the parent side of {@code on} covers every column of {@code parentKey}. */
    public static boolean coversParentKey(Map<String, String> on, List<String> parentKey) {
        Objects.requireNonNull(on, "on");
        return parentKey != null && !parentKey.isEmpty() && on.values().containsAll(parentKey);
    }

    /**
     * Splits {@code on} ({@code childField -> parentField}) against the resolved {@code parentKey}
     * and {@code childKey}. Returns empty when a parent key exists and neither side covers its key.
     */
    public static Optional<SplitResult> split(
            Map<String, String> on, List<String> parentKey, List<String> childKey) {
        Objects.requireNonNull(on, "on");
        if (parentKey == null || parentKey.isEmpty()) {
            return Optional.of(new SplitResult(Direction.GATHERED, on, List.of()));
        }
        if (on.values().containsAll(parentKey)) {
            return Optional.of(splitGathered(on, parentKey));
        }
        if (childKey != null && !childKey.isEmpty() && on.keySet().containsAll(childKey)) {
            return Optional.of(splitReference(on, childKey));
        }
        return Optional.empty();
    }

    private static SplitResult splitGathered(Map<String, String> on, List<String> parentKey) {
        Map<String, String> keyPairs = new LinkedHashMap<>();
        Set<String> usedChildCols = new HashSet<>();
        for (String parentCol : parentKey) {
            String childCol = firstUnusedChildFor(on, parentCol, usedChildCols);
            if (childCol != null) {
                keyPairs.put(childCol, parentCol);
                usedChildCols.add(childCol);
            }
        }
        return new SplitResult(Direction.GATHERED, keyPairs, remainingPredicates(on, usedChildCols));
    }

    private static SplitResult splitReference(Map<String, String> on, List<String> childKey) {
        Map<String, String> keyPairs = new LinkedHashMap<>();
        Set<String> usedChildCols = new HashSet<>();
        for (String childCol : childKey) {
            keyPairs.put(childCol, on.get(childCol));
            usedChildCols.add(childCol);
        }
        return new SplitResult(Direction.REFERENCE, keyPairs, remainingPredicates(on, usedChildCols));
    }

    private static String firstUnusedChildFor(
            Map<String, String> on, String parentCol, Set<String> usedChildCols) {
        for (Map.Entry<String, String> entry : on.entrySet()) {
            if (entry.getValue().equals(parentCol) && !usedChildCols.contains(entry.getKey())) {
                return entry.getKey();
            }
        }
        return null;
    }

    private static List<MatchPredicate> remainingPredicates(
            Map<String, String> on, Set<String> usedChildCols) {
        List<MatchPredicate> predicates = new ArrayList<>();
        for (Map.Entry<String, String> entry : on.entrySet()) {
            if (!usedChildCols.contains(entry.getKey())) {
                predicates.add(new MatchPredicate(entry.getKey(), entry.getValue()));
            }
        }
        return predicates;
    }
}
