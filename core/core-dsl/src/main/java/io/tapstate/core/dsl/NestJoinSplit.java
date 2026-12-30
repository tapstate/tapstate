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
import java.util.TreeMap;

/**
 * Deterministic splitter for a nest embed's {@code on:} mapping into a routing or lookup key plus
 * any extra render-time equality predicates.
 *
 * <p>The keyed fast path checks exact key matches ahead of
 * proper supersets so existing persisted-state topologies never flip direction on restart:
 * <ul>
 *   <li>When no parent key is known, every {@code on:} pair acts as the gathering routing key with
 *       no extra predicates.</li>
 *   <li>When the parent side of {@code on:} equals {@code parentKey}, the embed is gathered under
 *       the parent (preserving gathering priority on exact one-to-one joins).</li>
 *   <li>Else when {@code childKey} is known and the child side of {@code on:} equals
 *       {@code childKey}, the embed is a reference lookup keyed on {@code childKey}.</li>
 *   <li>Else when the parent side of {@code on:} is a superset of {@code parentKey}, the embed is
 *       gathered under the parent (preserving gathering priority when both sides are supersets).</li>
 *   <li>Else when {@code childKey} is known and the child side of {@code on:} is a superset of
 *       {@code childKey}, the embed is a reference lookup keyed solely on {@code childKey}.</li>
 *   <li>Without coverage, ordinary joins need explicit membership. Keyed-only consumers get no split.</li>
 * </ul>
 *
 * <p>The keyed splitter preserves input order. Ordinary joins sort pairs by child field first.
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
        REFERENCE,
        MATCHED
    }

    /**
     * Split outcome: the inferred direction, the routing or lookup key pairs
     * ({@code childField -> parentField}) in {@code on:} declaration order, and any remaining extra
     * equality predicates in declaration order.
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

    /** Stable positional pairing for ordinary equality joins. Repeated parent columns are significant. */
    public static Map<String, String> orderedPairs(Map<String, String> on) {
        return Collections.unmodifiableMap(new TreeMap<>(on));
    }

    /**
     * Key coverage selects an optimization only. Keep split() restricted to keyed joins for
     * independent consumers that cannot verify general membership.
     */
    public static SplitResult ordinary(Map<String, String> on, List<String> parentKey, List<String> childKey) {
        var pairs = orderedPairs(on);
        if (parentKey == null || parentKey.isEmpty()) return new SplitResult(Direction.MATCHED, pairs, List.of());
        return split(pairs, parentKey, childKey)
                .orElseGet(() -> new SplitResult(Direction.MATCHED, pairs, List.of()));
    }

    /** Whether the parent side of {@code on} equals the exact column set of {@code parentKey}. */
    public static boolean matchesParentKeyExactly(Map<String, String> on, List<String> parentKey) {
        Objects.requireNonNull(on, "on");
        return parentKey != null && !parentKey.isEmpty()
                && Set.copyOf(on.values()).equals(Set.copyOf(parentKey));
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
        Set<String> parentKeySet = Set.copyOf(parentKey);
        Set<String> parentSide = Set.copyOf(on.values());
        if (parentSide.equals(parentKeySet)) {
            return Optional.of(splitGathered(on, parentKey));
        }
        if (matchesChildKeyExactly(on, childKey)) {
            return Optional.of(splitReference(on, childKey));
        }
        if (parentSide.containsAll(parentKeySet)) {
            return Optional.of(splitGathered(on, parentKey));
        }
        if (coversChildKey(on, childKey)) {
            return Optional.of(splitReference(on, childKey));
        }
        return Optional.empty();
    }

    private static boolean matchesChildKeyExactly(Map<String, String> on, List<String> childKey) {
        return childKey != null && !childKey.isEmpty() && on.keySet().equals(Set.copyOf(childKey));
    }

    private static boolean coversChildKey(Map<String, String> on, List<String> childKey) {
        return childKey != null && !childKey.isEmpty() && on.keySet().containsAll(childKey);
    }

    private static SplitResult splitGathered(Map<String, String> on, List<String> parentKey) {
        Set<String> remaining = new HashSet<>(parentKey);
        Map<String, String> keyPairs = new LinkedHashMap<>();
        List<MatchPredicate> predicates = new ArrayList<>();
        for (Map.Entry<String, String> entry : on.entrySet()) {
            if (remaining.remove(entry.getValue())) {
                keyPairs.put(entry.getKey(), entry.getValue());
            } else {
                predicates.add(new MatchPredicate(entry.getKey(), entry.getValue()));
            }
        }
        return new SplitResult(Direction.GATHERED, keyPairs, predicates);
    }

    private static SplitResult splitReference(Map<String, String> on, List<String> childKey) {
        Set<String> remaining = new HashSet<>(childKey);
        Map<String, String> keyPairs = new LinkedHashMap<>();
        List<MatchPredicate> predicates = new ArrayList<>();
        for (Map.Entry<String, String> entry : on.entrySet()) {
            if (remaining.remove(entry.getKey())) {
                keyPairs.put(entry.getKey(), entry.getValue());
            } else {
                predicates.add(new MatchPredicate(entry.getKey(), entry.getValue()));
            }
        }
        return new SplitResult(Direction.REFERENCE, keyPairs, predicates);
    }
}
