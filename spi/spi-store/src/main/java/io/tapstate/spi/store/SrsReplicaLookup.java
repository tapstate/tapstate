package io.tapstate.spi.store;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Reads a ready replica at an explicitly required durable watermark. */
public interface SrsReplicaLookup {
    /**
     * Return all matches for a batch of equalities on one declared index. An absent result means the
     * requested generation or position is not readable. A present empty list is a proved empty match.
     * Rows retain the replica's physical projection for the caller to restore through its table model.
     */
    Optional<List<Map<String, Object>>> matching(SrsReplicaId id, long generation, long keyVersion,
            long requiredSequence, List<String> indexFields, List<Map<String, Object>> equalities);

    /** Reads a complete batch in cursor order within the caller's row and BSON byte budgets. */
    interface Bounded extends SrsReplicaLookup {
        /**
         * Empty means unreadable. An exceeded budget returns no rows; callers may retry with fewer
         * predicates. Rows and their order come from a single snapshot of the replica. The byte
         * budget counts returned BSON, excluding the driver's wire buffer and decoded objects.
         */
        Optional<Batch> matchingWithin(SrsReplicaId id, long generation, long keyVersion,
                long requiredSequence, List<String> indexFields, List<Map<String, Object>> equalities,
                int maxRows, long maxBsonBytes);
    }

    record Batch(List<Map<String, Object>> rows, boolean budgetExceeded) {
        public Batch {
            rows = List.copyOf(rows);
            if (budgetExceeded && !rows.isEmpty()) throw new IllegalArgumentException("partial replica batch");
        }
    }
}
