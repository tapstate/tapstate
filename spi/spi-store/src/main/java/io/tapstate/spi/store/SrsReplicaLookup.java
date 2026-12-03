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
}
