package io.tapstate.spi.store;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Scoped access to fixed-name replica mappings and write authority. */
public interface SrsReplicaControlStore {
    Optional<SrsReplicaControl> load(SrsReplicaId id);

    default java.util.Map<SrsReplicaId, SrsReplicaControl> loadAll(java.util.List<SrsReplicaId> ids) {
        var result = new java.util.HashMap<SrsReplicaId, SrsReplicaControl>();
        for (var id : ids) load(id).ifPresent(control -> result.put(id, control));
        return java.util.Map.copyOf(result);
    }

    /** Indexed presence for a bounded replay batch at the current writer's acknowledged position. */
    default List<Object> precedingKeys(SrsReplicaControl expected, List<Object> ids) {
        return List.of();
    }

    /** Indexed predecessor and destination rows for one selected-key replay batch. */
    default List<Map<String, Object>> precedingRows(SrsReplicaControl expected, List<Object> ids) {
        return List.of();
    }

    /** Commit the exact pending receipt only if all updated rows still expected to exist are present.
     * A successful connector callback without a matched count cannot prove this on its own. */
    default boolean confirmUpdates(SrsReplicaControl pending, List<Object> physicalKeys) {
        return false;
    }

    /** Checks the target namespace of the exact original mapping before a recovered writer can reuse its ACK. */
    default boolean targetExists(SrsReplicaControl expected) {
        throw new UnsupportedOperationException("replica namespace verification is unavailable");
    }

    /** For a proved first build only. Recovery requires the original mapping via load. */
    SrsReplicaControl reserveFirst(SrsReplicaId id, long keyVersion);

    /** Assigns all initial Job placements together before any of their writers can be started. */
    default boolean placeDrained(Map<SrsReplicaControl, SrsReplicaControl> placements) {
        if (placements.isEmpty()) return true;
        throw new UnsupportedOperationException("atomic replica placement is unavailable");
    }

    /**
     * Selects and protects the current durable replay anchor while installing a reserved mapping's first writer.
     * A matching retry returns the installed control, and a different owner cannot take its place.
     */
    default Optional<SrsReplicaControl> beginInitialBuild(SrsReplicaControl original, String writer,
            long keyVersion, String miningChain) {
        throw new UnsupportedOperationException("transactional initial replica build is unavailable");
    }

    /** The reserved mapping still needs a checkpoint inside the retained replay window. */
    final class InitialBuildDeferred extends RuntimeException {
        public InitialBuildDeferred() {
            super(null, null, false, false);
        }
    }

    /** Installs the build and protects its original replay anchor against ordinary compaction. */
    default boolean beginBuild(SrsReplicaControl original, SrsReplicaControl replacement) {
        return replace(original, replacement);
    }

    /**
     * Commits the next revision against the exact original control. An already committed, identical
     * replacement counts as success so a lost response can be resolved without another operation.
     */
    boolean replace(SrsReplicaControl original, SrsReplicaControl replacement);
}
