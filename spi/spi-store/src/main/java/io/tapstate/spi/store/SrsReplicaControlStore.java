package io.tapstate.spi.store;

import java.util.Optional;

/** Scoped access to fixed-name replica mappings and write authority. */
public interface SrsReplicaControlStore {
    Optional<SrsReplicaControl> load(SrsReplicaId id);

    /** For a proved first build only. Recovery requires the original mapping via load. */
    SrsReplicaControl reserveFirst(SrsReplicaId id, long keyVersion);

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
