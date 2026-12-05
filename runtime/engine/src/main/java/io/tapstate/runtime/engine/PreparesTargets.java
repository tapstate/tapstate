package io.tapstate.runtime.engine;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.spi.sink.TargetKeyConstraints;
import java.io.Serializable;
import java.util.Map;
import java.util.function.Consumer;

/**
 * A sink's writer factory whose writers write only tables prepared for them before they open: created where
 * missing, cleared or checked for a full load, indexed. The tables are prepared once for each execution of the
 * graph, by {@link #prepareTargets}, and every writer the factory opens then only checks that they were.
 *
 * <p>Once, and not by each writer: a sink runs several, and a table cleared by one after another has started
 * writing into it loses what the other wrote.
 */
public interface PreparesTargets extends Serializable {

    /**
     * Prepares every table this factory's writers will write, on the member coordinating an execution and before
     * any writer of that execution exists.
     */
    void prepareTargets(HazelcastInstance coordinator);

    /** Whether native parallel writes can use this factory's inspected equality constraints. */
    default boolean supportsParallelKeyMoves() {
        return false;
    }

    /** Prepares before reading the constraints the resulting target tables actually enforce. */
    default Map<String, TargetKeyConstraints> prepareTargetConstraints(HazelcastInstance coordinator) {
        prepareTargets(coordinator);
        return Map.of();
    }

    /** A factory performing target mutations must check existing selected tables before starting them. */
    default Map<String, TargetKeyConstraints> prepareTargetConstraints(HazelcastInstance coordinator,
            Map<String, Consumer<TargetKeyConstraints>> selectedKeys) {
        if (!selectedKeys.isEmpty()) {
            selectedKeys.values().iterator().next().accept(TargetKeyConstraints.unknown());
            throw new IllegalStateException("sink preparation cannot verify selected keys before target mutations");
        }
        return prepareTargetConstraints(coordinator);
    }
}
