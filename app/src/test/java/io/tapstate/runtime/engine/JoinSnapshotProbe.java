package io.tapstate.runtime.engine;

import io.tapstate.spi.sink.SinkWriter;

/** Exercise the same snapshot frontier as the running Join even when no rows are emitted. */
public final class JoinSnapshotProbe {
    private JoinSnapshotProbe() {}

    public static SinkProcessor processor(SinkWriter writer, ChainAxes axes) {
        return new SinkProcessor(writer, (chain, position) -> {
            throw new AssertionError("unexpected acknowledgement");
        }, new SettledFloor(axes, SettledFloor.DEFAULT_MAX_ENTRIES_PER_CHAIN), 1, 1);
    }
}
