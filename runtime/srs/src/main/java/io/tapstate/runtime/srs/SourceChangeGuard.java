package io.tapstate.runtime.srs;

import com.hazelcast.jet.core.Processor;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceKeyMovePreflight;
import java.io.Serializable;

/** Runs on the source's non-cooperative processor, before any stateful downstream delivery. */
public interface SourceChangeGuard {
    /**
     * A recovery guard may choose a short prefix ending at the approved physical boundary, or
     * defer all rows while the previous frontier settles. Unadmitted rows never advance a bound.
     */
    default int admissiblePrefix(java.util.Collection<Envelope> rows) { return rows.size(); }

    /** Optional exact last-confirmed physical sequence for an explicitly approved replay. */
    default java.util.OptionalLong fixedReplayAfter() { return java.util.OptionalLong.empty(); }

    void beforeBatch(Iterable<Envelope> rows);
    void poll();

    @FunctionalInterface
    interface Factory extends Serializable {
        SourceChangeGuard open(Processor.Context context);

        default SourceChangeGuard open(Processor.Context context,
                SourceKeyMovePreflight.Check preflight) {
            return open(context);
        }
    }
}
