package io.tapstate.core.event;

import java.io.Serializable;

/** A source checks a candidate move before recording its recovery interlock or emitting the batch. */
public interface SourceKeyMovePreflight {
    void withKeyMovePreflight(Check check);

    @FunctionalInterface
    interface Check extends Serializable {
        void validate(Envelope row);

        /** An optional check of the original row before any branch or key-move reservation sees it. */
        default Check sourceImages() { return null; }
    }

    /** A checked source row may already carry the results of its pure serial transforms. */
    interface PreparedRows extends Check, AutoCloseable {
        Object emission(Envelope row);
        @Override void close();
    }
}
