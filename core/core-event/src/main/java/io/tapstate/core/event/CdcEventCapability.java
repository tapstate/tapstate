package io.tapstate.core.event;

import java.util.Objects;

/** Event support and before-image coverage for one table in an effective CDC binding. */
public record CdcEventCapability(Emission emission, BeforeImage before) {
    public enum Emission {SUPPORTED, UNSUPPORTED, UNKNOWN}

    public enum BeforeImage {FULL, PARTIAL, NONE, UNKNOWN}

    public static final CdcEventCapability UNKNOWN = new CdcEventCapability(Emission.UNKNOWN, BeforeImage.UNKNOWN);

    public CdcEventCapability {
        Objects.requireNonNull(emission, "emission");
        Objects.requireNonNull(before, "before");
        if (emission == Emission.UNSUPPORTED && before != BeforeImage.UNKNOWN) {
            throw new IllegalArgumentException("unsupported events have unknown before-image coverage");
        }
    }
}
