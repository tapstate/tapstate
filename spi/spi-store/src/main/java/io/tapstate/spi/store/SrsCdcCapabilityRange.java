package io.tapstate.spi.store;

import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.Op;

import java.util.Map;
import java.util.Objects;

/** Proven capability coverage in one physical ring, with inclusive sequence endpoints. */
public record SrsCdcCapabilityRange(long first, long last, long epoch, WorkloadClaimFence fence,
        Map<Op, CdcEventCapability> evidence) {
    public SrsCdcCapabilityRange {
        if (first < 0 || last < first || epoch < 1) throw new IllegalArgumentException("invalid SRS coverage range");
        Objects.requireNonNull(fence, "fence");
        evidence = Map.copyOf(evidence);
    }
}
