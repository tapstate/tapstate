package io.tapstate.control.core;

import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.CdcEventCapability.BeforeImage;
import io.tapstate.core.event.CdcEventCapability.Emission;
import io.tapstate.core.event.Op;
import io.tapstate.spi.store.SrsCdcCapabilityRange;
import java.util.List;

/** Decides one compiled old-value requirement against one effective reader or retained range. */
public final class CdcStartEvidence {
    private CdcStartEvidence() {}

    public enum Requirement {
        NONE, OLD_COLUMNS, OLD_COLUMNS_IF_KEY_MOVES, FULL_OLD_ROW
    }

    public enum PathEvidence {
        /** The required fields can reach the guard when present in the source event. */
        AVAILABLE,
        /** Even a complete before image can be sparse in a way the guard cannot accept. */
        SPARSE_UNPROVEN,
        /** The compiled path removes values the guard needs. */
        MISSING,
        /** The compiled path cannot map the required values to source fields. */
        UNKNOWN
    }

    public enum Decision {
        SKIP, PASS, WARN, BLOCK
    }

    public static Decision evaluate(Requirement requirement, PathEvidence path, boolean deliveryRequired,
            Emission independentEmission, CdcEventCapability capability) {
        Emission declared = capability.emission();
        Emission emission = independentEmission == Emission.UNKNOWN ? declared : independentEmission;
        if (emission == Emission.UNSUPPORTED) {
            return deliveryRequired ? Decision.BLOCK : Decision.SKIP;
        }

        Decision delivery = deliveryRequired && emission == Emission.UNKNOWN ? Decision.WARN : Decision.PASS;
        if (requirement == Requirement.NONE) {
            return deliveryRequired ? delivery : Decision.SKIP;
        }
        boolean provenRequirement = requirement != Requirement.OLD_COLUMNS_IF_KEY_MOVES;
        if (path == PathEvidence.MISSING) {
            return emission == Emission.SUPPORTED && provenRequirement ? Decision.BLOCK : Decision.WARN;
        }
        if (path == PathEvidence.UNKNOWN) {
            return Decision.WARN;
        }

        BeforeImage before = independentEmission != Emission.UNKNOWN && declared != Emission.UNKNOWN
                && declared != independentEmission ? BeforeImage.UNKNOWN : capability.before();
        return switch (before) {
            case FULL -> path == PathEvidence.SPARSE_UNPROVEN ? Decision.WARN : delivery;
            case NONE -> emission == Emission.SUPPORTED && provenRequirement ? Decision.BLOCK : Decision.WARN;
            case PARTIAL -> requirement == Requirement.FULL_OLD_ROW && emission == Emission.SUPPORTED
                    ? Decision.BLOCK : Decision.WARN;
            case UNKNOWN -> Decision.WARN;
        };
    }

    /** A retained span that explains the decision for an effective replay window. */
    public record Replay(Decision decision, long first, long last, long epoch) {}

    /**
     * Evaluates the retained part of the window after the durable consumer position. The caller
     * has already resolved the physical ring and collected the ordered, non-overlapping evidence
     * spans for it. The tail and the replay readiness check are evaluated independently.
     */
    public static Replay evaluateReplay(Requirement requirement, PathEvidence path, boolean deliveryRequired,
            Emission independentEmission, Op event, long doneThrough, long largestSequence,
            List<SrsCdcCapabilityRange> coverage) {
        if (doneThrough >= largestSequence) {
            return new Replay(Decision.SKIP, -1, -1, 0);
        }
        long first = doneThrough + 1;
        long next = first;
        Replay warning = null;
        boolean applicable = false;
        for (var span : coverage) {
            if (span.last() < next) continue;
            if (span.first() > largestSequence) break;
            long start = Math.max(next, span.first());
            long last = Math.min(largestSequence, span.last());
            if (warning == null && start > next) {
                warning = gap(requirement, path, deliveryRequired, independentEmission, next, start - 1);
                if (warning != null && warning.decision() == Decision.BLOCK) return warning;
            }
            var decision = evaluate(requirement, path, deliveryRequired, independentEmission,
                    span.evidence().getOrDefault(event, CdcEventCapability.UNKNOWN));
            if (decision == Decision.BLOCK) return new Replay(decision, start, last, span.epoch());
            if (decision == Decision.WARN && warning == null) {
                warning = new Replay(decision, start, last, span.epoch());
            }
            applicable |= decision != Decision.SKIP;
            if (last == largestSequence) return summary(warning, applicable, first, largestSequence);
            next = last + 1;
        }
        if (warning == null) {
            Replay remainder = gap(requirement, path, deliveryRequired, independentEmission, next, largestSequence);
            if (remainder != null && remainder.decision() == Decision.BLOCK) return remainder;
            warning = remainder;
        }
        return summary(warning, applicable, first, largestSequence);
    }

    private static Replay gap(Requirement requirement, PathEvidence path, boolean deliveryRequired,
            Emission emission, long first, long last) {
        var decision = evaluate(requirement, path, deliveryRequired, emission, CdcEventCapability.UNKNOWN);
        return decision == Decision.WARN || decision == Decision.BLOCK ? new Replay(decision, first, last, 0) : null;
    }

    private static Replay summary(Replay warning, boolean applicable, long first, long last) {
        return warning == null ? new Replay(applicable ? Decision.PASS : Decision.SKIP, first, last, 0) : warning;
    }

}
