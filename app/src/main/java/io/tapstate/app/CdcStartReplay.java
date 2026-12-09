package io.tapstate.app;

import io.tapstate.control.core.CdcStartEvidence;
import io.tapstate.control.core.CdcStartEvidence.PathEvidence;
import io.tapstate.control.core.CdcStartEvidence.Replay;
import io.tapstate.control.core.CdcStartEvidence.Requirement;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.CdcEventCapability.Emission;
import io.tapstate.core.event.Op;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsCdcCapabilityRange;
import io.tapstate.spi.store.SrsConsumerProgress;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.store.SrsModel;

import java.util.List;
import java.util.Objects;

/** Assesses supplemental evidence after the original reader has resolved its physical replay window. */
final class CdcStartReplay {
    private CdcStartReplay() {}

    record Window(long doneThrough, long largestSequence, List<SrsCdcCapabilityRange> coverage) {
        Replay assess(Requirement requirement, PathEvidence path, boolean deliveryRequired, Emission emission, Op event) {
            return CdcStartEvidence.evaluateReplay(requirement, path, deliveryRequired, emission, event,
                    doneThrough, largestSequence, coverage);
        }
    }

    /** The caller has verified this ring and physical completion floor under its existing read guard. */
    static Replay assess(SrsLogStore log, String verifiedRing, long doneThrough, Requirement requirement,
            PathEvidence path, boolean deliveryRequired, Emission independentEmission, Op event,
            Runnable requireReplay) {
        return read(log, verifiedRing, doneThrough, requireReplay)
                .assess(requirement, path, deliveryRequired, independentEmission, event);
    }

    static Window read(SrsLogStore log, String verifiedRing, long doneThrough, Runnable requireReplay) {
        Objects.requireNonNull(log, "log");
        Objects.requireNonNull(requireReplay, "requireReplay");
        if (verifiedRing == null || verifiedRing.isBlank() || doneThrough < -1) {
            throw new IllegalArgumentException("replay evidence requires a verified ring and physical completion floor");
        }
        requireReplay.run();
        var bounds = log.bounds(verifiedRing);
        if (doneThrough >= bounds.largestSequence()) {
            requireReplay.run();
            return new Window(doneThrough, bounds.largestSequence(), List.of());
        }
        List<SrsCdcCapabilityRange> coverage;
        try {
            coverage = log.cdcCapabilityRanges(verifiedRing, doneThrough + 1, bounds.largestSequence());
        } catch (TapstateException unavailable) {
            if (unavailable.code() != IoError.STORE_UNAVAILABLE) throw unavailable;
            // Recheck ordinary readiness outside the optional failure path. A lost replay still refuses.
            requireReplay.run();
            bounds = log.bounds(verifiedRing);
            coverage = List.of();
        }
        requireReplay.run();
        return new Window(doneThrough, bounds.largestSequence(), coverage);
    }

    /** A read cursor or aggregate ACK cannot replace this table's durable physical completion floor. */
    static Replay assess(SrsLogStore log, SrsModel verifiedModel, SrsConsumerProgress progress,
            Requirement requirement, PathEvidence path, boolean deliveryRequired,
            Emission independentEmission, Op event, Runnable requireReplay) {
        Objects.requireNonNull(verifiedModel, "verifiedModel");
        Objects.requireNonNull(progress, "progress");
        requireReplay.run();
        var model = verifiedModel.key();
        Long floor = progress.ringDoneThrough().get(model.table());
        if (!model.miningChainId().equals(progress.context().key().miningChainId()) || floor == null) {
            return new Replay(CdcStartEvidence.evaluate(requirement, path, deliveryRequired, independentEmission,
                    CdcEventCapability.UNKNOWN), -1, -1, 0);
        }
        return assess(log, verifiedModel.ringName(), floor, requirement, path, deliveryRequired,
                independentEmission, event, requireReplay);
    }
}
