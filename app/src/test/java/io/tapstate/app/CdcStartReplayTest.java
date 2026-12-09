package io.tapstate.app;

import io.tapstate.control.core.CdcStartEvidence.Decision;
import io.tapstate.control.core.CdcStartEvidence.PathEvidence;
import io.tapstate.control.core.CdcStartEvidence.Requirement;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.CdcEventCapability.BeforeImage;
import io.tapstate.core.event.CdcEventCapability.Emission;
import io.tapstate.core.event.Op;
import io.tapstate.spi.store.*;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcStartReplayTest {
    private static final String RING = "srs.physical.orders";
    private static final WorkloadClaimFence FENCE = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture"),
            new WorkloadOwner("node", "boot"), 1, 0, 1);

    @Test
    void thePhysicalCompletionFloorIncludesOnlyTheUnconfirmedSuffix() {
        var log = new Log();
        log.coverage = List.of(new SrsCdcCapabilityRange(10, 10, 7, FENCE,
                Map.of(Op.UPDATE, new CdcEventCapability(Emission.SUPPORTED, BeforeImage.NONE))));
        var before = assess(log, 9);
        assertThat(before.decision()).isEqualTo(Decision.BLOCK);
        assertThat(before.first()).isEqualTo(10);
        assertThat(before.last()).isEqualTo(10);
        assertThat(before.epoch()).isEqualTo(7);
        assertThat(log.queriedFirst).isEqualTo(10);
        assertThat(log.queriedLast).isEqualTo(10);
        log.metadataReads = 0;
        assertThat(assess(log, 10).decision()).isEqualTo(Decision.SKIP);
        assertThat(log.metadataReads).isZero();
    }

    @Test
    void absentOptionalEvidenceWarnsForTheOriginalRetainedInterval() {
        var log = new Log();
        var replay = assess(log, 9);
        assertThat(replay.decision()).isEqualTo(Decision.WARN);
        assertThat(replay.first()).isEqualTo(10);
        assertThat(replay.last()).isEqualTo(10);
        assertThat(log.metadataReads).isEqualTo(1);
    }

    @Test
    void metadataUnavailabilityCannotEraseAnIndependentKnownConflict() {
        var log = new Log();
        log.metadataFailure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "optional metadata unavailable"), null);
        assertThat(assess(log, 9).decision()).isEqualTo(Decision.WARN);
        var blocked = CdcStartReplay.assess(log, RING, 9, Requirement.NONE, PathEvidence.AVAILABLE,
                true, Emission.UNSUPPORTED, Op.UPDATE, () -> {});
        assertThat(blocked.decision()).isEqualTo(Decision.BLOCK);
    }

    @Test
    void ordinaryReplayRefusalsEscapeTheOptionalEvidencePath() {
        var log = new Log();
        var refused = new TapstateException(IoError.SRS_EVENT_MODEL_UNAVAILABLE,
                Map.of("ring", RING, "epoch", "7", "version", "0"), null);
        log.boundsFailure = refused;
        assertThatThrownBy(() -> assess(log, 9)).isSameAs(refused);
        assertThat(log.metadataReads).isZero();
        log.boundsFailure = null;
        log.metadataFailure = refused;
        assertThatThrownBy(() -> assess(log, 9)).isSameAs(refused);
        assertThatThrownBy(() -> CdcStartReplay.assess(log, RING, 9, Requirement.OLD_COLUMNS,
                PathEvidence.AVAILABLE, false, Emission.UNKNOWN, Op.UPDATE, () -> { throw refused; }))
                .isSameAs(refused);
    }

    @Test
    void aMetadataFailureCannotMaskReplayLossDiscoveredDuringRecheck() {
        var log = new Log();
        var refused = new TapstateException(IoError.SRS_EVENT_MODEL_UNAVAILABLE,
                Map.of("ring", RING, "epoch", "7", "version", "0"), null);
        log.metadataFailure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "optional metadata unavailable"), null);
        var validations = new java.util.concurrent.atomic.AtomicInteger();
        assertThatThrownBy(() -> CdcStartReplay.assess(log, RING, 9, Requirement.OLD_COLUMNS,
                PathEvidence.AVAILABLE, false, Emission.UNKNOWN, Op.UPDATE, () -> {
                    if (validations.incrementAndGet() == 2) throw refused;
                })).isSameAs(refused);
    }

    @Test
    void anUnprovenPhysicalFloorDoesNotBorrowTheInMemoryReadCursor() {
        var log = new Log();
        var key = new SrsModelKey("physical", "orders", "cache", 7, 0);
        var model = new SrsModel(key, RING,
                new SourceTable("orders", List.of(new SourceField("id", "integer")), List.of("id"), List.of()), 0);
        var context = new SrsConsumerContext(new SrsConsumerKey("physical", "pipeline", "source"), 1);
        var cursor = new ConsumerOffset(context.key().consumerId(), Map.of("orders", 99L), null, List.of(),
                null, 0, Map.of(), ConsumerProgressKind.SRS);
        var progress = new SrsConsumerProgress(context, 1, 1, cursor, null, null, Map.of());
        var unknown = CdcStartReplay.assess(log, model, progress, Requirement.OLD_COLUMNS,
                PathEvidence.AVAILABLE, false, Emission.UNKNOWN, Op.UPDATE, () -> {});
        assertThat(unknown.decision()).isEqualTo(Decision.WARN);
        assertThat(unknown.first()).isEqualTo(-1);
        assertThat(log.metadataReads).isZero();
        var confirmed = new SrsConsumerProgress(context, 1, 1, cursor, null, null, Map.of("orders", 10L));
        assertThat(CdcStartReplay.assess(log, model, confirmed, Requirement.OLD_COLUMNS,
                PathEvidence.AVAILABLE, false, Emission.UNKNOWN, Op.UPDATE, () -> {}).decision()).isEqualTo(Decision.SKIP);
    }

    private static io.tapstate.control.core.CdcStartEvidence.Replay assess(Log log, long doneThrough) {
        return CdcStartReplay.assess(log, RING, doneThrough, Requirement.OLD_COLUMNS,
                PathEvidence.AVAILABLE, false, Emission.UNKNOWN, Op.UPDATE, () -> {});
    }

    private static final class Log implements SrsLogStore {
        private List<SrsCdcCapabilityRange> coverage = List.of();
        private TapstateException metadataFailure;
        private TapstateException boundsFailure;
        private int metadataReads;
        private long queriedFirst;
        private long queriedLast;

        @Override public SrsLogBounds bounds(String ring) {
            assertThat(ring).isEqualTo(RING);
            if (boundsFailure != null) throw boundsFailure;
            return new SrsLogBounds(10, -1);
        }

        @Override public List<SrsCdcCapabilityRange> cdcCapabilityRanges(String ring, long first, long last) {
            assertThat(ring).isEqualTo(RING);
            metadataReads++;
            queriedFirst = first;
            queriedLast = last;
            if (metadataFailure != null) throw metadataFailure;
            return coverage;
        }

        @Override public Optional<SrsLogRecord> load(String ring, long sequence) { throw new AssertionError("no event body reads"); }
        @Override public long largestSequence(String ring) { throw new AssertionError("use the existing coherent bounds"); }
        @Override public void store(String ring, long sequence, SrsLogRecord event) { throw new AssertionError("read-only check"); }
        @Override public void storeAll(String ring, long first, List<SrsLogRecord> events) { throw new AssertionError("read-only check"); }
        @Override public void trim(String ring, long through) { throw new AssertionError("read-only check"); }
    }
}
