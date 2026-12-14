package io.tapstate.control.core;

import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.CdcEventCapability.BeforeImage;
import io.tapstate.core.event.CdcEventCapability.Emission;
import io.tapstate.core.event.Op;
import io.tapstate.spi.store.SrsCdcCapabilityRange;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

class CdcStartEvidenceTest {
    @ParameterizedTest
    @CsvSource({
        "OLD_COLUMNS, AVAILABLE, false, UNKNOWN, SUPPORTED, FULL, PASS",
        "OLD_COLUMNS, SPARSE_UNPROVEN, false, UNKNOWN, SUPPORTED, FULL, WARN",
        "OLD_COLUMNS, AVAILABLE, false, UNKNOWN, SUPPORTED, PARTIAL, WARN",
        "FULL_OLD_ROW, AVAILABLE, false, UNKNOWN, SUPPORTED, PARTIAL, BLOCK",
        "OLD_COLUMNS, AVAILABLE, false, UNKNOWN, SUPPORTED, NONE, BLOCK",
        "FULL_OLD_ROW, SPARSE_UNPROVEN, false, UNKNOWN, SUPPORTED, NONE, BLOCK",
        "OLD_COLUMNS, AVAILABLE, false, UNKNOWN, UNKNOWN, NONE, WARN",
        "FULL_OLD_ROW, AVAILABLE, false, UNKNOWN, UNKNOWN, PARTIAL, WARN",
        "OLD_COLUMNS, AVAILABLE, false, UNKNOWN, UNKNOWN, FULL, PASS",
        "OLD_COLUMNS, AVAILABLE, true, UNKNOWN, UNKNOWN, FULL, WARN",
        "OLD_COLUMNS, AVAILABLE, false, SUPPORTED, UNKNOWN, NONE, BLOCK",
        "OLD_COLUMNS, AVAILABLE, false, SUPPORTED, UNSUPPORTED, UNKNOWN, WARN",
        "OLD_COLUMNS, MISSING, false, SUPPORTED, UNSUPPORTED, UNKNOWN, BLOCK",
        "OLD_COLUMNS, MISSING, false, UNKNOWN, SUPPORTED, FULL, BLOCK",
        "OLD_COLUMNS, MISSING, false, UNKNOWN, UNKNOWN, FULL, WARN",
        "OLD_COLUMNS, UNKNOWN, false, UNKNOWN, SUPPORTED, FULL, WARN",
        "OLD_COLUMNS, AVAILABLE, false, UNKNOWN, UNSUPPORTED, UNKNOWN, SKIP",
        "NONE, AVAILABLE, true, UNKNOWN, UNSUPPORTED, UNKNOWN, BLOCK",
        "NONE, AVAILABLE, true, UNKNOWN, UNKNOWN, UNKNOWN, WARN",
        "NONE, AVAILABLE, true, UNKNOWN, SUPPORTED, UNKNOWN, PASS",
        "NONE, AVAILABLE, false, UNKNOWN, SUPPORTED, NONE, SKIP"
    })
    void evaluatesOnlyEvidenceThatApplies(CdcStartEvidence.Requirement requirement,
            CdcStartEvidence.PathEvidence path, boolean deliveryRequired, Emission independentEmission,
            Emission declaration, BeforeImage before, CdcStartEvidence.Decision expected) {
        assertThat(CdcStartEvidence.evaluate(requirement, path, deliveryRequired, independentEmission,
                new CdcEventCapability(declaration, before))).isEqualTo(expected);
    }

    @Test
    void aPossibleKeyMoveWarnsWithoutOldColumnsAndPassesWithAProvenCompleteImage() {
        var requirement = CdcStartEvidence.Requirement.OLD_COLUMNS_IF_KEY_MOVES;
        var absent = new CdcEventCapability(Emission.SUPPORTED, BeforeImage.NONE);
        var complete = new CdcEventCapability(Emission.SUPPORTED, BeforeImage.FULL);
        assertThat(CdcStartEvidence.evaluate(requirement, CdcStartEvidence.PathEvidence.AVAILABLE,
                false, Emission.UNKNOWN, absent)).isEqualTo(CdcStartEvidence.Decision.WARN);
        assertThat(CdcStartEvidence.evaluate(requirement, CdcStartEvidence.PathEvidence.AVAILABLE,
                false, Emission.UNKNOWN, complete)).isEqualTo(CdcStartEvidence.Decision.PASS);
    }

    @Test
    void consumedConflictIsExcludedAndAnUnauditedRangeWarns() {
        var lacking = coverage(10, 10, 8, BeforeImage.NONE);
        var complete = coverage(11, 12, 9, BeforeImage.FULL);
        assertThat(replay(9, List.of(lacking, complete)))
                .isEqualTo(new CdcStartEvidence.Replay(CdcStartEvidence.Decision.BLOCK, 10, 10, 8));
        assertThat(replay(10, List.of(lacking, complete)).decision()).isEqualTo(CdcStartEvidence.Decision.PASS);
        assertThat(replay(9, List.of(complete)))
                .isEqualTo(new CdcStartEvidence.Replay(CdcStartEvidence.Decision.WARN, 10, 10, 0));
        assertThat(replay(12, List.of(lacking, complete)).decision()).isEqualTo(CdcStartEvidence.Decision.SKIP);
    }

    @Test
    void unknownPrefixDoesNotHideAnIndependentConflict() {
        assertThat(replay(7, List.of(coverage(10, 10, 8, BeforeImage.NONE))))
                .isEqualTo(new CdcStartEvidence.Replay(CdcStartEvidence.Decision.BLOCK, 10, 10, 8));
    }

    private static CdcStartEvidence.Replay replay(long doneThrough, List<SrsCdcCapabilityRange> coverage) {
        return CdcStartEvidence.evaluateReplay(CdcStartEvidence.Requirement.OLD_COLUMNS,
                CdcStartEvidence.PathEvidence.AVAILABLE, false, Emission.UNKNOWN, Op.UPDATE, doneThrough, 12, coverage);
    }

    private static SrsCdcCapabilityRange coverage(long first, long last, long epoch, BeforeImage before) {
        var claim = new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "source");
        var fence = new WorkloadClaimFence(claim, new WorkloadOwner("owner", "boot"), epoch, 0, 1);
        return new SrsCdcCapabilityRange(first, last, epoch, fence,
                Map.of(Op.UPDATE, new CdcEventCapability(Emission.SUPPORTED, before)));
    }

}
