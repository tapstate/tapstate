package io.tapstate.app;

import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.runtime.srs.MiningChainId;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.CapturePreparation;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SrsConsumerContext;
import io.tapstate.spi.store.SrsConsumerKey;
import io.tapstate.spi.store.SrsConsumerMembership;
import io.tapstate.spi.store.SrsConsumerStore;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class LegacySharedCaptureTest {
    private static final String CONNECTOR = "postgresql";
    private static final String LEGACY = "mck-orders";
    private static final String OLD_CAPTURE = SourceCaptureIdentity.sharedCapture(LEGACY);
    private static final Map<String, Object> SETTINGS = Map.of("database", "orders", "hashSplit", false);
    private static final PipelineIntentScope ORIGINAL = new PipelineIntentScope("cluster", 1, "cache", "flow", 7);
    private static final SrsConsumerKey KEY = new SrsConsumerKey("srs-recovery-original", "flow", "input");
    private static final CapturePreparation RETAINED = new CapturePreparation(
            new CacheBusinessScope("cluster", 1, "cache"), CapturePreparation.Mode.SHARED_SRS,
            KEY.miningChainId(), OLD_CAPTURE, SourceCaptureIdentity.physical(CONNECTOR, SETTINGS),
            UUID.randomUUID().toString(), LEGACY, UUID.randomUUID().toString());

    @Test
    void keepsTheOriginalMembershipWhenAnExplicitValueMatchesTheOldSourceSetting() {
        var consumers = mock(SrsConsumerStore.class);
        var member = membership(ORIGINAL.stateGeneration(), false);
        when(consumers.findMembership(KEY)).thenReturn(Optional.of(member));

        var missing = resolution(Map.of());
        var explicit = resolution(Map.of("hashSplit", false));
        assertThat(missing.chainId()).isNotEqualTo(explicit.chainId());

        for (var current : List.of(missing, explicit)) {
            assertThat(LegacySharedCapture.find(ORIGINAL, current,
                    id -> OLD_CAPTURE.equals(id) ? Optional.of(RETAINED) : Optional.empty(), () -> consumers))
                    .contains(new LegacySharedCapture.Retained(RETAINED, member));
        }
    }

    @Test
    void detachedMembersAndLaterGenerationsCannotJoinTheOldChain() {
        var consumers = mock(SrsConsumerStore.class);
        var current = resolution(Map.of());
        when(consumers.findMembership(KEY)).thenReturn(Optional.of(membership(ORIGINAL.stateGeneration(), true)));
        assertThat(LegacySharedCapture.find(ORIGINAL, current, RETAINED, () -> consumers)).isEmpty();

        when(consumers.findMembership(KEY)).thenReturn(Optional.of(membership(ORIGINAL.stateGeneration() - 1, false)));
        assertThat(LegacySharedCapture.find(ORIGINAL, current, RETAINED, () -> consumers)).isEmpty();

        var newcomer = new PipelineIntentScope("cluster", 1, "cache", "newcomer", 7);
        assertThat(LegacySharedCapture.find(newcomer, current, RETAINED, () -> consumers)).isEmpty();
    }

    @Test
    void aCurrentMemberCannotResumeLegacyHistoryForAnotherPhysicalSource() {
        var consumers = mock(SrsConsumerStore.class);
        when(consumers.findMembership(KEY)).thenReturn(Optional.of(membership(ORIGINAL.stateGeneration(), false)));
        var anotherSource = new CapturePreparation(RETAINED.scope(), RETAINED.mode(), RETAINED.chainId(),
                RETAINED.captureId(), SourceCaptureIdentity.physical(CONNECTOR, Map.of("database", "inventory")),
                RETAINED.preparationId(), RETAINED.canonicalChainId(), RETAINED.birthPreparationId());

        assertThatThrownBy(() -> LegacySharedCapture.find(ORIGINAL, resolution(Map.of()), anotherSource, () -> consumers))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.WORKLOAD_CLAIM_FENCED));
    }

    private static SourceCaptureResolution resolution(Map<String, Object> nodeConfig) {
        var config = new CaptureConfig(CONNECTOR, SETTINGS, List.of("orders"), null, null, nodeConfig, LEGACY);
        return new SourceCaptureResolution("input", config, config.streams(), "orders",
                new MiningChainId(SourceCaptureIdentity.pipelineShared(CONNECTOR, SETTINGS, "orders", nodeConfig)));
    }

    private static SrsConsumerMembership membership(long generation, boolean detached) {
        var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "flow"),
                new WorkloadOwner("node", "boot"), 2, 1, 1);
        return new SrsConsumerMembership(new SrsConsumerContext(KEY, generation), 3, detached,
                detached ? Set.of() : Set.of("orders"), fence);
    }
}
