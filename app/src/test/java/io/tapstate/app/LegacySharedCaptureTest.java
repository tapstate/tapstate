package io.tapstate.app;

import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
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
    void unboundReassemblyFindsTheAuthoredChainOnlyForTheSameAttachedGeneration() {
        var options = Map.<String, Object>of("preImage", true);
        var source = new SourceResource("input", null, "mongodb", options, SourceMode.CDC,
                List.of(TableRef.literal("orders")), null, null);
        var ref = new SourceRef.Spec("input", true, options);
        var pipeline = new PipelineResource("flow", null, List.of(ref), null, null, null, null, null);
        var current = SourceCaptureResolution.forSelectedTables(pipeline, ref, source, List.of("orders"))
                .orElseThrow().forNativeScope(pipeline, source);
        String former = SourceCaptureIdentity.pipelineShared("mongodb", options, null, options);
        assertThat(current.chainId().value()).isNotEqualTo(former);
        var previous = new CapturePreparation(RETAINED.scope(), RETAINED.mode(), former,
                SourceCaptureIdentity.sharedCapture(former), SourceCaptureIdentity.physical("mongodb", options),
                UUID.randomUUID().toString());
        var consumers = mock(SrsConsumerStore.class);
        var key = new SrsConsumerKey(former, "flow", "input");
        var member = new SrsConsumerMembership(new SrsConsumerContext(key, ORIGINAL.stateGeneration()),
                3, false, Set.of("orders"), membership(7, false).commandFence());
        when(consumers.findMembership(key)).thenReturn(Optional.of(member));
        java.util.function.Function<String, Optional<CapturePreparation>> read =
                id -> previous.captureId().equals(id) ? Optional.of(previous) : Optional.empty();
        assertThat(LegacySharedCapture.find(ORIGINAL, current, read, () -> consumers))
                .contains(new LegacySharedCapture.Retained(previous, member));
        var normalized = new SrsConsumerKey(current.chainId().value(), "flow", "input");
        var other = new SrsConsumerMembership(new SrsConsumerContext(normalized, ORIGINAL.stateGeneration()),
                1, false, Set.of("orders"), member.commandFence());
        when(consumers.forPipeline(ORIGINAL)).thenReturn(List.of(member, other));
        assertThatThrownBy(() -> LegacySharedCapture.retained(ORIGINAL, current, read, () -> consumers,
                () -> null, () -> false, Optional::empty)).isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.PIPELINE_STATE_REBUILD_REQUIRED));
        var next = new PipelineIntentScope("cluster", 1, "cache", "flow", ORIGINAL.stateGeneration() + 1);
        assertThat(LegacySharedCapture.find(next, current, read, () -> consumers)).isEmpty();
        when(consumers.findMembership(key)).thenReturn(Optional.of(
                new SrsConsumerMembership(member.context(), 4, true, Set.of(), member.commandFence())));
        assertThat(LegacySharedCapture.find(ORIGINAL, current, read, () -> consumers)).isEmpty();
    }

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
    void coldReassemblyCannotTreatAnExistingReplacementAsANewReaderAfterAKeyEdit() {
        var current = resolution(Map.of());
        var member = membership(ORIGINAL.stateGeneration(), false);
        var consumers = mock(SrsConsumerStore.class);
        when(consumers.forPipeline(ORIGINAL)).thenReturn(List.of(member));
        when(consumers.findMembership(KEY)).thenReturn(Optional.of(member));
        String owner = current.chainId().value();
        String capture = SourceCaptureIdentity.sharedCapture(owner);
        var replacement = new CapturePreparation(RETAINED.scope(), RETAINED.mode(), RETAINED.chainId(), capture,
                RETAINED.sourceIdentityHash(), RETAINED.preparationId(), owner, RETAINED.birthPreparationId());
        var changed = new SourceCaptureResolution("input", current.config(), current.tables(), "other",
                new MiningChainId(SourceCaptureIdentity.pipelineShared(CONNECTOR, SETTINGS, "other", Map.of())));
        java.util.function.Function<String, Optional<CapturePreparation>> read =
                id -> capture.equals(id) ? Optional.of(replacement) : Optional.empty();

        assertThat(LegacySharedCapture.retained(ORIGINAL, current, read, () -> consumers,
                () -> null, () -> false, Optional::empty)).contains(new LegacySharedCapture.Retained(replacement, member));
        assertThatThrownBy(() -> LegacySharedCapture.retained(ORIGINAL, changed, read, () -> consumers,
                () -> null, () -> false, Optional::empty)).isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.PIPELINE_STATE_REBUILD_REQUIRED));
    }

    @Test
    void aCompletedRecoveryCannotLeaveItsMemberBehindAfterAKeyChange() {
        var current = resolution(Map.of());
        var chain = current.chainId().value();
        var key = new SrsConsumerKey(chain, "flow", "input");
        var member = new SrsConsumerMembership(new SrsConsumerContext(key, ORIGINAL.stateGeneration()),
                3, false, Set.of("orders"), membership(7, false).commandFence());
        var preparation = new CapturePreparation(RETAINED.scope(), RETAINED.mode(), chain,
                SourceCaptureIdentity.sharedCapture(chain), SourceCaptureIdentity.physical(CONNECTOR, SETTINGS),
                UUID.randomUUID().toString());
        var consumers = mock(SrsConsumerStore.class);
        when(consumers.forPipeline(ORIGINAL)).thenReturn(List.of(member));
        when(consumers.findMembership(key)).thenReturn(Optional.of(member));
        var notes = mock(io.tapstate.spi.store.RequiredNoteStore.class);
        var origin = io.tapstate.adapters.pdk.ConnectorNoteOrigin.capture(CONNECTOR, "a".repeat(64), SETTINGS);
        var token = new io.tapstate.spi.store.RequiredNoteScope(io.tapstate.spi.store.RequiredNoteOwner.forNode(
                1, new io.tapstate.core.model.PipelineNode("flow", "input"),
                io.tapstate.core.model.PipelineNode.Purpose.CAPTURE, ORIGINAL.stateGeneration()), 1);
        when(notes.open(token.owner())).thenReturn(token);
        when(notes.originIfPresent(token)).thenReturn(Optional.of(origin));
        java.util.function.Function<String, Optional<CapturePreparation>> read =
                id -> Optional.of(preparation).filter(value -> id.equals(value.captureId()));
        var other = new SourceCaptureResolution("input", current.config(), current.tables(), "other",
                new MiningChainId(SourceCaptureIdentity.pipelineShared(CONNECTOR, SETTINGS, "other", Map.of())));
        assertThatThrownBy(() -> LegacySharedCapture.retained(ORIGINAL, other, read,
                () -> consumers, () -> notes, () -> true, Optional::empty))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.PIPELINE_STATE_REBUILD_REQUIRED));
        assertThat(LegacySharedCapture.retained(ORIGINAL, current, read,
                () -> consumers, () -> notes, () -> true, Optional::empty))
                .contains(new LegacySharedCapture.Retained(preparation, member));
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
