package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.LifecycleService;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlertInput;
import io.tapstate.core.alerting.AlertSignal;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.AlertNodeLifecycleStore;
import io.tapstate.spi.store.AlertStore;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Node evidence decisions run locally with mocked lease, registry and publication ports. */
class NodeEngineAlertSourceTest {
    private static final Instant AT = Instant.parse("2026-12-05T00:00:00Z");
    private static final AlarmKey.Scope SCOPE = new AlarmKey.Scope("installation", "cluster");
    private static final StorageSetupScope SETUP = new StorageSetupScope("cluster", "installation", "setup", 1);
    private static final CacheAuthScope CACHE = new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1);
    private static final String MEMBER = "00000000-0000-0000-0000-000000000001";

    @Test void anUnreadyOrUnadmittedNodeCannotCreateExpectedEvidence() {
        try (var f = new Fixture()) {
            when(f.membership.businessEligible()).thenReturn(false);
            f.source.tick();
            assertThat(f.source.stop()).isEmpty();
            verifyNoInteractions(f.store);
            when(f.membership.businessEligible()).thenReturn(true);
            when(f.session.currentFence()).thenReturn(Optional.empty());
            f.source.tick();
            verifyNoInteractions(f.store);
            when(f.lifecycle.isRunning()).thenReturn(false);
            f.source.tick();
            verifyNoInteractions(f.store);
        }
    }

    @Test void aReadyOriginalRegistersOnceAndPublishesTheConfirmedStop() {
        try (var f = new Fixture()) {
            f.source.tick();
            f.source.tick();
            verify(f.store).register(eq(f.registration), eq(AT), any());
            verify(f.store, times(2)).list();
            when(f.lifecycle.isRunning()).thenReturn(false);
            f.source.tick();
            var input = ArgumentCaptor.forClass(AlertInput.Conditions.class);
            var guard = ArgumentCaptor.forClass(Runnable.class);
            verify(f.runtime).sharedResourceInput(eq(f.registration.key().resource()), eq(BuiltinAlarmTypes.ENGINE_UNAVAILABLE),
                    eq(0L), eq(f.registration.producerIncarnation()), guard.capture(), input.capture());
            assertThat(input.getValue().values()).containsExactly(AlertSignal.Condition.BAD);
            assertThat(input.getValue().trace().text()).isEqualTo("unexpected-stop");
            var proof = f.proofs.get().apply(f.registration.key().resource()).orElseThrow();
            assertThat(proof.expected()).isTrue();
            assertThat(proof.lifecycleRevision()).isEqualTo(2);
            assertThat(proof.nodeId()).isEqualTo("node");
            assertThatCode(guard.getValue()::run).doesNotThrowAnyException();
            assertThat(f.source.stop()).hasValueSatisfying(stop -> assertThat(stop.original()).isEqualTo(f.fence));
            f.source.close();
            assertThat(f.proofs.get().apply(f.registration.key().resource())).isEmpty();
            assertThatThrownBy(guard.getValue()::run).isInstanceOf(TapstateException.class);
        }
    }

    @Test void stoppingUnderTheLostSessionKeepsItsConfirmedReason() {
        try (var f = new Fixture()) {
            f.source.tick();
            when(f.session.stoppingAfterLoss()).thenReturn(true);
            when(f.lifecycle.isRunning()).thenReturn(false);
            f.source.tick();
            var input = ArgumentCaptor.forClass(AlertInput.Conditions.class);
            verify(f.runtime).sharedResourceInput(any(), eq(BuiltinAlarmTypes.ENGINE_UNAVAILABLE), eq(0L), any(), any(), input.capture());
            assertThat(input.getValue().trace().text()).isEqualTo("node-session-lost");
        }
    }

    @Test void theSameNodeRecoversOnlyAnOlderExpectedBootUnderTheSameInstallation() {
        try (var f = new Fixture()) {
            var prior = f.registration("node", "old-boot", 1, SETUP, CACHE);
            var retired = new AlertNodeLifecycleStore.Row(prior, 3, AT.minusSeconds(1), AlertNodeLifecycleStore.Phase.RETIRING,
                    UUID.randomUUID().toString(), AT);
            var otherNode = f.registration("other", "other-boot", 1, SETUP, CACHE);
            var future = f.registration("node", "future-boot", 4, SETUP, CACHE);
            var otherSetup = f.registration("node", "other-setup", 1,
                    new StorageSetupScope("cluster", "installation", "other", 1), CACHE);
            var otherCache = f.registration("node", "other-cache", 1, SETUP,
                    new CacheAuthScope("cluster", 2, StorageBinding.Mode.OP, "different-cache", 1));
            when(f.store.list()).thenReturn(List.of(retired, row(otherNode), row(f.registration), row(future),
                    row(otherSetup), row(otherCache), row(prior)));
            f.source.tick();
            var input = ArgumentCaptor.forClass(AlertInput.Conditions.class);
            var guard = ArgumentCaptor.forClass(Runnable.class);
            verify(f.runtime).sharedResourceInput(eq(prior.key().resource()), eq(BuiltinAlarmTypes.ENGINE_UNAVAILABLE),
                    eq(0L), eq(prior.producerIncarnation()), guard.capture(), input.capture());
            assertThat(input.getValue().values()).containsExactly(AlertSignal.Condition.GOOD);
            var proof = f.proofs.get().apply(prior.key().resource()).orElseThrow();
            assertThat(proof.expected()).isFalse();
            assertThat(proof.supersedingBootId()).isEqualTo("boot");
            assertThat(f.proofs.get().apply(otherNode.key().resource())).isEmpty();
            assertThatCode(guard.getValue()::run).doesNotThrowAnyException();
            when(f.membership.businessEligible()).thenReturn(false);
            assertThatThrownBy(guard.getValue()::run).isInstanceOf(TapstateException.class);
        }
    }

    @Test void theOriginalGuardRejectsAReplacedSessionAndStoppedEngine() {
        try (var f = new Fixture()) {
            var prior = f.registration("node", "old", 1, SETUP, CACHE);
            when(f.store.list()).thenReturn(List.of(row(prior)));
            f.source.tick();
            var guard = f.proofs.get().apply(prior.key().resource()).orElseThrow().requireCurrent();
            when(f.session.currentFence()).thenReturn(Optional.of(f.fence("node", "replacement", 4)));
            assertThatThrownBy(guard::run).isInstanceOf(TapstateException.class);
            when(f.session.currentFence()).thenReturn(Optional.of(f.fence));
            when(f.lifecycle.isRunning()).thenReturn(false);
            assertThatThrownBy(guard::run).isInstanceOf(TapstateException.class);
        }
    }

    @Test void registrationCannotAdoptAnotherOriginalNodeSession() {
        try (var f = new Fixture()) {
            var foreign = f.registration("node", "foreign-boot", 2, SETUP, CACHE);
            doReturn(row(foreign)).when(f.store).register(any(), any(), any());
            assertThatThrownBy(f.source::tick).isInstanceOf(TapstateException.class);
            when(f.lifecycle.isRunning()).thenReturn(false);
            assertThatThrownBy(f.source::tick).isInstanceOf(TapstateException.class);
            verifyNoInteractions(f.runtime);
        }
    }

    @Test void aPublicationGuardCannotOutliveOrderlyShutdown() {
        try (var f = new Fixture()) {
            f.source.tick();
            f.source.orderlyShutdown();
            when(f.lifecycle.isRunning()).thenReturn(false);
            f.source.tick();
            assertThat(f.source.stop()).isEmpty();
            verifyNoInteractions(f.runtime);
            f.source.awaitStopped(System.nanoTime() + 1_000_000_000L);
        }
    }

    @Test void oneUnavailableSampleReportsCollectionHealthWithoutInventingAFault() {
        try (var f = new Fixture()) {
            doThrow(ThreeLayerStorePort.refused()).when(f.store).register(any(), any(), any());
            ReflectionTestUtils.invokeMethod(f.source, "sample");
            verify(f.runtime).collectionUnavailable("node-engine-evidence-unavailable");
            verify(f.runtime, never()).sharedResourceInput(any(), any(), anyLong(), any(), any(), any());
            assertThat(f.source.stop()).isEmpty();
        }
    }

    @Test void registrationRechecksTheSameLiveFenceBeforeCreatingTheRow() {
        try (var f = new Fixture()) {
            doAnswer(call -> {
                when(f.session.currentFence()).thenReturn(Optional.empty());
                ((Runnable) call.getArgument(2)).run();
                throw new AssertionError("A stale registration must be refused");
            }).when(f.store).register(any(), any(), any());
            assertThatThrownBy(f.source::tick).isInstanceOf(TapstateException.class);
            verify(f.store, never()).list();
        }
    }

    private static AlertNodeLifecycleStore.Row row(AlertNodeLifecycleStore.Registration registration) {
        return new AlertNodeLifecycleStore.Row(registration, 2, AT, AlertNodeLifecycleStore.Phase.EXPECTED, null, null);
    }

    private static final class Fixture implements AutoCloseable {
        final HazelcastInstance member = mock(HazelcastInstance.class);
        final LifecycleService lifecycle = mock(LifecycleService.class);
        final NodeSessionLease session = mock(NodeSessionLease.class);
        final ClusterMembershipGate membership = mock(ClusterMembershipGate.class);
        final PipelineAlertRuntime runtime = mock(PipelineAlertRuntime.class);
        final AlertNodeLifecycleStore store = mock(AlertNodeLifecycleStore.class);
        final BuiltinResourceSignals signals = mock(BuiltinResourceSignals.class);
        final AtomicReference<Function<AlarmKey.Resource, Optional<AlertStore.NodeEvidence>>> proofs = new AtomicReference<>();
        final WorkloadClaimFence fence = fence("node", "boot", 3);
        final AlertNodeLifecycleStore.Registration registration = registration("node", "boot", 3, SETUP, CACHE);
        final NodeEngineAlertSource source;

        Fixture() {
            when(member.getLifecycleService()).thenReturn(lifecycle);
            when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
            when(lifecycle.isRunning()).thenReturn(true);
            when(session.currentFence()).thenReturn(Optional.of(fence));
            when(membership.businessEligible()).thenReturn(true);
            when(store.list()).thenReturn(List.of());
            doAnswer(call -> { proofs.set(call.getArgument(0)); return null; }).when(signals).nodeProofs(any());
            when(store.register(any(), any(), any())).thenAnswer(call -> {
                ((Runnable) call.getArgument(2)).run();
                return row(call.getArgument(0));
            });
            source = new NodeEngineAlertSource(member, session, membership, runtime, signals, () -> {},
                    Clock.fixed(AT, ZoneOffset.UTC), () -> store, ignored -> registration);
        }

        WorkloadClaimFence fence(String node, String boot, long generation) {
            return new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, node),
                    new WorkloadOwner(node, boot), generation, 0, 1);
        }

        AlertNodeLifecycleStore.Registration registration(String node, String boot, long generation,
                StorageSetupScope setup, CacheAuthScope cache) {
            return new AlertNodeLifecycleStore.Registration(new AlertNodeLifecycleStore.Key(SCOPE, node, boot),
                    setup, cache, fence(node, boot, generation), MEMBER, 1);
        }

        @Override public void close() { source.close(); }
    }
}
