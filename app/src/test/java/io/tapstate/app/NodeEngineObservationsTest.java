package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.LifecycleService;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class NodeEngineObservationsTest {
    private final HazelcastInstance member = mock(HazelcastInstance.class);
    private final LifecycleService lifecycle = mock(LifecycleService.class);
    private final NodeSessionLease session = mock(NodeSessionLease.class);
    private final WorkloadClaimFence original = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
            new WorkloadOwner("node", "boot"), 1, 0, 1);
    private final Instant time = Instant.parse("2026-12-05T00:00:00Z");

    NodeEngineObservationsTest() {
        when(member.getLifecycleService()).thenReturn(lifecycle);
        when(member.getUserContext()).thenReturn(new java.util.concurrent.ConcurrentHashMap<>());
        when(lifecycle.isRunning()).thenReturn(true);
        when(session.currentFence()).thenReturn(Optional.of(original));
    }

    @Test void startupAndAdmissionLossCannotBecomeAnEngineStop() {
        var admitted = new java.util.concurrent.atomic.AtomicBoolean();
        var source = new NodeEngineObservations(member, session, admitted::get, Clock.fixed(time, ZoneOffset.UTC));
        assertThat(source.observe()).isEmpty();
        when(lifecycle.isRunning()).thenReturn(false);
        assertThat(source.observe()).isEmpty();
        when(lifecycle.isRunning()).thenReturn(true);
        admitted.set(true);
        assertThat(source.observe()).isEmpty();
        admitted.set(false);
        when(session.currentFence()).thenReturn(Optional.empty());
        assertThat(source.observe()).isEmpty();
        assertThat(source.stop()).isEmpty();
    }

    @Test void onlyAConfirmedStoppedReadyEngineCarriesTheOriginalIdentity() {
        var source = new NodeEngineObservations(member, session, () -> true, Clock.fixed(time, ZoneOffset.UTC));
        assertThat(source.observe()).isEmpty();
        when(lifecycle.isRunning()).thenReturn(false);
        var stopped = source.observe().orElseThrow();
        assertThat(stopped.original()).isEqualTo(original);
        assertThat(stopped.reason()).isEqualTo(NodeEngineObservations.Reason.UNEXPECTED_STOP);
        assertThat(source.observe()).contains(stopped);
    }

    @Test void aConfirmedSessionLossCanEnrichTheOriginalStopWithoutChangingItsTime() {
        var source = new NodeEngineObservations(member, session, () -> true, Clock.fixed(time, ZoneOffset.UTC));
        source.observe();
        when(lifecycle.isRunning()).thenReturn(false);
        var first = source.observe().orElseThrow();
        when(session.stoppingAfterLoss()).thenReturn(true);
        var enriched = source.observe().orElseThrow();
        assertThat(enriched.reason()).isEqualTo(NodeEngineObservations.Reason.NODE_SESSION_LOST);
        assertThat(enriched.original()).isEqualTo(first.original());
        assertThat(enriched.observedAt()).isEqualTo(first.observedAt());
    }

    @Test void orderlyStopClearsThePublicationBoundaryBeforeTheEngineStops() {
        var source = new NodeEngineObservations(member, session, () -> true, Clock.fixed(time, ZoneOffset.UTC));
        source.observe();
        source.orderlyShutdown();
        when(lifecycle.isRunning()).thenReturn(false);
        assertThat(source.observe()).isEmpty();
    }
}
