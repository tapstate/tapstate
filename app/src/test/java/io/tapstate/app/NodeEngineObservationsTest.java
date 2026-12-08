package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.LifecycleService;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.runtime.engine.MemberOutOfMemory;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.test.util.ReflectionTestUtils;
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

    @Test void memoryExhaustionOutranksSessionLossAndRetainsTheOriginalStop() throws Exception {
        var source = new NodeEngineObservations(member, session, () -> true, Clock.fixed(time, ZoneOffset.UTC));
        source.observe();
        when(lifecycle.isRunning()).thenReturn(false);
        var first = source.observe().orElseThrow();
        var constructor = MemberOutOfMemory.class.getDeclaredConstructor();
        constructor.setAccessible(true);
        var record = constructor.newInstance();
        @SuppressWarnings("unchecked")
        var error = (AtomicReference<OutOfMemoryError>) ReflectionTestUtils.getField(record, "error");
        error.set(new OutOfMemoryError("controlled allocation failure"));
        member.getUserContext().put(MemberOutOfMemory.class.getName(), record);
        when(session.stoppingAfterLoss()).thenReturn(true);
        var enriched = source.observe().orElseThrow();
        assertThat(enriched.reason()).isEqualTo(NodeEngineObservations.Reason.OUT_OF_MEMORY);
        assertThat(enriched.reason().id()).isEqualTo("out-of-memory");
        assertThat(enriched.observedAt()).isEqualTo(first.observedAt());
        assertThat(enriched.original()).isEqualTo(original);
        assertThat(source.ready()).contains(original);
        assertThat(source.observe()).contains(enriched);
    }

    @Test void aReadyNodeKeepsItsOriginalFenceWhenALaterReadSeesAnotherSession() {
        var source = new NodeEngineObservations(member, session, () -> true, Clock.fixed(time, ZoneOffset.UTC));
        assertThat(source.ready()).isEmpty();
        source.observe();
        var replacement = new WorkloadClaimFence(original.key(), new WorkloadOwner("node", "later-boot"), 2, 0, 1);
        when(session.currentFence()).thenReturn(Optional.of(replacement));
        source.observe();
        when(lifecycle.isRunning()).thenReturn(false);
        assertThat(source.observe()).hasValueSatisfying(stop -> assertThat(stop.original()).isEqualTo(original));
    }

    @Test void orderlyStopClearsThePublicationBoundaryBeforeTheEngineStops() {
        var source = new NodeEngineObservations(member, session, () -> true, Clock.fixed(time, ZoneOffset.UTC));
        source.observe();
        source.orderlyShutdown();
        when(lifecycle.isRunning()).thenReturn(false);
        assertThat(source.observe()).isEmpty();
    }
}
