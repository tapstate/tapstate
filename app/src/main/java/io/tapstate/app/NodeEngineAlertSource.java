package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.alerting.AlarmDiagnostics;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlertInput;
import io.tapstate.core.alerting.AlertSignal;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.AlertNodeLifecycleStore;
import io.tapstate.spi.store.AlertStore;
import io.tapstate.spi.store.WorkloadClaimFence;

import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

/** CONFIG-backed original node evidence, sampled independently of execution and membership callbacks. */
final class NodeEngineAlertSource implements AutoCloseable {
    private final NodeEngineObservations observations;
    private final HazelcastInstance member;
    private final NodeSessionLease session;
    private final ClusterMembershipGate membership;
    private final PipelineAlertRuntime runtime;
    private final Supplier<AlertNodeLifecycleStore> stores;
    private final Function<WorkloadClaimFence, AlertNodeLifecycleStore.Registration> registration;
    private final Runnable active;
    private final Clock clock;
    private final ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1,
            task -> ShutdownAwait.daemon(task, "tapstate-node-engine-observer"));
    private final AtomicReference<Map<AlarmKey.Resource, AlertStore.NodeEvidence>> evidence =
            new AtomicReference<>(Map.of());
    private AlertNodeLifecycleStore store;
    private final AtomicReference<AlertNodeLifecycleStore.Row> own = new AtomicReference<>();
    private volatile boolean closing;

    NodeEngineAlertSource(HazelcastInstance member, NodeSessionLease session, ClusterMembershipGate membership,
            PipelineAlertRuntime runtime, BuiltinResourceSignals signals, Runnable active, Clock clock,
            Supplier<AlertNodeLifecycleStore> stores,
            Function<WorkloadClaimFence, AlertNodeLifecycleStore.Registration> registration) {
        this.member = member;
        this.session = session;
        this.membership = membership;
        this.runtime = runtime;
        this.stores = stores;
        this.registration = registration;
        this.active = active;
        this.clock = clock;
        observations = new NodeEngineObservations(member, session, membership::businessEligible, clock);
        signals.nodeProofs(this::evidence);
        timer.setRemoveOnCancelPolicy(true);
    }

    void start() { timer.scheduleWithFixedDelay(this::sample, 0, 1, TimeUnit.SECONDS); }

    private void sample() {
        try {
            tick();
        } catch (TapstateException unavailable) {
            runtime.collectionUnavailable("node-engine-evidence-unavailable");
        }
    }

    synchronized void tick() {
        if (closing) return;
        active.run();
        var stop = observations.observe();
        var retained = own.get();
        if (retained == null) {
            var ready = observations.ready();
            if (ready.isEmpty() || !member.getLifecycleService().isRunning() || !membership.businessEligible()) return;
            var original = ready.orElseThrow();
            var request = registration.apply(original);
            if (store == null) store = stores.get();
            retained = store.register(request, clock.instant(), () -> requireReady(original));
            own.set(retained);
        }
        var original = retained.registration();
        if (stop.isPresent()) {
            var observed = stop.orElseThrow();
            if (!original.session().equals(observed.original())) throw ThreeLayerStorePort.refused();
            var proof = new AlertStore.NodeEvidence(original.key().resource(), original.key().nodeId(),
                    original.key().bootId(), original.membershipRevision(), original.producerIncarnation(),
                    this::requireRetained, true, retained.revision(), null);
            evidence.set(Map.of(proof.resource(), proof));
            runtime.sharedResourceInput(proof.resource(), BuiltinAlarmTypes.ENGINE_UNAVAILABLE, 0,
                    original.producerIncarnation(), proof.requireCurrent(),
                    new AlertInput.Conditions(clock.instant(), AlertSignal.Condition.BAD,
                            new AlarmDiagnostics.SafeTrace(observed.reason().id(), 1, false, false)));
            return;
        }
        if (!member.getLifecycleService().isRunning() || !membership.businessEligible()) return;
        requireReady(original.session());
        var available = new HashMap<AlarmKey.Resource, AlertStore.NodeEvidence>();
        for (var prior : store.list()) {
            var registration = prior.registration();
            if (prior.phase() != AlertNodeLifecycleStore.Phase.EXPECTED
                    || !registration.key().nodeId().equals(original.key().nodeId())
                    || registration.key().bootId().equals(original.key().bootId())
                    || registration.session().claimGeneration() >= original.session().claimGeneration()
                    || !registration.setup().equals(original.setup()) || !registration.cache().equals(original.cache())) continue;
            var proof = new AlertStore.NodeEvidence(registration.key().resource(), registration.key().nodeId(),
                    registration.key().bootId(), original.membershipRevision(), registration.producerIncarnation(),
                    () -> requireReady(original.session()), false, prior.revision(), original.key().bootId());
            available.put(proof.resource(), proof);
        }
        evidence.set(Map.copyOf(available));
        for (var proof : available.values())
            runtime.sharedResourceInput(proof.resource(), BuiltinAlarmTypes.ENGINE_UNAVAILABLE, 0,
                    proof.producerIncarnation(), proof.requireCurrent(),
                    new AlertInput.Conditions(clock.instant(), AlertSignal.Condition.GOOD, null));
    }

    private Optional<AlertStore.NodeEvidence> evidence(AlarmKey.Resource resource) {
        return Optional.ofNullable(evidence.get().get(resource));
    }

    Optional<NodeEngineObservations.Stop> stop() { return observations.stop(); }

    private void requireRetained() {
        active.run();
        if (closing || own.get() == null || observations.stop().isEmpty()) throw ThreeLayerStorePort.refused();
    }

    private void requireReady(WorkloadClaimFence original) {
        active.run();
        if (closing || !member.getLifecycleService().isRunning() || !membership.businessEligible()
                || session.currentFence().filter(original::equals).isEmpty()) throw ThreeLayerStorePort.refused();
    }

    void orderlyShutdown() {
        closing = true;
        observations.orderlyShutdown();
        evidence.set(Map.of());
        timer.shutdownNow();
    }

    @Override public void close() { orderlyShutdown(); }

    void awaitStopped(long deadline) { ShutdownAwait.executor(timer, deadline); }
}
