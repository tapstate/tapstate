package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.runtime.engine.MemberOutOfMemory;
import io.tapstate.spi.store.WorkloadClaimFence;

import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.function.BooleanSupplier;

/** Captures the original ready node and a confirmed stop without relying on the execution engine's threads. */
final class NodeEngineObservations {
    enum Reason {
        OUT_OF_MEMORY("out-of-memory"),
        NODE_SESSION_LOST("node-session-lost"),
        UNEXPECTED_STOP("unexpected-stop");

        private final String id;

        Reason(String id) { this.id = id; }
        String id() { return id; }
    }

    record Stop(WorkloadClaimFence original, Instant observedAt, Reason reason) { }

    private final HazelcastInstance member;
    private final NodeSessionLease session;
    private final BooleanSupplier canExecute;
    private final Clock clock;
    private WorkloadClaimFence ready;
    private Stop stopped;
    private boolean closing;

    NodeEngineObservations(HazelcastInstance member, NodeSessionLease session, BooleanSupplier canExecute, Clock clock) {
        this.member = member;
        this.session = session;
        this.canExecute = canExecute;
        this.clock = clock;
    }

    synchronized Optional<Stop> observe() {
        if (closing) return Optional.empty();
        if (member.getLifecycleService().isRunning()) {
            if (ready == null && canExecute.getAsBoolean()) session.currentFence().ifPresent(value -> ready = value);
            return Optional.empty();
        }
        if (ready == null) return Optional.empty();
        var reason = MemberOutOfMemory.of(member).isPresent() ? Reason.OUT_OF_MEMORY
                : session.stoppingAfterLoss() ? Reason.NODE_SESSION_LOST : Reason.UNEXPECTED_STOP;
        if (stopped == null) stopped = new Stop(ready, clock.instant(), reason);
        else if (stopped.reason() == Reason.UNEXPECTED_STOP && reason != stopped.reason())
            stopped = new Stop(ready, stopped.observedAt(), reason);
        return Optional.of(stopped);
    }

    synchronized Optional<WorkloadClaimFence> ready() { return Optional.ofNullable(ready); }

    synchronized Optional<Stop> stop() { return Optional.ofNullable(stopped); }

    synchronized void orderlyShutdown() { closing = true; }
}
