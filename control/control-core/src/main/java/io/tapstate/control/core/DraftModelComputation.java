package io.tapstate.control.core;

import io.tapstate.control.core.DraftModelRefresh.PlannedOutput;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.DraftModelStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.DraftModelStore.Phase;
import io.tapstate.spi.store.DraftModelStore.Snapshot;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** Candidate queries, saved refreshes and previews compete for the same immutable output only on a cache miss. */
final class DraftModelComputation {
    static final Duration LEASE = Duration.ofMinutes(2);
    record Result(Phase phase, Snapshot snapshot, String diagnostic) {}

    static Result run(DraftModelStore store, String pipeline, long revision, PlannedOutput plan, Supplier<Map<String, Snapshot>> inputs) {
        return run(store, pipeline, revision, plan, inputs, LEASE, () -> true);
    }

    static Result run(DraftModelStore store, String pipeline, long revision, PlannedOutput plan,
            Supplier<Map<String, Snapshot>> inputs, Duration lease, BooleanSupplier renewSlot) {
        var id = plan.modelId();
        var attempt = UUID.randomUUID();
        var claim = store.claim(pipeline, revision, id, attempt, lease);
        if (claim == DraftModelStore.Claim.SUPERSEDED) return new Result(Phase.BLOCKED, null, "draft-revision-superseded");
        if (claim == DraftModelStore.Claim.READY) {
            var model = store.get(pipeline, Set.of(id)).get(id);
            if (model != null) return new Result(Phase.READY, model, null);
        }
        if (claim != DraftModelStore.Claim.ACQUIRED) return new Result(Phase.DERIVING, null, null);

        try (var renewal = new Renewal(lease, () -> store.renew(pipeline, id, attempt, lease) && renewSlot.getAsBoolean())) {
            return derive(store, pipeline, plan, inputs, attempt);
        }
    }

    // No store traffic for short derivations. Closing waits for an in-flight progress CAS so the
    // caller publishes against its final version. A lost claim cannot be recreated by renewal.
    private static final class Renewal implements AutoCloseable {
        private final CountDownLatch stopped = new CountDownLatch(1);

        Renewal(Duration lease, BooleanSupplier renew) {
            Thread.ofVirtual().name("draft-model-renewal").start(() -> {
                try {
                    while (!stopped.await(lease.toMillis() / 3, TimeUnit.MILLISECONDS)) {
                        try {
                            synchronized (this) {
                                if (stopped.getCount() == 0 || !renew.getAsBoolean()) return;
                            }
                        } catch (RuntimeException unavailable) {
                            // Retry on the next heartbeat with the same attempt. A lost claim returns false.
                            System.getLogger(DraftModelComputation.class.getName()).log(System.Logger.Level.WARNING,
                                    "Draft model renewal failed: " + DraftModelRefresh.failureCode(unavailable));
                        }
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        @Override public synchronized void close() { stopped.countDown(); }
    }

    private static Result derive(DraftModelStore store, String pipeline, PlannedOutput plan,
            Supplier<Map<String, Snapshot>> inputs, UUID attempt) {
        var id = plan.modelId();
        // A store failure propagates so a recovered worker can retry after expiry.
        var members = plan.members().isEmpty() ? Map.<String, Snapshot>of() : inputs.get();
        Snapshot model;
        try {
            String json = plan.members().isEmpty() ? plan.deriveJson().get() : DraftTableModels.render(plan, members);
            model = plan.snapshot(id, json);
        } catch (RuntimeException failure) {
            return failed(store, pipeline, id, attempt, failure);
        }
        String state = checkpoint(plan);
        try {
            boolean completed = state == null ? store.complete(pipeline, model, attempt) : store.complete(pipeline, model, attempt, state);
            return completed ? new Result(Phase.READY, model, null) : new Result(Phase.DERIVING, null, null);
        } catch (TapstateException refusal) {
            if (refusal.code() != IoError.DOCUMENT_TOO_LARGE) throw refusal;
            return failed(store, pipeline, id, attempt, refusal);
        }
    }

    private static String checkpoint(PlannedOutput plan) {
        if (plan.checkpoint() == null) return null;
        try {
            return plan.checkpoint().encode();
        } catch (RuntimeException unavailable) {
            // The public output is valid. A later downstream derivation can recompute this stage.
            System.getLogger(DraftModelComputation.class.getName()).log(System.Logger.Level.WARNING,
                    "Draft model checkpoint omitted: " + DraftModelRefresh.failureCode(unavailable));
            return null;
        }
    }

    private static Result failed(DraftModelStore store, String pipeline, String id, UUID attempt, RuntimeException failure) {
        return store.release(pipeline, id, attempt)
                ? new Result(Phase.FAILED, null, DraftModelRefresh.failureCode(failure))
                : new Result(Phase.DERIVING, null, null);
    }
}
