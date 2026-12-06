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
import java.util.function.Supplier;

/** Candidate queries, saved refreshes and previews compete for the same immutable output only on a cache miss. */
final class DraftModelComputation {
    private static final Duration LEASE = Duration.ofMinutes(2);
    record Result(Phase phase, Snapshot snapshot, String diagnostic) {}

    static Result run(DraftModelStore store, String pipeline, long revision, PlannedOutput plan, Supplier<Map<String, Snapshot>> inputs) {
        var id = plan.modelId();
        var attempt = UUID.randomUUID();
        var claim = store.claim(pipeline, revision, id, attempt, LEASE);
        if (claim == DraftModelStore.Claim.SUPERSEDED) return new Result(Phase.BLOCKED, null, "draft-revision-superseded");
        if (claim == DraftModelStore.Claim.READY) {
            var model = store.get(pipeline, Set.of(id)).get(id);
            if (model != null) return new Result(Phase.READY, model, null);
        }
        if (claim != DraftModelStore.Claim.ACQUIRED) return new Result(Phase.DERIVING, null, null);

        // A store failure propagates so a recovered worker can retry after expiry.
        var members = plan.members().isEmpty() ? Map.<String, Snapshot>of() : inputs.get();
        Snapshot model;
        String state;
        try {
            String json = plan.members().isEmpty() ? plan.deriveJson().get() : DraftTableModels.render(plan, members);
            model = plan.snapshot(id, json);
            state = plan.checkpoint() == null ? null : plan.checkpoint().encode();
        } catch (RuntimeException failure) {
            return failed(store, pipeline, id, attempt, failure);
        }
        try {
            boolean completed = state == null ? store.complete(pipeline, model, attempt) : store.complete(pipeline, model, attempt, state);
            return completed ? new Result(Phase.READY, model, null) : new Result(Phase.DERIVING, null, null);
        } catch (TapstateException refusal) {
            if (refusal.code() != IoError.DOCUMENT_TOO_LARGE) throw refusal;
            return failed(store, pipeline, id, attempt, refusal);
        }
    }

    private static Result failed(DraftModelStore store, String pipeline, String id, UUID attempt, RuntimeException failure) {
        return store.release(pipeline, id, attempt)
                ? new Result(Phase.FAILED, null, DraftModelRefresh.failureCode(failure))
                : new Result(Phase.DERIVING, null, null);
    }
}
