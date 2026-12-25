package io.tapstate.app;

import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineRunAttempt;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/** One business runtime's first activation and bounded recent occurrences per live pipeline. */
final class PipelineOutcomeReceipts {
    private static final String START_FAILED = "pipeline_start_failed";
    private static final Duration REPORTING_WINDOW = Duration.ofHours(72);
    private static final int RETAINED_OCCURRENCES = 8;
    private final CloudProductOutcomes sender;
    private final Clock clock;
    private final ConcurrentHashMap<String, History> histories = new ConcurrentHashMap<>();

    PipelineOutcomeReceipts(CloudProductOutcomes sender, Clock clock) {
        this.sender = sender;
        this.clock = clock;
    }

    void activate(PipelineIntentScope scope, Instant at) {
        var history = history(scope);
        if (history != null) history.activate(at);
    }

    void terminal(PipelineIntentScope scope, String event, long epoch, Instant at) {
        terminal(scope, event, epoch, at, Map::of);
    }

    void terminal(PipelineIntentScope scope, String event, long epoch, Instant at, Supplier<Map<String, Object>> parameters) {
        var history = history(scope);
        if (history != null) history.record(event, epoch, null, at, parameters);
    }

    void start(PipelineIntentScope scope, PipelineRunAttempt attempt, Map<String, Object> source) {
        var history = history(scope);
        if (history != null) history.record("pipeline_run_start", 0, attempt, attempt.startedAt(),
                () -> CloudProductOutcomes.startResult(attempt, source, null));
    }

    void startedRunning(PipelineIntentScope scope, PipelineRunAttempt attempt, Instant at) {
        startedRunning(scope, attempt, at, Map.of());
    }

    void startedRunning(PipelineIntentScope scope, PipelineRunAttempt attempt, Instant at, Map<String, Object> dimensions) {
        var history = history(scope);
        if (history != null) history.record("pipeline_start_success", 0, attempt, at,
                () -> CloudProductOutcomes.startResult(attempt, dimensions, at));
    }

    void rejectedStart(PipelineIntentScope scope, PipelineRunAttempt attempt, Instant at, Supplier<Map<String, Object>> parameters) {
        var history = history(scope);
        if (history != null) history.record(START_FAILED, 0, attempt, at, parameters);
    }

    void retain(Set<String> pipelineIds) {
        histories.keySet().retainAll(pipelineIds);
        Instant now = clock.instant();
        for (var history : histories.values()) history.retryRetained(now);
    }

    private History history(PipelineIntentScope scope) {
        var current = histories.compute(scope.pipelineId(), (id, previous) ->
                previous == null || previous.scope.stateGeneration() < scope.stateGeneration() ? new History(scope) : previous);
        // A late callback from a replaced generation cannot take over the new owner's receipt.
        return current.scope.equals(scope) ? current : null;
    }

    private static final class Occurrence implements Supplier<Map<String, Object>> {
        final String event;
        final long epoch;
        final Instant at;
        final PipelineRunAttempt attempt;
        private Supplier<Map<String, Object>> readParameters;
        private Map<String, Object> parameters;
        private RuntimeException captureFailure;
        Instant nextAttempt = Instant.MIN;

        Occurrence(String event, long epoch, Instant at, PipelineRunAttempt attempt, Supplier<Map<String, Object>> parameters) {
            this.event = event;
            this.epoch = epoch;
            this.at = at;
            this.attempt = attempt;
            this.readParameters = parameters;
        }

        // The checkpoint and its claim may have been replaced by the time the sender runs.
        void captureParameters() {
            try {
                get();
            } catch (RuntimeException unavailable) {
                // Report through the normal delivery retry path, never fail a committed transition.
                captureFailure = unavailable;
            }
        }

        @Override public Map<String, Object> get() {
            if (captureFailure != null) {
                var failure = captureFailure;
                captureFailure = null;
                throw failure;
            }
            if (parameters == null) {
                parameters = Map.copyOf(readParameters.get());
                // Keep the small immutable event only, never a completed pass or its original storage view.
                readParameters = null;
            }
            return parameters;
        }
    }

    private final class History {
        private record TaskOccurrence(String event, UUID attempt) {}
        final PipelineIntentScope scope;
        Occurrence activation;
        final LinkedHashMap<Object, Occurrence> terminals = new LinkedHashMap<>();
        final LinkedHashMap<Object, Occurrence> tasks = new LinkedHashMap<>();

        History(PipelineIntentScope scope) { this.scope = scope; }

        synchronized void activate(Instant at) {
            if (activation == null) activation = new Occurrence("pipeline_activated", 0, at, null, Map::of);
            offer(activation, clock.instant());
        }

        synchronized void retryRetained(Instant now) {
            if (activation != null) offer(activation, now);
            for (var occurrence : terminals.values()) offer(occurrence, now);
            for (var occurrence : tasks.values()) offer(occurrence, now);
        }

        void record(String event, long epoch, PipelineRunAttempt attempt, Instant at, Supplier<Map<String, Object>> parameters) {
            Occurrence captured;
            synchronized (this) {
                if (attempt == null && !terminals.isEmpty() && epoch < terminals.lastEntry().getValue().epoch) return;
                var recent = attempt == null ? terminals : tasks;
                Object key = attempt == null ? epoch : new TaskOccurrence(event, attempt.attemptId());
                var previous = recent.get(key);
                if (previous != null) {
                    offer(previous, clock.instant());
                    return;
                }
                if (at.isBefore(clock.instant().minus(REPORTING_WINDOW))) return;
                captured = new Occurrence(event, epoch, at, attempt, parameters);
                captured.nextAttempt = Instant.MAX;
                recent.put(key, captured);
                if (recent.size() > RETAINED_OCCURRENCES) recent.pollFirstEntry();
            }
            // Reserve first, then freeze once outside the lock while the original checkpoint is current.
            captured.captureParameters();
            synchronized (this) {
                captured.nextAttempt = Instant.MIN;
                offer(captured, clock.instant());
            }
        }

        private void offer(Occurrence occurrence, Instant now) {
            if (now.isBefore(occurrence.nextAttempt) || occurrence.at.isBefore(now.minus(REPORTING_WINDOW))) return;
            occurrence.nextAttempt = Instant.MAX;
            if (occurrence.attempt == null) {
                sender.pipeline(occurrence.event, scope, occurrence.epoch, occurrence.at,
                        occurrence, result -> finish(occurrence, result));
            } else {
                sender.task(occurrence.event, occurrence.attempt, occurrence.at,
                        occurrence, result -> finish(occurrence, result));
            }
        }

        private synchronized void finish(Occurrence original, CloudProductOutcomes.Delivery result) {
            // Accepted, in-flight and permanently rejected occurrences all suppress further offers.
            if (result == CloudProductOutcomes.Delivery.RETRYABLE) original.nextAttempt = clock.instant().plusSeconds(30);
        }
    }
}
