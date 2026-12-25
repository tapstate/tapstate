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
        if (history != null) history.recordTerminal(event, epoch, at, parameters);
    }

    void start(PipelineIntentScope scope, PipelineRunAttempt attempt, Supplier<Map<String, Object>> parameters) {
        var history = history(scope);
        if (history != null) history.task("pipeline_run_start", attempt, attempt.startedAt(), parameters);
    }

    void startedRunning(PipelineIntentScope scope, PipelineRunAttempt attempt, Instant at) {
        startedRunning(scope, attempt, at, Map.of());
    }

    void startedRunning(PipelineIntentScope scope, PipelineRunAttempt attempt, Instant at, Map<String, Object> dimensions) {
        var history = history(scope);
        if (history != null) history.task("pipeline_start_success", attempt, at,
                () -> CloudProductOutcomes.startResult(attempt, dimensions, at));
    }

    void rejectedStart(PipelineIntentScope scope, PipelineRunAttempt attempt, Instant at, Supplier<Map<String, Object>> parameters) {
        var history = history(scope);
        if (history != null) history.task(START_FAILED, attempt, at, parameters);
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

    private static final class Occurrence {
        final String event;
        final long epoch;
        final Instant at;
        final PipelineRunAttempt attempt;
        private Supplier<Map<String, Object>> readParameters;
        private Map<String, Object> parameters;
        private RuntimeException captureFailure;
        Instant nextAttempt = Instant.MIN;

        Occurrence(String event, long epoch, Instant at, Supplier<Map<String, Object>> parameters) {
            this(event, epoch, at, null, parameters);
        }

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
                parameters();
            } catch (RuntimeException unavailable) {
                // Report through the normal delivery retry path, never fail a committed transition.
                captureFailure = unavailable;
            }
        }

        Map<String, Object> parameters() {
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
        Occurrence terminal;
        final LinkedHashMap<Long, Occurrence> terminals = new LinkedHashMap<>();
        final LinkedHashMap<TaskOccurrence, Occurrence> tasks = new LinkedHashMap<>();

        History(PipelineIntentScope scope) { this.scope = scope; }

        synchronized void activate(Instant at) {
            if (activation == null) activation = new Occurrence("pipeline_activated", 0, at, Map::of);
            offer(activation, clock.instant());
        }

        synchronized void retryRetained(Instant now) {
            if (activation != null) offer(activation, now);
            for (var occurrence : terminals.values()) offer(occurrence, now);
            for (var occurrence : tasks.values()) offer(occurrence, now);
        }

        void recordTerminal(String event, long epoch, Instant at, Supplier<Map<String, Object>> parameters) {
            Occurrence captured;
            synchronized (this) {
                if (terminal != null && terminal.epoch > epoch) return;
                if (terminal != null && terminal.epoch == epoch) {
                    offer(terminal, clock.instant());
                    return;
                }
                if (at.isBefore(clock.instant().minus(REPORTING_WINDOW))) return;
                captured = new Occurrence(event, epoch, at, parameters);
                captured.nextAttempt = Instant.MAX;
                terminal = captured;
                terminals.put(epoch, captured);
                if (terminals.size() > RETAINED_OCCURRENCES) terminals.pollFirstEntry();
            }
            captureAndOffer(captured);
        }

        void task(String event, PipelineRunAttempt attempt, Instant at, Supplier<Map<String, Object>> parameters) {
            var key = new TaskOccurrence(event, attempt.attemptId());
            Occurrence captured;
            synchronized (this) {
                var previous = tasks.get(key);
                if (previous != null) {
                    offer(previous, clock.instant());
                    return;
                }
                if (at.isBefore(clock.instant().minus(REPORTING_WINDOW))) return;
                captured = new Occurrence(event, 0, at, attempt, parameters);
                tasks.put(key, captured);
                if (tasks.size() > RETAINED_OCCURRENCES) tasks.pollFirstEntry();
                // A retry can replace the execution bindings before the sender reads this attempt.
                captured.nextAttempt = Instant.MAX;
            }
            captureAndOffer(captured);
        }

        private void captureAndOffer(Occurrence captured) {
            // Only the first observer reads the evidence. Keep storage I/O outside the history lock.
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
                        occurrence::parameters, result -> finish(occurrence, result));
            } else {
                sender.task(occurrence.event, occurrence.attempt, occurrence.at,
                        occurrence::parameters, result -> finish(occurrence, result));
            }
        }

        private synchronized void finish(Occurrence original, CloudProductOutcomes.Delivery result) {
            // Accepted, in-flight and permanently rejected occurrences all suppress further offers.
            if (result == CloudProductOutcomes.Delivery.RETRYABLE) original.nextAttempt = clock.instant().plusSeconds(30);
        }
    }
}
