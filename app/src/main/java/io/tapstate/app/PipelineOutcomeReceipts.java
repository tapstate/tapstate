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
        activate(scope, at, Map::of);
    }

    void activate(PipelineIntentScope scope, Instant at, Supplier<Map<String, Object>> parameters) {
        var history = history(scope);
        if (history != null) history.activate(at, parameters);
    }

    void terminal(PipelineIntentScope scope, String event, long epoch, Instant at) {
        terminal(scope, event, epoch, at, Map::of);
    }

    void terminal(PipelineIntentScope scope, String event, long epoch, Instant at, Supplier<Map<String, Object>> parameters) {
        var history = history(scope);
        if (history != null) history.terminal(event, epoch, at, parameters);
    }

    void start(PipelineIntentScope scope, PipelineRunAttempt attempt, Supplier<Map<String, Object>> parameters) {
        var history = history(scope);
        if (history != null) history.task("pipeline_run_start", attempt, attempt.startedAt(), parameters);
    }

    void startedRunning(PipelineIntentScope scope, PipelineRunAttempt attempt, Instant at) {
        var history = history(scope);
        if (history != null) history.task("pipeline_start_success", attempt, at,
                () -> CloudProductOutcomes.startResult(attempt, Map.of(), at));
    }

    void rejectedStart(PipelineIntentScope scope, PipelineRunAttempt attempt, Instant at, Supplier<Map<String, Object>> parameters) {
        var history = history(scope);
        if (history != null) history.task("pipeline_start_failed", attempt, at, parameters);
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
        private final Supplier<Map<String, Object>> readParameters;
        private Map<String, Object> parameters;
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

        // The single sender freezes the payload before the first HTTP request and reuses it for transport retries.
        Map<String, Object> parameters() {
            if (parameters == null) parameters = Map.copyOf(readParameters.get());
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

        synchronized void activate(Instant at, Supplier<Map<String, Object>> parameters) {
            if (activation == null) activation = new Occurrence("pipeline_activated", 0, at, parameters);
            offer(activation, clock.instant());
        }

        synchronized void retryRetained(Instant now) {
            if (activation != null) offer(activation, now);
            for (var occurrence : terminals.values()) offer(occurrence, now);
            for (var occurrence : tasks.values()) offer(occurrence, now);
        }

        synchronized void terminal(String event, long epoch, Instant at, Supplier<Map<String, Object>> parameters) {
            if (terminal != null && terminal.epoch > epoch) return;
            if (terminal == null || terminal.epoch < epoch) {
                terminal = new Occurrence(event, epoch, at, parameters);
                terminals.put(epoch, terminal);
                if (terminals.size() > RETAINED_OCCURRENCES) terminals.pollFirstEntry();
            }
            offer(terminal, clock.instant());
        }

        synchronized void task(String event, PipelineRunAttempt attempt, Instant at, Supplier<Map<String, Object>> parameters) {
            var key = new TaskOccurrence(event, attempt.attemptId());
            var occurrence = tasks.computeIfAbsent(key, ignored -> new Occurrence(event, 0, at, attempt, parameters));
            if (tasks.size() > RETAINED_OCCURRENCES) tasks.pollFirstEntry();
            offer(occurrence, clock.instant());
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
