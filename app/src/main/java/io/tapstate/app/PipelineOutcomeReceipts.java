package io.tapstate.app;

import io.tapstate.spi.store.PipelineIntentScope;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/** One business runtime's first activation and latest retained terminal checkpoint per live pipeline. */
final class PipelineOutcomeReceipts {
    private static final Duration REPORTING_WINDOW = Duration.ofHours(72);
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
        if (history != null) history.terminal(event, epoch, at, parameters);
    }

    void retain(Set<String> pipelineIds) {
        histories.keySet().retainAll(pipelineIds);
        Instant now = clock.instant();
        for (var history : histories.values()) history.retryActivation(now);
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
        private final Supplier<Map<String, Object>> readParameters;
        private Map<String, Object> parameters;
        Instant nextAttempt = Instant.MIN;

        Occurrence(String event, long epoch, Instant at, Supplier<Map<String, Object>> parameters) {
            this.event = event;
            this.epoch = epoch;
            this.at = at;
            this.readParameters = parameters;
        }

        // The single sender freezes the payload before the first HTTP request and reuses it for transport retries.
        Map<String, Object> parameters() {
            if (parameters == null) parameters = readParameters.get();
            return parameters;
        }
    }

    private final class History {
        final PipelineIntentScope scope;
        Occurrence activation;
        Occurrence terminal;

        History(PipelineIntentScope scope) { this.scope = scope; }

        synchronized void activate(Instant at) {
            if (activation == null) activation = new Occurrence("pipeline_activated", 0, at, Map::of);
            offer(activation, clock.instant());
        }

        synchronized void retryActivation(Instant now) {
            if (activation != null) offer(activation, now);
        }

        synchronized void terminal(String event, long epoch, Instant at, Supplier<Map<String, Object>> parameters) {
            if (terminal != null && terminal.epoch > epoch) return;
            if (terminal == null || terminal.epoch < epoch) terminal = new Occurrence(event, epoch, at, parameters);
            offer(terminal, clock.instant());
        }

        private void offer(Occurrence occurrence, Instant now) {
            if (now.isBefore(occurrence.nextAttempt) || occurrence.at.isBefore(now.minus(REPORTING_WINDOW))) return;
            occurrence.nextAttempt = Instant.MAX;
            sender.pipeline(occurrence.event, scope, occurrence.epoch, occurrence.at,
                    occurrence::parameters, result -> finish(occurrence, result));
        }

        private synchronized void finish(Occurrence original, CloudProductOutcomes.Delivery result) {
            // Accepted, in-flight and permanently rejected occurrences all suppress further offers.
            if (result == CloudProductOutcomes.Delivery.RETRYABLE) original.nextAttempt = clock.instant().plusSeconds(30);
        }
    }
}
