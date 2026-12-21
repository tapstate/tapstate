package io.tapstate.app;

import io.tapstate.core.alerting.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.AlertStore;
import io.tapstate.spi.store.SrsLogStore;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** Replay committed gap summaries until the alert store has durably accepted each matching rule. */
record SrsGapAlerts(Supplier<SrsLogStore> logs, String cacheBinding, BooleanSupplier elected,
                    Runnable active, Clock clock) {
    void publish(PipelineAlertRuntime.Services services, List<AlertConfiguration.Rule> definitions) {
        if (!elected.getAsBoolean()) return;
        var rules = definitions.stream().filter(r -> BuiltinAlarmTypes.SRS_LOG_GAP.equals(r.typeId())).toList();
        if (rules.isEmpty()) return;
        var store = logs.get();
        for (var notice : store.dueGapNotices(16)) {
            // The resource belongs to one physical table, even if several Sources use it.
            var resource = new AlarmKey.Resource("srs-log", CanonicalHash.ofText(notice.ring()), cacheBinding);
            var input = input(notice, clock.instant());
            boolean accepted = true;
            for (var rule : rules) {
                if (!rule.resources().matches(resource) || !rule.enabled() || !rule.header().active()) continue;
                var binding = new AlertEvaluationHost.Binding(rule, resource, "gap-" + notice.first(), 0, active);
                var retained = services.store().state(binding.key(), new AlertStore.ReadAccess(true, Set.of(), active));
                var previous = retained.map(AlertStore.Stored::value).orElse(null);
                if (previous != null && previous.snapshot().status() == AlertSnapshot.Status.FIRING
                        && previous.episode() != null && input.fields().equals(previous.episode().businessFields())) continue;
                if (!elected.getAsBoolean()) return;
                var result = services.evaluator().accept(binding, 0, input, true, retained);
                // A retired binding can never fire again. Other ignored samples (e.g. clock skew)
                // must retry, and even ACCEPTED requires a durable readback on the next pass.
                if (result != AlertEvaluationHost.Result.IGNORED || previous == null || previous.retiredAt() == null)
                    accepted = false;
            }
            if (accepted && elected.getAsBoolean()) store.acknowledgeGapNotice(notice);
        }
    }

    static AlertInput.SrsGap input(SrsLogStore.GapNotice notice, Instant now) {
        var fields = new AlertIntent.BusinessFields(BuiltinAlarmTypes.SRS_LOG_GAP, Map.of(
                "chainId", notice.chain(), "table", notice.table(),
                "firstMissing", Long.toString(notice.first()), "lastMissing", Long.toString(notice.last()),
                "missingCount", Long.toString(notice.count()), "ranges", Long.toString(notice.intervals()),
                "largestGap", Long.toString(notice.largest()), "previousTime", time(notice.beforeTime()),
                "nextTime", time(notice.afterTime())));
        String message = "SRS: " + notice.table() + " skipped " + notice.count() + " sequences in "
                + notice.intervals() + " intervals, first " + notice.first() + ", last " + notice.last()
                + ", adjacent events " + time(notice.beforeTime()) + " / " + time(notice.afterTime())
                + ", chain " + notice.chain();
        return new AlertInput.SrsGap(now, fields, new AlarmDiagnostics.SafeTrace(message, 1, false, false));
    }

    private static String time(Long value) {
        return value == null ? "unknown" : Instant.ofEpochMilli(value).toString();
    }
}
