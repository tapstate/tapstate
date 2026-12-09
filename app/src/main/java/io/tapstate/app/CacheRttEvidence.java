package io.tapstate.app;

import io.tapstate.core.alerting.AlarmDiagnostics;
import io.tapstate.core.alerting.AlarmSeverity;
import io.tapstate.core.alerting.AlertConfiguration;
import io.tapstate.core.alerting.AlertInput;
import io.tapstate.core.alerting.AlertStateRecord;
import io.tapstate.core.alerting.CacheRtt;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import java.math.BigDecimal;
import java.util.Map;

/** Bounded numeric and node evidence in the existing episode diagnostics. */
final class CacheRttEvidence {
    private CacheRttEvidence() { }

    static Map<String, Object> read(AlertStateRecord.Episode episode) {
        if (episode == null || episode.diagnostics().history() == null) return Map.of();
        try {
            return AlertHttpModel.object(JsonReader.parseUnique(episode.diagnostics().history().latest().trace().text()));
        } catch (IllegalArgumentException | io.tapstate.core.common.TapstateException unreadable) {
            return Map.of();
        }
    }

    static AlarmSeverity autoSeverity(Map<String, Object> evidence) {
        return evidence.containsKey("majorReading") && evidence.get("majorReading") != null
                ? AlarmSeverity.MAJOR : AlarmSeverity.WARNING;
    }

    static BigDecimal milliseconds(long nanos) { return BigDecimal.valueOf(nanos, 6); }

    static AlarmDiagnostics.SafeTrace trace(AlertInput.CacheLatency sample, AlertConfiguration.Rule rule,
            Map<String, Object> previous, boolean major) {
        var reading = AlertHttpModel.map("p50Millis", milliseconds(sample.medianNanos()), "nodeId", sample.nodeId(),
                "observedAt", sample.observedAt().toString(), "samples", sample.samples());
        var evidence = AlertHttpModel.map("latest", reading, "majorReading", previous.getOrDefault("majorReading", null),
                "warningMillis", rule.parameters().get(CacheRtt.WARNING), "majorMillis", rule.parameters().get(CacheRtt.MAJOR),
                "triggerForSeconds", rule.parameters().get("trigger-for"), "recoverForSeconds", rule.parameters().get("resolve-for"));
        if (major && evidence.get("majorReading") == null) evidence.put("majorReading", reading);
        return new AlarmDiagnostics.SafeTrace(JsonWriter.write(evidence), 1, false, false);
    }
}
