package io.tapstate.app;

import io.tapstate.core.lifecycle.*;
import io.tapstate.core.model.*;
import io.tapstate.runtime.engine.Engine;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class ValidationMonitorTest {
    private static final Instant NOW = Instant.parse("2026-01-01T10:00:00Z");

    @Test void unchangedTotalsAreSpecificToBothDirectionsAndOneExecution() {
        var first = sample(10, 3, 3, NOW.minusSeconds(5));
        assertThat(first.unchanged(sample(10, 3, 3, NOW))).isTrue();
        assertThat(first.unchanged(sample(10, 4, 3, NOW))).isFalse();
        assertThat(first.unchanged(sample(10, 3, 4, NOW))).isFalse();
        assertThat(first.unchanged(sample(11, 3, 3, NOW))).isFalse();
        assertThat(first.unchanged(sample(10, 3, 3, NOW.minusSeconds(6)))).isFalse();
        assertThat(sample(10, 3, 3, NOW.minusSeconds(20))).isNull();
        assertThat(first.unchanged(null)).isFalse();
        assertThat(ValidationMonitor.sample(new Engine.Movement(1, 10, NOW, CaptureReading.NONE, DeliveryReading.NONE), NOW)).isNull();
    }

    @Test void sameNameWithNewSourceOrTargetDoesNotDescribeTheSameExecution() {
        var original = definition("origin", "destination");
        assertThat(original).isNotNull().isEqualTo(definition("origin", "destination"));
        assertThat(definition("replacement", "destination")).isNotEqualTo(original);
        assertThat(definition("origin", "replacement")).isNotEqualTo(original);
    }

    private static String definition(String source, String target) {
        var pipeline = new PipelineResource("copy", null, List.of(SourceRef.spec("input", false)), null, null,
                new ServeBlock.Inline("serve", FromClause.list(FromRef.literal("input.orders")),
                        List.of(new SyncElement("out", "target", WriteMode.UPSERT, null, null)), null, null), null, null);
        var artifacts = new ReadOnlyArtifactSnapshot(List.of(pipeline,
                new SourceResource("input", null, "mysql", Map.of("host", source), SourceMode.CDC,
                        List.of(TableRef.literal("orders")), null, null),
                new SourceResource("target", null, "mongodb-atlas", Map.of("host", target), null, null, null, null)),
                Optional.empty());
        return ValidationMonitor.definition("copy", artifacts);
    }

    private static ValidationMonitor.Sample sample(long execution, long reads, long writes, Instant at) {
        var input = new CaptureReading(Map.of("orders", Map.of("i", reads)), Map.of(), Instant.EPOCH);
        var output = new DeliveryReading(Map.of("orders", Map.of("i", writes)), Map.of(), Map.of(),
                Instant.EPOCH, Map.of(), CdcDeliveryTotals.ZERO);
        return ValidationMonitor.sample(new Engine.Movement(1, execution, at, input, output), NOW);
    }
}
