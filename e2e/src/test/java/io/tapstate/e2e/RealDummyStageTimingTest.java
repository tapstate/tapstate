package io.tapstate.e2e;

import io.tapstate.e2e.RealDummyPipelineIT.RateReading;
import io.tapstate.e2e.RealDummyPipelineIT.Timing;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RealDummyStageTimingTest {

    private static final RateReading BEFORE = new RateReading(Instant.parse("2026-12-24T17:24:29.493Z"),
            8_192, 8_072, 7_240, new Timing(7_240, 2_168.779),
            new Timing(8_192, 0.082944), new Timing(1_721, 0.157439));
    private static final Timing SINK_AFTER = new Timing(1_950, 0.168318);

    private static RateReading after(long input, Timing transform, Timing sink) {
        return new RateReading(Instant.parse("2026-12-24T17:24:34.491Z"), input, 8_192, 8_192,
                new Timing(8_192, 2_447.603), transform, sink);
    }

    @Test
    void reportsUnavailableStageAverageWhileQueuedOutputIsConfirmed() {
        var drained = after(8_192, BEFORE.transform(), SINK_AFTER);
        assertThat(drained.delivery().averageMillisSince(BEFORE.delivery())).isPositive();
        assertThat(drained.stageSummarySince(BEFORE))
                .isEqualTo("transform (ms/row) unavailable, sink processor (ms/call) 0.048");
    }

    @Test
    void rejectsStalledTransformWhenInputAdvances() {
        var active = after(8_202, BEFORE.transform(), SINK_AFTER);
        assertThatThrownBy(() -> active.stageSummarySince(BEFORE)).isInstanceOf(AssertionError.class);
    }

    @Test
    void rejectsStalledSinkEvenWhenDrainingQueuedOutput() {
        var stalled = after(8_192, BEFORE.transform(), BEFORE.target());
        assertThatThrownBy(() -> stalled.stageSummarySince(BEFORE)).isInstanceOf(AssertionError.class);
    }

    @Test
    void reportsBothAveragesWhenInputAndTimersAdvance() {
        var active = after(8_202, new Timing(8_202, 0.085444), SINK_AFTER);
        assertThat(active.stageSummarySince(BEFORE))
                .isEqualTo("transform (ms/row) 0.250, sink processor (ms/call) 0.048");
    }

    @Test
    void rejectsDecreasingStageCounts() {
        var reset = after(8_192, new Timing(8_191, 0.08), SINK_AFTER);
        assertThatThrownBy(() -> reset.stageSummarySince(BEFORE)).isInstanceOf(AssertionError.class);
    }

    @Test
    void stillRequiresNewSamplesForTheDeliveryAverage() {
        var delivery = new Timing(10, 0.2);
        assertThatThrownBy(() -> delivery.averageMillisSince(delivery)).isInstanceOf(AssertionError.class);
    }
}
