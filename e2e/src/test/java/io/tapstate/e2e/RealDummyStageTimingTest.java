package io.tapstate.e2e;

import io.tapstate.e2e.RealDummyPipelineIT.Timing;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RealDummyStageTimingTest {

    @Test
    void reportsUnavailableStageAverageWhileQueuedOutputIsConfirmed() {
        var deliveryBefore = new Timing(7_240, 2_168.779);
        var deliveryAfter = new Timing(8_192, 2_447.603);
        var transformBefore = new Timing(8_192, 0.082944);
        var transformAfter = new Timing(8_192, 0.082944);
        var sinkBefore = new Timing(1_721, 0.157439);
        var sinkAfter = new Timing(1_950, 0.168318);

        assertThat(deliveryAfter.averageMillisSince(deliveryBefore)).isPositive();
        assertThat(transformAfter.stageAverageSince(transformBefore)).isEqualTo("unavailable");
        assertThat(sinkAfter.stageAverageSince(sinkBefore)).isEqualTo("0.048");
    }

    @Test
    void rejectsDecreasingStageCounts() {
        assertThatThrownBy(() -> new Timing(9, 0.1).stageAverageSince(new Timing(10, 0.2)))
                .isInstanceOf(AssertionError.class);
    }

    @Test
    void stillRequiresNewSamplesForTheDeliveryAverage() {
        var delivery = new Timing(10, 0.2);
        assertThatThrownBy(() -> delivery.averageMillisSince(delivery)).isInstanceOf(AssertionError.class);
    }
}
