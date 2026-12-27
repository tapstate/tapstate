package io.tapstate.e2e;

import io.tapstate.adapters.pdk.ConnectorError;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.adapters.pdk.fixture.StopFailureSource;
import io.tapstate.core.common.TapstateException;
import io.tapstate.runtime.srs.CaptureHealth;
import io.tapstate.runtime.srs.CaptureObservation;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.capture.CaptureListener;
import io.tapstate.spi.capture.CaptureStart;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ObservedCdcStopIT {
    @Test void retiringAnObserverDoesNotProveTheSourceStopped() throws Exception {
        var type = StopFailureSource.class;
        var classes = Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        var ref = new ConnectorRef(List.of(classes), type.getName(), "2.0.8", null);
        var stops = new AtomicInteger();
        var retired = new AtomicInteger();
        var refused = new IllegalStateException("private source detail");
        Supplier<Runnable> acquire = () -> () -> {
            if (stops.incrementAndGet() == 1) throw refused;
        };
        var config = new CaptureConfig("fixture", Map.of("acquire", acquire), List.of("t1"));
        var observation = CaptureObservation.create(ignored -> new CaptureObservation.Hooks() {
            @Override public CaptureListener wrap(CaptureListener original) { return original; }
            @Override public void retire(Throwable reason) { retired.incrementAndGet(); }
        }, new CaptureObservation.Context("capture", "opening", "chain", "source", "pipeline", "consumer",
                1, 1, null, config.streams()));
        var health = new CaptureHealth();
        var delivered = new CountDownLatch(1);
        try (var port = new PdkCapturePort(id -> ref);
                var sub = observation.start(health.recording((events, pos) -> delivered.countDown()),
                        listener -> port.cdc(config, CaptureStart.present(), listener))) {
            assertThat(delivered.await(5, TimeUnit.SECONDS)).isTrue();
            var failure = assertThrows(TapstateException.class, sub::close);
            assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
            assertThat(failure.getCause()).isSameAs(refused);
            assertThat(failure.getMessage()).doesNotContain(refused.getMessage());
            assertThat(stops).hasValue(1);
            assertThat(retired).hasValue(1);
            sub.close();
            assertThat(stops).hasValue(2);
            assertThat(retired).hasValue(1);
            assertThat(health.failure()).isEmpty();
        }
    }
}
