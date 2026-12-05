package io.tapstate.app;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.tapstate.core.lifecycle.FrontierStallPressure;
import io.tapstate.runtime.scheduler.FrontierStallWatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class LoggingFrontierStallAlertTest {

    private final Logger logger = (Logger) LoggerFactory.getLogger(LoggingFrontierStallAlert.class);
    private final ListAppender<ILoggingEvent> written = new ListAppender<>();
    private Level previousLevel;

    @BeforeEach
    void captureWarnings() {
        previousLevel = logger.getLevel();
        logger.setLevel(Level.WARN);
        written.start();
        logger.addAppender(written);
    }

    @AfterEach
    void stopCapturing() {
        logger.detachAppender(written);
        written.stop();
        logger.setLevel(previousLevel);
    }

    @Test
    void reportsAnUnknownCauseWhenTheGapIsUnmeasured() {
        assertWarning(Map.of(), "unknown", "unknown");
    }

    @Test
    void reportsPendingUpstreamChangesForAMeasuredZeroGap() {
        assertWarning(Map.of("orders", 0L), "0", "held back by changes still pending upstream");
    }

    @Test
    void reportsStarvationForAPositiveGap() {
        assertWarning(Map.of("orders", 7L), "7", "starved of positions to advance to");
    }

    private void assertWarning(Map<String, Long> gaps, String gap, String cause) {
        var watch = new FrontierStallWatch(FrontierStallPressure.DEFAULT, new LoggingFrontierStallAlert());
        watch.saw("pipeline-1", Map.of("orders", 3_660_000L), gaps);

        assertThat(written.list).singleElement().satisfies(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.WARN);
            assertThat(event.getFormattedMessage()).isEqualTo(
                    "TS0440010 {cause=" + cause + ", chain=orders, gap=" + gap + ", minutes=61} (pipeline pipeline-1)");
        });
    }
}
