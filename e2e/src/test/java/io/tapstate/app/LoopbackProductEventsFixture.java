package io.tapstate.app;

import io.tapstate.control.core.CloudAnalyticsConfigProvider;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

/** Explicit Spring source for tests that receive managed product events on the literal loopback address. */
public final class LoopbackProductEventsFixture {
    @Bean(destroyMethod = "close")
    @Primary
    CloudProductOutcomes loopbackProductOutcomes(CloudRuntimeSettings settings) {
        return CloudProductOutcomes.loopbackFixture(settings, 256, Clock.systemUTC());
    }

    @Bean
    @Primary
    CloudAnalyticsConfigProvider loopbackAnalyticsConfig(CloudRuntimeSettings settings) {
        return CachedCloudAnalyticsConfigProvider.loopbackFixture(
                settings,
                Clock.systemUTC(),
                CachedCloudAnalyticsConfigProvider.REFRESH_INTERVAL,
                CachedCloudAnalyticsConfigProvider.FAILURE_RETRY_INTERVAL,
                CachedCloudAnalyticsConfigProvider.MAX_STALE_AGE);
    }
}
