package io.tapstate.app;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CachedCloudAnalyticsConfigProviderTest {
    private static final Instant START = Instant.parse("2026-12-15T00:00:00Z");
    private static final String KEY_A = "abcdef0123456789abcdef0123456789";
    private static final String KEY_B = "0123456789abcdef0123456789abcdef";

    @Test
    void cachesBrowserAmplitudeKeyAndRetainsStaleValueAcrossTransientFailures() throws Exception {
        var calls = new AtomicInteger();
        var status = new AtomicInteger(200);
        var body = new AtomicReference<>("{\"code\":\"ok\",\"data\":{\"enabled\":true,\"environment\":\"prod\",\"amplitudeApiKey\":\"" + KEY_A + "\"}}");
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/api/analytics/config", exchange -> {
            try (exchange) {
                calls.incrementAndGet();
                byte[] bytes = body.get().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(status.get(), bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        try {
            var settings = mock(CloudRuntimeSettings.class);
            when(settings.cloud()).thenReturn(true);
            when(settings.baseUrl()).thenReturn(URI.create("http://127.0.0.1:" + server.getAddress().getPort()));
            var clock = new MutableClock(START);
            var provider = CachedCloudAnalyticsConfigProvider.loopbackFixture(
                    settings, clock, Duration.ofMinutes(5), Duration.ofSeconds(30), Duration.ofMinutes(15));

            assertThat(provider.amplitudeApiKey()).contains(KEY_A);
            assertThat(provider.amplitudeApiKey()).contains(KEY_A);
            assertThat(calls).hasValue(1);

            clock.now = START.plus(Duration.ofMinutes(6));
            status.set(503);
            assertThat(provider.amplitudeApiKey()).contains(KEY_A);
            assertThat(calls).hasValue(2);

            clock.now = START.plus(Duration.ofMinutes(6).plusSeconds(10));
            assertThat(provider.amplitudeApiKey()).contains(KEY_A);
            assertThat(calls).hasValue(2);

            clock.now = START.plus(Duration.ofMinutes(7));
            status.set(200);
            body.set("{\"code\":\"ok\",\"data\":{\"enabled\":true,\"environment\":\"prod\",\"amplitudeApiKey\":\"" + KEY_B + "\"}}");
            assertThat(provider.amplitudeApiKey()).contains(KEY_B);
            assertThat(calls).hasValue(3);

            clock.now = START.plus(Duration.ofMinutes(13));
            body.set("{\"code\":\"ok\",\"data\":{\"enabled\":false,\"environment\":\"prod\",\"amplitudeApiKey\":null}}");
            assertThat(provider.amplitudeApiKey()).isEmpty();
            assertThat(calls).hasValue(4);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void returnsEmptyWithoutCallingControlPlaneWhenPlaintextOrOnPrem() {
        var onPrem = mock(CloudRuntimeSettings.class);
        when(onPrem.cloud()).thenReturn(false);
        var provider = new CachedCloudAnalyticsConfigProvider(onPrem, Clock.fixed(START, ZoneOffset.UTC));
        assertThat(provider.amplitudeApiKey()).isEmpty();

        var insecure = mock(CloudRuntimeSettings.class);
        when(insecure.cloud()).thenReturn(true);
        when(insecure.baseUrl()).thenReturn(URI.create("http://127.0.0.1:9"));
        var insecureProvider = new CachedCloudAnalyticsConfigProvider(insecure, Clock.fixed(START, ZoneOffset.UTC));
        assertThat(insecureProvider.amplitudeApiKey()).isEmpty();
    }

    private static final class MutableClock extends Clock {
        Instant now;

        MutableClock(Instant now) {
            this.now = now;
        }

        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
    }
}
