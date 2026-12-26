package io.tapstate.control.core;

import io.tapstate.core.common.JsonWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class BuilderFixtureProviderTest {
    @Test void holdingOneRequestAllowsAnotherSessionAndFailureIsConsumedOnce() throws Exception {
        try (var provider = new BuilderFixtureProvider(call -> Map.of("root", Map.of("table", "orders")));
                var client = HttpClient.newHttpClient()) {
            provider.holdNext();
            var first = client.sendAsync(request(provider), HttpResponse.BodyHandlers.ofString());
            assertThat(provider.awaitEntered(Duration.ofSeconds(2))).isTrue();
            assertThat(first.isDone()).isFalse();
            assertThat(client.send(request(provider), HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);
            assertThat(first.isDone()).isFalse();
            provider.release();
            assertThat(first.get(3, TimeUnit.SECONDS).statusCode()).isEqualTo(200);
            provider.failNext(503);
            assertThat(client.send(request(provider), HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(503);
            assertThat(client.send(request(provider), HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);
            assertThat(provider.calls()).isEqualTo(4);
        }
    }
    @Test void aForgottenReleaseHasAnExplicitBoundedFailure() throws Exception {
        try (var provider = new BuilderFixtureProvider(call -> Map.of()); var client = HttpClient.newHttpClient()) {
            provider.holdNext(Duration.ofMillis(100));
            var response = client.sendAsync(request(provider), HttpResponse.BodyHandlers.ofString());
            assertThat(provider.awaitEntered(Duration.ofSeconds(2))).isTrue();
            assertThat(response.get(3, TimeUnit.SECONDS).statusCode()).isEqualTo(503);
        }
    }
    private static HttpRequest request(BuilderFixtureProvider provider) {
        return HttpRequest.newBuilder(URI.create(provider.baseUrl() + "/chat/completions"))
                .timeout(Duration.ofSeconds(5)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JsonWriter.write(Map.of("stream", true, "messages",
                        List.of(Map.of("role", "user", "content", "fixture request")))))).build();
    }
}
