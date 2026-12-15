package io.tapstate.app;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapstate.control.core.CloudAnalyticsConfigProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

/** Caches the Cloud control plane's public browser analytics key without failing cluster context reads. */
final class CachedCloudAnalyticsConfigProvider implements CloudAnalyticsConfigProvider {

    static final Duration REFRESH_INTERVAL = Duration.ofMinutes(5);
    static final Duration FAILURE_RETRY_INTERVAL = Duration.ofSeconds(30);
    static final Duration MAX_STALE_AGE = Duration.ofMinutes(30);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private static final Pattern API_KEY = Pattern.compile("[0-9a-fA-F]{32}");
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Logger LOG = LoggerFactory.getLogger(CachedCloudAnalyticsConfigProvider.class);

    private final URI configEndpoint;
    private final boolean transportAllowed;
    private final Clock clock;
    private final Duration refreshInterval;
    private final Duration failureRetryInterval;
    private final Duration maxStaleAge;
    private final HttpClient httpClient;
    private CachedConfig cached;
    private Instant lastAttempt;

    CachedCloudAnalyticsConfigProvider(CloudRuntimeSettings settings, Clock clock) {
        this(settings, clock, REFRESH_INTERVAL, FAILURE_RETRY_INTERVAL, MAX_STALE_AGE, false);
    }

    static CachedCloudAnalyticsConfigProvider loopbackFixture(CloudRuntimeSettings settings, Clock clock,
            Duration refreshInterval, Duration failureRetryInterval, Duration maxStaleAge) {
        return new CachedCloudAnalyticsConfigProvider(settings, clock, refreshInterval, failureRetryInterval, maxStaleAge, true);
    }

    private CachedCloudAnalyticsConfigProvider(CloudRuntimeSettings settings, Clock clock,
            Duration refreshInterval, Duration failureRetryInterval, Duration maxStaleAge, boolean loopbackFixture) {
        Objects.requireNonNull(settings, "settings");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.refreshInterval = positive(refreshInterval, "refreshInterval");
        this.failureRetryInterval = positive(failureRetryInterval, "failureRetryInterval");
        this.maxStaleAge = positive(maxStaleAge, "maxStaleAge");
        URI baseUrl = settings.baseUrl();
        this.transportAllowed = settings.cloud() && baseUrl != null
                && CloudRuntimeSettings.permitsCredentialTransport(baseUrl, loopbackFixture);
        this.configEndpoint = baseUrl == null ? null : resolveEndpoint(baseUrl);
        var clientBuilder = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(REQUEST_TIMEOUT)
                .followRedirects(HttpClient.Redirect.NEVER);
        if (loopbackFixture) {
            clientBuilder.proxy(ProxySelector.of(null));
        }
        this.httpClient = clientBuilder.build();
    }

    @Override
    public synchronized Optional<String> amplitudeApiKey() {
        if (!transportAllowed || configEndpoint == null) {
            return Optional.empty();
        }
        Instant now = clock.instant();
        if (cached != null && ageIsWithin(cached.fetchedAt(), now, refreshInterval)) {
            return cached.amplitudeApiKey();
        }
        if (lastAttempt != null && ageIsWithin(lastAttempt, now, failureRetryInterval)) {
            return staleKey(now);
        }

        FetchResult refreshed = fetch();
        Instant refreshedAt = clock.instant();
        lastAttempt = refreshedAt;
        if (refreshed.succeeded()) {
            cached = new CachedConfig(refreshed.amplitudeApiKey(), refreshedAt);
            return refreshed.amplitudeApiKey();
        }
        return staleKey(refreshedAt);
    }

    private Optional<String> staleKey(Instant now) {
        return cached != null && ageIsWithin(cached.fetchedAt(), now, maxStaleAge)
                ? cached.amplitudeApiKey() : Optional.empty();
    }

    private FetchResult fetch() {
        try {
            HttpRequest request = HttpRequest.newBuilder(configEndpoint)
                    .timeout(REQUEST_TIMEOUT)
                    .header("Accept", "application/json")
                    .GET()
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() != 200) {
                LOG.debug("Cloud analytics config endpoint returned HTTP {}", response.statusCode());
                return FetchResult.failed();
            }
            return parse(response.body());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return FetchResult.failed();
        } catch (IOException | RuntimeException failure) {
            LOG.debug("Cloud analytics config lookup unavailable ({})", failure.getClass().getSimpleName());
            return FetchResult.failed();
        }
    }

    static FetchResult parse(String body) {
        if (body == null || body.isBlank()) {
            return FetchResult.failed();
        }
        try {
            JsonNode root = JSON.readTree(body);
            JsonNode data = root.path("data");
            if (!data.isObject()) {
                return FetchResult.failed();
            }
            if (!data.path("enabled").asBoolean(false)) {
                return FetchResult.ok(Optional.empty());
            }
            String key = data.path("amplitudeApiKey").asText("").trim();
            return API_KEY.matcher(key).matches()
                    ? FetchResult.ok(Optional.of(key))
                    : FetchResult.ok(Optional.empty());
        } catch (IOException | RuntimeException malformed) {
            return FetchResult.failed();
        }
    }

    private static URI resolveEndpoint(URI baseUrl) {
        String base = baseUrl.toString();
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        return URI.create(base + "/v1/api/analytics/config");
    }

    private static boolean ageIsWithin(Instant since, Instant now, Duration limit) {
        return !now.isBefore(since) && Duration.between(since, now).compareTo(limit) < 0;
    }

    private static Duration positive(Duration duration, String name) {
        Objects.requireNonNull(duration, name);
        if (duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return duration;
    }

    private record CachedConfig(Optional<String> amplitudeApiKey, Instant fetchedAt) {}

    record FetchResult(boolean succeeded, Optional<String> amplitudeApiKey) {
        static FetchResult ok(Optional<String> key) {
            return new FetchResult(true, key);
        }

        static FetchResult failed() {
            return new FetchResult(false, Optional.empty());
        }
    }
}
