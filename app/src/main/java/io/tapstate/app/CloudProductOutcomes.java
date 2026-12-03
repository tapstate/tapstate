package io.tapstate.app;

import io.tapstate.cloud.sdk.ApiException;
import io.tapstate.cloud.sdk.api.C2ClusterEventsApi;
import io.tapstate.cloud.sdk.model.ClusterEventRequest;
import io.tapstate.spi.store.ConnectionTestResult;
import io.tapstate.spi.store.PipelineIntentScope;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.Date;
import java.util.Map;
import java.util.Locale;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Internal occurrence keys are used by the control plane's existing event-center unique index. */
final class CloudProductOutcomes implements AutoCloseable {
    private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(CloudProductOutcomes.class);
    private static final int HISTORY_LIMIT = 4096;
    private enum Delivery { ACCEPTED, PERMANENTLY_REJECTED, RETRYABLE }
    private final CloudRuntimeSettings settings;
    private final Clock clock;
    private final boolean transportAllowed;
    private final Set<String> inFlight = new HashSet<>();
    // Accepted and permanently rejected keys stay suppressed until eviction. Transient failures have a retry deadline.
    private final LinkedHashMap<String, Instant> retryAfter = new LinkedHashMap<>(128, 0.75f, true);
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong unconfirmed = new AtomicLong();
    private final ThreadPoolExecutor sender;

    CloudProductOutcomes(CloudRuntimeSettings settings) {
        this(settings, 256, Clock.systemUTC(), false);
    }

    static CloudProductOutcomes loopbackFixture(CloudRuntimeSettings settings, int capacity, Clock clock) {
        return new CloudProductOutcomes(settings, capacity, clock, true);
    }

    private CloudProductOutcomes(CloudRuntimeSettings settings, int capacity, Clock clock, boolean loopbackFixture) {
        transportAllowed = CloudRuntimeSettings.permitsCredentialTransport(settings.baseUrl(), loopbackFixture);
        if (!transportAllowed) LOG.warn("Cloud product events disabled: the control plane endpoint must use HTTPS");
        this.clock = clock;
        this.settings = settings;
        sender = new ThreadPoolExecutor(0, 1, 30, TimeUnit.SECONDS, new ArrayBlockingQueue<>(capacity),
                Thread.ofPlatform().daemon().name("cloud-product-outcomes").factory(), new ThreadPoolExecutor.AbortPolicy());
    }

    void connection(ConnectionTestResult result) {
        String event = result.outcome() == ConnectionTestResult.Outcome.PASSED
                ? "data_source_connection_success" : "data_source_connection_failed";
        String type = switch (result.connectorId().toLowerCase(Locale.ROOT)) {
            case "mongodb", "mongodb-atlas" -> "mongodb";
            case "postgres", "postgresql" -> "postgresql";
            case "mssql", "sqlserver" -> "sqlserver";
            case "oracle" -> "oracle";
            case "mysql" -> "mysql";
            default -> "other";
        };
        submit(event, UUID.randomUUID().toString(), Instant.ofEpochMilli(result.testedAt()), Map.of("source_type", type), false);
    }

    void created() {
        submit("pipeline_created", UUID.randomUUID().toString(), Instant.now(), Map.of(), false);
    }

    void pipeline(String event, PipelineIntentScope scope, long epoch, Instant at) {
        if (at == null) return;
        String occurrence = scope.cacheIncarnation() + "/" + scope.bindingVersion() + "/" + scope.stateGeneration()
                + "/" + epoch + "/" + scope.pipelineId();
        submit(event, occurrence, at, Map.of(), true);
    }

    private void submit(String event, String occurrence, Instant at, Map<String, Object> params, boolean repeatable) {
        if (!transportAllowed) return;
        String key = UUID.nameUUIDFromBytes((settings.clusterId() + "/" + event + "/" + occurrence)
                .getBytes(StandardCharsets.UTF_8)).toString();
        if (repeatable && !reserve(key)) return;
        try {
            sender.execute(() -> {
                Delivery delivery = Delivery.RETRYABLE;
                try {
                    var body = new ClusterEventRequest().type("cluster.product." + event)
                            .severity(ClusterEventRequest.SeverityEnum.INFO).occurredAt(Date.from(at)).dedupeKey(key).payload(params);
                    delivery = deliver(body);
                    if (delivery != Delivery.ACCEPTED) noteLoss(unconfirmed, "unconfirmed", event);
                } finally {
                    if (repeatable) finish(key, delivery);
                }
            });
        } catch (RejectedExecutionException unavailable) {
            if (repeatable) finish(key, Delivery.RETRYABLE);
            noteLoss(dropped, "queue rejected", event);
        }
    }

    private synchronized boolean reserve(String key) {
        Instant after = retryAfter.get(key);
        if (after != null && clock.instant().isBefore(after)) return false;
        return inFlight.add(key);
    }

    private synchronized void finish(String key, Delivery delivery) {
        inFlight.remove(key);
        retryAfter.put(key, delivery == Delivery.RETRYABLE ? clock.instant().plusSeconds(30) : Instant.MAX);
        if (retryAfter.size() > HISTORY_LIMIT) retryAfter.pollFirstEntry();
    }

    private Delivery deliver(ClusterEventRequest body) {
        for (int attempt = 0; attempt < 2 && !Thread.currentThread().isInterrupted(); attempt++) {
            try (var transport = HttpClients.custom().disableRedirectHandling().disableAutomaticRetries().build()) {
                var client = new CloudAlertSdkChannel.BoundedApiClient(transport)
                        .setBasePath(settings.baseUrl().toString()).setConnectTimeout(3000).setReadTimeout(3000);
                var receipt = new C2ClusterEventsApi(client).ingestClusterEvent(settings.clusterId(), body, "Bearer " + settings.token());
                if (CloudAlertSdkChannel.eventReceiptMatches(receipt, body, settings.clusterId())) return Delivery.ACCEPTED;
            } catch (ApiException unavailable) {
                int status = unavailable.getCode();
                if (status > 0 && status < 500 && status != 408 && status != 429) {
                    return status >= 400 ? Delivery.PERMANENTLY_REJECTED : Delivery.RETRYABLE;
                }
            } catch (java.io.IOException unavailable) {
                // Closing the transport can fail before a receipt is confirmed.
            }
        }
        return Delivery.RETRYABLE;
    }

    private static void noteLoss(AtomicLong counter, String reason, String event) {
        long count = counter.incrementAndGet();
        if ((count & (count - 1)) == 0) {
            LOG.warn("Cloud product outcome {} ({} total, latest event {})", reason, count, event);
        }
    }

    @Override public void close() {
        sender.shutdown();
        try {
            if (sender.awaitTermination(10, TimeUnit.SECONDS)) return;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        int discarded = sender.shutdownNow().size();
        if (discarded > 0) LOG.warn("Cloud product sender stopped with {} queued outcomes", discarded);
    }
}
