package io.tapstate.app;

import io.tapstate.cloud.sdk.ApiException;
import io.tapstate.cloud.sdk.api.C2ClusterEventsApi;
import io.tapstate.cloud.sdk.model.ClusterEventRequest;
import io.tapstate.spi.store.ConnectionTestResult;
import io.tapstate.spi.store.PipelineIntentScope;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;
import java.util.Map;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Internal occurrence keys are used by the control plane's existing event-center unique index. */
final class CloudProductOutcomes implements AutoCloseable {
    private final CloudRuntimeSettings settings;
    private final ThreadPoolExecutor sender = new ThreadPoolExecutor(0, 1, 30, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(256), Thread.ofPlatform().daemon().name("cloud-product-outcomes").factory(),
            new ThreadPoolExecutor.DiscardPolicy());

    CloudProductOutcomes(CloudRuntimeSettings settings) {
        this.settings = settings;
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
        submit(event, UUID.randomUUID().toString(), Instant.ofEpochMilli(result.testedAt()), Map.of("source_type", type));
    }

    void created() {
        submit("pipeline_created", UUID.randomUUID().toString(), Instant.now(), Map.of());
    }

    void pipeline(String event, PipelineIntentScope scope, long start, Instant at) {
        if (at == null) return;
        String occurrence = scope.cacheIncarnation() + "/" + scope.bindingVersion() + "/" + scope.stateGeneration()
                + "/" + start + "/" + scope.pipelineId();
        submit(event, occurrence, at, Map.of());
    }

    private void submit(String event, String occurrence, Instant at, Map<String, Object> params) {
        sender.execute(() -> {
            String key = UUID.nameUUIDFromBytes((settings.clusterId() + "/" + event + "/" + occurrence)
                    .getBytes(StandardCharsets.UTF_8)).toString();
            var body = new ClusterEventRequest().type("cluster.product." + event)
                    .severity(ClusterEventRequest.SeverityEnum.INFO).occurredAt(Date.from(at)).dedupeKey(key).payload(params);
            for (int attempt = 0; attempt < 2 && !Thread.currentThread().isInterrupted(); attempt++) {
                try (var transport = HttpClients.custom().disableRedirectHandling().disableAutomaticRetries().build()) {
                    var client = new CloudAlertSdkChannel.BoundedApiClient(transport)
                            .setBasePath(settings.baseUrl().toString()).setConnectTimeout(3000).setReadTimeout(3000);
                    new C2ClusterEventsApi(client).ingestClusterEvent(settings.clusterId(), body, "Bearer " + settings.token());
                    return;
                } catch (ApiException unavailable) {
                    if (unavailable.getCode() > 0 && unavailable.getCode() < 500) break;
                } catch (Exception unavailable) {
                    break;
                }
            }
            LoggerFactory.getLogger(CloudProductOutcomes.class).debug("Cloud product outcome delivery unconfirmed: {}", event);
        });
    }

    @Override public void close() { sender.shutdownNow(); }
}
