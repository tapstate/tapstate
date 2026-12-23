package io.tapstate.app;

import io.tapstate.control.core.AnalyticsContext;
import io.tapstate.control.core.AnalyticsRetry;

import io.tapstate.cloud.sdk.ApiException;
import io.tapstate.cloud.sdk.api.C2ClusterEventsApi;
import io.tapstate.cloud.sdk.model.ClusterEventRequest;
import io.tapstate.control.core.ConnectionTestService.RequestedTest;
import io.tapstate.control.core.PipelineDraftService.FirstPublicationAttempt;
import io.tapstate.core.common.ConnectorErrorDefinitions;
import io.tapstate.core.common.ProductErrorModule;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.spi.store.ConnectionTestResult;
import io.tapstate.spi.store.ConnectorRunBindings;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineRunAttempt;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.core5.io.CloseMode;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Internal occurrence keys are used by the control plane's existing event-center unique index. */
final class CloudProductOutcomes implements AutoCloseable {
    private static final String STARTUP_SCHEMA = "startup_outcome_schema";
    private static final String START_FAILED = "pipeline_start_failed";
    private static final String DURATION = "duration_ms";
    private static final String ATTEMPT_ID = "attempt_id";
    private static final String ACTOR = "analytics_actor_id";
    private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(CloudProductOutcomes.class);
    private static final int CHECKPOINT_ATTEMPTS = 2;
    private static final int ONE_SHOT_ATTEMPTS = CHECKPOINT_ATTEMPTS + 1;
    private static final Duration ATTEMPT_TIMEOUT = Duration.ofSeconds(2);
    private static final Duration ONE_SHOT_BACKOFF = Duration.ofSeconds(1);
    private static final Duration DELIVERY_TIMEOUT = ATTEMPT_TIMEOUT.multipliedBy(ONE_SHOT_ATTEMPTS).plus(ONE_SHOT_BACKOFF);
    private static final Duration DRAIN_TIMEOUT = DELIVERY_TIMEOUT.plusSeconds(1);

    enum Delivery { ACCEPTED, PERMANENTLY_REJECTED, RETRYABLE }
    private final CloudRuntimeSettings settings;
    private final Clock clock;
    private final boolean transportAllowed;
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong unconfirmed = new AtomicLong();
    private final ThreadPoolExecutor sender;
    // The sender owns one SDK call at a time. A stalled resolver cannot create additional I/O workers.
    private final ThreadPoolExecutor transportWorker = worker("cloud-product-transport", 1);
    private final AtomicReference<CloseableHttpClient> activeTransport = new AtomicReference<>();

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
        sender = worker("cloud-product-outcomes", capacity);
    }

    private static ThreadPoolExecutor worker(String name, int capacity) {
        return new ThreadPoolExecutor(0, 1, 30, TimeUnit.SECONDS, new ArrayBlockingQueue<>(capacity),
                Thread.ofPlatform().daemon().name(name).factory(), new ThreadPoolExecutor.AbortPolicy());
    }

    void connection(ConnectionTestResult result) {
        boolean passed = result.outcome() == ConnectionTestResult.Outcome.PASSED;
        String event = passed ? "data_source_connection_success" : "data_source_connection_failed";
        var parameters = new LinkedHashMap<>(connectionDimensions(result.connectorId()));
        if (!passed) {
            parameters.put("error_code", ConnectorErrorDefinitions.TEST_FAILED.code());
            parameters.put("failure_stage", "connection_check");
        }
        submit(event, UUID.randomUUID().toString(), Instant.ofEpochMilli(result.testedAt()), parameters, null);
    }

    RequestedTest beginConnectionTest(String connectorId, AnalyticsRetry retry) {
        return beginConnectionTestWithContext(connectorId, AnalyticsContext.of(retry, null));
    }

    RequestedTest beginConnectionTestWithContext(String connectorId, AnalyticsContext context) {
        if (!transportAllowed) return null;
        var attempt = new ProductAttempt(context);
        var dimensions = connectionDimensions(connectorId);
        submit("data_source_connection_start", attempt.id, attempt.startedAt, attempt.parameters(dimensions), null);
        return new RequestedTest() {
            @Override public void completed(ConnectionTestResult result) {
                Instant testedAt = Instant.ofEpochMilli(result.testedAt());
                Instant occurredAt = testedAt.isBefore(attempt.startedAt) ? attempt.startedAt : testedAt;
                if (result.outcome() == ConnectionTestResult.Outcome.PASSED) {
                    submit("data_source_connection_success", attempt.id, occurredAt, attempt.parameters(dimensions), null);
                } else {
                    failed(ConnectorErrorDefinitions.TEST_FAILED.code(), false, occurredAt);
                }
            }

            @Override public void refused(TapstateException failure) {
                var code = failure.code().code();
                failed(code, ConnectorErrorDefinitions.TEST_TIMEOUT.code().equals(code)
                        && !"cancelled".equals(failure.args().get("timeout")), clock.instant());
            }

            @Override public void failedUnexpectedly() {
                failed(ConnectorErrorDefinitions.TEST_FAILED.code(), false, clock.instant());
            }

            private void failed(String code, boolean confirmedTimeout, Instant occurredAt) {
                var parameters = attempt.parameters(dimensions);
                if (ProductErrorModule.isRegistered(code)) parameters.put("error_code", code);
                parameters.put("failure_stage", "connection_check");
                parameters.put("error_category", confirmedTimeout ? "timeout" : "connection_check");
                parameters.put(DURATION, attempt.durationMs());
                submit("data_source_connection_failed", attempt.id, occurredAt, parameters, null);
            }
        };
    }

    private static Map<String, Object> connectionDimensions(String connectorId) {
        String connector = connectorType(connectorId);
        return Map.of("source_type", sourceType(connector), "connector_type", connector);
    }

    static Map<String, Object> executionSourceDimensions(ConnectorRunBindings bindings) {
        Set<String> connectors = bindings.effective().stream()
                .filter(binding -> binding.purpose() == PipelineNode.Purpose.CAPTURE)
                .map(binding -> connectorType(binding.connectorId()))
                .collect(Collectors.toUnmodifiableSet());
        if (connectors.isEmpty()) return Map.of();
        Set<String> sources = connectors.stream().map(CloudProductOutcomes::sourceType).collect(Collectors.toUnmodifiableSet());
        return Map.of("source_type", singleOrMixed(sources), "connector_type", singleOrMixed(connectors));
    }

    static PipelineRunAttempt.Dimensions plannedTaskDimensions(PipelineResource pipeline,
            Collection<io.tapstate.core.model.SourceResource> selected) {
        var connectors = selected.stream().map(source -> connectorType(source.connector()))
                .collect(Collectors.toUnmodifiableSet());
        var sources = connectors.stream().map(CloudProductOutcomes::sourceType).collect(Collectors.toUnmodifiableSet());
        return new PipelineRunAttempt.Dimensions(sources.isEmpty() ? null : singleOrMixed(sources),
                connectors.isEmpty() ? null : singleOrMixed(connectors), pipelineType(pipeline));
    }

    static Map<String, Object> taskFailureDimensions(String code) {
        if (code == null || !ProductErrorModule.isRegistered(code)) return Map.of();
        if (ConnectorErrorDefinitions.READ_TIMEOUT.code().equals(code)) {
            return Map.of("error_code", code, "error_category", "timeout", "failure_stage", "source_read");
        }
        if (ConnectorErrorDefinitions.LOGMINER_PREFLIGHT_TIMEOUT.code().equals(code)) {
            return Map.of("error_code", code, "error_category", "timeout", "failure_stage", "execution_start");
        }
        String stage = "execution";
        if (ConnectorErrorDefinitions.READ_FAILED.code().equals(code)) {
            stage = "source_read";
        } else if (ConnectorErrorDefinitions.WRITE_FAILED.code().equals(code)) {
            stage = "destination_write";
        }
        return Map.of("error_code", code, "failure_stage", stage);
    }

    private static String singleOrMixed(Set<String> values) {
        return values.size() == 1 ? values.iterator().next() : "mixed";
    }

    private static String connectorType(String value) {
        String connectorId = value.toLowerCase(Locale.ROOT);
        return switch (connectorId) {
            case "postgres", "postgresql" -> "postgresql";
            case "mssql", "sqlserver" -> "sqlserver";
            case "mongodb", "mongodb-atlas", "oracle", "mysql", "aws-rds-mysql", "mysql-pxc", "db2", "db2i", "dummy" -> connectorId;
            default -> "other";
        };
    }

    private static String sourceType(String connector) {
        return switch (connector) {
            case "mongodb-atlas" -> "mongodb";
            case "aws-rds-mysql", "mysql-pxc" -> "mysql";
            case "db2i" -> "db2";
            case "dummy" -> "other";
            default -> connector;
        };
    }

    void created(PipelineResource pipeline) {
        submit("pipeline_created", UUID.randomUUID().toString(), clock.instant(), Map.of("pipeline_type", pipelineType(pipeline)), null);
    }

    private static String pipelineType(PipelineResource pipeline) {
        if (pipeline.view() != null && pipeline.serve() != null) {
            return "view_and_serve";
        }
        if (pipeline.view() != null) return "view";
        return pipeline.serve() != null ? "serve" : "draft";
    }

    FirstPublicationAttempt beginPipelineCreation(AnalyticsRetry retry) {
        return beginPipelineCreationWithContext(AnalyticsContext.of(retry, null), null);
    }

    FirstPublicationAttempt beginPipelineCreation(AnalyticsRetry retry, PipelineResource definition) {
        return beginPipelineCreationWithContext(AnalyticsContext.of(retry, null), definition);
    }

    FirstPublicationAttempt beginPipelineCreationWithContext(AnalyticsContext context) {
        return beginPipelineCreationWithContext(context, null);
    }

    FirstPublicationAttempt beginPipelineCreationWithContext(AnalyticsContext context, PipelineResource definition) {
        if (!transportAllowed) return null;
        var attempt = new ProductAttempt(context);
        String type = definition == null ? "draft" : pipelineType(definition);
        submit("pipeline_create_start", attempt.id, attempt.startedAt, attempt.parameters(Map.of("pipeline_type", type)), null);
        return new FirstPublicationAttempt() {
            @Override public void created(PipelineResource definition) {
                submit("pipeline_created", attempt.id, clock.instant(),
                        attempt.parameters(Map.of("pipeline_type", pipelineType(definition))), null);
            }

            @Override public void failed(TapstateErrorCode code, Phase phase, PipelineResource definition) {
                var parameters = attempt.parameters(Map.of("pipeline_type", definition == null ? "draft" : pipelineType(definition)));
                if (ProductErrorModule.isRegistered(code.code())) parameters.put("error_code", code.code());
                parameters.put("failure_stage", phase.name().toLowerCase(Locale.ROOT));
                parameters.put("error_category", phase == Phase.REQUEST_VALIDATION ? "configuration" : "creation");
                parameters.put(DURATION, attempt.durationMs());
                submit("pipeline_create_failed", attempt.id, clock.instant(), parameters, null);
            }
        };
    }

    private final class ProductAttempt {
        private final String operationId;
        private final int retryCount;
        private final String actorId;
        private final String id = UUID.randomUUID().toString();
        private final Instant startedAt = clock.instant();
        private final long startedNanos = System.nanoTime();

        ProductAttempt(AnalyticsContext context) {
            var retry = context == null ? null : context.retry();
            operationId = retry == null ? UUID.randomUUID().toString() : retry.operationId().toString();
            retryCount = retry == null ? 0 : retry.retryCount();
            actorId = context == null ? null : context.actorId();
        }

        Map<String, Object> parameters(Map<String, Object> dimensions) {
            var params = new LinkedHashMap<>(dimensions);
            params.put("operation_id", operationId);
            params.put(ATTEMPT_ID, id);
            params.put("retry_count", retryCount);
            if (actorId != null) params.put(ACTOR, actorId);
            return params;
        }

        long durationMs() { return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos); }
    }

    PipelineOutcomeReceipts pipelineReceipts() {
        return transportAllowed ? new PipelineOutcomeReceipts(this, clock) : null;
    }

    static Map<String, Object> taskAttempt(PipelineRunAttempt attempt, Map<String, Object> dimensions, Instant failureAt) {
        if (attempt == null) return dimensions;
        var params = new LinkedHashMap<String, Object>();
        var planned = attempt.dimensions();
        if (planned.sourceType() != null) params.put("source_type", planned.sourceType());
        if (planned.connectorType() != null) params.put("connector_type", planned.connectorType());
        if (planned.pipelineType() != null) params.put("pipeline_type", planned.pipelineType());
        params.putAll(dimensions);
        params.put("operation_id", attempt.operationId().toString());
        params.put(ATTEMPT_ID, attempt.attemptId().toString());
        params.put("retry_count", attempt.retryCount());
        // A persisted attempt can be replayed after its user's consent was revoked.
        if (failureAt != null) {
            params.put(DURATION, failureAt.isBefore(attempt.startedAt()) ? 0L
                    : Duration.between(attempt.startedAt(), failureAt).toMillis());
        }
        return Map.copyOf(params);
    }

    // A delayed start result cannot establish the current identity grant.
    static Map<String, Object> startResult(PipelineRunAttempt attempt, Map<String, Object> dimensions, Instant at) {
        java.util.Objects.requireNonNull(attempt, "start result requires its accepted attempt");
        var parameters = new LinkedHashMap<>(taskAttempt(attempt, dimensions, at));
        if (at.isBefore(attempt.startedAt())) parameters.remove(DURATION);
        return startupParameters(attempt, parameters);
    }

    void task(String event, PipelineRunAttempt attempt, Instant at,
            Supplier<Map<String, Object>> parameters, Consumer<Delivery> receipt) {
        Supplier<Map<String, Object>> payload = "pipeline_run_start".equals(event)
                ? () -> startupParameters(attempt, parameters.get()) : parameters;
        submit(event, attempt.attemptId().toString(), at, payload, receipt);
    }

    private static Map<String, Object> startupParameters(PipelineRunAttempt attempt, Map<String, Object> parameters) {
        // The bit was persisted at the original Start. Replaying an older attempt does not upgrade its schema.
        var marked = new LinkedHashMap<>(parameters);
        if (attempt.tracksStartup()) marked.put(STARTUP_SCHEMA, "v1");
        else marked.remove(STARTUP_SCHEMA);
        return Map.copyOf(marked);
    }

    void pipeline(String event, PipelineIntentScope scope, long epoch, Instant at,
            Supplier<Map<String, Object>> parameters, Consumer<Delivery> receipt) {
        String occurrence = scope.cacheIncarnation() + "/" + scope.bindingVersion() + "/" + scope.stateGeneration()
                + "/" + epoch + "/" + scope.pipelineId();
        submit(event, occurrence, at, parameters, receipt);
    }

    private void submit(String event, String occurrence, Instant at, Map<String, Object> params, Consumer<Delivery> receipt) {
        submit(event, occurrence, at, () -> params, receipt);
    }

    private void submit(String event, String occurrence, Instant at, Supplier<Map<String, Object>> parameters,
            Consumer<Delivery> receipt) {
        if (!transportAllowed) return;
        try {
            sender.execute(() -> {
                Delivery delivery = Delivery.RETRYABLE;
                try {
                    var payload = parameters.get();
                    // Resolve the checkpoint's classification on the sender, never on the scheduler thread.
                    String wireEvent = "pipeline_run_failed".equals(event) && "starting".equals(payload.get("failure_phase"))
                            ? START_FAILED : event;
                    var wireOccurrence = START_FAILED.equals(wireEvent)
                            ? payload.getOrDefault(ATTEMPT_ID, occurrence).toString() : occurrence;
                    // Keep the opaque occurrence ID stable for unchanged events emitted by mixed runtime versions.
                    String keyNamespace = switch (wireEvent) {
                        case "pipeline_run_start" -> "task_run_start";
                        case "pipeline_run_completed" -> "task_run_success";
                        case "pipeline_run_failed", START_FAILED -> "task_run_failed";
                        default -> wireEvent;
                    };
                    String key = UUID.nameUUIDFromBytes((settings.clusterId() + "/" + keyNamespace + "/" + wireOccurrence)
                            .getBytes(StandardCharsets.UTF_8)).toString();
                    var body = new ClusterEventRequest().type("cluster.product." + wireEvent)
                            .severity(ClusterEventRequest.SeverityEnum.INFO).occurredAt(Date.from(at)).dedupeKey(key).payload(payload);
                    delivery = deliver(body, receipt != null);
                    if (delivery != Delivery.ACCEPTED) noteLoss(unconfirmed, "unconfirmed", event);
                } finally {
                    if (receipt != null) receipt.accept(delivery);
                }
            });
        } catch (RejectedExecutionException unavailable) {
            if (receipt != null) receipt.accept(Delivery.RETRYABLE);
            noteLoss(dropped, "queue rejected", event);
        }
    }

    private Delivery deliver(ClusterEventRequest body, boolean repeatable) {
        long deadline = System.nanoTime() + DELIVERY_TIMEOUT.toNanos();
        int attempts = repeatable ? CHECKPOINT_ATTEMPTS : ONE_SHOT_ATTEMPTS;
        try {
            for (int attempt = 0; attempt < attempts; attempt++) {
                // Checkpoint reads can try again later. A one-shot observation has no replay source.
                if (attempt == CHECKPOINT_ATTEMPTS) {
                    TimeUnit.NANOSECONDS.sleep(Math.min(ONE_SHOT_BACKOFF.toNanos(), deadline - System.nanoTime()));
                }
                long now = System.nanoTime();
                long remaining = deadline - now;
                if (remaining <= 0 || Thread.currentThread().isInterrupted()) return Delivery.RETRYABLE;
                if (confirmed(body, now + Math.min(remaining, ATTEMPT_TIMEOUT.toNanos()))) return Delivery.ACCEPTED;
            }
        } catch (ApiException finalResponse) {
            return finalResponse.getCode() >= 400 ? Delivery.PERMANENTLY_REJECTED : Delivery.RETRYABLE;
        } catch (InterruptedException stopping) {
            Thread.currentThread().interrupt();
        } catch (RejectedExecutionException stopping) {
            // The bounded I/O worker is no longer accepting calls.
        }
        return Delivery.RETRYABLE;
    }

    private boolean confirmed(ClusterEventRequest body, long deadline) throws ApiException, InterruptedException {
        var transport = HttpClients.custom().disableRedirectHandling().disableAutomaticRetries().build();
        activeTransport.set(transport);
        var request = new FutureTask<>(() -> {
            if (deadline - System.nanoTime() <= 0) return false;
            int millis = (int) ATTEMPT_TIMEOUT.toMillis();
            var client = new CloudAlertSdkChannel.BoundedApiClient(transport)
                    .setBasePath(settings.baseUrl().toString()).setConnectTimeout(millis).setReadTimeout(millis);
            var receipt = new C2ClusterEventsApi(client).ingestClusterEvent(settings.clusterId(), body, "Bearer " + settings.token());
            return CloudAlertSdkChannel.eventReceiptMatches(receipt, body, settings.clusterId());
        });
        try {
            transportWorker.execute(request);
            return request.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (TimeoutException unknownReceipt) {
            // The server may already have accepted the original occurrence.
            return false;
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof Error error) throw error;
            if (failure.getCause() instanceof ApiException response && endsImmediateRetries(response.getCode())) throw response;
            return false;
        } finally {
            request.cancel(true);
            abortActiveTransport();
            transportWorker.remove(request);
        }
    }

    private static boolean endsImmediateRetries(int status) {
        return status > 0 && status < 500 && status != 408 && status != 429;
    }

    private void abortActiveTransport() {
        var active = activeTransport.getAndSet(null);
        if (active != null) active.close(CloseMode.IMMEDIATE);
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
            sender.awaitTermination(DRAIN_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            int discarded = sender.shutdownNow().size();
            transportWorker.shutdownNow();
            abortActiveTransport();
            if (discarded > 0) LOG.warn("Cloud product sender stopped with {} queued outcomes", discarded);
        }
    }
}
