package io.tapstate.app;

import io.tapstate.control.core.AnalyticsContext;
import io.tapstate.control.core.AnalyticsRetry;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hazelcast.core.HazelcastInstance;
import com.sun.net.httpserver.HttpServer;
import io.tapstate.adapters.pdk.ConnectorError;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ConnectionTestService;
import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.control.core.PipelineDraftService.FirstPublicationAttempt;
import io.tapstate.control.core.SourceConnectionResolver;
import io.tapstate.core.common.ConnectorErrorDefinitions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.runtime.scheduler.ScopedPipelineStateStore;
import io.tapstate.spi.store.ConnectionConfig;
import io.tapstate.spi.store.ConnectionTestResult;
import io.tapstate.spi.store.ConnectionTestResultStore;
import io.tapstate.spi.store.PipelineStoreViews;
import io.tapstate.spi.store.PipelineIntentScope;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CloudProductOutcomesTest {
    private static final PipelineResource PIPELINE = new PipelineResource("private-pipeline", null,
            List.of(SourceRef.bare("private-source")), null,
            new ViewBlock.Inline("private-view", FromRef.literal("private-source"), "id", null), null, null, null);

    @ParameterizedTest
    @CsvSource({"127.0.0.1,false", "localhost,false", "control-plane.invalid,false",
            "localhost,true", "control-plane.invalid,true"})
    void rejectsPlaintextBeforeLookingUpTheCredentialOrSubmittingWork(String host, boolean fixture) throws Exception {
        var requests = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                requests.incrementAndGet();
                exchange.sendResponseHeaders(403, -1);
            }
        });
        server.start();
        var settings = mock(CloudRuntimeSettings.class);
        when(settings.baseUrl()).thenReturn(URI.create("http://" + host + ":" + server.getAddress().getPort()));
        // A regression must fail locally before an SDK call can send a credential.
        when(settings.token()).thenThrow(new AssertionError("unexpected credential lookup"));
        try (var outcomes = fixture ? CloudProductOutcomes.loopbackFixture(settings, 8, Clock.systemUTC())
                : new CloudProductOutcomes(settings)) {
            outcomes.created(PIPELINE);
        } finally { server.stop(0); }
        verify(settings, never()).token();
        verify(settings, never()).clusterId();
        assertThat(requests.get()).isZero();
    }

    @Test void sendsSixOutcomesWithOriginalTimesAndReusesTheOccurrenceOnRetry() throws Exception {
        var received = new LinkedBlockingQueue<String>();
        var json = new ObjectMapper();
        var attempts = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/api/clusters/012345678901234567890123/events", exchange -> {
            try (exchange) {
                if (!"Bearer test-token".equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                    exchange.sendResponseHeaders(401, -1);
                    return;
                }
                String wire = new String(exchange.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
                received.add(wire);
                var body = json.readTree(wire);
                int attempt = attempts.incrementAndGet();
                int status = attempt == 1 ? 408 : 200;
                var receipt = attempt == 3 ? Map.of("code", "error") : validReceipt(body);
                var reply = json.writeValueAsBytes(receipt);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(status, reply.length);
                exchange.getResponseBody().write(reply);
            }
        });
        var settings = start(server);
        var time = Instant.now().minusSeconds(1).truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        try (var outcomes = CloudProductOutcomes.loopbackFixture(CloudRuntimeSettings.resolve(settings), 256, Clock.systemUTC())) {
            for (var outcome : ConnectionTestResult.Outcome.values()) {
                String connector = outcome == ConnectionTestResult.Outcome.PASSED ? "mongodb-atlas" : "private-custom-connector";
                outcomes.connection(new ConnectionTestResult("private-source", connector,
                        outcome, List.of(), time.toEpochMilli()));
            }
            outcomes.created(PIPELINE);
            var scope = new PipelineIntentScope(settings.getClusterId(), 1, "cache", "private-pipeline", 1);
            var receipts = outcomes.pipelineReceipts();
            receipts.activate(scope, time);
            receipts.terminal(scope, "pipeline_run_completed", 2, time, Map::of);
            receipts.terminal(scope, "pipeline_run_failed", 3, time, Map::of);
            receipts.terminal(scope, "pipeline_run_completed", 4, time, Map::of);
            var keys = new java.util.HashSet<String>();
            String previous = null;
            String previousEvent = null;
            for (String event : List.of("data_source_connection_success", "data_source_connection_success",
                    "data_source_connection_failed", "data_source_connection_failed", "pipeline_created", "pipeline_activated", "pipeline_run_completed",
                    "pipeline_run_failed", "pipeline_run_completed")) {
                String wire = received.poll(12, TimeUnit.SECONDS);
                assertThat(wire).isNotNull().doesNotContain("private-", "test-token", settings.getClusterId());
                var body = json.readTree(wire);
                assertThat(body.path("type").asText()).isEqualTo("cluster.product." + event);
                if (event.startsWith("pipeline_")) {
                    assertThat(body.at("/payload/amplitude_owner").isMissingNode()).isTrue();
                }
                if (event.equals("pipeline_created")) {
                    assertThat(body.at("/payload/pipeline_type").asText()).isEqualTo("view");
                }
                if (event.equals("data_source_connection_success")) {
                    assertThat(body.at("/payload/amplitude_owner").asText()).isEqualTo("cluster_console");
                    assertThat(body.at("/payload/source_type").asText()).isEqualTo("mongodb");
                    assertThat(body.at("/payload/connector_type").asText()).isEqualTo("mongodb-atlas");
                    assertThat(body.at("/payload/error_code").isMissingNode()).isTrue();
                } else if (event.equals("data_source_connection_failed")) {
                    assertThat(body.at("/payload/amplitude_owner").asText()).isEqualTo("cluster_console");
                    assertThat(body.at("/payload/source_type").asText()).isEqualTo("other");
                    assertThat(body.at("/payload/connector_type").asText()).isEqualTo("other");
                    assertThat(body.at("/payload/error_code").asText()).isEqualTo(ConnectorErrorDefinitions.TEST_FAILED.code());
                    assertThat(body.at("/payload/failure_stage").asText()).isEqualTo("connection_check");
                }
                if (!event.equals("pipeline_created")) {
                    assertThat(Instant.parse(body.path("occurredAt").asText())).isEqualTo(time);
                }
                String key = body.path("dedupeKey").asText();
                if (event.equals(previousEvent)) assertThat(key).isEqualTo(previous);
                else assertThat(keys.add(key)).isTrue();
                previous = key;
                previousEvent = event;
            }
        } finally { server.stop(0); }
    }

    @ParameterizedTest
    @CsvSource({"data_source_connection_success,503,true,3", "data_source_connection_failed,429,true,3",
            "pipeline_created,200,true,3", "pipeline_created,503,false,3", "pipeline_created,403,false,1"})
    void oneShotDeliveryKeepsTheOriginalRequestAcrossABoundedRetry(String event, int status,
            boolean recover, int expected) throws Exception {
        var json = new ObjectMapper();
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/api/clusters/012345678901234567890123/events", exchange -> {
            try (exchange) {
                var body = json.readTree(exchange.getRequestBody());
                requests.add(body);
                boolean accepted = recover && requests.size() == 3;
                var reply = json.writeValueAsBytes(accepted ? validReceipt(body) : Map.of("code", "unknown"));
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(accepted ? 200 : status, reply.length);
                exchange.getResponseBody().write(reply);
            }
        });
        var settings = CloudRuntimeSettings.resolve(start(server));
        var log = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(CloudProductOutcomes.class);
        var captured = new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
        captured.start();
        var previousLevel = log.getLevel();
        log.setLevel(ch.qos.logback.classic.Level.WARN);
        log.addAppender(captured);
        try {
            try (var outcomes = CloudProductOutcomes.loopbackFixture(settings, 2, Clock.systemUTC())) {
                if (event.equals("pipeline_created")) outcomes.created(PIPELINE);
                else outcomes.connection(new ConnectionTestResult("source", "mongodb",
                        event.endsWith("success") ? ConnectionTestResult.Outcome.PASSED : ConnectionTestResult.Outcome.FAILED,
                        List.of(), Instant.now().toEpochMilli()));
            }
            assertThat(requests).hasSize(expected).containsOnly(requests.getFirst());
            assertThat(requests.getFirst().path("type").asText()).isEqualTo("cluster.product." + event);
            assertThat(requests.getFirst().path("dedupeKey").asText()).isNotBlank();
            assertThat(requests.getFirst().path("occurredAt").asText()).isNotBlank();
            assertThat(captured.list.stream().filter(entry -> entry.getFormattedMessage().contains("outcome unconfirmed")).count())
                    .as("only a matching receipt confirms delivery").isEqualTo(recover ? 0L : 1L);
        } finally {
            log.detachAppender(captured);
            log.setLevel(previousLevel);
            captured.stop();
            server.stop(0);
        }
    }

    @Test void pairsPipelineCreationStartsWithConfirmedResultsWithoutProductIdentifiers() throws Exception {
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var server = recordingProductServer(requests);
        var settings = CloudRuntimeSettings.resolve(start(server));
        try {
            try (var outcomes = CloudProductOutcomes.loopbackFixture(settings, 8, Clock.systemUTC())) {
                var operation = java.util.UUID.randomUUID();
                outcomes.beginPipelineCreation(new AnalyticsRetry(operation, 0)).failed(PipelineDraftError.ARTIFACT_CONFLICT,
                        FirstPublicationAttempt.Phase.ARTIFACT_WRITE, PIPELINE);
                outcomes.beginPipelineCreation(new AnalyticsRetry(operation, 1)).created(PIPELINE);
            }
            assertThat(requests).extracting(event -> event.path("type").asText()).containsExactly(
                    "cluster.product.pipeline_create_start", "cluster.product.pipeline_create_failed",
                    "cluster.product.pipeline_create_start", "cluster.product.pipeline_created");
            var failed = requests.get(1).path("payload");
            var succeeded = requests.get(3).path("payload");
            for (int index : List.of(0, 2)) {
                var start = requests.get(index).path("payload");
                var terminal = requests.get(index + 1).path("payload");
                assertThat(start.path("amplitude_owner").asText()).isEqualTo("cluster_console");
                assertThat(terminal.path("amplitude_owner").asText()).isEqualTo("cluster_console");
                assertThat(start.get("operation_id")).isEqualTo(terminal.get("operation_id"));
                assertThat(start.get("attempt_id")).isEqualTo(terminal.get("attempt_id"));
                assertThat(start.get("attempt_id")).isNotEqualTo(start.get("operation_id"));
                assertThat(start.path("retry_count").asInt(-1)).isEqualTo(index / 2);
                assertThat(terminal.path("retry_count").asInt(-1)).isEqualTo(index / 2);
                assertThat(terminal.toString()).doesNotContain("private-", "test-token", settings.clusterId());
            }
            assertThat(failed.get("attempt_id")).isNotEqualTo(succeeded.get("attempt_id"));
            assertThat(failed.get("operation_id")).isEqualTo(succeeded.get("operation_id"));
            assertThat(failed.path("error_code").asText()).isEqualTo(PipelineDraftError.ARTIFACT_CONFLICT.code());
            assertThat(failed.path("failure_stage").asText()).isEqualTo("artifact_write");
            assertThat(failed.path("duration_ms").asLong(-1)).isNotNegative();
            assertThat(succeeded.path("pipeline_type").asText()).isEqualTo("view");
        } finally { server.stop(0); }
    }

    @Test void wireSeparatesStartFailureFromPostStartFailureAndRedactsDelayedStartIdentity() throws Exception {
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var server = recordingProductServer(requests);
        var settings = CloudRuntimeSettings.resolve(start(server));
        var now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        var first = io.tapstate.spi.store.PipelineRunAttempt.started(now.minusSeconds(1), null,
                io.tapstate.spi.store.PipelineRunAttempt.Dimensions.EMPTY, "67f123456789abcdef012345");
        var retry = io.tapstate.spi.store.PipelineRunAttempt.started(now, first,
                first.dimensions(), first.analyticsActorId());
        try {
            try (var outcomes = CloudProductOutcomes.loopbackFixture(settings, 16, Clock.fixed(now, ZoneOffset.UTC))) {
                var receipts = outcomes.pipelineReceipts();
                var scope = new PipelineIntentScope(settings.clusterId(), 1, "cache", "private-pipeline", 1);
                receipts.start(scope, first, Map.of());
                receipts.terminal(scope, "pipeline_run_failed", 1, now,
                        () -> CloudProductOutcomes.startResult(first, Map.of("failure_phase", "starting"), now));
                receipts.start(scope, retry, Map.of());
                receipts.startedRunning(scope, retry, now.plusSeconds(1), Map.of());
                receipts.startedRunning(scope, retry, now.plusSeconds(2), Map.of());
                receipts.terminal(scope, "pipeline_run_failed", 2, now.plusSeconds(2),
                        () -> CloudProductOutcomes.taskAttempt(retry, Map.of("failure_phase", "running"), now.plusSeconds(2)));
            }
            assertThat(requests).extracting(x -> x.path("type").asText()).containsExactly(
                    "cluster.product.pipeline_run_start", "cluster.product.pipeline_start_failed",
                    "cluster.product.pipeline_run_start", "cluster.product.pipeline_start_success", "cluster.product.pipeline_run_failed");
            var previousKey = java.util.UUID.nameUUIDFromBytes((settings.clusterId()
                    + "/task_run_failed/cache/1/1/1/private-pipeline").getBytes(java.nio.charset.StandardCharsets.UTF_8));
            assertThat(requests.get(1).path("dedupeKey").asText()).isEqualTo(previousKey.toString());
            assertThat(requests.get(1).at("/payload/attempt_id").asText()).isEqualTo(first.attemptId().toString());
            assertThat(requests.get(3).at("/payload/attempt_id").asText()).isEqualTo(retry.attemptId().toString());
            assertThat(requests.get(3).at("/payload/duration_ms").asLong()).isEqualTo(1000);
            for (int i : List.of(0, 1, 2, 3)) assertThat(requests.get(i).at("/payload/startup_outcome_schema").asText()).isEqualTo("v1");
            assertThat(requests.get(4).at("/payload/startup_outcome_schema").isMissingNode()).isTrue();
            assertThat(requests.get(1).at("/payload/analytics_actor_id").isMissingNode()).isTrue();
            assertThat(requests.get(3).at("/payload/analytics_actor_id").isMissingNode()).isTrue();
        } finally { server.stop(0); }
    }

    @Test void upgradingTheEmitterDoesNotMarkHistoricalAttemptsAsHavingStartupResults() throws Exception {
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var server = recordingProductServer(requests);
        var settings = CloudRuntimeSettings.resolve(start(server));
        var at = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        var original = io.tapstate.spi.store.PipelineRunAttempt.started(at, null);
        var legacy = new io.tapstate.spi.store.PipelineRunAttempt(original.operationId(), original.attemptId(),
                0, at, false, original.dimensions(), null, false);
        try {
            try (var outcomes = CloudProductOutcomes.loopbackFixture(settings, 8, Clock.fixed(at, ZoneOffset.UTC))) {
                var receipts = outcomes.pipelineReceipts();
                var scope = new PipelineIntentScope(settings.clusterId(), 1, "cache", "orders", 1);
                receipts.start(scope, legacy, Map.of());
                receipts.startedRunning(scope, legacy, at, Map.of());
                receipts.terminal(scope, "pipeline_run_failed", 1, at, () -> Map.of("failure_phase", "unknown"));
            }
            assertThat(requests).hasSize(3).allSatisfy(e ->
                    assertThat(e.at("/payload/startup_outcome_schema").isMissingNode()).isTrue());
            assertThat(CloudProductOutcomes.startResult(original, Map.of(), at.minusSeconds(1)))
                    .doesNotContainKey("duration_ms");
            Map<String, Object> emptyDimensions = Map.of();
            assertThatThrownBy(() -> CloudProductOutcomes.startResult(null, emptyDimensions, at))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("accepted attempt");
        } finally { server.stop(0); }
    }

    @Test void pairsConnectionStartsWithConfirmedTimeoutAndOtherResults() throws Exception {
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var server = recordingProductServer(requests);
        var settings = CloudRuntimeSettings.resolve(start(server));
        var testedAt = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        var clock = Clock.fixed(testedAt.minusSeconds(1), ZoneOffset.UTC);
        try {
            try (var outcomes = CloudProductOutcomes.loopbackFixture(settings, 8, clock)) {
                outcomes.beginConnectionTest("mongodb-atlas", null).completed(new ConnectionTestResult("private-source", "mongodb-atlas",
                        ConnectionTestResult.Outcome.PASSED, List.of(), testedAt.toEpochMilli()));
                var operation = java.util.UUID.randomUUID();
                int retries = 0;
                for (String reason : List.of("3s", "cancelled")) {
                    outcomes.beginConnectionTest("private-connector", new AnalyticsRetry(operation, retries++)).refused(new TapstateException(ConnectorError.TEST_TIMEOUT,
                            Map.of("connector", "private-connector", "timeout", reason), null));
                }
            }
            assertThat(requests).extracting(event -> event.path("type").asText()).containsExactly(
                    "cluster.product.data_source_connection_start", "cluster.product.data_source_connection_success",
                    "cluster.product.data_source_connection_start", "cluster.product.data_source_connection_failed",
                    "cluster.product.data_source_connection_start", "cluster.product.data_source_connection_failed");
            for (int index : List.of(0, 2, 4)) {
                var start = requests.get(index).path("payload");
                var outcome = requests.get(index + 1).path("payload");
                for (String key : List.of("operation_id", "attempt_id", "retry_count", "source_type", "connector_type", "amplitude_owner")) {
                    assertThat(start.get(key)).isNotNull().isEqualTo(outcome.get(key));
                }
                assertThat(start.path("amplitude_owner").asText()).isEqualTo("cluster_console");
                assertThat(outcome.toString()).doesNotContain("private-", settings.clusterId());
            }
            assertThat(Instant.parse(requests.get(1).path("occurredAt").asText())).isEqualTo(testedAt);
            assertThat(requests.get(3).at("/payload/error_category").asText()).isEqualTo("timeout");
            assertThat(requests.get(3).at("/payload/failure_stage").asText()).isEqualTo("connection_check");
            assertThat(requests.get(3).at("/payload/duration_ms").asLong(-1)).isNotNegative();
            assertThat(requests.get(5).at("/payload/error_category").asText()).isEqualTo("connection_check");
            assertThat(requests.get(5).at("/payload/operation_id")).isEqualTo(requests.get(3).at("/payload/operation_id"));
            assertThat(requests.get(5).at("/payload/attempt_id")).isNotEqualTo(requests.get(3).at("/payload/attempt_id"));
            assertThat(requests.get(5).at("/payload/retry_count").asInt(-1)).isOne();
        } finally { server.stop(0); }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void recordsAnUnexpectedProbeFailureWithoutChangingTheException(boolean managed) throws Exception {
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var server = recordingProductServer(requests);
        var settings = CloudRuntimeSettings.resolve(start(server));
        var defect = new IllegalStateException("private-probe-message");
        var observer = new ConnectionTestService.Observer() {
            @Override public boolean manages(ConnectionConfig config) { return managed; }
            @Override public ConnectionTestService.Attempt begin(ConnectionConfig config) {
                return ConnectionTestService.Attempt.NONE;
            }
        };
        try {
            try (var outcomes = CloudProductOutcomes.loopbackFixture(settings, 8, Clock.systemUTC())) {
                var service = new ConnectionTestService(config -> { throw defect; },
                        mock(ConnectionTestResultStore.class), new AuditGate(ignored -> {}, Clock.systemUTC()), null,
                        SourceConnectionResolver.forAdHocConnections(), observer)
                        .onRequestedTest(outcomes::beginConnectionTest);
                assertThatThrownBy(() -> service.testDataSource("private-source", "mongodb", Map.of(), "operator"))
                        .isSameAs(defect);
            }
            assertThat(requests).extracting(event -> event.path("type").asText()).containsExactly(
                    "cluster.product.data_source_connection_start", "cluster.product.data_source_connection_failed");
            var start = requests.get(0).path("payload");
            var failure = requests.get(1).path("payload");
            assertThat(failure.get("operation_id")).isNotNull().isEqualTo(start.get("operation_id"));
            assertThat(failure.get("attempt_id")).isNotNull().isEqualTo(start.get("attempt_id"));
            assertThat(failure.path("error_code").asText()).isEqualTo(ConnectorErrorDefinitions.TEST_FAILED.code());
            assertThat(failure.path("error_category").asText()).isEqualTo("connection_check");
            assertThat(failure.toString()).doesNotContain("private-probe-message", "private-source");
        } finally { server.stop(0); }
    }

    private static HttpServer recordingProductServer(List<JsonNode> requests) throws IOException {
        var json = new ObjectMapper();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/api/clusters/012345678901234567890123/events", exchange -> {
            try (exchange) {
                var body = json.readTree(exchange.getRequestBody());
                requests.add(body);
                var reply = json.writeValueAsBytes(validReceipt(body));
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, reply.length);
                exchange.getResponseBody().write(reply);
            }
        });
        return server;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shutdownBoundsSlowReceiptsAndDrainsQueuedWorkWhileTimeRemains(boolean recover) throws Exception {
        var json = new ObjectMapper();
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var entered = new CountDownLatch(1);
        var released = new CountDownLatch(1);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        try (var peers = Executors.newVirtualThreadPerTaskExecutor()) {
            server.setExecutor(peers);
            server.createContext("/v1/api/clusters/012345678901234567890123/events", exchange -> {
                try (exchange) {
                    var body = json.readTree(exchange.getRequestBody());
                    requests.add(body);
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, 0);
                    entered.countDown();
                    if (recover && requests.size() >= 3) {
                        exchange.getResponseBody().write(json.writeValueAsBytes(validReceipt(body)));
                    } else {
                        // Regular body bytes keep a socket read timeout from bounding the whole receipt.
                        do {
                            exchange.getResponseBody().write(' ');
                            exchange.getResponseBody().flush();
                        } while (!released.await(100, TimeUnit.MILLISECONDS));
                    }
                } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            });
            var settings = CloudRuntimeSettings.resolve(start(server));
            try (var outcomes = CloudProductOutcomes.loopbackFixture(settings, 8, Clock.systemUTC())) {
                outcomes.created(PIPELINE);
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                int queued = recover ? 1 : 8;
                for (int i = 0; i < queued; i++) outcomes.created(PIPELINE);
                var closer = Thread.startVirtualThread(outcomes::close);
                assertThat(closer.join(Duration.ofSeconds(10))).as("sender must fit within container grace").isTrue();
                var keys = requests.stream().map(body -> body.path("dedupeKey").asText()).toList();
                if (recover) {
                    assertThat(requests).hasSize(4);
                    assertThat(requests.subList(0, 3)).containsOnly(requests.getFirst());
                    assertThat(keys.get(3)).isNotEqualTo(keys.getFirst());
                } else {
                    assertThat(keys.stream().distinct().count()).as("bounded drain leaves excess work unsent")
                            .isBetween(1L, 2L);
                }
            } finally {
                released.countDown();
                server.stop(0);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void overflowAndShutdownRespectTheRemainingDrainTime(boolean interrupted) throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var attempts = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/api/clusters/012345678901234567890123/events", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                attempts.incrementAndGet();
                entered.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                exchange.sendResponseHeaders(400, -1);
            }
        });
        var log = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(CloudProductOutcomes.class);
        var captured = new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
        captured.start();
        var previousLevel = log.getLevel();
        log.setLevel(ch.qos.logback.classic.Level.WARN);
        log.addAppender(captured);
        try (var outcomes = CloudProductOutcomes.loopbackFixture(CloudRuntimeSettings.resolve(start(server)), 1, Clock.systemUTC())) {
            outcomes.created(PIPELINE);
            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
            outcomes.created(PIPELINE);
            outcomes.created(PIPELINE);
            assertThat(captured.list).extracting(ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage)
                    .contains("Cloud product outcome queue rejected (1 total, latest event pipeline_created)");
            var interruptedAfterClose = new AtomicBoolean();
            var closer = Thread.startVirtualThread(() -> {
                if (interrupted) Thread.currentThread().interrupt();
                outcomes.close();
                interruptedAfterClose.set(Thread.currentThread().isInterrupted());
            });
            if (interrupted) {
                // An interrupted close must finish before the blocked peer is released.
                assertThat(closer.join(Duration.ofSeconds(2))).isTrue();
            }
            release.countDown();
            assertThat(closer.join(Duration.ofSeconds(10))).isTrue();
            assertThat(interruptedAfterClose.get()).isEqualTo(interrupted);
            assertThat(attempts.get()).isEqualTo(interrupted ? 1 : 2);
        } finally {
            release.countDown();
            log.detachAppender(captured);
            log.setLevel(previousLevel);
            captured.stop();
            server.stop(0);
        }
    }

    @ParameterizedTest
    @CsvSource({"400,1,1", "403,1,1", "408,2,3", "429,2,3", "503,2,3", "200,2,3"})
    void terminalCheckpointReadsRespectTheDeliveryResult(int initialStatus, int initialAttempts, int totalAttempts) throws Exception {
        var json = new ObjectMapper();
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var accepting = new AtomicBoolean();
        var processed = new Semaphore(0);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/api/clusters/012345678901234567890123/events", exchange -> {
            try (exchange) {
                var body = json.readTree(exchange.getRequestBody());
                boolean marker = "cluster.product.pipeline_created".equals(body.path("type").asText());
                boolean accept = marker || accepting.get();
                if (!marker) requests.add(body);
                var reply = json.writeValueAsBytes(accept ? validReceipt(body) : Map.of("code", "unknown"));
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(accept ? 200 : initialStatus, reply.length);
                exchange.getResponseBody().write(reply);
                if (marker) processed.release();
            }
        });
        var settings = CloudRuntimeSettings.resolve(start(server));
        var scope = new PipelineIntentScope(settings.clusterId(), 1, "cache", "orders", 1);
        var at = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        var now = new AtomicReference<>(at);
        var clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(call -> now.get());
        var states = new InMemoryStateStore();
        states.create(scope.pipelineId(), StateJson.of(PipelineState.COMPLETED), at);
        var views = mock(PipelineStoreViews.class);
        when(views.pipelineStates(scope)).thenReturn(states);
        var store = new ScopedPipelineStateStore(scope, () -> null, views, () -> {});
        var member = mock(HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
        try (var outcomes = CloudProductOutcomes.loopbackFixture(settings, 8, clock);
             var publisher = new NativePipelineRunProgressPublisher(mock(), mock(), mock(), () -> {}, member, mock())
                     .withOutcomes(outcomes.pipelineReceipts())) {
            publisher.observeTransitions(scope, store);
            rereadCheckpoint(store, scope, outcomes, processed);
            assertThat(requests).hasSize(initialAttempts);
            accepting.set(true);
            now.set(at.plusSeconds(29));
            rereadCheckpoint(store, scope, outcomes, processed);
            assertThat(requests).hasSize(initialAttempts);
            now.set(at.plusSeconds(30));
            rereadCheckpoint(store, scope, outcomes, processed);
            assertThat(requests).hasSize(totalAttempts);
            now.set(at.plusSeconds(3600));
            rereadCheckpoint(store, scope, outcomes, processed);
            assertThat(requests).hasSize(totalAttempts).containsOnly(requests.getFirst());
            assertThat(requests.getFirst().path("dedupeKey").asText()).isNotBlank();
            assertThat(Instant.parse(requests.getFirst().path("occurredAt").asText())).isEqualTo(at);
        } finally { server.stop(0); }
    }

    @Test void aScanRetriesTheOriginalActivationAfterAnAmbiguousReceiptWithoutANewRunningSignal() throws Exception {
        var json = new ObjectMapper();
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var counted = ConcurrentHashMap.<String>newKeySet();
        var processed = new Semaphore(0);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/api/clusters/012345678901234567890123/events", exchange -> {
            try (exchange) {
                var body = json.readTree(exchange.getRequestBody());
                boolean marker = "cluster.product.pipeline_created".equals(body.path("type").asText());
                if (!marker) {
                    requests.add(body);
                    counted.add(body.path("dedupeKey").asText());
                }
                boolean confirm = marker || requests.size() >= 3;
                var reply = json.writeValueAsBytes(confirm ? validReceipt(body) : Map.of("code", "unknown"));
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(!marker && requests.size() == 2 ? 503 : 200, reply.length);
                exchange.getResponseBody().write(reply);
                if (marker) processed.release();
            }
        });
        var settings = CloudRuntimeSettings.resolve(start(server));
        var scope = new PipelineIntentScope(settings.clusterId(), 1, "cache", "orders", 1);
        var at = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        var now = new AtomicReference<>(at);
        var clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(call -> now.get());
        var member = mock(HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
        var desired = new InMemoryDesiredStore();
        desired.save(new io.tapstate.core.lifecycle.DesiredState(scope.pipelineId(), PipelineState.RUNNING, "rev-1"));
        var ownership = mock(PipelineActuationOwnership.class);
        when(ownership.permit(scope.pipelineId())).thenReturn(PipelineActuationOwnership.Permit.denied());
        try (var outcomes = CloudProductOutcomes.loopbackFixture(settings, 8, clock);
             var publisher = new NativePipelineRunProgressPublisher(mock(), mock(), mock(), () -> {}, member, mock());
             var driver = new ConvergenceDriver(mock(), desired, mock(), () -> true, ownership)
                     .withRunProgress(publisher)) {
            var receipts = outcomes.pipelineReceipts();
            publisher.withOutcomes(receipts);
            receipts.activate(scope, at);
            awaitSender(outcomes, processed);
            assertThat(requests).hasSize(2);
            now.set(at.plusSeconds(29));
            driver.reconcile();
            awaitSender(outcomes, processed);
            assertThat(requests).hasSize(2);
            now.set(at.plusSeconds(30));
            driver.reconcile();
            awaitSender(outcomes, processed);
            assertThat(requests).hasSize(3).containsOnly(requests.getFirst());
            now.set(at.plusSeconds(3600));
            receipts.activate(scope, now.get());
            driver.reconcile();
            awaitSender(outcomes, processed);
            assertThat(requests).hasSize(3).containsOnly(requests.getFirst());
            assertThat(Instant.parse(requests.getFirst().path("occurredAt").asText())).isEqualTo(at);
            assertThat(counted).hasSize(1);
        } finally { server.stop(0); }
    }

    @Test void keepsRequestConsentOutOfPersistedRunAttempts() throws Exception {
        var received = new LinkedBlockingQueue<JsonNode>();
        var json = new ObjectMapper();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/api/clusters/012345678901234567890123/events", exchange -> {
            try (exchange) {
                var body = json.readTree(exchange.getRequestBody());
                received.add(body);
                var reply = json.writeValueAsBytes(validReceipt(body));
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, reply.length);
                exchange.getResponseBody().write(reply);
            }
        });
        var settings = CloudRuntimeSettings.resolve(start(server));
        var actorId = "67f123456789abcdef012345";
        var at = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        try (var outcomes = CloudProductOutcomes.loopbackFixture(settings, 32, Clock.fixed(at, ZoneOffset.UTC))) {
            var connection = outcomes.beginConnectionTestWithContext("mongodb", AnalyticsContext.of(null, actorId));
            connection.completed(new ConnectionTestResult("src", "mongodb",
                    ConnectionTestResult.Outcome.PASSED, List.of(), at.toEpochMilli()));

            var creation = outcomes.beginPipelineCreationWithContext(AnalyticsContext.of(null, actorId), PIPELINE);
            creation.created(PIPELINE);

            var attempt = io.tapstate.spi.store.PipelineRunAttempt.started(at, null,
                    new io.tapstate.spi.store.PipelineRunAttempt.Dimensions("mongodb", "mongodb", "view"), actorId);
            assertThat(CloudProductOutcomes.taskAttempt(attempt, Map.of(), null))
                    .doesNotContainKey("analytics_actor_id");
            var unconsentedAttempt = io.tapstate.spi.store.PipelineRunAttempt.started(at, null,
                    io.tapstate.spi.store.PipelineRunAttempt.Dimensions.EMPTY, null);
            assertThat(CloudProductOutcomes.taskAttempt(unconsentedAttempt, Map.of(), null))
                    .doesNotContainKey("analytics_actor_id");

            var events = new java.util.HashMap<String, JsonNode>();
            for (int i = 0; i < 4; i++) {
                JsonNode event = received.poll(5, TimeUnit.SECONDS);
                assertThat(event).isNotNull();
                events.put(event.path("type").asText(), event);
            }
            for (String type : List.of("cluster.product.data_source_connection_start",
                    "cluster.product.data_source_connection_success",
                    "cluster.product.pipeline_create_start",
                    "cluster.product.pipeline_created")) {
                assertThat(events.get(type).at("/payload/analytics_actor_id").asText()).isEqualTo(actorId);
            }
        } finally {
            server.stop(0);
        }
    }

    private static void rereadCheckpoint(ScopedPipelineStateStore store, PipelineIntentScope scope,
            CloudProductOutcomes outcomes, Semaphore processed) throws InterruptedException {
        store.read(scope.pipelineId()).orElseThrow();
        awaitSender(outcomes, processed);
    }

    private static void awaitSender(CloudProductOutcomes outcomes, Semaphore processed) throws InterruptedException {
        // The single sender handles this marker after it finishes any delivery triggered by the read.
        outcomes.created(PIPELINE);
        assertThat(processed.tryAcquire(5, TimeUnit.SECONDS)).isTrue();
    }

    private static Map<String, Object> validReceipt(JsonNode body) {
        return Map.of("code", "ok", "data", Map.of("source", "cluster", "type", body.path("type").asText(),
                "schemaVersion", 1, "id", "123456789012345678901234", "orgId", "123456789012345678901235",
                "dedupeKey", body.path("dedupeKey").asText(), "payload", Map.of("clusterId", "012345678901234567890123")));
    }

    private static CloudProperties start(HttpServer server) throws Exception {
        server.createContext("/ready", exchange -> {
            try (exchange) { exchange.sendResponseHeaders(204, -1); }
        });
        server.start();
        var settings = new CloudProperties();
        settings.setBaseUrl("http://127.0.0.1:" + server.getAddress().getPort());
        settings.setToken("test-token");
        settings.setClusterId("012345678901234567890123");
        settings.setAtlasUri("mongodb://localhost/test");
        try (var readiness = java.net.http.HttpClient.newHttpClient()) {
            var ready = java.net.http.HttpRequest.newBuilder(java.net.URI.create(settings.getBaseUrl() + "/ready"))
                    .timeout(java.time.Duration.ofSeconds(20)).build();
            assertThat(readiness.send(ready, java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(204);
        }
        return settings;
    }
}
