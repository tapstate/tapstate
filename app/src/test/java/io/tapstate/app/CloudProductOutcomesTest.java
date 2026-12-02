package io.tapstate.app;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.tapstate.spi.store.ConnectionTestResult;
import io.tapstate.spi.store.PipelineIntentScope;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class CloudProductOutcomesTest {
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
                var data = java.util.Map.of("source", "cluster", "type", body.path("type").asText(), "schemaVersion", 1,
                        "id", "123456789012345678901234", "orgId", "123456789012345678901235",
                        "dedupeKey", body.path("dedupeKey").asText(), "payload", java.util.Map.of("clusterId", "012345678901234567890123"));
                var receipt = attempt == 3 ? java.util.Map.of("code", "error")
                        : java.util.Map.of("code", "ok", "data", data);
                var reply = json.writeValueAsBytes(receipt);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(status, reply.length);
                exchange.getResponseBody().write(reply);
            }
        });
        var settings = start(server);
        var time = Instant.parse("2026-01-01T00:00:00Z");
        try (var outcomes = new CloudProductOutcomes(CloudRuntimeSettings.resolve(settings))) {
            for (var outcome : ConnectionTestResult.Outcome.values()) {
                outcomes.connection(new ConnectionTestResult("private-source", "private-custom-connector",
                        outcome, List.of(), time.toEpochMilli()));
            }
            outcomes.created();
            var scope = new PipelineIntentScope(settings.getClusterId(), 1, "cache", "private-pipeline", 1);
            outcomes.pipeline("pipeline_activated", scope, 0, time);
            outcomes.pipeline("task_run_success", scope, 2, time);
            outcomes.pipeline("task_run_failed", scope, 3, time);
            outcomes.pipeline("task_run_success", scope, 4, time);
            var keys = new java.util.HashSet<String>();
            String previous = null;
            String previousEvent = null;
            for (String event : List.of("data_source_connection_success", "data_source_connection_success",
                    "data_source_connection_failed", "data_source_connection_failed", "pipeline_created", "pipeline_activated", "task_run_success",
                    "task_run_failed", "task_run_success")) {
                String wire = received.poll(12, TimeUnit.SECONDS);
                assertThat(wire).isNotNull().doesNotContain("private-", "test-token", settings.getClusterId());
                var body = json.readTree(wire);
                assertThat(body.path("type").asText()).isEqualTo("cluster.product." + event);
                if (event.startsWith("data_source")) assertThat(body.at("/payload/source_type").asText()).isEqualTo("other");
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

    @Test void warnsOnOverflowAndDrainsAcceptedWorkOnClose() throws Exception {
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
        log.addAppender(captured);
        try (var outcomes = new CloudProductOutcomes(CloudRuntimeSettings.resolve(start(server)), 1)) {
            outcomes.created();
            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
            outcomes.created();
            outcomes.created();
            assertThat(captured.list).extracting(ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage)
                    .contains("Cloud product outcome queue rejected (1 total, latest event pipeline_created)");
            var closer = Thread.startVirtualThread(outcomes::close);
            release.countDown();
            assertThat(closer.join(java.time.Duration.ofSeconds(12))).isTrue();
            assertThat(attempts.get()).isEqualTo(2);
        } finally {
            release.countDown();
            log.detachAppender(captured);
            server.stop(0);
        }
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
