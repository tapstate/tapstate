package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.testsupport.RequiresDocker;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.assertj.core.api.Assertions.assertThat;

/** Smoke witness for multi-task full validation listing and safe close REST endpoints. */
@RequiresDocker
class ValidationMultiTaskApiIT {
    private static final String PIPELINE = "validation_multitask_flow";
    private static final Duration WAIT = Duration.ofSeconds(25);

    @Test @Timeout(150)
    void listsMultipleTasksAndClosesScheduledTaskWithStaleRevisionGuard() throws Exception {
        RealConnectorGate.require("mongodb");
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String targetName = "validation_mt_tgt_" + suffix;
        String targetUri = SharedMongo.replicaSetUrl(targetName);
        try (var storage = PreparedNativeStore.create()) {
            prepareValidation(storage);
            try (var server = InProcessServer.startPrepared(storage); var http = HttpClient.newHttpClient()) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                String sourceUri = storage.masterUri();
                try (var mongo = MongoClients.create(sourceUri)) {
                    mongo.getDatabase(storage.masterDatabase()).createCollection("orders");
                    mongo.getDatabase(targetName).createCollection("orders");
                }
                control.apply(Map.of(
                        "source.tap.yml", """
                                version: tapstate/v1
                                kind: source
                                id: mt_source
                                connector: mongodb
                                config: { isUri: true, uri: "%s" }
                                mode: snapshot
                                tables: [orders]
                                """.formatted(sourceUri),
                        "target.tap.yml", """
                                version: tapstate/v1
                                kind: source
                                id: mt_target
                                connector: mongodb
                                config: { isUri: true, uri: "%s" }
                                """.formatted(targetUri),
                        "pipeline.tap.yml", """
                                version: tapstate/v1
                                kind: pipeline
                                id: %s
                                source: mt_source
                                serve:
                                  from: [mt_source.orders]
                                  sync: [{id: out, source: mt_target, write_mode: upsert}]
                                """.formatted(PIPELINE)));

                String token = control.mintToken("write");
                URI endpoint = server.baseUrl();
                var savedA = saveCountTask(http, endpoint, token, "count_a", false);
                var savedB = saveCountTask(http, endpoint, token, "count_b", true);

                var activeList = send(http, endpoint, token, "GET",
                        "/api/pipelines/" + PIPELINE + "/validation-tasks?offset=0&limit=20&includeClosed=false", null);
                assertThat(activeList.statusCode()).isEqualTo(200);
                assertThat(activeList.headers().firstValue("Cache-Control")).contains("no-store");
                var activeBody = parse(activeList.body());
                assertThat(activeBody).containsEntry("total", "2");
                var activeItems = listOfMaps(activeBody.get("items"));
                assertThat(activeItems).hasSize(2);
                assertThat(activeItems.stream().map(row -> String.valueOf(((Map<?, ?>) row.get("task")).get("taskId"))).toList())
                        .containsExactly("count_a", "count_b");
                assertThat(activeItems.getFirst().get("latestReport")).isNull();

                String closeCommand = UUID.randomUUID().toString();
                var staleClose = send(http, endpoint, token, "POST", "/api/validation:close", Map.of(
                        "pipeline", PIPELINE,
                        "task", "count_b",
                        "taskGeneration", savedB.get("taskGeneration"),
                        "expectedRevision", "2",
                        "command", closeCommand));
                assertThat(staleClose.statusCode()).as(staleClose.body()).isEqualTo(409);
                assertThat(parse(staleClose.body())).containsEntry("outcome", "CONFLICT");

                var closed = send(http, endpoint, token, "POST", "/api/validation:close", Map.of(
                        "pipeline", PIPELINE,
                        "task", "count_b",
                        "taskGeneration", savedB.get("taskGeneration"),
                        "expectedRevision", "1",
                        "command", closeCommand));
                assertThat(closed.statusCode()).isEqualTo(200);
                assertThat(closed.headers().firstValue("Cache-Control")).contains("no-store");
                assertThat(parse(closed.body()))
                        .containsEntry("outcome", "CLOSED")
                        .containsEntry("closed", true)
                        .containsEntry("revision", "2");

                var alreadyClosed = send(http, endpoint, token, "POST", "/api/validation:close", Map.of(
                        "pipeline", PIPELINE,
                        "task", "count_b",
                        "taskGeneration", savedB.get("taskGeneration"),
                        "expectedRevision", "1",
                        "command", closeCommand));
                assertThat(alreadyClosed.statusCode()).isEqualTo(200);
                assertThat(parse(alreadyClosed.body())).containsEntry("outcome", "ALREADY_CLOSED");

                var afterActive = parse(send(http, endpoint, token, "GET",
                        "/api/pipelines/" + PIPELINE + "/validation-tasks?offset=0&limit=20&includeClosed=false", null).body());
                assertThat(afterActive).containsEntry("total", "1");
                assertThat(listOfMaps(afterActive.get("items")).stream()
                        .map(row -> String.valueOf(((Map<?, ?>) row.get("task")).get("taskId"))).toList())
                        .containsExactly("count_a");

                var afterAll = parse(send(http, endpoint, token, "GET",
                        "/api/pipelines/" + PIPELINE + "/validation-tasks?offset=0&limit=20&includeClosed=true", null).body());
                assertThat(afterAll).containsEntry("total", "2");
                var allItems = listOfMaps(afterAll.get("items"));
                assertThat(allItems).hasSize(2);
                assertThat(parseObject(allItems.getFirst().get("task")))
                        .containsEntry("taskGeneration", savedA.get("taskGeneration"));
                assertThat((Boolean) parseObject(allItems.getLast().get("task")).get("closed")).isTrue();
                assertThat((Boolean) parseObject(allItems.getLast().get("task")).get("scheduleEnabled")).isFalse();
            } finally {
                try (var mongo = MongoClients.create(targetUri)) {
                    mongo.getDatabase(targetName).drop();
                }
            }
        }
    }

    private static void prepareValidation(PreparedNativeStore storage) {
        var settings = new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5));
        var endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, storage.cacheUri(), storage.cacheDatabase(), null);
        try (var schema = MongoConfigurationDomain.prepareValidationSchema(settings, storage.clusterId(), UUID.randomUUID());
             var cache = MongoCacheDomain.connect(endpoint, Duration.ofSeconds(5), "validation-multitask-fixture")) {
            schema.prepareCache(cache);
            while (!schema.advance(20).ready()) { }
        }
        assertThat(MongoConfigurationDomain.prepareValidationAlerts(settings, storage.clusterId(),
                "installation", StorageBinding.Mode.OP, UUID.randomUUID()).ready()).isTrue();
    }

    private static Map<String, Object> saveCountTask(
            HttpClient http, URI endpoint, String token, String task, boolean scheduleEnabled) {
        var input = Map.of(
                "pipelineId", PIPELINE,
                "taskId", task,
                "expectedRevision", "0",
                "method", "COUNT",
                "inspectMetadata", false,
                "confirmations", Map.of(),
                "mappings", List.of(Map.of(
                        "mappingId", "orders",
                        "outputId", "out",
                        "sourceId", "mt_source",
                        "table", "orders")));
        var evaluated = send(http, endpoint, token, "POST", "/api/validation:evaluate", input);
        assertThat(evaluated.statusCode()).as(evaluated.body()).isEqualTo(200);
        var evaluatedBody = parse(evaluated.body());
        var savePayload = new java.util.LinkedHashMap<String, Object>();
        savePayload.put("input", input);
        savePayload.put("fingerprint", evaluatedBody.get("fingerprint"));
        savePayload.put("commandId", UUID.randomUUID().toString());
        savePayload.put("historyLimit", 10);
        savePayload.put("scheduleEnabled", scheduleEnabled);
        if (scheduleEnabled) {
            savePayload.put("schedule", Map.of(
                    "kind", "INTERVAL",
                    "every", "10",
                    "unit", "MINUTES",
                    "zoneId", "UTC",
                    "anchor", Instant.now().plusSeconds(3600).toString()));
        }
        var saved = send(http, endpoint, token, "POST", "/api/validation:save", savePayload);
        assertThat(saved.statusCode()).as(saved.body()).isEqualTo(200);
        var savedBody = parse(saved.body());
        assertThat(savedBody).containsEntry("outcome", "APPLIED");
        return savedBody;
    }

    private static HttpResponse<String> send(
            HttpClient http, URI endpoint, String token, String method, String path, Map<String, ?> body) {
        var builder = HttpRequest.newBuilder(endpoint.resolve(path))
                .header("Authorization", "Bearer " + token)
                .timeout(WAIT);
        if ("GET".equals(method)) {
            builder.GET();
        } else {
            builder.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(JsonWriter.write(body)));
        }
        try {
            return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parse(String json) {
        return (Map<String, Object>) JsonReader.parse(json);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parseObject(Object value) {
        return (Map<String, Object>) value;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> listOfMaps(Object value) {
        return (List<Map<String, Object>>) value;
    }
}
