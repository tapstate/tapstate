package io.tapstate.mcp;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.tapstate.control.client.HttpControlClient;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.Operation;
import io.tapstate.control.core.Scope;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.mcpcore.McpResult;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

class McpOperationExecutorTest {

    @Test
    void pipelinePreviewAggregatesNdjsonStreamResolvesAppliedPipelinesAndNeverExpandsDraftEnvVars() throws Exception {
        List<String> paths = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Map<?, ?>> lastPosted = new AtomicReference<>();
        AtomicReference<String> mode = new AtomicReference<>("success");
        HttpServer server = server(exchange -> {
            String path = exchange.getRequestURI().getPath();
            paths.add(exchange.getRequestMethod() + " " + path);
            if ("GET".equals(exchange.getRequestMethod()) && "/api/artifacts/applied_orders".equals(path)) {
                answer(exchange, 200, """
                        {"id":"applied_orders","kind":"pipeline","canonicalForm":"version: tapstate/v1\\nkind: pipeline\\nid: applied_orders\\n","contentHash":"abc"}
                        """);
                return;
            }
            if ("GET".equals(exchange.getRequestMethod()) && "/api/artifacts/not_a_pipeline".equals(path)) {
                answer(exchange, 200, """
                        {"id":"not_a_pipeline","kind":"source","canonicalForm":"version: tapstate/v1\\nkind: source\\nid: not_a_pipeline\\n","contentHash":"abc"}
                        """);
                return;
            }
            if ("GET".equals(exchange.getRequestMethod()) && "/api/artifacts/missing_pipeline".equals(path)) {
                answer(exchange, 404, "");
                return;
            }
            if ("POST".equals(exchange.getRequestMethod()) && "/api/artifacts:preview".equals(path)) {
                assertThat(exchange.getRequestHeaders().getFirst("Accept"))
                        .contains("application/x-ndjson");
                lastPosted.set((Map<?, ?>) JsonReader.parse(
                        new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
                String ndjson = switch (mode.get()) {
                    case "failed" -> """
                            {"runId":"run-2","candidateHash":"hash-2","seq":0,"kind":"run.accepted","payload":{"pipelineId":"orders","rootLimit":5,"consistency":"best-effort"}}
                            {"runId":"run-2","candidateHash":"hash-2","seq":1,"kind":"run.failed","payload":{"code":"TS0140099","reason":"Preview refused safely","solution":"Join on the parent's key.","params":{"pipeline":"orders"}}}
                            """;
                    case "truncated" -> """
                            {"runId":"run-3","candidateHash":"hash-3","seq":0,"kind":"run.accepted","payload":{"pipelineId":"orders","rootLimit":5,"consistency":"best-effort"}}
                            """;
                    default -> """
                            {"runId":"run-1","candidateHash":"hash-1","seq":0,"kind":"run.accepted","payload":{"pipelineId":"orders","rootLimit":5,"consistency":"best-effort"}}
                            {"runId":"run-1","candidateHash":"hash-1","seq":1,"kind":"compile.completed","payload":{"candidateHash":"hash-1","executionSpec":{"outputId":"orders_view","outputKind":"view","rootLimit":5,"consistency":"best-effort","pipeline":{"huge":"omitted"}}}}
                            {"runId":"run-1","candidateHash":"hash-1","seq":2,"kind":"identity.completed","payload":{"targets":[{"table":"orders_view"}]}}
                            {"runId":"run-1","candidateHash":"hash-1","seq":3,"kind":"sample.completed","payload":{"sampleId":"s-1","complete":true,"cacheHit":false,"rootRows":1,"inputRows":1}}
                            {"runId":"run-1","candidateHash":"hash-1","seq":4,"kind":"step.completed","payload":{"nodeId":"filter_paid","inputRows":1,"outputRows":1,"samples":[{"id":1}]}}
                            {"runId":"run-1","candidateHash":"hash-1","seq":5,"kind":"result.completed","payload":{"format":"logical-json","documents":[{"id":1,"total":42}],"logicalDocuments":[{"id":1,"total":42}],"complete":true,"rowCount":1,"rootRows":1,"truncated":false}}
                            {"runId":"run-1","candidateHash":"hash-1","seq":6,"kind":"run.completed","payload":{"rowCount":1}}
                            """;
                };
                byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/x-ndjson");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
                return;
            }
            answer(exchange, 404, "{}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of("SECRET_TOKEN", "do-not-expand"), client);

            // Explicit drafts: aggregates NDJSON events and leaves ${SECRET_TOKEN} unexpanded.
            McpResult explicit = executor.execute(ControlOperations.PIPELINE_PREVIEW, Map.of(
                    "pipelineId", "orders",
                    "outputId", "orders_view",
                    "rootLimit", 5,
                    "sampleId", "s-1",
                    "drafts", List.of(Map.of("source", "p.tap.yml", "content", "expr: \"${SECRET_TOKEN}\""))));
            assertThat(explicit.error()).isFalse();
            assertThat(explicit.body())
                    .containsEntry("status", "completed")
                    .containsEntry("runId", "run-1")
                    .containsEntry("pipelineId", "orders")
                    .containsEntry("candidateHash", "hash-1")
                    .containsEntry("outputId", "orders_view")
                    .containsEntry("outputKind", "view")
                    .containsEntry("rootLimit", 5)
                    .containsEntry("consistency", "best-effort")
                    .containsEntry("rowCount", 1L);
            assertThat((List<?>) explicit.body().get("steps")).hasSize(1);
            assertThat((List<?>) explicit.body().get("identities")).hasSize(1);
            assertThat(((Map<?, ?>) explicit.body().get("result")).get("documents"))
                    .isEqualTo(List.of(Map.of("id", 1L, "total", 42L)));
            assertThat(JsonWriter.write(explicit.body())).doesNotContain("do-not-expand", "omitted");
            List<?> sentDrafts = (List<?>) lastPosted.get().get("drafts");
            assertThat(((Map<?, ?>) sentDrafts.getFirst()).get("content")).isEqualTo("expr: \"${SECRET_TOKEN}\"");

            // Omitted drafts: resolves applied Pipeline via GET /api/artifacts/{pipelineId}.
            McpResult applied = executor.execute(ControlOperations.PIPELINE_PREVIEW,
                    Map.of("pipelineId", "applied_orders", "rootLimit", 5));
            assertThat(applied.error()).isFalse();
            assertThat(paths).contains("GET /api/artifacts/applied_orders", "POST /api/artifacts:preview");

            // Missing applied Pipeline or non-pipeline resource returns clean coded MALFORMED_REQUEST.
            McpResult missing = executor.execute(ControlOperations.PIPELINE_PREVIEW,
                    Map.of("pipelineId", "missing_pipeline"));
            assertThat(missing.error()).isTrue();
            assertThat(missing.body()).containsEntry("code", "TS0210001");

            McpResult wrongKind = executor.execute(ControlOperations.PIPELINE_PREVIEW,
                    Map.of("pipelineId", "not_a_pipeline"));
            assertThat(wrongKind.error()).isTrue();
            assertThat(wrongKind.body()).containsEntry("code", "TS0210001");

            // run.failed terminal event becomes isError=true with coded payload.
            mode.set("failed");
            McpResult failed = executor.execute(ControlOperations.PIPELINE_PREVIEW, Map.of(
                    "pipelineId", "orders",
                    "drafts", List.of(Map.of("content", "kind: pipeline"))));
            assertThat(failed.error()).isTrue();
            assertThat(failed.body())
                    .containsEntry("code", "TS0140099")
                    .containsEntry("message", "Preview refused safely")
                    .containsEntry("solution", "Join on the parent's key.")
                    .containsEntry("runId", "run-2");

            // Missing terminal event fails closed with INVALID_SERVER_RESPONSE.
            mode.set("truncated");
            McpResult truncated = executor.execute(ControlOperations.PIPELINE_PREVIEW, Map.of(
                    "pipelineId", "orders",
                    "drafts", List.of(Map.of("content", "kind: pipeline"))));
            assertThat(truncated.error()).isTrue();
            assertThat(truncated.body()).containsEntry("code", "TS0260003");

            // Invalid arguments are refused locally with MALFORMED_REQUEST.
            assertThat(executor.execute(ControlOperations.PIPELINE_PREVIEW,
                    Map.of("pipelineId", "orders", "unknown", true)).body()).containsEntry("code", "TS0210001");
            assertThat(executor.execute(ControlOperations.PIPELINE_PREVIEW,
                    Map.of("pipelineId", "orders", "rootLimit", 0)).body()).containsEntry("code", "TS0210001");
            assertThat(executor.execute(ControlOperations.PIPELINE_PREVIEW,
                    Map.of("pipelineId", "orders", "rootLimit", 101)).body()).containsEntry("code", "TS0210001");
            assertThat(executor.execute(ControlOperations.PIPELINE_PREVIEW,
                    Map.of("pipelineId", "orders", "sampleId", "x".repeat(129))).body())
                    .containsEntry("code", "TS0210001");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void artifactWarningsAreReadableWithoutTurningSuccessfulOperationsIntoErrors() throws Exception {
        HttpServer server = server(exchange -> answer(exchange, 200, """
                {"valid":true,"diagnostics":[],"outcomes":[{"id":"orders","change":"CREATED"}],
                 "warnings":[{"code":"TS0010032","params":{"pipeline":"orders","setting":"parallelism","instead":"node.parallelism"}},
                             {"code":"future.warning","params":{"detail":"keep"},"message":"Server explanation"}]}
                """));
        try (HttpControlClient client = new HttpControlClient()) {
            var executor = new McpOperationExecutor(baseOf(server), "token", Map.of(), client);
            for (String operation : List.of("artifact.validate", "artifact.apply")) {
                var result = executor.execute(ControlOperations.registry().resolve(operation), Map.of());
                assertThat(result.error()).isFalse();
                assertThat(result.body()).containsEntry("valid", true).containsEntry("diagnostics", List.of())
                        .containsEntry("outcomes", List.of(Map.of("id", "orders", "change", "CREATED")));
                var warnings = (List<?>) result.body().get("warnings");
                var known = (Map<?, ?>) warnings.getFirst();
                assertThat(known.get("code")).isEqualTo("TS0010032");
                assertThat(known.get("message")).isEqualTo("Pipeline orders sets parallelism, which no longer decides anything; nothing reads it.");
                assertThat(known.get("solution").toString()).contains("node.parallelism");
                assertThat(warnings.get(1)).isEqualTo(Map.of("code", "future.warning",
                        "params", Map.of("detail", "keep"), "message", "Server explanation"));
            }
        } finally { server.stop(0); }
    }

    @Test void storageToolsPostTheSameSharedBodyAndNeverPutSecretsInUrls() throws Exception {
        var paths = new ArrayList<String>(); var requests = new ArrayList<Object>();
        HttpServer server = server(exchange -> {
            paths.add(exchange.getRequestURI().toString());
            assertThat(exchange.getRequestMethod()).isEqualTo("POST");
            requests.add(JsonReader.parse(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            answer(exchange, 200, "{\"phase\":\"UNKNOWN\"}");
        });
        try (HttpControlClient client = new HttpControlClient()) {
            var executor = new McpOperationExecutor(baseOf(server), "bearer", Map.of(), client);
            var body = Map.<String,Object>of("transferKey", "sentinel-transfer-key", "operationId", "original");
            for (var id : new java.util.TreeSet<>(io.tapstate.control.client.StorageControlClient.OPERATIONS)) {
                assertThat(executor.execute(ControlOperations.registry().resolve(id), body).error()).as(id).isFalse();
                assertThat(paths.getLast()).isEqualTo(io.tapstate.control.client.StorageControlClient.path(id)).doesNotContain("sentinel");
                assertThat(requests.getLast()).isEqualTo(body);
            }
            assertThat(paths).hasSize(12).contains("/api/storage/setup/activate");
        } finally { server.stop(0); }
    }

    @Test
    void connectionOperationsWaitForTheConnectorBeyondTheHeavyBudget() throws Exception {
        HttpServer server = server(exchange -> {
            try {
                Thread.sleep(Duration.ofMillis(300));
                answer(exchange, 200, "{\"finished\":true}");
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            }
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(5), Duration.ofMillis(100))) {
            McpOperationExecutor executor = new McpOperationExecutor(baseOf(server), "token", Map.of(), client);
            Map<String, Object> connection = Map.of("id", "orders", "connectorId", "db2", "settings", Map.of());
            for (Operation operation : List.of(
                    ControlOperations.CONNECTION_TEST, ControlOperations.CONNECTION_DISCOVER_SCHEMA)) {
                McpResult result = executor.execute(operation, connection);
                assertThat(result.error()).as("%s must wait for the connector's answer", operation.id()).isFalse();
                assertThat(result.body()).containsEntry("finished", true);
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void routesEveryMcpOperationThroughTheHttpControlContract() throws Exception {
        List<String> paths = Collections.synchronizedList(new ArrayList<>());
        HttpServer server = server(exchange -> {
            paths.add(exchange.getRequestURI().toString());
            if (exchange.getRequestMethod().equals("GET")
                    && exchange.getRequestURI().getPath().equals("/api/connectors/mysql")) {
                answer(exchange, 200, """
                        {"id":"mysql","origin":"registered","runtimeAvailable":true,
                         "config":[],
                         "spec":{"contentHash":"abc123","text":"{}","unavailable":null}}
                        """);
            } else if (exchange.getRequestURI().toString().equals("/api/sources?limit=50&offset=0")
                    || exchange.getRequestURI().toString().equals("/api/pipelines:artifacts?limit=50&offset=0")) {
                answer(exchange, 200, "{\"items\":[]}");
            } else if (exchange.getRequestURI().getPath().equals("/api/artifacts:preview")) {
                byte[] bytes = "{\"runId\":\"r1\",\"candidateHash\":\"h1\",\"seq\":0,\"kind\":\"run.completed\",\"payload\":{\"rowCount\":0}}\n"
                        .getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/x-ndjson");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
            } else {
                answer(exchange, 200, "{}");
            }
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);
            Map<String, Object> connection = Map.of(
                    "id", "orders", "connectorId", "mysql", "settings", Map.of());
            Map<String, Object> pipeline = Map.of("id", "orders");
            // A stop reaches the server only with the answer; without it this executor refuses at its
            // own end and no request is made, which is what the routing assertion below counts.
            Map<String, Object> stop = Map.of("id", "orders", "purgeState", true);
            Map<String, Object> logs = new LinkedHashMap<>(pipeline);
            logs.put("limit", 999);
            Map<String, Object> history = Map.of(
                    "id", "orders",
                    "from", "2026-09-20T10:00:00Z",
                    "to", "2026-09-20T11:00:00Z",
                    "resolution", "raw",
                    "limit", 10,
                    "table", List.of("public.orders"),
                    "cursor", "next page");

            List<Map.Entry<io.tapstate.control.core.Operation, Map<String, Object>>> calls = List.of(
                    Map.entry(ControlOperations.SYSTEM_VERSION, Map.of()),
                    Map.entry(ControlOperations.CONNECTOR_LIST, Map.of()),
                    Map.entry(ControlOperations.CONNECTOR_GET, Map.of("id", "mysql")),
                    Map.entry(ControlOperations.SOURCE_LIST, Map.of()),
                    Map.entry(ControlOperations.SOURCE_GET, Map.of("id", "orders")),
                    Map.entry(ControlOperations.SOURCE_CREATE, Map.of(
                            "id", "orders", "connector", "mysql", "config", Map.of("host", "db"))),
                    Map.entry(ControlOperations.SOURCE_UPDATE, Map.of(
                            "id", "orders",
                            "expectedContentHash", "a".repeat(64),
                            "connector", "mysql",
                            "config", Map.of("host", "db"))),
                    Map.entry(ControlOperations.SOURCE_DELETE, Map.of(
                            "id", "orders",
                            "expectedContentHash", "a".repeat(64))),
                    Map.entry(ControlOperations.SOURCE_DRAFT, Map.of(
                            "id", "orders", "connector", "mysql", "config", Map.of("host", "db"))),
                    Map.entry(ControlOperations.SOURCE_SCHEMA, Map.of("id", "orders")),
                    Map.entry(ControlOperations.SOURCE_DISCOVER_SCHEMA, Map.of("id", "orders")),
                    Map.entry(ControlOperations.CONNECTION_TEST, connection),
                    Map.entry(ControlOperations.CONNECTION_TEST_RESULT, Map.of("id", "orders")),
                    Map.entry(ControlOperations.CONNECTION_DISCOVER_SCHEMA, connection),
                    Map.entry(ControlOperations.CONNECTION_SCHEMA, Map.of("id", "orders")),
                    Map.entry(ControlOperations.ARTIFACT_VALIDATE, Map.of("drafts", List.of())),
                    Map.entry(ControlOperations.ARTIFACT_APPLY, Map.of("drafts", List.of())),
                    Map.entry(ControlOperations.ARTIFACT_GET, Map.of("id", "orders")),
                    Map.entry(ControlOperations.ARTIFACT_DELETE,
                            Map.of("id", "orders", "expectedContentHash", "a".repeat(64))),
                    Map.entry(ControlOperations.PIPELINE_LIST, Map.of()),
                    Map.entry(ControlOperations.PIPELINE_DELETE, Map.of(
                            "id", "orders",
                            "expectedContentHash", "a".repeat(64),
                            "expectedDraftRevision", 2)),
                    Map.entry(ControlOperations.PIPELINE_DRAFT_DELETE, Map.of(
                            "pipelineId", "orders",
                            "expectedRevision", 2)),
                    Map.entry(ControlOperations.PIPELINE_PREVIEW, Map.of(
                            "pipelineId", "orders",
                            "drafts", List.of(Map.of("content", "version: tapstate/v1\nkind: pipeline\nid: orders\n")))),
                    Map.entry(ControlOperations.PIPELINE_START, pipeline),
                    Map.entry(ControlOperations.PIPELINE_START_CHECKS, Map.of("id", "orders", "intent", "rerun")),
                    Map.entry(ControlOperations.PIPELINE_STOP, stop),
                    Map.entry(ControlOperations.PIPELINE_PAUSE, pipeline),
                    Map.entry(ControlOperations.PIPELINE_RESUME, pipeline),
                    Map.entry(ControlOperations.PIPELINE_STATUS, pipeline),
                    Map.entry(ControlOperations.PIPELINE_METRICS, pipeline),
                    Map.entry(ControlOperations.PIPELINE_SNAPSHOT, pipeline),
                    Map.entry(ControlOperations.PIPELINE_LOGS, logs),
                    Map.entry(ControlOperations.PIPELINE_METRICS_HISTORY, history),
                    Map.entry(ControlOperations.PIPELINE_EXPLAIN, pipeline),
                    Map.entry(ControlOperations.DATA_BROWSER_COLLECTIONS, Map.of("sourceId", "views")),
                    Map.entry(ControlOperations.DATA_BROWSER_STATS,
                            Map.of("sourceId", "views", "collection", "order_state")),
                    Map.entry(ControlOperations.DATA_BROWSER_FIND,
                            Map.of("sourceId", "views", "collection", "order_state")));

            calls = new ArrayList<>(calls);
            for (var id : new java.util.TreeSet<>(io.tapstate.control.client.StorageControlClient.OPERATIONS))
                calls.add(Map.entry(ControlOperations.registry().resolve(id), Map.of()));

            // "Every" is derived, not counted by hand. The routing is a switch over operation ids, and
            // the failure it has is silent in exactly this shape: a verb marked open on this face with
            // no branch answers `unsupported MCP operation` to a caller who was told the tool exists.
            assertThat(calls.stream().map(Map.Entry::getKey))
                    .as("every operation the registry opens on MCP is exercised here")
                    .containsExactlyInAnyOrderElementsOf(McpToolCatalog.operations(true));

            for (Map.Entry<io.tapstate.control.core.Operation, Map<String, Object>> call : calls) {
                assertThat(executor.execute(call.getKey(), call.getValue()).error())
                        .as(call.getKey().id())
                        .isFalse();
            }

            assertThat(paths).contains(
                    // At the root, not under /api: the version answer is the anonymous endpoint the
                    // CLI also reads while connecting, and a second one would be a second truth.
                    "/version",
                    "/api/connectors", "/api/connectors/mysql", "/api/sources?limit=50&offset=0",
                    "/api/sources", "/api/sources/orders",
                    "/api/connections:test",
                    "/api/sources:draft",
                    "/api/sources/orders/schema",
                    "/api/sources/orders:discover-schema",
                    "/api/connections/orders/test-result", "/api/connections:discover-schema",
                    "/api/connections/orders/schema", "/api/artifacts:validate", "/api/artifacts:apply",
                    "/api/artifacts/orders", "/api/pipelines:artifacts?limit=50&offset=0",
                    "/api/pipelines/orders", "/api/pipelines/orders/draft",
                    "/api/artifacts:preview",
                    "/api/pipelines/orders:start", "/api/pipelines/orders/start-checks?intent=rerun",
                    "/api/pipelines/orders:stop",
                    "/api/pipelines/orders:pause", "/api/pipelines/orders:resume",
                    "/api/pipelines/orders/status", "/api/pipelines/orders/metrics",
                    "/api/pipelines/orders/snapshot", "/api/pipelines/orders/logs?limit=200",
                    "/api/pipelines/orders/metrics/history?from=2026-09-20T10%3A00%3A00Z"
                            + "&to=2026-09-20T11%3A00%3A00Z&resolution=raw&limit=10"
                            + "&table=public.orders&cursor=next%20page",
                    "/api/pipelines/orders/explain",
                    "/api/sources/views/collections",
                    "/api/sources/views/collections/order_state/stats",
                    "/api/sources/views/collections/order_state:find");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void everySharedExplanationFixtureReachesMcpWithoutASecondProjection() throws Exception {
        List<String> fixtures = List.of(
                "explain-stale.golden.json",
                "explain-coded-failure.golden.json",
                "explain-reconcile-failures.golden.json",
                "explain-no-movement.golden.json",
                "explain-frontier-stalled.golden.json",
                "explain-no-match.golden.json",
                "explain-unknown.golden.json",
                "explain-start-pending.golden.json",
                "explain-with-plan.golden.json");
        AtomicReference<String> response = new AtomicReference<>();
        HttpServer server = server(exchange -> answer(exchange, 200, response.get()));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "read-token", Map.of(), client);
            for (String fixture : fixtures) {
                String json = observabilityFixture(fixture);
                response.set(json);

                McpResult result = executor.execute(
                        ControlOperations.PIPELINE_EXPLAIN, Map.of("id", "orders"));

                assertThat(result.error()).as(fixture).isFalse();
                assertThat(result.body()).as(fixture).isEqualTo(JsonReader.parse(json));
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void everySharedHistoryFixtureReachesMcpWithoutASecondProjection() throws Exception {
        List<String> fixtures = List.of(
                "history-raw-page-1.golden.json",
                "history-raw-page-2.golden.json",
                "history-auto-page-1.golden.json",
                "history-aggregate-boundaries.golden.json",
                "history-single-metric-missing.golden.json",
                "history-empty.golden.json",
                "history-cdc-delivery.golden.json");
        AtomicReference<String> response = new AtomicReference<>();
        HttpServer server = server(exchange -> answer(exchange, 200, response.get()));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "read-token", Map.of(), client);
            Map<String, Object> request = Map.of(
                    "id", "orders",
                    "from", "2026-09-20T10:00:00Z",
                    "to", "2026-09-20T11:00:00Z");
            for (String fixture : fixtures) {
                String json = observabilityFixture(fixture);
                response.set(json);

                McpResult result = executor.execute(ControlOperations.PIPELINE_METRICS_HISTORY, request);

                assertThat(result.error()).as(fixture).isFalse();
                assertThat(result.body()).as(fixture).isEqualTo(JsonReader.parse(json));
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sourceListOmitsAllConfigurationBeforeReturningToTheModel() throws Exception {
        AtomicReference<String> path = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            path.set(exchange.getRequestURI().toString());
            answer(exchange, 200, """
                    {"items":[{"id":"orders","metadata":{"labels":{"team":"sales"},
                    "description":null,"empty":false},"connector":"mongodb",
                    "config":{"uri":"mongodb://app:s3cr3t@db.internal/orders"},
                    "configuredSecrets":["password"],"mode":"snapshot","tables":[]}]}
                    """);
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);

            McpResult result = executor.execute(ControlOperations.SOURCE_LIST,
                    Map.of("limit", 2, "offset", 1));

            assertThat(result.error()).isFalse();
            assertThat(path.get()).isEqualTo("/api/sources?limit=2&offset=1");
            Map<?, ?> item = (Map<?, ?>) ((List<?>) result.body().get("items")).getFirst();
            assertThat(item.keySet().stream().map(String::valueOf).toList())
                    .containsExactlyInAnyOrder("id", "metadata", "connector");
            assertThat(item.get("id")).isEqualTo("orders");
            assertThat(item.get("connector")).isEqualTo("mongodb");
            assertThat(item.get("metadata")).isEqualTo(Map.of("labels", Map.of("team", "sales")));
            assertThat(JsonWriter.write(result.body()))
                    .doesNotContain("s3cr3t", "config", "configuredSecrets", "uri", "empty");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void listToolsSendABoundedPageToTheServer() throws Exception {
        List<String> paths = new ArrayList<>();
        HttpServer server = server(exchange -> {
            paths.add(exchange.getRequestURI().toString());
            answer(exchange, 200, "{\"items\":[]}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);

            assertThat(executor.execute(ControlOperations.SOURCE_LIST, Map.of()).error()).isFalse();
            assertThat(executor.execute(ControlOperations.PIPELINE_LIST,
                    Map.of("limit", 999, "offset", 3)).error()).isFalse();

            assertThat(paths).containsExactly(
                    "/api/sources?limit=50&offset=0", "/api/pipelines:artifacts?limit=200&offset=3");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sourceListPreservesServerErrorsInsteadOfProjectingThem() throws Exception {
        HttpServer server = server(exchange -> answer(exchange, 400,
                "{\"code\":\"TS0210001\",\"message\":\"bad page\"}"));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);

            McpResult result = executor.execute(ControlOperations.SOURCE_LIST, Map.of());

            assertThat(result.error()).isTrue();
            assertThat(result.body()).containsEntry("code", "TS0210001");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sourceListFailsClosedForMissingItemsOrRequiredSummaryFields() throws Exception {
        List<String> responses = List.of(
                "{\"items\":{}}",
                "{\"items\":[{\"id\":\"orders\"}]}");
        AtomicInteger response = new AtomicInteger();
        HttpServer server = server(exchange -> answer(exchange, 200,
                responses.get(response.getAndIncrement())));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);

            McpResult missingItems = executor.execute(ControlOperations.SOURCE_LIST, Map.of());
            McpResult missingConnector = executor.execute(ControlOperations.SOURCE_LIST, Map.of());

            assertThat(missingItems.body()).containsEntry("code", "TS0260003");
            assertThat(missingConnector.body()).containsEntry("code", "TS0260003");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void listArgumentsAcceptIntegralFloatingPointValuesAndRejectMalformedValues() throws Exception {
        List<String> paths = new ArrayList<>();
        HttpServer server = server(exchange -> {
            paths.add(exchange.getRequestURI().toString());
            answer(exchange, 200, "{\"items\":[]}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);

            McpResult floatingPoint = executor.execute(ControlOperations.PIPELINE_LIST,
                    Map.of("limit", 2.0d, "offset", 1.0f));
            McpResult fractional = executor.execute(ControlOperations.PIPELINE_LIST,
                    Map.of("limit", 1.5d));
            McpResult text = executor.execute(ControlOperations.PIPELINE_LIST,
                    Map.of("limit", "two"));
            McpResult negativeOffset = executor.execute(ControlOperations.PIPELINE_LIST,
                    Map.of("offset", -1));
            McpResult largeOffset = executor.execute(ControlOperations.PIPELINE_LIST,
                    Map.of("offset", (long) Integer.MAX_VALUE + 1));

            assertThat(floatingPoint.error()).isFalse();
            assertThat(paths).containsExactly("/api/pipelines:artifacts?limit=2&offset=1");
            assertThat(fractional.body()).containsEntry("code", "TS0210001");
            assertThat(text.body()).containsEntry("code", "TS0210001");
            assertThat(negativeOffset.body()).containsEntry("code", "TS0210001");
            assertThat(largeOffset.body()).containsEntry("code", "TS0210001");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aReadThatAsksForNothingSendsNothingRatherThanThisFacesOwnDefaults() throws Exception {
        // The plan's claim is that the four surfaces share one request shape, which holds only while none
        // of them answers a question of its own. A face that filled in its own limit here would agree with
        // the control plane today and drift the day the control plane's answer changed — and the drift
        // would be invisible, because both sides would still be sending a number that works.
        AtomicReference<Map<?, ?>> posted = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            posted.set((Map<?, ?>) JsonReader.parse(new String(
                    exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            answer(exchange, 200, "{}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);

            executor.execute(ControlOperations.DATA_BROWSER_FIND,
                    Map.of("sourceId", "views", "collection", "order_state"));

            // Not "limit is 10" — an absent key, so the control plane's own answer is the only one there is.
            assertThat(posted.get()).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void carriesOnlyWhatAReadActuallyAskedForAndLeavesTheTwoNamesInThePath() throws Exception {
        AtomicReference<Map<?, ?>> posted = new AtomicReference<>();
        AtomicReference<String> path = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            path.set(exchange.getRequestURI().toString());
            posted.set((Map<?, ?>) JsonReader.parse(new String(
                    exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            answer(exchange, 200, "{}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);
            Map<String, Object> arguments = new LinkedHashMap<>();
            arguments.put("sourceId", "views");
            arguments.put("collection", "order_state");
            arguments.put("filter", Map.of("field", "status", "op", "eq", "value", "paid"));
            arguments.put("limit", 25);

            executor.execute(ControlOperations.DATA_BROWSER_FIND, arguments);

            assertThat(path.get()).isEqualTo("/api/sources/views/collections/order_state:find");
            List<String> keys = new ArrayList<>();
            posted.get().keySet().forEach(key -> keys.add(String.valueOf(key)));
            assertThat(keys).containsExactlyInAnyOrder("filter", "limit");
            assertThat(posted.get().get("limit")).isEqualTo(25L);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void unreachableServerIsReturnedAsStructuredCodedFailure() {
        try (HttpControlClient client = new HttpControlClient(Duration.ofMillis(200), Duration.ofMillis(200))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    URI.create("http://127.0.0.1:0"), "token", Map.of(), client);

            McpResult result = executor.execute(ControlOperations.PIPELINE_STATUS, Map.of("id", "orders"));

            assertThat(result.error()).isTrue();
            assertThat(result.body()).containsEntry("code", "TS0210005");
        }
    }

    @Test
    void sourceDraftExpandsOnlyConfigBeforeSendingItToTheServer() throws Exception {
        SourceDraftExchange exchange = executeSourceDraft(
                Map.of("MYSQL_PASSWORD", "expanded-secret"),
                Map.of("id", "${MYSQL_PASSWORD}", "connector", "mysql", "mode", "snapshot",
                        "config", Map.of("password", "${MYSQL_PASSWORD}")),
                "{\"id\":\"mysql\",\"config\":[{\"name\":\"password\",\"secret\":true}]}",
                "{\"yaml\":\"version: tapstate/v1\\nkind: source\\nid: orders\\nconnector: mysql\\n"
                        + "config:\\n  password: expanded-secret\\n\"}");

        assertThat(exchange.result().error()).isFalse();
        assertThat(exchange.posted().get("mode")).isEqualTo("snapshot");
        assertThat(exchange.posted().get("id")).isEqualTo("${MYSQL_PASSWORD}");
        assertThat(((Map<?, ?>) exchange.posted().get("config")).get("password"))
                .isEqualTo("expanded-secret");
        assertThat(exchange.result().body().get("yaml")).isEqualTo("version: tapstate/v1\n"
                + "kind: source\n"
                + "id: orders\n"
                + "connector: mysql\n");
    }

    @Test
    void sourceDraftRestoresPlaceholdersForNonSecretConfigFields() throws Exception {
        SourceDraftExchange exchange = executeSourceDraft(
                Map.of("MYSQL_HOST", "expanded-host"),
                Map.of("id", "orders", "connector", "mysql", "mode", "snapshot",
                        "config", Map.of("host", "${MYSQL_HOST}")),
                "{\"id\":\"mysql\",\"config\":[{\"name\":\"host\",\"secret\":false}]}",
                "{\"yaml\":\"version: tapstate/v1\\nkind: source\\nid: orders\\n"
                        + "connector: mysql\\nconfig:\\n  host: expanded-host\\n\"}");

        assertThat(exchange.result().error()).isFalse();
        assertThat(((Map<?, ?>) exchange.posted().get("config")).get("host"))
                .isEqualTo("expanded-host");
        assertThat(exchange.result().body().get("yaml")).asString()
                .contains("host: ${MYSQL_HOST}")
                .doesNotContain("host: expanded-host");
    }

    @Test
    void sourceDraftFailsClosedForUnavailableConnectorMetadata() throws Exception {
        assertSourceDraftUnavailable(500, "{}", "{}");
        assertSourceDraftUnavailable(200, "{\"config\":{}}", "{}");
        assertSourceDraftUnavailable(200, "{\"config\":[{\"name\":\"password\"}]}", "{}");
    }

    @Test
    void sourceDraftFailsClosedForMalformedDraftResponses() throws Exception {
        String connector = "{\"config\":[{\"name\":\"password\",\"secret\":true}]}";
        assertSourceDraftUnavailable(200, connector, "{}");
        assertSourceDraftUnavailable(200, connector, "{\"yaml\":\"version: tapstate/v1\\n"
                + "kind: pipeline\\nid: not_source\\nsource: src_file\\n"
                + "settings: { read_mode: snapshot_and_cdc }\\n"
                + "transforms: []\\nserve: { from: src_file, sync: [] }\\n\"}");
        assertSourceDraftUnavailable(200, connector, "{\"yaml\":\"not valid yaml\"}");
    }

    @Test
    void connectionWritesExpandOnlySettingsBeforeSendingThemToTheServer() throws Exception {
        AtomicReference<Map<?, ?>> posted = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            posted.set((Map<?, ?>) JsonReader.parse(new String(
                    exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            answer(exchange, 200, "{\"id\":\"orders\"}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of("MYSQL_PASSWORD", "sentinel-secret"), client);
            Map<String, Object> request = Map.of(
                    "id", "${MYSQL_PASSWORD}",
                    "connectorId", "mysql",
                    "settings", Map.of("password", "${MYSQL_PASSWORD}"));

            McpResult tested = executor.execute(ControlOperations.CONNECTION_TEST, request);
            assertThat(tested.error()).isFalse();
            assertThat(posted.get().get("id")).isEqualTo("${MYSQL_PASSWORD}");
            assertThat(((Map<?, ?>) posted.get().get("settings")).get("password"))
                    .isEqualTo("sentinel-secret");

            McpResult discovered = executor.execute(ControlOperations.CONNECTION_DISCOVER_SCHEMA, request);
            assertThat(discovered.error()).isFalse();
            assertThat(((Map<?, ?>) posted.get().get("settings")).get("password"))
                    .isEqualTo("sentinel-secret");
        } finally {
            server.stop(0);
        }
    }

    /**
     * Every operation the registry opens on the MCP face must have a route here. Without this, adding a
     * tool to the registry publishes it to the model — the sidecar advertises it, the schema resolves,
     * the description reads fine — and only a call at runtime discovers there is no path behind it. The
     * enumerated routing test above cannot catch that: a route nobody remembered to add is also a row
     * nobody remembered to list.
     */
    @Test
    void everyOperationTheMcpFaceExposesHasARouteBehindIt() throws Exception {
        HttpServer server = server(exchange -> answer(exchange, 200, "{}"));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);

            for (io.tapstate.control.core.Operation operation : McpToolCatalog.operations(true)) {
                // Arguments are deliberately absent: a missing required argument is refused with its own
                // code, which is a route doing its job. What must not appear is the unsupported-operation
                // code, which means execute() fell through to its default.
                McpResult result = executor.execute(operation, Map.of());
                assertThat(String.valueOf(JsonWriter.write(result.body())))
                        .as(operation.id())
                        .doesNotContain("unsupported MCP operation");
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void artifactDeleteSendsADeleteCarryingThePreconditionAsAnEntityTag() throws Exception {
        AtomicReference<String> method = new AtomicReference<>();
        AtomicReference<String> ifMatch = new AtomicReference<>();
        AtomicReference<String> path = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            method.set(exchange.getRequestMethod());
            ifMatch.set(exchange.getRequestHeaders().getFirst("If-Match"));
            path.set(exchange.getRequestURI().toString());
            answer(exchange, 204, "");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);
            String hash = "b".repeat(64);

            McpResult result = executor.execute(
                    ControlOperations.ARTIFACT_DELETE, Map.of("id", "orders", "expectedContentHash", hash));

            assertThat(result.error()).isFalse();
            // Routed as a real DELETE with the precondition attached. A GET to the same path would read
            // the artifact and answer 200, which this test would otherwise accept as a removal.
            assertThat(method.get()).isEqualTo("DELETE");
            assertThat(path.get()).isEqualTo("/api/artifacts/orders");
            assertThat(ifMatch.get()).isEqualTo("\"" + hash + "\"");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void artifactGetReadsOneArtifactByIdAndReturnsWhatTheServerHolds() throws Exception {
        AtomicReference<String> method = new AtomicReference<>();
        AtomicReference<String> path = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            method.set(exchange.getRequestMethod());
            path.set(exchange.getRequestURI().toString());
            answer(exchange, 200,
                    "{\"id\":\"orders\",\"kind\":\"pipeline\",\"canonicalForm\":\"x\",\"contentHash\":\""
                            + "c".repeat(64) + "\"}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);

            McpResult result = executor.execute(ControlOperations.ARTIFACT_GET, Map.of("id", "orders"));

            assertThat(result.error()).isFalse();
            assertThat(method.get()).isEqualTo("GET");
            assertThat(path.get()).isEqualTo("/api/artifacts/orders");
            // The hash is the whole reason this read is on the MCP face: a model that cannot see it here
            // has no route to the precondition artifact.delete demands.
            assertThat(String.valueOf(JsonWriter.write(result.body()))).contains("contentHash");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void artifactGetEncodesAnIdThatWouldOtherwiseChangeThePath() throws Exception {
        // An id is user-chosen text on the way into a URL path. Without encoding, one containing a slash
        // reads as a different endpoint entirely and the read silently targets something else.
        AtomicReference<String> path = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            path.set(exchange.getRequestURI().getRawPath());
            answer(exchange, 200, "{}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);

            executor.execute(ControlOperations.ARTIFACT_GET, Map.of("id", "a/b"));

            assertThat(path.get()).isEqualTo("/api/artifacts/a%2Fb");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void artifactDeleteRefusesBeforeAnyRequestWhenThePreconditionIsMissing() {
        // The precondition is required, so a model that omits it must be refused here rather than have a
        // hash-less delete reach the server, where the refusal would be indistinguishable from a bug.
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    URI.create("http://127.0.0.1:1"), "token", Map.of(), client);

            McpResult result = executor.execute(ControlOperations.ARTIFACT_DELETE, Map.of("id", "orders"));

            assertThat(result.error()).isTrue();
            assertThat(JsonWriter.write(result.body())).contains("expectedContentHash");
        }
    }

    @Test
    void artifactDeleteAnswersWithWhatItRemovedRatherThanTheServersEmptyBody() throws Exception {
        // The server answers 204, which carries no body, and this is the one operation on the surface
        // that cannot be undone and leaves nothing behind to read afterwards. An empty result gives a
        // model no content-level evidence the removal happened, and nothing to tell it apart from an
        // ambiguous one — which is exactly the state that invites a retry of an irreversible call.
        HttpServer server = server(exchange -> answer(exchange, 204, ""));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);

            McpResult result = executor.execute(ControlOperations.ARTIFACT_DELETE,
                    Map.of("id", "orders", "expectedContentHash", "a".repeat(64)));

            assertThat(result.error()).isFalse();
            assertThat(result.body()).containsEntry("id", "orders").containsEntry("removed", true);
            assertThat(result.body()).containsEntry("expectedContentHash", "a".repeat(64));
        } finally {
            server.stop(0);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"TS0240003", "artifact.version-conflict"})
    void aRefusedArtifactDeleteIsStillReportedAsTheServerStatedIt(String code) throws Exception {
        // The body added above must not swallow a refusal into a success: a delete the server rejected
        // reported as {"removed": true} is worse than the empty body it replaced.
        HttpServer server = server(exchange -> answer(exchange, 409,
                JsonWriter.write(Map.of("code", code, "message", "it changed"))));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);

            McpResult result = executor.execute(ControlOperations.ARTIFACT_DELETE,
                    Map.of("id", "orders", "expectedContentHash", "a".repeat(64)));

            assertThat(result.error()).isTrue();
            assertThat(JsonWriter.write(result.body())).contains(code);
            // Asserted non-empty first: "does not contain" is satisfied by a body that carries nothing
            // at all, which is the outcome this whole test exists to rule out.
            assertThat(result.body()).isNotEmpty().doesNotContainKey("removed");
        } finally {
            server.stop(0);
        }
    }

    // ---- the start, through its start checks ---------------------------------------------------------

    /** The versioned report every client reads, read where it lives. */
    private static final Path CLIENT_FIXTURE = Path.of("..").toAbsolutePath().normalize()
            .resolve("rest-api/src/test/resources/start-checks/client-fixture-v1.json");

    @SuppressWarnings("unchecked")
    private static Map<String, Object> answerableReport() throws IOException {
        Map<String, Object> fixture = (Map<String, Object>) JsonReader.parse(Files.readString(CLIENT_FIXTURE));
        assertThat(fixture.get("fixtureVersion")).as("the fixture version this face is written against")
                .isEqualTo(1L);
        return (Map<String, Object>) fixture.get("answerable");
    }

    /**
     * A server with start checks, as far as a start goes: one carrying answers and their precondition goes
     * ahead, one carrying answers without it is refused for the precondition, and one carrying no answers is
     * stopped with the report. Every body and precondition it is sent is written down.
     */
    private static HttpServer startCheckingServer(
            Map<String, Object> report, List<String> bodies, List<String> preconditions) throws IOException {
        return server(exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String ifMatch = exchange.getRequestHeaders().getFirst("If-Match");
            bodies.add(body);
            preconditions.add(String.valueOf(ifMatch));
            Object decisions = body.isBlank() ? null : ((Map<?, ?>) JsonReader.parse(body)).get("decisions");
            if (decisions == null) {
                Map<String, Object> refusal = new LinkedHashMap<>();
                refusal.put("code", "lifecycle.start-needs-confirmation");
                refusal.put("params", Map.of("pipeline", "lead_view", "questions", 2));
                refusal.put("message", "lead_view needs 2 answers before it starts.");
                refusal.put("startChecks", report);
                answer(exchange, 409, JsonWriter.write(refusal));
            } else if (ifMatch == null) {
                answer(exchange, 428, "{\"code\":\"pipeline.precondition-required\",\"message\":\"none\"}");
            } else {
                answer(exchange, 200, "{\"pipelineId\":\"lead_view\",\"targetState\":\"RUNNING\"}");
            }
        });
    }

    @Test
    void aStartItsChecksStopComesBackWithTheWholeReport() throws Exception {
        Map<String, Object> report = answerableReport();
        HttpServer server = startCheckingServer(report, new ArrayList<>(), new ArrayList<>());
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            McpOperationExecutor executor = new McpOperationExecutor(baseOf(server), "token", Map.of(), client);

            McpResult result = executor.execute(ControlOperations.PIPELINE_START, Map.of("id", "lead_view"));

            assertThat(result.error()).isTrue();
            // the report as the server sent it, beside the four fields every refusal has: what the caller
            // puts to a person, every question with the answers it offers
            assertThat(result.body())
                    .containsEntry("code", "lifecycle.start-needs-confirmation")
                    .containsEntry("status", 409)
                    .containsEntry("startChecks", report);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void answersToEveryQuestionInTheReportStartThePipeline() throws Exception {
        Map<String, Object> report = answerableReport();
        List<String> bodies = Collections.synchronizedList(new ArrayList<>());
        List<String> preconditions = Collections.synchronizedList(new ArrayList<>());
        HttpServer server = startCheckingServer(report, bodies, preconditions);
        // an answer each question offers, the action no client knows by name included
        List<Map<String, Object>> decisions = new ArrayList<>();
        for (Object item : (List<?>) report.get("findings")) {
            Map<?, ?> finding = (Map<?, ?>) item;
            if ("CONFIRM".equals(finding.get("behavior"))) {
                Map<?, ?> offered = (Map<?, ?>) ((List<?>) finding.get("actions")).get(0);
                decisions.add(Map.of("finding", finding.get("key"), "action", offered.get("id")));
            }
        }
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            McpOperationExecutor executor = new McpOperationExecutor(baseOf(server), "token", Map.of(), client);

            McpResult result = executor.execute(ControlOperations.PIPELINE_START, Map.of("id", "lead_view",
                    "decisions", decisions, "expectedContentHash", report.get("contentHash")));

            // A start sent with no body would be stopped again with the same report.
            assertThat(result.error()).as("%s", result.body()).isFalse();
            assertThat(JsonReader.parse(bodies.getLast())).isEqualTo(Map.of("decisions", decisions));
            assertThat(preconditions.getLast()).isEqualTo("\"" + report.get("contentHash") + "\"");
            assertThat(decisions).extracting(decision -> decision.get("action")).containsExactly("clear", "accept");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void answersWithoutThePreconditionAreRefusedBeforeAnyRequest() throws Exception {
        List<String> bodies = Collections.synchronizedList(new ArrayList<>());
        HttpServer server = startCheckingServer(answerableReport(), bodies, new ArrayList<>());
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            McpOperationExecutor executor = new McpOperationExecutor(baseOf(server), "token", Map.of(), client);

            McpResult result = executor.execute(ControlOperations.PIPELINE_START, Map.of("id", "lead_view",
                    "decisions", List.of(Map.of("finding", "target-not-empty/views/lead", "action", "keep"))));

            assertThat(result.error()).isTrue();
            assertThat(JsonWriter.write(result.body())).contains("expectedContentHash");
            assertThat(bodies).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aBareStartSendsNeitherAnswersNorAPrecondition() throws Exception {
        List<String> bodies = Collections.synchronizedList(new ArrayList<>());
        List<String> preconditions = Collections.synchronizedList(new ArrayList<>());
        HttpServer server = startCheckingServer(answerableReport(), bodies, preconditions);
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            McpOperationExecutor executor = new McpOperationExecutor(baseOf(server), "token", Map.of(), client);

            executor.execute(ControlOperations.PIPELINE_START, Map.of("id", "lead_view", "decisions", List.of()));

            assertThat(bodies).containsExactly("");
            assertThat(preconditions).containsExactly("null");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aStartHasTheHeavyBudgetBecauseItsChecksLookAtEveryTarget() throws Exception {
        HttpServer server = server(exchange -> {
            try {
                Thread.sleep(600);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            answer(exchange, 200, "{\"pipelineId\":\"orders\",\"targetState\":\"RUNNING\"}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofMillis(150), Duration.ofSeconds(5))) {
            McpOperationExecutor executor = new McpOperationExecutor(baseOf(server), "token", Map.of(), client);

            McpResult result = executor.execute(ControlOperations.PIPELINE_START, Map.of("id", "orders"));

            // on the light budget this answer arrives after the request has been given up on
            assertThat(result.error()).as("%s", result.body()).isFalse();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void unsupportedOperationsAreReturnedAsStructuredFailures() {
        try (HttpControlClient client = new HttpControlClient()) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    URI.create("http://127.0.0.1:1"), "token", Map.of(), client);

            McpResult result = executor.execute(
                    new Operation("test.unsupported", Scope.READ, false, null, Map.of()), Map.of());

            assertThat(result.error()).isTrue();
            assertThat(result.body()).containsEntry("code", "TS0210001");
        }
    }

    @Test
    void requiredPipelineIdIsValidatedBeforeAnyHttpRequest() {
        try (HttpControlClient client = new HttpControlClient()) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    URI.create("http://127.0.0.1:1"), "token", Map.of(), client);

            McpResult missing = executor.execute(ControlOperations.PIPELINE_STATUS, Map.of());
            McpResult blank = executor.execute(ControlOperations.PIPELINE_STATUS, Map.of("id", " "));

            assertThat(missing.body()).containsEntry("code", "TS0210001");
            assertThat(blank.body()).containsEntry("code", "TS0210001");
            assertThat(missing.error()).isTrue();
            assertThat(blank.error()).isTrue();
        }
    }

    private static HttpServer server(Handler handler) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable, "mcp-operation-test-http");
            thread.setDaemon(true);
            return thread;
        }));
        server.createContext("/", exchange -> handler.handle(exchange));
        server.start();
        return server;
    }

    private static URI baseOf(HttpServer server) {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    private static McpResult sourceDraftResult(
            int connectorStatus, String connectorBody, String draftBody) throws Exception {
        return executeSourceDraft(Map.of(),
                Map.of("id", "orders", "connector", "mysql", "config", Map.of()),
                connectorStatus, connectorBody, draftBody).result();
    }

    @Test
    void sourceCreateAndUpdateForwardWebFormParametersWithIfMatchAndMergeOmittedFields() throws Exception {
        List<String> requests = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Map<?, ?>> createdBody = new AtomicReference<>();
        AtomicReference<Map<?, ?>> updatedBody = new AtomicReference<>();
        AtomicReference<String> updateIfMatch = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            String key = exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath();
            requests.add(key);
            if ("POST /api/sources".equals(key)) {
                createdBody.set((Map<?, ?>) JsonReader.parse(
                        new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
                answer(exchange, 201, """
                        {"id":"orders","connector":"mysql","config":{"host":"db.example","port":3306,"database":"orders","username":"app"},
                         "configuredSecrets":["password"],"mode":"cdc","contentHash":"hash-v1"}
                        """);
            } else if ("GET /api/sources/orders".equals(key)) {
                answer(exchange, 200, """
                        {"id":"orders","connector":"mysql","config":{"host":"db.example","port":3306,"database":"orders","username":"app"},
                         "configuredSecrets":["password"],"mode":"cdc","metadata":{"description":"Orders DB"},
                         "tables":[{"type":"literal","name":"orders"}],"contentHash":"hash-v1"}
                        """);
            } else if ("PUT /api/sources/orders".equals(key)) {
                updateIfMatch.set(exchange.getRequestHeaders().getFirst("If-Match"));
                updatedBody.set((Map<?, ?>) JsonReader.parse(
                        new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
                answer(exchange, 200, """
                        {"id":"orders","connector":"mysql","config":{"host":"db.example","port":3306,"database":"orders","username":"app"},
                         "configuredSecrets":["password"],"mode":"cdc","metadata":{"description":"Orders DB"},
                         "tables":[{"type":"literal","name":"orders"},{"type":"literal","name":"customers"}],"contentHash":"hash-v2"}
                        """);
            } else {
                answer(exchange, 404, "{\"code\":\"TS0220001\",\"message\":\"not found\"}");
            }
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of("DB_PASS", "resolved-secret"), client);

            McpResult created = executor.execute(ControlOperations.SOURCE_CREATE, Map.of(
                    "id", "orders",
                    "connector", "mysql",
                    "mode", "cdc",
                    "config", Map.of("host", "db.example", "port", 3306, "database", "orders",
                            "username", "app", "password", "${DB_PASS}")));
            assertThat(created.error()).isFalse();
            assertThat(created.body()).containsEntry("contentHash", "hash-v1");
            assertThat(((Map<?, ?>) createdBody.get().get("config")).get("password")).isEqualTo("resolved-secret");

            McpResult updated = executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "orders",
                    "expectedContentHash", "hash-v1",
                    "tables", List.of(
                            Map.of("type", "literal", "name", "orders"),
                            Map.of("type", "literal", "name", "customers"))));
            assertThat(updated.error()).isFalse();
            assertThat(updated.body()).containsEntry("contentHash", "hash-v2");
            assertThat(updateIfMatch.get()).isEqualTo("\"hash-v1\"");
            assertThat(updatedBody.get().get("connector")).isEqualTo("mysql");
            assertThat(updatedBody.get().get("mode")).isEqualTo("cdc");
            assertThat(updatedBody.get().containsKey("configuredSecrets")).isFalse();
            assertThat(updatedBody.get().containsKey("contentHash")).isFalse();
            assertThat(((Map<?, ?>) updatedBody.get().get("config")).get("host")).isEqualTo("db.example");

            McpResult rejectedProfile = executor.execute(ControlOperations.SOURCE_CREATE, Map.of(
                    "id", "orders", "profileId", "legacy-profile"));
            assertThat(rejectedProfile.error()).isTrue();
            assertThat(rejectedProfile.body()).containsEntry("code", "TS0210001");

            // Validation failures on source_create and source_update.
            assertThat(executor.execute(ControlOperations.SOURCE_CREATE, Map.of(
                    "id", "orders", "connector", "mysql", "config", "not-an-object")).body())
                    .containsEntry("code", "TS0210001");
            assertThat(executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "orders", "expectedContentHash", "hash-v1", "config", "not-an-object")).body())
                    .containsEntry("code", "TS0210001");
            assertThat(executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "orders", "expectedContentHash", "hash-v1", "connector", " ")).body())
                    .containsEntry("code", "TS0210001");
            assertThat(executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "orders", "expectedContentHash", "hash-v1", "unknownField", true)).body())
                    .containsEntry("code", "TS0210001");

            // Missing source on snapshot fetch propagates server rejection without issuing PUT.
            McpResult missingSource = executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "missing", "expectedContentHash", "hash-v1", "mode", "snapshot"));
            assertThat(missingSource.error()).isTrue();
            assertThat(missingSource.body()).containsEntry("code", "TS0220001");

            // Full update containing every preserved field skips the GET snapshot round-trip.
            requests.clear();
            Map<String, Object> fullUpdate = new LinkedHashMap<>();
            fullUpdate.put("id", "orders");
            fullUpdate.put("expectedContentHash", "hash-v2");
            fullUpdate.put("connector", "mysql");
            fullUpdate.put("config", Map.of("host", "db2.example"));
            fullUpdate.put("metadata", Map.of("labels", Map.of(), "description", "Full update"));
            fullUpdate.put("mode", "snapshot");
            fullUpdate.put("tables", List.of());
            fullUpdate.put("srs", Map.of());
            fullUpdate.put("execution", Map.of());
            fullUpdate.put("experimental", Map.of());
            fullUpdate.put("options", Map.of("batchSize", 100));
            fullUpdate.put("clearSecrets", List.of("password"));
            McpResult fullResult = executor.execute(ControlOperations.SOURCE_UPDATE, fullUpdate);
            assertThat(fullResult.error()).isFalse();
            assertThat(requests).containsExactly("PUT /api/sources/orders");
            assertThat(updatedBody.get().keySet().stream().map(String::valueOf).toList())
                    .contains("options", "clearSecrets", "srs", "execution", "experimental");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sourceUpdateRejectsConnectorChangeWithoutConfigAndAllowsSameConnector() throws Exception {
        List<String> requests = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Map<?, ?>> updatedBody = new AtomicReference<>();
        AtomicReference<String> snapshotMode = new AtomicReference<>("normal");
        HttpServer server = server(exchange -> {
            String key = exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath();
            requests.add(key);
            if ("GET /api/sources/orders".equals(key)) {
                String body = switch (snapshotMode.get()) {
                    case "missing-connector" -> "{\"id\":\"orders\",\"config\":{\"host\":\"db.example\"},\"contentHash\":\"hash-v1\"}";
                    case "blank-connector" -> "{\"id\":\"orders\",\"connector\":\"  \",\"config\":{\"host\":\"db.example\"},\"contentHash\":\"hash-v1\"}";
                    default -> """
                            {"id":"orders","connector":"mysql","config":{"host":"db.example","port":3306,"database":"orders","username":"app"},
                             "configuredSecrets":["password"],"mode":"cdc","metadata":{"description":"Orders DB"},
                             "contentHash":"hash-v1"}
                            """;
                };
                answer(exchange, 200, body);
            } else if ("PUT /api/sources/orders".equals(key)) {
                updatedBody.set((Map<?, ?>) JsonReader.parse(
                        new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
                answer(exchange, 200, """
                        {"id":"orders","connector":"mysql","config":{"host":"db.example","port":3306,"database":"orders","username":"app"},
                         "configuredSecrets":["password"],"mode":"cdc","contentHash":"hash-v2"}
                        """);
            } else {
                answer(exchange, 404, "{\"code\":\"TS0220001\",\"message\":\"not found\"}");
            }
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of("RDS_PASS", "resolved-rds-secret"), client);

            // Changing connector without supplying config fails with MALFORMED_REQUEST and sends zero PUT.
            McpResult rejected = executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "orders",
                    "expectedContentHash", "hash-v1",
                    "connector", "aws-rds-mysql"));
            assertThat(rejected.error()).isTrue();
            assertThat(rejected.body()).containsEntry("code", "TS0210001");
            assertThat(requests).containsExactly("GET /api/sources/orders");
            assertThat(updatedBody.get()).isNull();

            // Passing the same connector without config still merges current config and sends PUT cleanly.
            requests.clear();
            McpResult sameConnector = executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "orders",
                    "expectedContentHash", "hash-v1",
                    "connector", "mysql",
                    "metadata", Map.of("description", "Same connector")));
            assertThat(sameConnector.error()).isFalse();
            assertThat(requests).containsExactly("GET /api/sources/orders", "PUT /api/sources/orders");
            assertThat(updatedBody.get().get("connector")).isEqualTo("mysql");
            assertThat(((Map<?, ?>) updatedBody.get().get("config")).get("host")).isEqualTo("db.example");

            // Changing connector WITH config supplied succeeds and expands config cleanly.
            requests.clear();
            updatedBody.set(null);
            McpResult changedWithConfig = executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "orders",
                    "expectedContentHash", "hash-v2",
                    "connector", "aws-rds-mysql",
                    "config", Map.of("host", "rds.example", "password", "${RDS_PASS}")));
            assertThat(changedWithConfig.error()).isFalse();
            assertThat(requests).containsExactly("GET /api/sources/orders", "PUT /api/sources/orders");
            assertThat(updatedBody.get().get("connector")).isEqualTo("aws-rds-mysql");
            assertThat(((Map<?, ?>) updatedBody.get().get("config")).get("password")).isEqualTo("resolved-rds-secret");

            // Snapshot missing or blank connector fails closed with INVALID_SERVER_RESPONSE and zero PUT.
            for (String mode : List.of("missing-connector", "blank-connector")) {
                snapshotMode.set(mode);
                requests.clear();
                updatedBody.set(null);
                McpResult badSnapshot = executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                        "id", "orders",
                        "expectedContentHash", "hash-v1",
                        "connector", "mysql"));
                assertThat(badSnapshot.error()).isTrue();
                assertThat(badSnapshot.body()).containsEntry("code", "TS0260003");
                assertThat(requests).containsExactly("GET /api/sources/orders");
                assertThat(updatedBody.get()).isNull();
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sourceUpdateMergesPartialNestedMetadataFieldsAndAllowsExplicitClearing() throws Exception {
        List<String> requests = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Map<?, ?>> updatedBody = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            String key = exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath();
            requests.add(key);
            if ("GET /api/sources/orders".equals(key)) {
                answer(exchange, 200, """
                        {"id":"orders","connector":"mysql","config":{"host":"db.example","port":3306,"database":"orders","username":"app"},
                         "configuredSecrets":["password"],"mode":"cdc",
                         "metadata":{"labels":{"team":"sales"},"description":"old"},
                         "tables":[{"type":"literal","name":"orders"}],"contentHash":"hash-v1"}
                        """);
            } else if ("PUT /api/sources/orders".equals(key)) {
                updatedBody.set((Map<?, ?>) JsonReader.parse(
                        new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
                answer(exchange, 200, """
                        {"id":"orders","connector":"mysql","config":{"host":"db.example","port":3306,"database":"orders","username":"app"},
                         "configuredSecrets":["password"],"mode":"cdc","contentHash":"hash-v2"}
                        """);
            } else {
                answer(exchange, 404, "{\"code\":\"TS0220001\",\"message\":\"not found\"}");
            }
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", Map.of(), client);

            // Updating only metadata.description preserves current metadata.labels even when all top-level fields are supplied.
            Map<String, Object> descOnlyFullTopLevel = new LinkedHashMap<>();
            descOnlyFullTopLevel.put("id", "orders");
            descOnlyFullTopLevel.put("expectedContentHash", "hash-v1");
            descOnlyFullTopLevel.put("connector", "mysql");
            descOnlyFullTopLevel.put("config", Map.of("host", "db.example"));
            descOnlyFullTopLevel.put("metadata", Map.of("description", "new"));
            descOnlyFullTopLevel.put("mode", "cdc");
            descOnlyFullTopLevel.put("tables", List.of());
            descOnlyFullTopLevel.put("srs", Map.of());
            descOnlyFullTopLevel.put("execution", Map.of());
            descOnlyFullTopLevel.put("experimental", Map.of());
            McpResult descOnlyResult = executor.execute(ControlOperations.SOURCE_UPDATE, descOnlyFullTopLevel);
            assertThat(descOnlyResult.error()).isFalse();
            assertThat(requests).containsExactly("GET /api/sources/orders", "PUT /api/sources/orders");
            Map<?, ?> descMerged = (Map<?, ?>) updatedBody.get().get("metadata");
            assertThat(descMerged.get("description")).isEqualTo("new");
            assertThat((Map<?, ?>) descMerged.get("labels")).isEqualTo(Map.of("team", "sales"));

            // Updating only metadata.labels preserves current metadata.description.
            requests.clear();
            updatedBody.set(null);
            McpResult labelsOnlyResult = executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "orders",
                    "expectedContentHash", "hash-v1",
                    "metadata", Map.of("labels", Map.of("env", "prod"))));
            assertThat(labelsOnlyResult.error()).isFalse();
            assertThat(requests).containsExactly("GET /api/sources/orders", "PUT /api/sources/orders");
            Map<?, ?> labelsMerged = (Map<?, ?>) updatedBody.get().get("metadata");
            assertThat(labelsMerged.get("description")).isEqualTo("old");
            assertThat((Map<?, ?>) labelsMerged.get("labels")).isEqualTo(Map.of("env", "prod"));

            // Explicit labels: {} clears labels while preserving current metadata.description.
            requests.clear();
            updatedBody.set(null);
            McpResult clearLabelsResult = executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "orders",
                    "expectedContentHash", "hash-v1",
                    "metadata", Map.of("labels", Map.of())));
            assertThat(clearLabelsResult.error()).isFalse();
            Map<?, ?> clearLabelsMerged = (Map<?, ?>) updatedBody.get().get("metadata");
            assertThat((Map<?, ?>) clearLabelsMerged.get("labels")).isEmpty();
            assertThat(clearLabelsMerged.get("description")).isEqualTo("old");

            // Explicit description: "" clears description to null while preserving current metadata.labels.
            requests.clear();
            updatedBody.set(null);
            McpResult clearDescResult = executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "orders",
                    "expectedContentHash", "hash-v1",
                    "metadata", Map.of("description", "")));
            assertThat(clearDescResult.error()).isFalse();
            Map<?, ?> clearDescMerged = (Map<?, ?>) updatedBody.get().get("metadata");
            assertThat(clearDescMerged.containsKey("description")).isTrue();
            assertThat(clearDescMerged.get("description")).isNull();
            assertThat((Map<?, ?>) clearDescMerged.get("labels")).isEqualTo(Map.of("team", "sales"));

            // Explicit metadata: null clears all metadata and skips GET when all other fields are present.
            requests.clear();
            updatedBody.set(null);
            Map<String, Object> clearAllMetadata = new LinkedHashMap<>(descOnlyFullTopLevel);
            clearAllMetadata.put("metadata", null);
            McpResult clearAllResult = executor.execute(ControlOperations.SOURCE_UPDATE, clearAllMetadata);
            assertThat(clearAllResult.error()).isFalse();
            assertThat(requests).containsExactly("PUT /api/sources/orders");
            assertThat(updatedBody.get().containsKey("metadata")).isTrue();
            assertThat(updatedBody.get().get("metadata")).isNull();

            // Malformed metadata argument fails closed before any GET or PUT.
            requests.clear();
            assertThat(executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "orders", "expectedContentHash", "hash-v1", "metadata", "not-an-object")).body())
                    .containsEntry("code", "TS0210001");
            assertThat(executor.execute(ControlOperations.SOURCE_UPDATE, Map.of(
                    "id", "orders", "expectedContentHash", "hash-v1", "metadata", Map.of("unknown", "x"))).body())
                    .containsEntry("code", "TS0210001");
            assertThat(requests).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void pipelinePreviewHandlesDraftValidationArtifactFetchFailuresAndEventEdgeCases() throws Exception {
        AtomicReference<String> previewMode = new AtomicReference<>("sync-fallback");
        HttpServer server = server(exchange -> {
            String path = exchange.getRequestURI().getPath();
            if ("GET".equals(exchange.getRequestMethod())) {
                switch (path) {
                    case "/api/artifacts/applied_ok" -> answer(exchange, 200, """
                            {"id":"applied_ok","kind":"pipeline","canonicalForm":"kind: pipeline\\nid: applied_ok\\n"}
                            """);
                    case "/api/artifacts/server_error" -> answer(exchange, 500,
                            "{\"code\":\"TS0210005\",\"message\":\"boom\"}");
                    case "/api/artifacts/bad_body" -> answer(exchange, 200, "[]");
                    case "/api/artifacts/blank_yaml" -> answer(exchange, 200,
                            "{\"id\":\"blank_yaml\",\"kind\":\"pipeline\",\"canonicalForm\":\"   \"}");
                    default -> answer(exchange, 404, "");
                }
                return;
            }
            if ("POST".equals(exchange.getRequestMethod()) && "/api/artifacts:preview".equals(path)) {
                if ("rejected".equals(previewMode.get())) {
                    answer(exchange, 400, "{\"code\":\"TS0210001\",\"message\":\"bad preview\"}");
                    return;
                }
                String ndjson = switch (previewMode.get()) {
                    case "malformed-event" -> "{\"runId\":\"r1\",\"seq\":0}\n";
                    case "failed-defaults" -> """
                            {"runId":"r-fail","candidateHash":"h-fail","seq":0,"kind":"run.failed","payload":{}}
                            """;
                    case "zero-rows" -> """
                            {"runId":"r-zero","seq":0,"kind":"progress.heartbeat","payload":{}}
                            {"runId":"r-zero","seq":1,"kind":"compile.completed","payload":{}}
                            {"runId":"r-zero","seq":2,"kind":"run.completed","payload":{}}
                            """;
                    default -> """
                            {"runId":"r-sync","candidateHash":"h-sync","seq":0,"kind":"compile.completed","payload":{"executionSpec":{"outputId":"out","outputKind":"sync","rootLimit":3,"consistency":"strict"}}}
                            {"runId":"r-sync","seq":1,"kind":"result.completed","payload":{"documents":[{"id":1},{"id":2}]}}
                            {"runId":"r-sync","seq":2,"kind":"run.completed","payload":{}}
                            """;
                };
                byte[] bytes = ndjson.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/x-ndjson");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
                return;
            }
            answer(exchange, 404, "{}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(baseOf(server), "token", Map.of(), client);

            // Empty drafts array falls back to applied pipeline; draftModel object is forwarded; outputKind=sync + doc count fallback.
            McpResult emptyDrafts = executor.execute(ControlOperations.PIPELINE_PREVIEW, Map.of(
                    "pipelineId", "applied_ok",
                    "draftModel", Map.of("nodes", List.of()),
                    "drafts", List.of()));
            assertThat(emptyDrafts.error()).isFalse();
            assertThat(emptyDrafts.body())
                    .containsEntry("outputKind", "sync")
                    .containsEntry("rowCount", 2L);

            // Zero rows + unknown progress event + compile.completed without executionSpec.
            previewMode.set("zero-rows");
            McpResult zeroRows = executor.execute(ControlOperations.PIPELINE_PREVIEW, Map.of(
                    "pipelineId", "applied_ok",
                    "drafts", List.of(Map.of("content", "kind: pipeline", "expectedContentHash", "h1"))));
            assertThat(zeroRows.error()).isFalse();
            assertThat(zeroRows.body()).containsEntry("rowCount", 0L);

            // run.failed without explicit code/reason/params uses safe fallback defaults.
            previewMode.set("failed-defaults");
            McpResult failedDefaults = executor.execute(ControlOperations.PIPELINE_PREVIEW, Map.of(
                    "pipelineId", "applied_ok",
                    "drafts", List.of(Map.of("content", "kind: pipeline"))));
            assertThat(failedDefaults.error()).isTrue();
            assertThat(failedDefaults.body())
                    .containsEntry("code", "TS0260003")
                    .containsEntry("message", "The pipeline preview failed.")
                    .containsEntry("params", Map.of());

            // Event missing kind fails closed with TS0260003.
            previewMode.set("malformed-event");
            McpResult malformedEvent = executor.execute(ControlOperations.PIPELINE_PREVIEW, Map.of(
                    "pipelineId", "applied_ok",
                    "drafts", List.of(Map.of("content", "kind: pipeline"))));
            assertThat(malformedEvent.error()).isTrue();
            assertThat(malformedEvent.body()).containsEntry("code", "TS0260003");

            // Server 400 rejection on POST /api/artifacts:preview is preserved.
            previewMode.set("rejected");
            McpResult rejectedPreview = executor.execute(ControlOperations.PIPELINE_PREVIEW, Map.of(
                    "pipelineId", "applied_ok",
                    "drafts", List.of(Map.of("content", "kind: pipeline"))));
            assertThat(rejectedPreview.error()).isTrue();
            assertThat(rejectedPreview.body()).containsEntry("code", "TS0210001");

            // Applied artifact fetch failures (500, non-object JSON, blank canonicalForm).
            assertThat(executor.execute(ControlOperations.PIPELINE_PREVIEW, Map.of("pipelineId", "server_error"))
                    .body()).containsEntry("code", "TS0210005");
            assertThat(executor.execute(ControlOperations.PIPELINE_PREVIEW, Map.of("pipelineId", "bad_body"))
                    .body()).containsEntry("code", "TS0260003");
            assertThat(executor.execute(ControlOperations.PIPELINE_PREVIEW, Map.of("pipelineId", "blank_yaml"))
                    .body()).containsEntry("code", "TS0260003");

            // Local argument validation errors.
            List<Map<String, Object>> tooManyDrafts = new ArrayList<>();
            for (int i = 0; i <= io.tapstate.control.core.PipelinePreviewService.MAX_DRAFTS; i++) {
                tooManyDrafts.add(Map.of("content", "kind: pipeline"));
            }
            for (Map<String, Object> badArgs : List.of(
                    Map.<String, Object>of("pipelineId", "orders", "draftModel", "not-a-map"),
                    Map.<String, Object>of("pipelineId", "orders", "drafts", "not-a-list"),
                    Map.<String, Object>of("pipelineId", "orders", "drafts", tooManyDrafts),
                    Map.<String, Object>of("pipelineId", "orders", "drafts", List.of("not-a-map")),
                    Map.<String, Object>of("pipelineId", "orders", "drafts", List.of(Map.of("content", "   "))),
                    Map.<String, Object>of("pipelineId", "orders", "drafts", List.of(Map.of("content", "x", "extra", 1))),
                    Map.<String, Object>of("pipelineId", "orders", "drafts", List.of(Map.of("content", "x", "source", " "))),
                    Map.<String, Object>of("pipelineId", "orders", "outputId", "   "))) {
                McpResult bad = executor.execute(ControlOperations.PIPELINE_PREVIEW, badArgs);
                assertThat(bad.error()).as("%s", badArgs).isTrue();
                assertThat(bad.body()).as("%s", badArgs).containsEntry("code", "TS0210001");
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void conditionalResourceDeletesSendExactHeadersHandleNoContentAndRefuseInvalidArguments() throws Exception {
        List<String> requests = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Integer> nextStatus = new AtomicReference<>(204);
        AtomicReference<String> nextErrorBody = new AtomicReference<>("");
        HttpServer server = server(exchange -> {
            String line = exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath()
                    + " If-Match=" + exchange.getRequestHeaders().getFirst("If-Match")
                    + " If-Draft-Match=" + exchange.getRequestHeaders().getFirst("If-Draft-Match");
            requests.add(line);
            int status = nextStatus.get();
            if (status == 204) {
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
            } else {
                answer(exchange, status, nextErrorBody.get());
            }
        });
        String hash = "a".repeat(64);
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(baseOf(server), "token", Map.of(), client);

            // 1. source_delete sends DELETE /api/sources/{id} with quoted If-Match and returns structured confirmation.
            McpResult sourceDeleted = executor.execute(ControlOperations.SOURCE_DELETE,
                    Map.of("id", "orders_src", "expectedContentHash", hash));
            assertThat(sourceDeleted.error()).isFalse();
            assertThat(sourceDeleted.body())
                    .containsEntry("deleted", true)
                    .containsEntry("id", "orders_src")
                    .containsEntry("kind", "source")
                    .containsEntry("expectedContentHash", hash);

            // 2. pipeline_delete with explicit expectedDraftRevision sends If-Match and quoted revision If-Draft-Match.
            McpResult pipelineWithDraft = executor.execute(ControlOperations.PIPELINE_DELETE,
                    Map.of("id", "orders_pipe", "expectedContentHash", hash,
                            "expectedDraftRevision", java.math.BigInteger.valueOf(3)));
            assertThat(pipelineWithDraft.error()).isFalse();
            assertThat(pipelineWithDraft.body())
                    .containsEntry("deleted", true)
                    .containsEntry("id", "orders_pipe")
                    .containsEntry("kind", "pipeline")
                    .containsEntry("expectedContentHash", hash)
                    .containsEntry("draftDeleted", true)
                    .containsEntry("expectedDraftRevision", 3L);

            // 3. pipeline_delete without expectedDraftRevision (omitted and explicit null) sends If-Draft-Match: "none".
            McpResult pipelineNoDraft = executor.execute(ControlOperations.PIPELINE_DELETE,
                    Map.of("id", "orders_pipe", "expectedContentHash", hash));
            assertThat(pipelineNoDraft.error()).isFalse();
            assertThat(pipelineNoDraft.body())
                    .containsEntry("deleted", true)
                    .containsEntry("id", "orders_pipe")
                    .containsEntry("kind", "pipeline")
                    .containsEntry("draftDeleted", false)
                    .doesNotContainKey("expectedDraftRevision");

            Map<String, Object> explicitNullDraft = new LinkedHashMap<>();
            explicitNullDraft.put("id", "orders_pipe");
            explicitNullDraft.put("expectedContentHash", hash);
            explicitNullDraft.put("expectedDraftRevision", null);
            assertThat(executor.execute(ControlOperations.PIPELINE_DELETE, explicitNullDraft).error()).isFalse();

            // 4. pipeline_draft_delete sends DELETE /api/pipelines/{pipelineId}/draft with quoted revision If-Match.
            McpResult draftDeleted = executor.execute(ControlOperations.PIPELINE_DRAFT_DELETE,
                    Map.of("pipelineId", "orders_pipe", "expectedRevision", new java.math.BigDecimal("4")));
            assertThat(draftDeleted.error()).isFalse();
            assertThat(draftDeleted.body())
                    .containsEntry("deleted", true)
                    .containsEntry("pipelineId", "orders_pipe")
                    .containsEntry("kind", "pipeline-draft")
                    .containsEntry("expectedRevision", 4L);

            // Integral double revisions (including largest representable double < 2^63) and Long.MAX_VALUE are accepted.
            McpResult draftDouble = executor.execute(ControlOperations.PIPELINE_DRAFT_DELETE,
                    Map.of("pipelineId", "orders_pipe", "expectedRevision", 5.0d));
            assertThat(draftDouble.error()).isFalse();
            assertThat(draftDouble.body()).containsEntry("expectedRevision", 5L);

            McpResult draftMaxExactDouble = executor.execute(ControlOperations.PIPELINE_DRAFT_DELETE,
                    Map.of("pipelineId", "orders_pipe", "expectedRevision", 0x1.fffffffffffffp62d));
            assertThat(draftMaxExactDouble.error()).isFalse();
            assertThat(draftMaxExactDouble.body()).containsEntry("expectedRevision", (long) 0x1.fffffffffffffp62d);

            McpResult draftMaxLong = executor.execute(ControlOperations.PIPELINE_DRAFT_DELETE,
                    Map.of("pipelineId", "orders_pipe", "expectedRevision", Long.MAX_VALUE));
            assertThat(draftMaxLong.error()).isFalse();
            assertThat(draftMaxLong.body()).containsEntry("expectedRevision", Long.MAX_VALUE);

            assertThat(requests).containsExactly(
                    "DELETE /api/sources/orders_src If-Match=\"" + hash + "\" If-Draft-Match=null",
                    "DELETE /api/pipelines/orders_pipe If-Match=\"" + hash + "\" If-Draft-Match=\"3\"",
                    "DELETE /api/pipelines/orders_pipe If-Match=\"" + hash + "\" If-Draft-Match=\"none\"",
                    "DELETE /api/pipelines/orders_pipe If-Match=\"" + hash + "\" If-Draft-Match=\"none\"",
                    "DELETE /api/pipelines/orders_pipe/draft If-Match=\"4\" If-Draft-Match=null",
                    "DELETE /api/pipelines/orders_pipe/draft If-Match=\"5\" If-Draft-Match=null",
                    "DELETE /api/pipelines/orders_pipe/draft If-Match=\"" + ((long) 0x1.fffffffffffffp62d) + "\" If-Draft-Match=null",
                    "DELETE /api/pipelines/orders_pipe/draft If-Match=\"" + Long.MAX_VALUE + "\" If-Draft-Match=null");

            // 5. Coded conflict / in-use / not-found errors from server propagate cleanly as isError=true.
            nextStatus.set(412);
            nextErrorBody.set("{\"code\":\"source.version-conflict\",\"message\":\"Hash changed\",\"params\":{\"id\":\"orders_src\"}}");
            McpResult sourceConflict = executor.execute(ControlOperations.SOURCE_DELETE,
                    Map.of("id", "orders_src", "expectedContentHash", hash));
            assertThat(sourceConflict.error()).isTrue();
            assertThat(sourceConflict.body())
                    .containsEntry("code", "source.version-conflict")
                    .containsEntry("status", 412);

            nextStatus.set(409);
            nextErrorBody.set("{\"code\":\"artifact.pipeline-not-stopped\",\"message\":\"Still running\",\"params\":{\"id\":\"orders_pipe\"}}");
            McpResult pipelineRunning = executor.execute(ControlOperations.PIPELINE_DELETE,
                    Map.of("id", "orders_pipe", "expectedContentHash", hash));
            assertThat(pipelineRunning.error()).isTrue();
            assertThat(pipelineRunning.body())
                    .containsEntry("code", "artifact.pipeline-not-stopped")
                    .containsEntry("status", 409);

            nextStatus.set(412);
            nextErrorBody.set("{\"code\":\"pipeline-draft.revision-conflict\",\"message\":\"Stale revision\",\"params\":{\"id\":\"orders_pipe\"}}");
            McpResult draftConflict = executor.execute(ControlOperations.PIPELINE_DRAFT_DELETE,
                    Map.of("pipelineId", "orders_pipe", "expectedRevision", 2));
            assertThat(draftConflict.error()).isTrue();
            assertThat(draftConflict.body())
                    .containsEntry("code", "pipeline-draft.revision-conflict")
                    .containsEntry("status", 412);

            // 6. Malformed local arguments fail closed with MALFORMED_REQUEST before issuing HTTP requests.
            int requestsBeforeInvalid = requests.size();
            for (Map.Entry<Operation, Map<String, Object>> bad : List.<Map.Entry<Operation, Map<String, Object>>>of(
                    Map.entry(ControlOperations.SOURCE_DELETE, Map.of("id", "orders_src")),
                    Map.entry(ControlOperations.SOURCE_DELETE, Map.of("id", "orders_src", "expectedContentHash", hash, "extra", 1)),
                    Map.entry(ControlOperations.PIPELINE_DELETE, Map.of("id", "orders_pipe")),
                    Map.entry(ControlOperations.PIPELINE_DELETE, Map.of("id", "orders_pipe", "expectedContentHash", hash, "expectedDraftRevision", 0)),
                    Map.entry(ControlOperations.PIPELINE_DELETE, Map.of("id", "orders_pipe", "expectedContentHash", hash, "expectedDraftRevision", "2")),
                    Map.entry(ControlOperations.PIPELINE_DELETE, Map.of("id", "orders_pipe", "expectedContentHash", hash, "expectedDraftRevision", 1.5d)),
                    Map.entry(ControlOperations.PIPELINE_DELETE, Map.of("id", "orders_pipe", "expectedContentHash", hash, "expectedDraftRevision", 0x1.0p63d)),
                    Map.entry(ControlOperations.PIPELINE_DELETE, Map.of("id", "orders_pipe", "expectedContentHash", hash, "expectedDraftRevision", 0x1.0p63f)),
                    Map.entry(ControlOperations.PIPELINE_DELETE, Map.of("id", "orders_pipe", "expectedContentHash", hash,
                            "expectedDraftRevision", java.math.BigInteger.TEN.pow(30))),
                    Map.entry(ControlOperations.PIPELINE_DELETE, Map.of("id", "orders_pipe", "expectedContentHash", hash,
                            "expectedDraftRevision", new java.math.BigDecimal("1.5"))),
                    Map.entry(ControlOperations.PIPELINE_DRAFT_DELETE, Map.of("pipelineId", "orders_pipe")),
                    Map.entry(ControlOperations.PIPELINE_DRAFT_DELETE, Map.of("pipelineId", "orders_pipe", "expectedRevision", 0)),
                    Map.entry(ControlOperations.PIPELINE_DRAFT_DELETE, Map.of("pipelineId", "orders_pipe", "expectedRevision", -2)),
                    Map.entry(ControlOperations.PIPELINE_DRAFT_DELETE, Map.of("pipelineId", "orders_pipe", "expectedRevision", "2")),
                    Map.entry(ControlOperations.PIPELINE_DRAFT_DELETE, Map.of("pipelineId", "orders_pipe", "expectedRevision", 0x1.0p63d)),
                    Map.entry(ControlOperations.PIPELINE_DRAFT_DELETE, Map.of("pipelineId", "orders_pipe", "expectedRevision", 1, "extra", true)))) {
                McpResult refused = executor.execute(bad.getKey(), bad.getValue());
                assertThat(refused.error()).as("%s %s", bad.getKey().id(), bad.getValue()).isTrue();
                assertThat(refused.body()).as("%s %s", bad.getKey().id(), bad.getValue())
                        .containsEntry("code", "TS0210001");
            }
            assertThat(requests).hasSize(requestsBeforeInvalid);
        } finally {
            server.stop(0);
        }
    }

    private static SourceDraftExchange executeSourceDraft(
            Map<String, String> environment,
            Map<String, Object> arguments,
            String connectorBody,
            String draftBody) throws Exception {
        return executeSourceDraft(environment, arguments, 200, connectorBody, draftBody);
    }

    private static SourceDraftExchange executeSourceDraft(
            Map<String, String> environment,
            Map<String, Object> arguments,
            int connectorStatus,
            String connectorBody,
            String draftBody) throws Exception {
        AtomicReference<Map<?, ?>> posted = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            if (exchange.getRequestMethod().equals("GET")) {
                answer(exchange, connectorStatus, connectorBody);
            } else {
                posted.set((Map<?, ?>) JsonReader.parse(new String(
                        exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
                answer(exchange, 200, draftBody);
            }
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(10), Duration.ofSeconds(30))) {
            McpOperationExecutor executor = new McpOperationExecutor(
                    baseOf(server), "token", environment, client);
            return new SourceDraftExchange(executor.execute(ControlOperations.SOURCE_DRAFT, arguments), posted.get());
        } finally {
            server.stop(0);
        }
    }

    private record SourceDraftExchange(McpResult result, Map<?, ?> posted) { }

    private static String observabilityFixture(String name) throws IOException {
        try (var input = McpOperationExecutorTest.class.getResourceAsStream(
                "/golden/observability/" + name)) {
            if (input == null) {
                throw new IOException("missing shared explanation fixture: " + name);
            }
            return new String(input.readAllBytes(), StandardCharsets.UTF_8).stripTrailing();
        }
    }

    private static void assertSourceDraftUnavailable(
            int connectorStatus, String connectorBody, String draftBody) throws Exception {
        assertThat(sourceDraftResult(connectorStatus, connectorBody, draftBody).body())
                .containsEntry("code", "TS0260001");
    }

    private static void answer(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    @FunctionalInterface
    private interface Handler {
        void handle(HttpExchange exchange) throws IOException;
    }
}
