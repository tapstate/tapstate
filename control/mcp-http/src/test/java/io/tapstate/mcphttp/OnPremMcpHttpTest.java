package io.tapstate.mcphttp;

import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.client.RequestBudget;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.CredentialAuthentication;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.VerifiedToken;
import io.tapstate.core.common.TapstateException;
import io.tapstate.mcpcore.ControlTransport;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class OnPremMcpHttpTest {

    private static final String READ_TOKEN = "cyxt_read1.secretread";
    private static final String WRITE_TOKEN = "cyxt_write1.secretwrite";
    private static final String ADMIN_TOKEN = "cyxt_admin1.secretadmin";

    private static ServletWebServerApplicationContext application;
    private static int port;
    private static final AtomicInteger AUTH_COUNT = new AtomicInteger();
    private static final AtomicReference<Scope> LAST_BOUND_SCOPE = new AtomicReference<>();
    private static final AtomicReference<String> LAST_PATH = new AtomicReference<>();
    private static final AtomicReference<Object> LAST_BODY = new AtomicReference<>();
    private static final AtomicReference<String> LAST_IF_MATCH = new AtomicReference<>();
    private static final AtomicReference<Map<String, String>> LAST_EXTRA_HEADERS = new AtomicReference<>();
    private static final AtomicInteger PUT_COUNT = new AtomicInteger();
    private static final AtomicReference<CountDownLatch> CALL_ENTERED = new AtomicReference<>();
    private static final AtomicReference<CountDownLatch> CALL_RELEASE = new AtomicReference<>();
    private static final AtomicReference<RuntimeException> NEXT_ERROR = new AtomicReference<>();
    private static final AtomicReference<RuntimeException> NEXT_AUTH_ERROR = new AtomicReference<>();

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @BeforeAll
    static void start() {
        application = (ServletWebServerApplicationContext) SpringApplication.run(
                Application.class,
                "--server.port=0",
                "--spring.main.banner-mode=off");
        port = application.getWebServer().getPort();
    }

    @AfterAll
    static void stop() {
        if (application != null) {
            application.close();
        }
    }

    @BeforeEach
    void reset() {
        AUTH_COUNT.set(0);
        LAST_BOUND_SCOPE.set(null);
        LAST_PATH.set(null);
        LAST_BODY.set(null);
        LAST_IF_MATCH.set(null);
        LAST_EXTRA_HEADERS.set(null);
        PUT_COUNT.set(0);
        CALL_ENTERED.set(null);
        CALL_RELEASE.set(null);
        NEXT_ERROR.set(null);
        NEXT_AUTH_ERROR.set(null);
    }

    @Test
    void negotiatesDirectStreamableHttpHandshakeAndListsScopedCatalogs() throws Exception {
        for (String version : List.of("2025-11-25", "2025-06-18", "2025-03-26")) {
            String init = """
                    {"jsonrpc":"2.0","id":1,"method":"initialize","params":{
                      "protocolVersion":"%s","capabilities":{},
                      "clientInfo":{"name":"codex-test","version":"1"}}}
                    """.formatted(version);
            HttpResponse<String> initResp = post(init, READ_TOKEN, version, "application/json, text/event-stream");
            assertThat(initResp.statusCode()).isEqualTo(200);
            assertThat(initResp.headers().firstValue("Mcp-Session-Id")).isEmpty();
            assertThat(initResp.headers().firstValue("Cache-Control")).contains("no-store");
            assertThat(json.readTree(initResp.body()).path("result").path("protocolVersion").asString())
                    .isEqualTo(version);
        }

        // Notifications/initialized returns 202 without requiring Accept: text/event-stream.
        HttpResponse<String> notified = post(
                "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}",
                READ_TOKEN, null, "application/json");
        assertThat(notified.statusCode()).isEqualTo(202);

        // Ping works statelessly with absent MCP-Protocol-Version header (2025-03-26 compatibility).
        HttpResponse<String> ping = post(
                "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}",
                READ_TOKEN, null, "application/json");
        assertThat(ping.statusCode()).isEqualTo(200);

        // Read-only token lists 23 read tools only.
        HttpResponse<String> readList = post(
                "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/list\"}",
                READ_TOKEN, "2025-11-25", "application/json");
        assertThat(readList.statusCode()).isEqualTo(200);
        List<String> readTools = toolNames(readList);
        assertThat(readTools).hasSize(23)
                .contains("source_get", "source_schema", "source_list", "connector_list",
                        "pipeline_preview", "pipeline_status", "data_browser_find")
                .doesNotContain("source_create", "source_update", "source_delete", "source_discover_schema",
                        "pipeline_delete", "pipeline_draft_delete",
                        "artifact_apply", "pipeline_start", "storage_status", "token_create");

        // Write token lists 37 remote-safe read + write tools.
        HttpResponse<String> writeList = post(
                "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/list\"}",
                WRITE_TOKEN, "2025-11-25", "application/json");
        assertThat(writeList.statusCode()).isEqualTo(200);
        List<String> writeTools = toolNames(writeList);
        assertThat(writeTools).hasSize(37)
                .contains("source_get", "source_create", "source_update", "source_delete", "source_schema",
                        "source_discover_schema", "artifact_apply", "pipeline_preview",
                        "pipeline_start", "pipeline_stop", "pipeline_pause", "pipeline_resume",
                        "pipeline_delete", "pipeline_draft_delete")
                .doesNotContain("storage_status", "configuration_export", "token_create");

        // Admin token is clamped to WRITE and never sees admin or storage tools.
        HttpResponse<String> adminList = post(
                "{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"tools/list\"}",
                ADMIN_TOKEN, "2025-11-25", "application/json");
        assertThat(adminList.statusCode()).isEqualTo(200);
        assertThat(toolNames(adminList)).containsExactlyInAnyOrderElementsOf(writeTools);
    }

    @Test
    void enforcesScopesAdminClampingNoEnvExpansionAndExceptionScrubbing() throws Exception {
        // Read token calling read tool succeeds and authenticates exactly once.
        AUTH_COUNT.set(0);
        HttpResponse<String> readSchema = post(
                "{\"jsonrpc\":\"2.0\",\"id\":10,\"method\":\"tools/call\",\"params\":{\"name\":\"source_schema\",\"arguments\":{\"id\":\"orders\"}}}",
                READ_TOKEN, "2025-11-25", "application/json");
        assertThat(readSchema.statusCode()).isEqualTo(200);
        assertThat(AUTH_COUNT.get()).isEqualTo(1);
        assertThat(LAST_PATH.get()).isEqualTo("/api/sources/orders/schema");
        assertThat(LAST_BOUND_SCOPE.get()).isEqualTo(Scope.READ);

        // Read token calling write tools (including delete tools) gets 403 insufficient_scope.
        for (String writeTool : List.of("source_discover_schema", "source_delete", "pipeline_delete", "pipeline_draft_delete")) {
            HttpResponse<String> forbiddenWrite = post(
                    "{\"jsonrpc\":\"2.0\",\"id\":11,\"method\":\"tools/call\",\"params\":{\"name\":\""
                            + writeTool + "\",\"arguments\":{}}}",
                    READ_TOKEN, "2025-11-25", "application/json");
            assertThat(forbiddenWrite.statusCode()).as(writeTool).isEqualTo(403);
            assertThat(forbiddenWrite.headers().firstValue("WWW-Authenticate"))
                    .contains("Bearer error=\"insufficient_scope\", scope=\"write\"");
        }

        // Write token calling source_delete, pipeline_delete (with & without draft), and pipeline_draft_delete.
        HttpResponse<String> srcDel = post(
                "{\"jsonrpc\":\"2.0\",\"id\":21,\"method\":\"tools/call\",\"params\":{\"name\":\"source_delete\","
                        + "\"arguments\":{\"id\":\"orders\",\"expectedContentHash\":\"hash-1\"}}}",
                WRITE_TOKEN, "2025-11-25", "application/json");
        assertThat(srcDel.statusCode()).isEqualTo(200);
        assertThat(json.readTree(srcDel.body()).path("result").path("structuredContent").path("deleted").asBoolean())
                .isTrue();
        assertThat(LAST_PATH.get()).isEqualTo("/api/sources/orders");
        assertThat(LAST_IF_MATCH.get()).isEqualTo("hash-1");

        HttpResponse<String> pipeDelNoDraft = post(
                "{\"jsonrpc\":\"2.0\",\"id\":22,\"method\":\"tools/call\",\"params\":{\"name\":\"pipeline_delete\","
                        + "\"arguments\":{\"id\":\"orders\",\"expectedContentHash\":\"hash-1\"}}}",
                WRITE_TOKEN, "2025-11-25", "application/json");
        assertThat(pipeDelNoDraft.statusCode()).isEqualTo(200);
        assertThat(json.readTree(pipeDelNoDraft.body()).path("result").path("structuredContent")
                .path("draftDeleted").asBoolean()).isFalse();
        assertThat(LAST_PATH.get()).isEqualTo("/api/pipelines/orders");
        assertThat(LAST_IF_MATCH.get()).isEqualTo("hash-1");
        assertThat(LAST_EXTRA_HEADERS.get()).containsEntry("If-Draft-Match", "\"none\"");

        HttpResponse<String> pipeDelWithDraft = post(
                "{\"jsonrpc\":\"2.0\",\"id\":23,\"method\":\"tools/call\",\"params\":{\"name\":\"pipeline_delete\","
                        + "\"arguments\":{\"id\":\"orders\",\"expectedContentHash\":\"hash-1\",\"expectedDraftRevision\":2}}}",
                WRITE_TOKEN, "2025-11-25", "application/json");
        assertThat(pipeDelWithDraft.statusCode()).isEqualTo(200);
        assertThat(json.readTree(pipeDelWithDraft.body()).path("result").path("structuredContent")
                .path("draftDeleted").asBoolean()).isTrue();
        assertThat(LAST_EXTRA_HEADERS.get()).containsEntry("If-Draft-Match", "\"2\"");

        HttpResponse<String> draftDel = post(
                "{\"jsonrpc\":\"2.0\",\"id\":24,\"method\":\"tools/call\",\"params\":{\"name\":\"pipeline_draft_delete\","
                        + "\"arguments\":{\"pipelineId\":\"orders\",\"expectedRevision\":3}}}",
                WRITE_TOKEN, "2025-11-25", "application/json");
        assertThat(draftDel.statusCode()).isEqualTo(200);
        assertThat(json.readTree(draftDel.body()).path("result").path("structuredContent").path("kind").asString())
                .isEqualTo("pipeline-draft");
        assertThat(LAST_PATH.get()).isEqualTo("/api/pipelines/orders/draft");
        assertThat(LAST_IF_MATCH.get()).isEqualTo("3");

        // Admin token calling write tool executes with clamped WRITE scope.
        HttpResponse<String> adminDiscover = post(
                "{\"jsonrpc\":\"2.0\",\"id\":12,\"method\":\"tools/call\",\"params\":{\"name\":\"source_discover_schema\",\"arguments\":{\"id\":\"orders\"}}}",
                ADMIN_TOKEN, "2025-11-25", "application/json");
        assertThat(adminDiscover.statusCode()).isEqualTo(200);
        assertThat(LAST_PATH.get()).isEqualTo("/api/sources/orders:discover-schema");
        assertThat(LAST_BOUND_SCOPE.get()).isEqualTo(Scope.WRITE);

        // Server-side ${ENV_VAR} expansion is strictly disabled on remote HTTP MCP.
        HttpResponse<String> connTest = post(
                """
                {"jsonrpc":"2.0","id":13,"method":"tools/call","params":{
                  "name":"connection_test",
                  "arguments":{"id":"orders","connectorId":"mysql","settings":{"password":"${PATH}"}}}}
                """,
                WRITE_TOKEN, "2025-11-25", "application/json");
        assertThat(connTest.statusCode()).isEqualTo(200);
        assertThat(LAST_BODY.get()).isInstanceOf(Map.class);
        Map<?, ?> posted = (Map<?, ?>) LAST_BODY.get();
        assertThat(((Map<?, ?>) posted.get("settings")).get("password")).isEqualTo("${PATH}");

        // Server-side ${ENV_VAR} expansion is strictly disabled on remote HTTP MCP for source_create as well.
        HttpResponse<String> sourceCreateResp = post(
                """
                {"jsonrpc":"2.0","id":16,"method":"tools/call","params":{
                  "name":"source_create",
                  "arguments":{"id":"orders","connector":"mysql","mode":"cdc",
                    "config":{"host":"db.example","port":3306,"database":"orders","username":"app","password":"${PATH}"}}}}
                """,
                WRITE_TOKEN, "2025-11-25", "application/json");
        assertThat(sourceCreateResp.statusCode()).isEqualTo(200);
        assertThat(LAST_PATH.get()).isEqualTo("/api/sources");
        assertThat(((Map<?, ?>) ((Map<?, ?>) LAST_BODY.get()).get("config")).get("password")).isEqualTo("${PATH}");

        // Server-side ${ENV_VAR} expansion is strictly disabled on remote HTTP MCP for source_update as well.
        HttpResponse<String> sourceUpdateResp = post(
                """
                {"jsonrpc":"2.0","id":17,"method":"tools/call","params":{
                  "name":"source_update",
                  "arguments":{"id":"orders","expectedContentHash":"hash-1","connector":"mysql","mode":"cdc",
                    "config":{"host":"db.example","port":3306,"database":"orders","username":"app","password":"${PATH}"}}}}
                """,
                WRITE_TOKEN, "2025-11-25", "application/json");
        assertThat(sourceUpdateResp.statusCode()).isEqualTo(200);
        assertThat(LAST_PATH.get()).isEqualTo("/api/sources/orders");
        assertThat(((Map<?, ?>) ((Map<?, ?>) LAST_BODY.get()).get("config")).get("password")).isEqualTo("${PATH}");

        // Changing connector without supplying config is rejected with MALFORMED_REQUEST and sends zero PUT.
        PUT_COUNT.set(0);
        HttpResponse<String> rejectedConnectorChange = post(
                """
                {"jsonrpc":"2.0","id":18,"method":"tools/call","params":{
                  "name":"source_update",
                  "arguments":{"id":"orders","expectedContentHash":"hash-1","connector":"aws-rds-mysql"}}}
                """,
                WRITE_TOKEN, "2025-11-25", "application/json");
        assertThat(rejectedConnectorChange.statusCode()).isEqualTo(200);
        JsonNode rejectedConnectorResult = json.readTree(rejectedConnectorChange.body()).path("result");
        assertThat(rejectedConnectorResult.path("isError").asBoolean()).isTrue();
        assertThat(rejectedConnectorResult.path("structuredContent").path("code").asString())
                .isEqualTo(ControlError.MALFORMED_REQUEST.code());
        assertThat(PUT_COUNT.get()).isZero();

        // Supplying the same connector without config still merges current config and sends PUT cleanly.
        HttpResponse<String> sameConnectorUpdate = post(
                """
                {"jsonrpc":"2.0","id":19,"method":"tools/call","params":{
                  "name":"source_update",
                  "arguments":{"id":"orders","expectedContentHash":"hash-1","connector":"mysql",
                    "metadata":{"description":"Same connector"}}}}
                """,
                WRITE_TOKEN, "2025-11-25", "application/json");
        assertThat(sameConnectorUpdate.statusCode()).isEqualTo(200);
        JsonNode sameConnectorResult = json.readTree(sameConnectorUpdate.body()).path("result");
        assertThat(sameConnectorResult.path("isError").asBoolean()).isFalse();
        assertThat(PUT_COUNT.get()).isEqualTo(1);
        assertThat(((Map<?, ?>) LAST_BODY.get()).get("connector")).isEqualTo("mysql");
        assertThat(((Map<?, ?>) ((Map<?, ?>) LAST_BODY.get()).get("config")).get("host")).isEqualTo("db.example");
        Map<?, ?> sameConnectorMeta = (Map<?, ?>) ((Map<?, ?>) LAST_BODY.get()).get("metadata");
        assertThat(sameConnectorMeta.get("description")).isEqualTo("Same connector");
        assertThat((Map<?, ?>) sameConnectorMeta.get("labels")).isEqualTo(Map.of("team", "sales"));

        // Explicit labels: {} clears labels while preserving current description over HTTP /mcp.
        HttpResponse<String> clearLabelsUpdate = post(
                """
                {"jsonrpc":"2.0","id":20,"method":"tools/call","params":{
                  "name":"source_update",
                  "arguments":{"id":"orders","expectedContentHash":"hash-1","metadata":{"labels":{}}}}}
                """,
                WRITE_TOKEN, "2025-11-25", "application/json");
        assertThat(clearLabelsUpdate.statusCode()).isEqualTo(200);
        assertThat(json.readTree(clearLabelsUpdate.body()).path("result").path("isError").asBoolean()).isFalse();
        Map<?, ?> clearedLabelsMeta = (Map<?, ?>) ((Map<?, ?>) LAST_BODY.get()).get("metadata");
        assertThat((Map<?, ?>) clearedLabelsMeta.get("labels")).isEmpty();
        assertThat(clearedLabelsMeta.get("description")).isEqualTo("old");

        // Read token calling pipeline_preview aggregates NDJSON preview output and never expands server env vars.
        HttpResponse<String> previewResp = post(
                """
                {"jsonrpc":"2.0","id":15,"method":"tools/call","params":{
                  "name":"pipeline_preview",
                  "arguments":{"pipelineId":"orders","rootLimit":5,"drafts":[{"content":"expr: \\"${PATH}\\""}]}}}
                """,
                READ_TOKEN, "2025-11-25", "application/json");
        assertThat(previewResp.statusCode()).isEqualTo(200);
        assertThat(LAST_PATH.get()).isEqualTo("/api/artifacts:preview");
        assertThat(LAST_BOUND_SCOPE.get()).isEqualTo(Scope.READ);
        JsonNode previewResult = json.readTree(previewResp.body()).path("result");
        assertThat(previewResult.path("isError").asBoolean()).isFalse();
        assertThat(previewResult.path("structuredContent").path("status").asString()).isEqualTo("completed");
        assertThat(previewResult.path("structuredContent").path("rowCount").asLong()).isEqualTo(1L);
        assertThat(((Map<?, ?>) ((List<?>) ((Map<?, ?>) LAST_BODY.get()).get("drafts")).getFirst()).get("content"))
                .isEqualTo("expr: \"${PATH}\"");

        // Unexpected unchecked exception is scrubbed to -32603 + correlationId without message leakage.
        NEXT_ERROR.set(new IllegalStateException("secret-db-password-marker"));
        HttpResponse<String> scrubbed = post(
                "{\"jsonrpc\":\"2.0\",\"id\":14,\"method\":\"tools/call\",\"params\":{\"name\":\"source_schema\",\"arguments\":{\"id\":\"orders\"}}}",
                READ_TOKEN, "2025-11-25", "application/json");
        assertThat(scrubbed.statusCode()).isEqualTo(200);
        JsonNode result = json.readTree(scrubbed.body()).path("result");
        assertThat(result.path("isError").asBoolean()).isTrue();
        assertThat(result.path("structuredContent").path("code").asInt()).isEqualTo(-32603);
        assertThat(result.path("structuredContent").path("correlationId").asString()).isNotBlank();
        assertThat(scrubbed.body()).doesNotContain("secret-db-password-marker", "IllegalStateException");
    }

    @Test
    void enforcesOriginCookieTokenPrefixMethodPayloadLimitAndBulkhead() throws Exception {
        // Non-POST returns 405 Allow: POST.
        HttpResponse<String> getResp = http.send(
                HttpRequest.newBuilder(base()).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(getResp.statusCode()).isEqualTo(405);
        assertThat(getResp.headers().firstValue("Allow")).contains("POST");

        // Origin header returns 403 before authentication.
        AUTH_COUNT.set(0);
        HttpResponse<String> withOrigin = http.send(
                HttpRequest.newBuilder(base())
                        .header("Content-Type", "application/json")
                        .header("Origin", "http://evil.example.test")
                        .header("Authorization", "Bearer " + READ_TOKEN)
                        .POST(HttpRequest.BodyPublishers.ofString("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(withOrigin.statusCode()).isEqualTo(403);
        assertThat(AUTH_COUNT.get()).isZero();

        // Cookie header returns 401 before authentication.
        HttpResponse<String> withCookie = http.send(
                HttpRequest.newBuilder(base())
                        .header("Content-Type", "application/json")
                        .header("Cookie", "tapstate-op-session=tss_abc.def")
                        .header("Authorization", "Bearer " + READ_TOKEN)
                        .POST(HttpRequest.BodyPublishers.ofString("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(withCookie.statusCode()).isEqualTo(401);
        assertThat(AUTH_COUNT.get()).isZero();

        // Human JWT (non-cyxt_) is rejected with 401 before calling authenticator.
        HttpResponse<String> humanJwt = post(
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}",
                "eyJhbGciOiJIUzI1NiJ9.payload.sig", "2025-11-25", "application/json");
        assertThat(humanJwt.statusCode()).isEqualTo(401);
        assertThat(AUTH_COUNT.get()).isZero();

        // Unsupported protocol header returns 400.
        HttpResponse<String> badVersion = post(
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}",
                READ_TOKEN, "2099-01-01", "application/json");
        assertThat(badVersion.statusCode()).isEqualTo(400);

        // Incompatible Accept header returns 406.
        HttpResponse<String> badAccept = post(
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}",
                READ_TOKEN, "2025-11-25", "text/html");
        assertThat(badAccept.statusCode()).isEqualTo(406);

        // Oversized payload > 256 KiB returns 413.
        byte[] oversized = new byte[OnPremMcpRequestFilter.MAX_BODY_BYTES + 1];
        HttpResponse<String> tooBig = http.send(
                HttpRequest.newBuilder(base())
                        .header("Content-Type", "application/json")
                        .header("Accept", "application/json")
                        .header("Authorization", "Bearer " + READ_TOKEN)
                        .POST(HttpRequest.BodyPublishers.ofByteArray(oversized))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(tooBig.statusCode()).isEqualTo(413);

        // Storage / admin tools are rejected with 400.
        HttpResponse<String> storageRefused = post(
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"storage_status\",\"arguments\":{}}}",
                ADMIN_TOKEN, "2025-11-25", "application/json");
        assertThat(storageRefused.statusCode()).isEqualTo(400);

        // Missing or non-Bearer Authorization returns 401 before calling authenticator.
        AUTH_COUNT.set(0);
        assertThat(post("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}", null, "2025-11-25", "application/json")
                .statusCode()).isEqualTo(401);
        HttpResponse<String> basicAuth = http.send(
                HttpRequest.newBuilder(base())
                        .header("Content-Type", "application/json")
                        .header("Authorization", "Basic dXNlcjpwYXNz")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(basicAuth.statusCode()).isEqualTo(401);
        assertThat(AUTH_COUNT.get()).isZero();

        // Unknown machine token and auth failures map to 401; non-auth TapstateException maps to 503.
        assertThat(post("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}",
                "cyxt_unknown.secret", "2025-11-25", "application/json").statusCode()).isEqualTo(401);
        NEXT_AUTH_ERROR.set(new TapstateException(ControlError.UNAUTHENTICATED, Map.of(), null));
        assertThat(post("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}",
                READ_TOKEN, "2025-11-25", "application/json").statusCode()).isEqualTo(401);
        NEXT_AUTH_ERROR.set(new TapstateException(ControlError.AUTH_FAILED, Map.of("reason", "expired"), null));
        assertThat(post("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}",
                READ_TOKEN, "2025-11-25", "application/json").statusCode()).isEqualTo(401);
        NEXT_AUTH_ERROR.set(new TapstateException(ControlError.UNREACHABLE, Map.of(), null));
        assertThat(post("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}",
                READ_TOKEN, "2025-11-25", "application/json").statusCode()).isEqualTo(503);

        // Duplicate MCP-Protocol-Version header returns 400; absent/wildcard Accept headers succeed.
        HttpResponse<String> dupVersion = http.send(
                HttpRequest.newBuilder(base())
                        .header("Content-Type", "application/json")
                        .header("Authorization", "Bearer " + READ_TOKEN)
                        .header("MCP-Protocol-Version", "2025-11-25")
                        .header("MCP-Protocol-Version", "2025-06-18")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(dupVersion.statusCode()).isEqualTo(400);
        assertThat(post("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}", READ_TOKEN, "", null)
                .statusCode()).isEqualTo(200);
        assertThat(post("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}", READ_TOKEN, "2025-11-25", "*/*")
                .statusCode()).isEqualTo(200);

        // Malformed or disallowed JSON-RPC payloads return 400.
        for (String badBody : List.of(
                "",
                "{not-json",
                "[]",
                "{\"jsonrpc\":\"1.0\",\"id\":1,\"method\":\"ping\"}",
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":123}",
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"notifications/initialized\"}",
                "{\"jsonrpc\":\"2.0\",\"method\":\"ping\"}",
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"resources/list\"}")) {
            assertThat(post(badBody, READ_TOKEN, "2025-11-25", "application/json").statusCode())
                    .as(badBody)
                    .isEqualTo(400);
        }

        // Concurrency bulkhead (maxConcurrentCalls = 1) rejects concurrent overflow with 503 Retry-After: 1.
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CALL_ENTERED.set(entered);
        CALL_RELEASE.set(release);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<HttpResponse<String>> first = executor.submit(() -> post(
                    "{\"jsonrpc\":\"2.0\",\"id\":20,\"method\":\"tools/call\",\"params\":{\"name\":\"source_schema\",\"arguments\":{\"id\":\"orders\"}}}",
                    READ_TOKEN, "2025-11-25", "application/json"));
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            HttpResponse<String> overflow = post(
                    "{\"jsonrpc\":\"2.0\",\"id\":21,\"method\":\"tools/call\",\"params\":{\"name\":\"source_schema\",\"arguments\":{\"id\":\"orders\"}}}",
                    READ_TOKEN, "2025-11-25", "application/json");
            assertThat(overflow.statusCode()).isEqualTo(503);
            assertThat(overflow.headers().firstValue("Retry-After")).contains("1");
            release.countDown();
            assertThat(first.get(5, TimeUnit.SECONDS).statusCode()).isEqualTo(200);
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    private List<String> toolNames(HttpResponse<String> response) {
        List<String> names = new ArrayList<>();
        for (JsonNode tool : json.readTree(response.body()).path("result").path("tools")) {
            names.add(tool.path("name").asString());
        }
        return names;
    }

    private HttpResponse<String> post(String body, String token, String protocolVersion, String accept) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(base())
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        if (token != null) {
            builder.header("Authorization", "Bearer " + token);
        }
        if (protocolVersion != null) {
            builder.header("MCP-Protocol-Version", protocolVersion);
        }
        if (accept != null) {
            builder.header("Accept", accept);
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private URI base() {
        return URI.create("http://127.0.0.1:" + port + "/mcp");
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @Import(OnPremMcpConfiguration.class)
    static class Application {

        @Bean
        OnPremMcpConcurrency concurrency() {
            return new OnPremMcpConcurrency(1);
        }

        @Bean
        OnPremMcpAuthenticator authenticator() {
            return bearer -> {
                AUTH_COUNT.incrementAndGet();
                RuntimeException authError = NEXT_AUTH_ERROR.getAndSet(null);
                if (authError != null) {
                    throw authError;
                }
                Scope scope = switch (bearer) {
                    case READ_TOKEN -> Scope.READ;
                    case WRITE_TOKEN -> Scope.WRITE;
                    case ADMIN_TOKEN -> Scope.ADMIN;
                    default -> null;
                };
                if (scope == null) {
                    return Optional.empty();
                }
                CredentialAuthentication auth = new CredentialAuthentication(
                        new VerifiedToken("token:" + scope.name().toLowerCase(), scope),
                        Optional.empty(),
                        Optional.empty(),
                        () -> { });
                return Optional.of(OnPremMcpAuthenticator.AuthenticatedSession.of(auth));
            };
        }

        @Bean
        OnPremMcpContextBinder binder() {
            return new OnPremMcpContextBinder() {
                @Override
                public <T> T runAs(
                        OnPremMcpAuthenticator.AuthenticatedSession session,
                        java.util.function.Supplier<T> action) {
                    LAST_BOUND_SCOPE.set(session.effectiveScope());
                    return action.get();
                }
            };
        }

        @Bean
        ControlTransport transport() {
            return new ControlTransport() {
                @Override
                public ControlResponse get(String path) {
                    if ("/api/sources/orders".equals(path)) {
                        LAST_PATH.set(path);
                        LAST_BODY.set(null);
                        return new ControlResponse.Success(200, Map.of(
                                "id", "orders",
                                "connector", "mysql",
                                "metadata", Map.of("labels", Map.of("team", "sales"), "description", "old"),
                                "config", Map.of("host", "db.example", "port", 3306),
                                "contentHash", "hash-1"));
                    }
                    return handle(path, null);
                }

                @Override
                public ControlResponse post(String path, Object body, RequestBudget budget) {
                    return handle(path, body);
                }

                @Override
                public ControlResponse post(String path, Object body, RequestBudget budget, String expectedContentHash) {
                    return handle(path, body);
                }

                @Override
                public ControlResponse postNdjson(String path, Object body, RequestBudget budget) {
                    LAST_PATH.set(path);
                    LAST_BODY.set(body);
                    return new ControlResponse.Success(200, List.of(
                            Map.of("runId", "op-run-1", "candidateHash", "op-hash-1", "seq", 0L,
                                    "kind", "run.accepted", "payload", Map.of("pipelineId", "orders", "rootLimit", 5)),
                            Map.of("runId", "op-run-1", "candidateHash", "op-hash-1", "seq", 1L,
                                    "kind", "result.completed", "payload", Map.of(
                                            "format", "logical-json",
                                            "documents", List.of(Map.of("id", 1L)),
                                            "logicalDocuments", List.of(Map.of("id", 1L)),
                                            "complete", true,
                                            "rowCount", 1L,
                                            "rootRows", 1L,
                                            "truncated", false)),
                            Map.of("runId", "op-run-1", "candidateHash", "op-hash-1", "seq", 2L,
                                    "kind", "run.completed", "payload", Map.of("rowCount", 1L))));
                }

                @Override
                public ControlResponse put(String path, Object body, RequestBudget budget, String expectedContentHash) {
                    PUT_COUNT.incrementAndGet();
                    return handle(path, body);
                }

                @Override
                public ControlResponse delete(String path, String expectedContentHash) {
                    return delete(path, expectedContentHash, Map.of());
                }

                @Override
                public ControlResponse delete(String path, String expectedContentHash, Map<String, String> extraHeaders) {
                    LAST_IF_MATCH.set(expectedContentHash);
                    LAST_EXTRA_HEADERS.set(extraHeaders == null ? Map.of() : Map.copyOf(extraHeaders));
                    handle(path, null);
                    return new ControlResponse.Success(204, null);
                }

                @Override
                public ControlResponse executeStorage(String operationId, Map<String, Object> arguments) {
                    throw new UnsupportedOperationException();
                }

                private ControlResponse handle(String path, Object body) {
                    LAST_PATH.set(path);
                    LAST_BODY.set(body);
                    CountDownLatch entered = CALL_ENTERED.get();
                    CountDownLatch release = CALL_RELEASE.get();
                    if (entered != null && release != null) {
                        entered.countDown();
                        try {
                            release.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    RuntimeException error = NEXT_ERROR.getAndSet(null);
                    if (error != null) {
                        throw error;
                    }
                    return new ControlResponse.Success(200, Map.of("ok", true, "path", path));
                }
            };
        }
    }
}
