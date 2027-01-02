package io.tapstate.e2e;

import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.testsupport.RequiresCloudReleaseInputs;
import io.tapstate.testsupport.RequiresDocker;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.ProxySelector;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The declarative specification vocabulary cannot drive Cloud cookie hosts, browser analytics consent cookies,
 * or loopback control-plane event and analytics-config inspection.
 */
@RequiresDocker
@RequiresCloudReleaseInputs
class CloudAnalyticsActorAndConfigIT {

    private static final String ACTOR_ID = "65f1a2b3c4d5e6f708192a3b";
    private static final String AMPLITUDE_API_KEY = "0123456789abcdef0123456789abcdef";
    private static final String PROD_CONSENTED_OP = "11111111-1111-4111-8111-111111111111";
    private static final String PROD_DENIED_OP = "22222222-2222-4222-8222-222222222222";
    private static final String DEV_CONSENTED_OP = "33333333-3333-4333-8333-333333333333";
    private static final String LOCAL_HOST_OP = "44444444-4444-4444-8444-444444444444";

    @Test
    void cloudContextReturnsAnalyticsKeyAndOnlyConsentedCloudHostRequestsCarryActorId() throws Exception {
        try (PreparedNativeStore storage = PreparedNativeStore.createCloud();
                AtlasRuntime runtime = new AtlasRuntime(storage)) {
            runtime.userId(ACTOR_ID);
            runtime.amplitudeApiKey(AMPLITUDE_API_KEY);
            try (ServerHandle server = runtime.launch(Tiers.IN_PROCESS,
                    List.of("--spring.main.sources=" + io.tapstate.app.LoopbackProductEventsFixture.class.getName()));
                    HttpClient http = HttpClient.newBuilder()
                            .proxy(ProxySelector.of(null))
                            .followRedirects(HttpClient.Redirect.NEVER)
                            .build()) {
                String code = runtime.issueExchangeCode(server);
                HttpResponse<Void> login = http.send(
                        HttpRequest.newBuilder(server.baseUrl().resolve("/auth/exchange?code=" + code))
                                .timeout(Duration.ofSeconds(10))
                                .GET()
                                .build(),
                        HttpResponse.BodyHandlers.discarding());
                assertThat(login.statusCode()).isEqualTo(302);
                String setCookie = login.headers().firstValue("Set-Cookie").orElseThrow();
                String sessionCookie = setCookie.substring(0, setCookie.indexOf(';'));

                ControlPlane control = new ControlPlane(server.baseUrl());
                control.useCloudSessionCookie(sessionCookie);
                storage.awaitBusiness(control);

                // 1. Authenticated Cloud cluster context exposes the control plane's browser analytics key.
                HttpResponse<String> contextResponse = http.send(
                        HttpRequest.newBuilder(server.baseUrl().resolve("/api/cluster/context"))
                                .timeout(Duration.ofSeconds(10))
                                .header("Cookie", sessionCookie)
                                .GET()
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(contextResponse.statusCode()).isEqualTo(200);
                Map<?, ?> contextBody = (Map<?, ?>) JsonReader.parse(contextResponse.body());
                assertThat(contextBody.get("amplitudeApiKey")).isEqualTo(AMPLITUDE_API_KEY);

                // 2. Consented production Cloud host carries analytics_actor_id on product outcome events.
                int prodConsentedStatus = postConnectionTest(
                        server.baseUrl(), "demo.cloud.tapstate.com",
                        sessionCookie + "; tapstate-analytics-consent-v1=granted",
                        PROD_CONSENTED_OP, "consented_prod_probe");
                assertThat(prodConsentedStatus).isNotIn(401, 403);

                Map<?, ?> prodConsentedStart = awaitEventByOperation(runtime, "data_source_connection_start", PROD_CONSENTED_OP);
                Map<?, ?> prodConsentedFailed = awaitEventByOperation(runtime, "data_source_connection_failed", PROD_CONSENTED_OP);
                assertThat(prodConsentedStart.get("amplitude_owner")).isEqualTo("cluster_console");
                assertThat(prodConsentedFailed.get("amplitude_owner")).isEqualTo("cluster_console");
                assertThat(prodConsentedStart.get("analytics_actor_id")).isEqualTo(ACTOR_ID);
                assertThat(prodConsentedFailed.get("analytics_actor_id")).isEqualTo(ACTOR_ID);

                // 3. Denied consent omits analytics_actor_id on the same Cloud host.
                int prodDeniedStatus = postConnectionTest(
                        server.baseUrl(), "demo.cloud.tapstate.com",
                        sessionCookie + "; tapstate-analytics-consent-v1=denied",
                        PROD_DENIED_OP, "denied_prod_probe");
                assertThat(prodDeniedStatus).isNotIn(401, 403);

                Map<?, ?> prodDeniedStart = awaitEventByOperation(runtime, "data_source_connection_start", PROD_DENIED_OP);
                Map<?, ?> prodDeniedFailed = awaitEventByOperation(runtime, "data_source_connection_failed", PROD_DENIED_OP);
                assertThat(prodDeniedStart.containsKey("analytics_actor_id")).isFalse();
                assertThat(prodDeniedFailed.containsKey("analytics_actor_id")).isFalse();

                // 4. Dev Cloud host requires the dev consent cookie and forwards analytics_actor_id when granted.
                int devConsentedStatus = postConnectionTest(
                        server.baseUrl(), "demo.dev.cloud.tapstate.com",
                        sessionCookie + "; tapstate-dev-analytics-consent-v1=granted",
                        DEV_CONSENTED_OP, "consented_dev_probe");
                assertThat(devConsentedStatus).isNotIn(401, 403);

                Map<?, ?> devConsentedStart = awaitEventByOperation(runtime, "data_source_connection_start", DEV_CONSENTED_OP);
                assertThat(devConsentedStart.get("analytics_actor_id")).isEqualTo(ACTOR_ID);

                // 5. Non-Cloud host never attaches analytics_actor_id even when a consent cookie is present.
                String loopbackHost = server.baseUrl().getHost() + ":" + server.baseUrl().getPort();
                int localHostStatus = postConnectionTest(
                        server.baseUrl(), loopbackHost,
                        sessionCookie + "; tapstate-analytics-consent-v1=granted",
                        LOCAL_HOST_OP, "loopback_probe");
                assertThat(localHostStatus).isNotIn(401, 403);

                Map<?, ?> localHostStart = awaitEventByOperation(runtime, "data_source_connection_start", LOCAL_HOST_OP);
                assertThat(localHostStart.containsKey("analytics_actor_id")).isFalse();
            }
        }
    }

    private static Map<?, ?> awaitEventByOperation(AtlasRuntime runtime, String eventName, String operationId) {
        return Await.answered(
                "Cloud product event " + eventName + " for operation " + operationId,
                Duration.ofSeconds(20),
                () -> runtime.productPayloads(eventName).stream()
                        .filter(payload -> operationId.equals(payload.get("operation_id")))
                        .findFirst());
    }

    private static int postConnectionTest(URI baseUrl, String hostHeader, String cookieHeader,
            String operationId, String connectionId) throws IOException {
        byte[] body = JsonWriter.write(Map.of(
                "id", connectionId,
                "connectorId", "mysql",
                "settings", Map.of())).getBytes(StandardCharsets.UTF_8);
        String request = "POST /api/connections:test HTTP/1.1\r\n"
                + "Host: " + hostHeader + "\r\n"
                + "Origin: http://" + hostHeader + "\r\n"
                + "Cookie: " + cookieHeader + "\r\n"
                + "X-Tapstate-Analytics-Operation-Id: " + operationId + "\r\n"
                + "X-Tapstate-Analytics-Retry-Count: 0\r\n"
                + "Content-Type: application/json\r\n"
                + "Content-Length: " + body.length + "\r\n"
                + "Connection: close\r\n\r\n";
        try (Socket socket = new Socket(baseUrl.getHost(), baseUrl.getPort())) {
            socket.setSoTimeout(15_000);
            var out = socket.getOutputStream();
            out.write(request.getBytes(StandardCharsets.US_ASCII));
            out.write(body);
            out.flush();
            String response = readAll(socket.getInputStream());
            String statusLine = response.lines().findFirst().orElse("");
            String[] parts = statusLine.split(" ");
            assertThat(parts.length)
                    .as("valid HTTP status line for host %s: %s", hostHeader, statusLine)
                    .isGreaterThanOrEqualTo(2);
            return Integer.parseInt(parts[1]);
        }
    }

    private static String readAll(InputStream in) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        byte[] chunk = new byte[4096];
        int read;
        while ((read = in.read(chunk)) != -1) {
            buffer.write(chunk, 0, read);
        }
        return buffer.toString(StandardCharsets.UTF_8);
    }
}
