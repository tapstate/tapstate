package io.tapstate.app;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapstate.cloud.sdk.ApiClient;
import io.tapstate.cloud.sdk.ApiException;
import io.tapstate.cloud.sdk.api.C2ClusterEventsApi;
import io.tapstate.cloud.sdk.api.C2ClusterNotificationsApi;
import io.tapstate.cloud.sdk.model.ClusterEventRequest;
import io.tapstate.cloud.sdk.model.ApiResponseEventResponse;
import io.tapstate.cloud.sdk.model.NotificationSendRequest;
import io.tapstate.core.alerting.AlertChannelPolicy;
import io.tapstate.core.alerting.DeliveryEvidence.Outcome;
import io.tapstate.spi.alerting.NotificationChannel;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.net.ssl.SSLContext;
import org.apache.hc.client5.http.DnsResolver;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.ClientTlsStrategyBuilder;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.io.CloseMode;

/** Single-attempt SDK adapter. Durable admission, deduplication and DNS refresh belong to the host. */
final class CloudAlertSdkChannel implements NotificationChannel {
    private static final String OBJECT_ID_PATTERN = "[a-fA-F0-9]{24}";
    private static final String EVENT_PAYLOAD = "eventPayload";
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Destination binding;
    private final AlertChannelPolicy.Capability capability;
    private final URI origin;
    private final String token;
    private final String expectedOrg;
    private final InetAddress[] addresses;
    private final SSLContext ssl;
    private final Clock clock;
    private final Duration totalTimeout;
    private final Semaphore slots = new Semaphore(2);
    private final Set<CloseableHttpClient> clients = ConcurrentHashMap.newKeySet();
    private final ScheduledThreadPoolExecutor deadlines = new ScheduledThreadPoolExecutor(1, task -> {
        Thread t = new Thread(task, "tapstate-cloud-alert-deadline"); t.setDaemon(true); return t;
    });
    private final AtomicBoolean closed = new AtomicBoolean();

    CloudAlertSdkChannel(AlertChannelPolicy.Deployment deployment, Destination binding, URI origin, String token,
            String expectedOrg, InetAddress[] trustedAddresses, SSLContext ssl, Clock clock) {
        this(deployment, binding, origin, token, expectedOrg, trustedAddresses, ssl, clock, Duration.ofSeconds(30), false);
    }
    CloudAlertSdkChannel(AlertChannelPolicy.Deployment deployment, Destination binding, URI origin, String token,
            String expectedOrg, InetAddress[] trustedAddresses, SSLContext ssl, Clock clock, Duration timeout, boolean localFixture) {
        this.binding = Objects.requireNonNull(binding); this.origin = Objects.requireNonNull(origin);
        this.capability = switch (binding.channelType()) {
            case "cloud-sdk" -> AlertChannelPolicy.CLOUD_EVENTS;
            case "cloud-sdk-email" -> AlertChannelPolicy.CLOUD_EMAIL;
            default -> throw CloudAlertEventWire.invalid("sdkBinding");
        };
        AlertChannelPolicy.requireDeliverable(deployment, capability);
        this.ssl = Objects.requireNonNull(ssl); this.clock = Objects.requireNonNull(clock);
        if (!binding.scope().clusterId().matches(OBJECT_ID_PATTERN)
                || origin.getHost() == null || origin.getRawUserInfo() != null || origin.getRawQuery() != null || origin.getRawFragment() != null
                || !(origin.getPath().isEmpty() || origin.getPath().equals("/"))
                || !CloudRuntimeSettings.permitsCredentialTransport(origin, localFixture)
                || token == null || token.isBlank() || token.length() > 4096 || token.codePoints().anyMatch(Character::isISOControl)
                || trustedAddresses == null || trustedAddresses.length == 0 || trustedAddresses.length > 8
                || timeout == null || timeout.isZero() || timeout.isNegative() || timeout.compareTo(Duration.ofSeconds(30)) > 0
                || (expectedOrg != null && (!expectedOrg.matches(OBJECT_ID_PATTERN)))) { throw CloudAlertEventWire.invalid("sdkBinding"); }
        this.token = token; this.expectedOrg = expectedOrg; this.addresses = trustedAddresses.clone();
        for (InetAddress address : addresses) { Objects.requireNonNull(address); }
        this.totalTimeout = timeout;
        deadlines.setRemoveOnCancelPolicy(true);
    }
    @Override public AlertChannelPolicy.Capability capability() { return capability; }
    @Override public Result send(Request request) throws InterruptedException {
        if (Thread.currentThread().isInterrupted()) { throw new InterruptedException(); }
        if (!binding.equals(request.destination()) || request.purpose() != Purpose.BUSINESS || !request.contentType().equals("application/json")
                || request.payload().length > CloudAlertEventWire.MAX_BYTES) { throw CloudAlertEventWire.invalid("frozenRequest"); }
        var payload = decodePayload(request.payload());
        Duration remaining = Duration.between(clock.instant(), request.deadline());
        if (remaining.isNegative() || remaining.isZero()) { return result(Outcome.NOT_ACCEPTED, Action.STOP, Phase.DEADLINE, 0, null); }
        if (closed.get() || !slots.tryAcquire()) { return result(Outcome.NOT_ACCEPTED, Action.PAUSE, Phase.CAPACITY, 0, null); }
        CloseableHttpClient http = null;
        java.util.concurrent.ScheduledFuture<?> timer = null;
        java.util.concurrent.ScheduledFuture<?> interrupt = null;
        AtomicBoolean expired = new AtomicBoolean();
        try {
            if (closed.get()) { return result(Outcome.NOT_ACCEPTED, Action.PAUSE, Phase.CAPACITY, 0, null); }
            DnsResolver dns = new DnsResolver() {
                @Override public InetAddress[] resolve(String host) throws java.net.UnknownHostException {
                    if (!host.equalsIgnoreCase(origin.getHost())) { throw new java.net.UnknownHostException("unbound host"); }
                    return addresses.clone();
                }
                @Override public String resolveCanonicalHostname(String host) { return origin.getHost(); }
            };
            var manager = PoolingHttpClientConnectionManagerBuilder.create().setDnsResolver(dns)
                    .setConnectionFactory(org.apache.hc.client5.http.impl.io.ManagedHttpClientConnectionFactory.builder()
                            .http1Config(org.apache.hc.core5.http.config.Http1Config.custom().setMaxHeaderCount(64).setMaxLineLength(8192).build()).build())
                    .setTlsSocketStrategy(ClientTlsStrategyBuilder.create().setSslContext(ssl).buildClassic())
                    .setMaxConnTotal(1).setMaxConnPerRoute(1).build();
            http = HttpClients.custom().setConnectionManager(manager).disableAutomaticRetries().disableRedirectHandling()
                    .disableCookieManagement().disableAuthCaching().build();
            clients.add(http);
            CloseableHttpClient active = http;
            Thread caller = Thread.currentThread();
            remaining = Duration.between(clock.instant(), request.deadline());
            if (remaining.isNegative() || remaining.isZero() || closed.get()) { return result(Outcome.NOT_ACCEPTED, Action.STOP, Phase.DEADLINE, 0, null); }
            Duration budget = remaining.compareTo(totalTimeout) < 0 ? remaining : totalTimeout;
            timer = deadlines.schedule(() -> { expired.set(true); active.close(CloseMode.IMMEDIATE); }, budget.toNanos(), TimeUnit.NANOSECONDS);
            interrupt = deadlines.scheduleAtFixedRate(() -> { if (caller.isInterrupted()) { active.close(CloseMode.IMMEDIATE); } }, 0, 10, TimeUnit.MILLISECONDS);
            long millis = Math.max(1, budget.toMillis());
            ApiClient client = new BoundedApiClient(http).setBasePath(origin.toString().replaceAll("/$", ""))
                    .setConnectTimeout((int)Math.min(5000, millis)).setReadTimeout((int)Math.min(10000, millis));
            var outcome = dispatch(client, payload);
            if (Thread.currentThread().isInterrupted()) { throw new InterruptedException(); }
            return outcome;
        } catch (ApiException failure) {
            if (Thread.currentThread().isInterrupted()) { throw new InterruptedException(); }
            int status = Math.max(0, Math.min(599, failure.getCode()));
            boolean rejected = status >= 400 && status < 500 && status != 408;
            return result(rejected ? Outcome.NOT_ACCEPTED : Outcome.UNKNOWN, Action.STOP,
                    expired.get() ? Phase.DEADLINE : status == 401 || status == 403 ? Phase.AUTHENTICATION : Phase.FINAL_RESPONSE, status, null);
        } catch (IllegalStateException shutdown) {
            if (!expired.get() && !closed.get()) { throw shutdown; }
            return result(Outcome.UNKNOWN, Action.STOP, Phase.DEADLINE, 0, null);
        } catch (java.util.concurrent.RejectedExecutionException shutdown) {
            return result(Outcome.NOT_ACCEPTED, Action.PAUSE, Phase.CAPACITY, 0, null);
        } finally {
            if (timer != null) { timer.cancel(false); }
            if (interrupt != null) { interrupt.cancel(false); }
            if (http != null) { http.close(CloseMode.IMMEDIATE); clients.remove(http); }
            slots.release();
        }
    }

    private DecodedPayload decodePayload(byte[] payload) {
        return capability.equals(AlertChannelPolicy.CLOUD_EMAIL)
                ? new DecodedPayload(null, CloudAlertNotificationWire.decode(payload))
                : new DecodedPayload(decodeEvent(payload), null);
    }
    private Result dispatch(ApiClient client, DecodedPayload payload) throws ApiException {
        return payload.notification() == null ? ingest(client, payload.event()) : enqueue(client, payload.notification());
    }
    private record DecodedPayload(ClusterEventRequest event, NotificationSendRequest notification) { }
    private static ClusterEventRequest decodeEvent(byte[] payload) {
        try {
            var tree = JSON.readTree(payload);
            if (tree == null || !tree.isObject() || tree.size() != 6
                    || !(tree.path("type").asText().startsWith("cluster.alert.") || validationSuccess(tree))
                    || !tree.path("dedupeKey").asText().matches("[a-f0-9]{64}") || !tree.path("subject").isTextual()
                    || !tree.path("occurredAt").isTextual() || !tree.path("payload").isObject()
                    || tree.path("payload").path("wireVersion").asInt(-1) != CloudAlertEventWire.VERSION) {
                throw CloudAlertEventWire.invalid(EVENT_PAYLOAD);
            }
            var event = JSON.treeToValue(tree, ClusterEventRequest.class);
            if (event.getSeverity() == null || event.getOccurredAt() == null) throw CloudAlertEventWire.invalid(EVENT_PAYLOAD);
            return event;
        } catch (IOException bad) {
            throw CloudAlertEventWire.invalid(EVENT_PAYLOAD);
        }
    }

    private static boolean validationSuccess(com.fasterxml.jackson.databind.JsonNode event) {
        if(!"cluster.validation.succeeded".equals(event.path("type").asText())
                || !"INFO".equals(event.path("severity").asText()))return false;
        var payload=event.path("payload");
        if(!payload.isObject() || payload.size()!=5 || !"validation.succeeded".equals(payload.path("alarmTypeId").asText()))return false;
        for(String field:java.util.List.of("pipelineId","taskId","runId")){
            var value=payload.path(field);
            if(!value.isTextual()||value.asText().isBlank()||value.asText().length()>512
                    ||value.asText().codePoints().anyMatch(Character::isISOControl)
                    ||!StandardCharsets.UTF_8.newEncoder().canEncode(value.asText()))return false;
        }
        return true;
    }

    private Result ingest(ApiClient client, ClusterEventRequest event) throws ApiException {
        var response = new C2ClusterEventsApi(client).ingestClusterEvent(binding.scope().clusterId(), event, "Bearer " + token);
        if (!eventReceiptMatches(response, event, binding.scope().clusterId())) return unknownReceipt();
        var data = response.getData();
        return accepted(data.getId(), data.getOrgId(), response.getOpId());
    }

    static boolean eventReceiptMatches(ApiResponseEventResponse response, ClusterEventRequest event, String clusterId) {
        var data = response == null ? null : response.getData();
        return response != null && "ok".equals(response.getCode()) && data != null
                && identifier(data.getId()) && identifier(data.getOrgId()) && "cluster".equals(data.getSource())
                && event.getType().equals(data.getType()) && event.getDedupeKey().equals(data.getDedupeKey())
                && Integer.valueOf(1).equals(data.getSchemaVersion()) && data.getPayload() != null
                && clusterId.equals(data.getPayload().get("clusterId"));
    }

    private Result enqueue(ApiClient client, NotificationSendRequest notification) throws ApiException {
        var response = new C2ClusterNotificationsApi(client).send(binding.scope().clusterId(), notification, "Bearer " + token);
        var data = response == null ? null : response.getData();
        if (response == null || !"ok".equals(response.getCode()) || data == null || !"EMAIL".equals(data.getChannel())
                || data.getRecipient() == null || data.getRecipient().isBlank() || data.getStatus() == null
                || !Set.of("PENDING", "SENDING", "SENT", "FAILED", "DEAD").contains(data.getStatus())) {
            return unknownReceipt();
        }
        return accepted(data.getId(), data.getOrgId(), response.getOpId());
    }

    private Result accepted(String id, String org, String opId) {
        if (!identifier(id) || !identifier(org) || (expectedOrg != null && !expectedOrg.equals(org))
                || opId != null && (opId.isBlank() || opId.length() > 256 || opId.codePoints().anyMatch(Character::isISOControl)
                        || !java.nio.charset.StandardCharsets.UTF_8.newEncoder().canEncode(opId))) {
            return unknownReceipt();
        }
        return result(Outcome.ACCEPTED, Action.STOP, Phase.FINAL_RESPONSE, 200, new Receipt(id, opId));
    }

    private Result unknownReceipt() {
        return result(Outcome.UNKNOWN, Action.STOP, Phase.FINAL_RESPONSE, 200, null);
    }

    private static boolean identifier(String value) { return value != null && value.matches(OBJECT_ID_PATTERN); }
    private Result result(Outcome outcome, Action action, Phase phase, int status, Receipt receipt) {
        return new Result(outcome, action, null, phase, status,
                capability.equals(AlertChannelPolicy.CLOUD_EMAIL) ? "sdk-notification" : "sdk-event-center", receipt);
    }
    int activeCalls() { return clients.size(); }
    int pendingDeadlineTasks() { return deadlines.getQueue().size(); }
    @Override public void close() {
        closed.set(true); for (var client : clients) { client.close(CloseMode.IMMEDIATE); } deadlines.shutdownNow();
    }
    static final class BoundedApiClient extends ApiClient {
        private final CloseableHttpClient transport;
        BoundedApiClient(CloseableHttpClient client) { super(client); transport = client; }
        @Override protected <T> T processResponse(CloseableHttpResponse response, TypeReference<T> type) throws ApiException, IOException, org.apache.hc.core5.http.ParseException {
            try {
                int status = response.getCode();
                if (status < 200 || status >= 300) { throw new ApiException(status, "Cloud event rejected"); }
                if (response.getEntity() == null) { return null; }
                byte[] body = response.getEntity().getContent().readNBytes(CloudAlertEventWire.MAX_BYTES + 1);
                if (body.length > CloudAlertEventWire.MAX_BYTES) { throw new ApiException(0, "Cloud event response exceeds budget"); }
                transport.close(CloseMode.IMMEDIATE);
                response.close(CloseMode.IMMEDIATE);
                response.setEntity(new ByteArrayEntity(body, ContentType.APPLICATION_JSON));
                return super.processResponse(response, type);
            } finally {
                // Adapted responses can discard the close mode. Abort the owned transport before any response close.
                transport.close(CloseMode.IMMEDIATE);
                response.close(CloseMode.IMMEDIATE);
            }
        }
    }
}
