package io.tapstate.cli;

import io.tapstate.core.common.ConnectorCatalogErrorDefinitions;
import io.tapstate.core.common.DiagnosticProjection;
import io.tapstate.core.common.JsonReader;
import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.client.HttpControlClient;
import io.tapstate.control.client.RequestBudget;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * The production {@link ControlPlaneClient}, backed by the JDK HTTP client (no third-party
 * dependency, so rule R6 holds and the native image needs no extra metadata). Probes and calls are
 * given a short connect timeout so an unreachable seed fails fast, and every failure mode —
 * connection refused, timeout, unknown host, or a malformed / unsupported base URL — resolves to a
 * "not healthy" / "unreachable" result rather than throwing, so the caller can walk the seed list and
 * render outcomes without try/catch.
 */
final class HttpControlPlaneClient implements ControlPlaneClient {
    @Override public io.tapstate.control.client.ControlResponse storageOperation(URI baseUrl, String credential, String operation, Map<String,Object> input) {
        return io.tapstate.control.client.StorageControlClient.execute(sharedClient, baseUrl, credential, operation, input);
    }


    /**
     * The probe / connect budget: short enough that an unreachable seed does not stall the connect walk,
     * and the read budget for the light verbs, whose work is a lookup the server answers at once.
     */
    static final Duration PROBE_TIMEOUT = HttpControlClient.DEFAULT_LIGHT_TIMEOUT;

    /**
     * The read budget for bounded heavy requests. Connector uploads scale further with size (see
     * {@link #registerTimeout(int)}); live database operations wait for the server to finish instead.
     */
    static final Duration HEAVY_TIMEOUT = HttpControlClient.DEFAULT_HEAVY_TIMEOUT;

    /** A conservative floor upload rate (~1 MB/s); below it even a healthy server is presumed too slow. */
    private static final long REGISTER_FLOOR_BYTES_PER_SECOND = 1_000_000;
    private static final String DISPLAY_STATE = "displayState";

    private final Duration probeTimeout;
    private final Duration heavyTimeout;
    private final RequestBudget connectionBudget;
    private final Duration streamPingInterval;
    private final Duration streamPongTimeout;
    private HttpClient httpClient;
    private final HttpControlClient sharedClient;

    HttpControlPlaneClient() {
        this(PROBE_TIMEOUT, HEAVY_TIMEOUT, RequestBudget.CONNECTION);
    }

    /**
     * A seam for tests to shrink the budgets so a deliberately slow server trips the timeout path in
     * milliseconds. This explicitly bounds live connection requests too; production uses the no-arg
     * form, which waits for the server's connection work to finish.
     */
    HttpControlPlaneClient(Duration probeTimeout, Duration heavyTimeout) {
        this(probeTimeout, heavyTimeout, RequestBudget.HEAVY);
    }

    private HttpControlPlaneClient(Duration probeTimeout, Duration heavyTimeout, RequestBudget connectionBudget) {
        this(probeTimeout, heavyTimeout, connectionBudget, Duration.ofSeconds(5), Duration.ofSeconds(15));
    }

    HttpControlPlaneClient(Duration probeTimeout, Duration heavyTimeout, Duration pingInterval, Duration pongTimeout) {
        this(probeTimeout, heavyTimeout, RequestBudget.HEAVY, pingInterval, pongTimeout);
    }

    private HttpControlPlaneClient(Duration probeTimeout, Duration heavyTimeout, RequestBudget connectionBudget,
            Duration pingInterval, Duration pongTimeout) {
        if (pingInterval.isNegative() || pingInterval.isZero() || pongTimeout.isNegative() || pongTimeout.isZero())
            throw new IllegalArgumentException("stream liveness budgets must be positive");
        this.streamPingInterval = pingInterval;
        this.streamPongTimeout = pongTimeout;
        this.probeTimeout = probeTimeout;
        this.heavyTimeout = heavyTimeout;
        this.connectionBudget = connectionBudget;
        this.sharedClient = new HttpControlClient(probeTimeout, heavyTimeout);
    }

    /**
     * The register read budget for an upload of {@code artifactBytes}: the heavy floor plus a second per
     * ~megabyte, so a 47MB connector jar is not judged unreachable while it is still legitimately uploading.
     */
    Duration registerTimeout(int artifactBytes) {
        return heavyTimeout.plusSeconds(Math.max(0, artifactBytes) / REGISTER_FLOOR_BYTES_PER_SECOND);
    }

    /** The client is built lazily so constructing a REPL that never connects costs nothing. */
    private HttpClient client() {
        if (httpClient == null) {
            httpClient = HttpClient.newBuilder().connectTimeout(probeTimeout).build();
        }
        return httpClient;
    }

    @Override
    public boolean isHealthy(URI baseUrl) {
        try {
            HttpRequest request = HttpRequest.newBuilder(endpoint(baseUrl, "/healthz"))
                    .timeout(probeTimeout)
                    .GET()
                    .build();
            HttpResponse<Void> response = send(request, HttpResponse.BodyHandlers.discarding());
            return response.statusCode() == 200;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (IOException | RuntimeException e) {
            // A malformed / unsupported base URL (e.g. no host) throws IllegalArgumentException when
            // the request is built; that, like an I/O failure, is simply "not healthy", never thrown.
            return false;
        }
    }

    @Override
    public String serverVersion(URI baseUrl) {
        ServerVersion detail = serverVersionDetail(baseUrl);
        return detail == null ? null : detail.version();
    }

    @Override
    public ServerVersion serverVersionDetail(URI baseUrl) {
        try {
            HttpRequest request = HttpRequest.newBuilder(endpoint(baseUrl, "/version"))
                    .timeout(probeTimeout)
                    .GET()
                    .build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() != 200) {
                return null;
            }
            if (!(JsonReader.parse(response.body()) instanceof Map<?, ?> map)
                    || !(map.get("version") instanceof String version) || version.isBlank()) {
                return null;
            }
            return new ServerVersion(version, grammars(map.get("dslVersions")), storeVersion(map.get("dataVersion")));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (IOException | RuntimeException e) {
            // Every way of not getting an answer is the same answer here: a server that cannot say
            // which version it is. A malformed base URL throws while the request is built, exactly as
            // in the probe above, and is no more a failure of the caller's command than a timeout is.
            return null;
        }
    }

    /**
     * The grammar list, or null when the server did not send one. Null and empty are kept apart all the
     * way to the screen: an empty list is a server that accepts no grammar at all, which is a fact worth
     * printing, and a build too old to carry the field is not the same fact.
     */
    private static List<String> grammars(Object reported) {
        if (!(reported instanceof List<?> list)) {
            return null;
        }
        List<String> grammars = new ArrayList<>(list.size());
        for (Object item : list) {
            if (item instanceof String grammar) {
                grammars.add(grammar);
            }
        }
        return List.copyOf(grammars);
    }

    /**
     * The store's schema version. Integers arrive as {@code Long} from the reader, so the range is
     * checked rather than assumed; one outside it is reported as not said, because no build writes such
     * a number and a wrong one printed as fact is worse than an honest blank. The endpoint still carries
     * whatever it really answered, for anyone who needs to see it.
     */
    private static Integer storeVersion(Object reported) {
        return reported instanceof Long value && value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE
                ? value.intValue()
                : null;
    }

    @Override
    public DiscoveryOutcome discover(URI baseUrl) {
        try {
            HttpRequest request = HttpRequest.newBuilder(endpoint(baseUrl, "/.well-known/tapstate"))
                    .timeout(probeTimeout)
                    .GET()
                    .build();
            HttpResponse<String> response = send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                Object parsed;
                try {
                    parsed = JsonReader.parse(response.body());
                } catch (RuntimeException malformed) {
                    return new DiscoveryOutcome.Invalid("response-body");
                }
                if (!(parsed instanceof Map<?, ?> fields)) {
                    return new DiscoveryOutcome.Invalid("response-shape");
                }
                try {
                    return new DiscoveryOutcome.Discovered(
                            stringOrNull(fields.get("issuer")),
                            stringOrNull(fields.get("clusterId")),
                            stringOrNull(fields.get("apiVersion")),
                            requiredStringList(fields.get("authModes")));
                } catch (IllegalArgumentException invalid) {
                    return new DiscoveryOutcome.Invalid("response-contract");
                }
            }
            Rejection rejected = rejection(response.body(), "Issuer discovery was refused by the server.");
            return new DiscoveryOutcome.Rejected(rejected.code(), rejected.message());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return new DiscoveryOutcome.Unreachable();
        } catch (IOException | RuntimeException failure) {
            return new DiscoveryOutcome.Unreachable();
        }
    }

    @Override
    public LoginOutcome login(URI baseUrl, String username, String password) {
        return login(baseUrl, username, password, false);
    }

    @Override
    public LoginOutcome login(URI baseUrl, String username, String password, boolean createSession) {
        try {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("username", username);
            payload.put("password", password);
            if (createSession) {
                payload.put("createSession", true);
            }
            HttpRequest request = HttpRequest.newBuilder(endpoint(baseUrl, "/auth/login"))
                    .timeout(probeTimeout)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(JsonOut.write(payload), StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                LoginOutcome.Success success = loginSuccess(response.body(), createSession, password);
                return success == null ? new LoginOutcome.Unreachable() : success;
            }
            if (response.statusCode() == 401 || response.statusCode() == 403) {
                Rejection r = rejection(response.body(), "Login was refused by the server.");
                return new LoginOutcome.Rejected(r.code(), r.message());
            }
            return new LoginOutcome.Unreachable();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new LoginOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new LoginOutcome.Unreachable();
        }
    }

    @Override
    public SessionLogoutOutcome logoutSession(URI baseUrl, String sessionToken) {
        try {
            HttpRequest request = HttpRequest.newBuilder(endpoint(baseUrl, "/auth/logout"))
                    .timeout(probeTimeout)
                    .header("Authorization", "TapstateSession " + sessionToken)
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200 || response.statusCode() == 204) {
                return new SessionLogoutOutcome.Success();
            }
            if (response.statusCode() == 401 || response.statusCode() == 403) {
                Rejection rejected = rejection(response.body(), "Session logout was refused by the server.");
                return new SessionLogoutOutcome.Rejected(rejected.code(), rejected.message());
            }
            return new SessionLogoutOutcome.Unreachable();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return new SessionLogoutOutcome.Unreachable();
        } catch (IOException | RuntimeException failure) {
            return new SessionLogoutOutcome.Unreachable();
        }
    }

    @Override
    public SessionExchangeOutcome exchangeSession(URI baseUrl, String sessionToken) {
        try {
            HttpRequest request = HttpRequest.newBuilder(endpoint(baseUrl, "/auth/session"))
                    .timeout(probeTimeout)
                    .header("Authorization", "TapstateSession " + sessionToken)
                    .header("Accept", "application/json")
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                SessionExchangeOutcome.Success exchanged = sessionExchange(response.body());
                return exchanged == null ? new SessionExchangeOutcome.Unreachable() : exchanged;
            }
            if (response.statusCode() == 401 || response.statusCode() == 403) {
                Rejection rejected = rejection(response.body(), "Session exchange was refused by the server.");
                return new SessionExchangeOutcome.Rejected(rejected.code(), rejected.message());
            }
            return new SessionExchangeOutcome.Unreachable();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return new SessionExchangeOutcome.Unreachable();
        } catch (IOException | RuntimeException failure) {
            return new SessionExchangeOutcome.Unreachable();
        }
    }

    @Override
    public DataBrowserOutcome.Collections collections(URI baseUrl, String credential, String sourceId) {
        ControlResponse response = sharedClient.get(
                baseUrl, credential, "/api/sources/" + urlSegment(sourceId) + "/collections");
        return switch (response) {
            case ControlResponse.Success success -> {
                List<String> names = names(success.body());
                yield names == null
                        ? new DataBrowserOutcome.Collections.Unreachable()
                        : new DataBrowserOutcome.Collections.Listed(names);
            }
            case ControlResponse.Rejected rejected ->
                    new DataBrowserOutcome.Collections.Rejected(rejected.code(), rejected.message());
            case ControlResponse.Unreachable ignored -> new DataBrowserOutcome.Collections.Unreachable();
            default -> new DataBrowserOutcome.Collections.Unreachable();
        };
    }

    @Override
    public DataBrowserOutcome.Stats stats(
            URI baseUrl, String credential, String sourceId, String collection) {
        ControlResponse response = sharedClient.get(baseUrl, credential,
                "/api/sources/" + urlSegment(sourceId) + "/collections/" + urlSegment(collection) + "/stats");
        return switch (response) {
            case ControlResponse.Success success -> {
                if (!(success.body() instanceof Map<?, ?> reported)) {
                    yield new DataBrowserOutcome.Stats.Unreachable();
                }
                yield new DataBrowserOutcome.Stats.Reported(
                        count(reported.get("numOfRows")),
                        count(reported.get("storageSize")),
                        count(reported.get("avgObjSize")));
            }
            case ControlResponse.Rejected rejected ->
                    new DataBrowserOutcome.Stats.Rejected(rejected.code(), rejected.message());
            case ControlResponse.Unreachable ignored -> new DataBrowserOutcome.Stats.Unreachable();
            default -> new DataBrowserOutcome.Stats.Unreachable();
        };
    }

    @Override
    public DataBrowserOutcome.Find find(URI baseUrl, String credential, String sourceId, String collection,
                                        Object filter, DataBrowserCall.Order sort, Integer limit) {
        // Only what was asked for. An absent key is the request — no filter reads every row, no order
        // leaves the order to the database — and sending a null under the key instead says something
        // different to a face that reads present-and-null apart from absent.
        Map<String, Object> body = new LinkedHashMap<>();
        if (filter != null) {
            body.put("filter", filter);
        }
        if (sort != null) {
            Map<String, Object> order = new LinkedHashMap<>();
            order.put("field", sort.field());
            order.put("dir", sort.dir());
            body.put("sort", order);
        }
        if (limit != null) {
            body.put("limit", limit);
        }
        ControlResponse response = sharedClient.post(baseUrl, credential,
                "/api/sources/" + urlSegment(sourceId) + "/collections/" + urlSegment(collection) + ":find",
                body, RequestBudget.HEAVY);
        return switch (response) {
            case ControlResponse.Success success -> {
                DataBrowserOutcome.Find.Read read = read(success.body());
                yield read == null ? new DataBrowserOutcome.Find.Unreachable() : read;
            }
            case ControlResponse.Rejected rejected ->
                    new DataBrowserOutcome.Find.Rejected(rejected.code(), rejected.message());
            case ControlResponse.Unreachable ignored -> new DataBrowserOutcome.Find.Unreachable();
            default -> new DataBrowserOutcome.Find.Unreachable();
        };
    }

    /**
     * The collection names from a 200 body, or null when the body is not shaped like that answer.
     *
     * <p>Each entry says more than its name — what class of collection it is, the fields discovery
     * found, the text whoever declared it wrote — and this shell reads only the name back out, because
     * that is all it prints. What the rest is for is a caller that has to decide what to read next
     * without a person looking at the screen.
     */
    private static List<String> names(Object body) {
        if (!(body instanceof Map<?, ?> m && m.get("collections") instanceof List<?> listed)) {
            return null;
        }
        List<String> names = new ArrayList<>(listed.size());
        for (Object entry : listed) {
            if (entry instanceof Map<?, ?> described && described.get("name") instanceof String text) {
                names.add(text);
            }
        }
        return names;
    }

    /**
     * The preview from a 200 body, or null when the body is not shaped like one. {@code moreAvailable}
     * has no fallback on purpose: read as false when it is missing, a truncated preview would render as
     * a whole collection, which is the one thing this face carries it to prevent.
     */
    private static DataBrowserOutcome.Find.Read read(Object body) {
        if (!(body instanceof Map<?, ?> m
                && m.get("rows") instanceof List<?> listed
                && m.get("moreAvailable") instanceof Boolean more)) {
            return null;
        }
        List<Map<String, Object>> rows = new ArrayList<>(listed.size());
        for (Object row : listed) {
            if (row instanceof Map<?, ?> fields) {
                Map<String, Object> copy = new LinkedHashMap<>();
                fields.forEach((name, value) -> copy.put(String.valueOf(name), value));
                rows.add(copy);
            }
        }
        return new DataBrowserOutcome.Find.Read(rows, count(m.get("approximateTotal")), more);
    }

    /** One reported count, or null when the server reported none — never zero standing in for absent. */
    private static Long count(Object reported) {
        return reported instanceof Number number ? number.longValue() : null;
    }

    @Override
    public TokenCreateOutcome tokenCreate(URI baseUrl, String credential, String scope) {
        ControlResponse response = sharedClient.post(
                baseUrl, credential, "/api/tokens", Map.of("scope", scope), RequestBudget.LIGHT);
        return switch (response) {
            case ControlResponse.Success success -> {
                RemoteCreatedToken created = createdToken(success.body());
                yield created == null
                        ? new TokenCreateOutcome.Unreachable()
                        : new TokenCreateOutcome.Issued(created);
            }
            case ControlResponse.Rejected rejected ->
                    new TokenCreateOutcome.Rejected(rejected.code(), rejected.message());
            case ControlResponse.Unreachable ignored -> new TokenCreateOutcome.Unreachable();
            default -> new TokenCreateOutcome.Unreachable();
        };
    }

    @Override
    public TokenListOutcome tokenList(URI baseUrl, String credential) {
        ControlResponse response = sharedClient.get(baseUrl, credential, "/api/tokens");
        return switch (response) {
            case ControlResponse.Success success -> new TokenListOutcome.Listed(tokens(success.body()));
            case ControlResponse.Rejected rejected ->
                    new TokenListOutcome.Rejected(rejected.code(), rejected.message());
            case ControlResponse.Unreachable ignored -> new TokenListOutcome.Unreachable();
            default -> new TokenListOutcome.Unreachable();
        };
    }

    @Override
    public TokenRevokeOutcome tokenRevoke(URI baseUrl, String credential, String tokenId) {
        ControlResponse response = sharedClient.post(
                baseUrl, credential, "/api/tokens/" + urlSegment(tokenId) + ":revoke", null, RequestBudget.LIGHT);
        return switch (response) {
            case ControlResponse.Success ignored -> new TokenRevokeOutcome.Revoked();
            case ControlResponse.Rejected rejected ->
                    new TokenRevokeOutcome.Rejected(rejected.code(), rejected.message());
            case ControlResponse.Unreachable ignored -> new TokenRevokeOutcome.Unreachable();
            default -> new TokenRevokeOutcome.Unreachable();
        };
    }

    @Override
    public void close() {
        sharedClient.close();
        if (httpClient != null) {
            httpClient.shutdownNow();
        }
    }

    @Override
    public ApplyOutcome apply(URI baseUrl, String credential, List<LocalDraft> drafts) {
        try {
            HttpRequest request = authed(baseUrl, "/api/artifacts:apply", credential, heavyTimeout)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(applyBody(drafts), StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                return applied(response.body());
            }
            Rejection r = rejection(response.body(), "The server refused the apply.");
            return new ApplyOutcome.Rejected(r.code(), r.message(), r.params());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ApplyOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new ApplyOutcome.Unreachable();
        }
    }

    @Override
    public GetOutcome get(URI baseUrl, String credential, String id) {
        try {
            HttpRequest request = authed(baseUrl, "/api/artifacts/" + urlSegment(id), credential).GET().build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            int status = response.statusCode();
            if (status == 200) {
                RemoteArtifact artifact = remoteArtifact(response.body());
                // a 200 that is not a usable artifact (a proxy / non-Tapstate reply) is treated as unreachable
                return artifact == null ? new GetOutcome.Unreachable() : new GetOutcome.Found(artifact);
            }
            if (status == 404) {
                return new GetOutcome.Absent();
            }
            Rejection r = rejection(response.body(), "The server refused the read.");
            return new GetOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new GetOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new GetOutcome.Unreachable();
        }
    }

    @Override
    public DeleteOutcome delete(URI baseUrl, String credential, String id, String expectedContentHash) {
        try {
            HttpRequest.Builder builder = authed(
                    baseUrl, "/api/artifacts/" + urlSegment(id), credential, heavyTimeout);
            // Send no If-Match at all rather than an empty one when the caller supplied no precondition:
            // the server tells "you sent none" (428) apart from "yours is stale" (412), and an empty
            // header would turn the first into the second.
            if (expectedContentHash != null) {
                builder.header("If-Match", "\"" + expectedContentHash + "\"");
            }
            HttpResponse<String> response = send(
                    builder.DELETE().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() / 100 == 2) {
                return new DeleteOutcome.Removed(id);
            }
            return rejectedDelete(response.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new DeleteOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new DeleteOutcome.Unreachable();
        }
    }

    /**
     * Decodes a refused removal, keeping the named parameters as well as the message. The two refusal
     * grounds each carry what the caller has to act on — who still references the resource, and what state
     * the pipeline is really in — so dropping the parameters would leave a sentence and no next step.
     */
    private static DeleteOutcome rejectedDelete(String body) {
        Map<String, Object> params = new LinkedHashMap<>();
        try {
            if (JsonReader.parse(body) instanceof Map<?, ?> map && map.get("code") instanceof String code) {
                String message = map.get("message") instanceof String m ? m : code;
                if (map.get("params") instanceof Map<?, ?> raw) {
                    raw.forEach((key, value) -> params.put(String.valueOf(key), value));
                }
                // An unmodifiable view rather than Map.copyOf: copyOf rejects a null value, and the
                // throw would be caught below and cost the caller the code and the message over the
                // least informative part of the body. A null-valued parameter is kept as sent.
                return new DeleteOutcome.Rejected(code, message, Collections.unmodifiableMap(params));
            }
        } catch (RuntimeException malformed) {
            // fall through: a non-coded / unparseable error body is still a refusal, not a crash
        }
        return new DeleteOutcome.Rejected("", "The server refused the removal.", Map.of());
    }

    @Override
    public ListOutcome list(URI baseUrl, String credential, String kind) {
        try {
            String path = kind == null || kind.isBlank()
                    ? "/api/artifacts"
                    : "/api/artifacts?kind=" + URLEncoder.encode(kind, StandardCharsets.UTF_8);
            HttpRequest request = authed(baseUrl, path, credential).GET().build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                return new ListOutcome.Listed(remoteArtifacts(response.body()));
            }
            Rejection r = rejection(response.body(), "The server refused the read.");
            return new ListOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ListOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new ListOutcome.Unreachable();
        }
    }

    @Override
    public ConnectionSettingsOutcome connectionSettings(URI baseUrl, String credential, String id) {
        try {
            HttpRequest request = authed(baseUrl, "/api/sources/" + urlSegment(id), credential).GET().build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                if (!(JsonReader.parse(response.body()) instanceof Map<?, ?> body)
                        || !id.equals(body.get("id"))
                        || !(body.get("connector") instanceof String connector) || connector.isBlank()
                        || !(body.get("config") instanceof Map<?, ?> config)) {
                    return new ConnectionSettingsOutcome.Unreachable();
                }
                Map<String, Object> settings = new LinkedHashMap<>();
                for (var entry : config.entrySet()) {
                    if (!(entry.getKey() instanceof String key)) {
                        return new ConnectionSettingsOutcome.Unreachable();
                    }
                    settings.put(key, entry.getValue());
                }
                return new ConnectionSettingsOutcome.Found(connector, settings);
            }
            if (response.statusCode() == 404) return new ConnectionSettingsOutcome.Absent();
            Rejection rejected = rejection(response.body(), "The server refused the Source read.");
            return new ConnectionSettingsOutcome.Rejected(rejected.code(), rejected.message());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return new ConnectionSettingsOutcome.Unreachable();
        } catch (IOException | RuntimeException failure) {
            return new ConnectionSettingsOutcome.Unreachable();
        }
    }

    @Override
    public ConnectionTestOutcome test(
            URI baseUrl, String credential, String id, String connectorId, Map<String, Object> settings) {
        try {
            HttpRequest request = connectionRequest(baseUrl, "/api/connections:test", credential)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(
                            connectionBody(id, connectorId, settings), StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                ConnectionReport report = connectionReport(response.body());
                // a 200 that is not a usable report (a proxy / non-Tapstate reply) is treated as unreachable
                return report == null
                        ? new ConnectionTestOutcome.Unreachable()
                        : new ConnectionTestOutcome.Tested(report);
            }
            Rejection r = rejection(response.body(), "The server refused the connection test.", true);
            return new ConnectionTestOutcome.Rejected(r.code(), r.message(), r.params(), r.diagnostic());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ConnectionTestOutcome.Unreachable();
        } catch (HttpConnectTimeoutException e) {
            return new ConnectionTestOutcome.Unreachable();   // never connected: not reachable
        } catch (HttpTimeoutException e) {
            return new ConnectionTestOutcome.TimedOut();       // reached the server, but no answer in time
        } catch (IOException | RuntimeException e) {
            return new ConnectionTestOutcome.Unreachable();
        }
    }

    @Override
    public ConnectionTestResultOutcome testResult(URI baseUrl, String credential, String id) {
        try {
            HttpRequest request =
                    authed(baseUrl, "/api/connections/" + id + "/test-result", credential).GET().build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            int status = response.statusCode();
            if (status == 200) {
                ConnectionReport report = connectionReport(response.body());
                // a 200 that is not a usable report (a proxy / non-Tapstate reply) is treated as unreachable
                return report == null
                        ? new ConnectionTestResultOutcome.Unreachable()
                        : new ConnectionTestResultOutcome.Found(report);
            }
            if (status == 404) {
                return new ConnectionTestResultOutcome.Absent();
            }
            Rejection r = rejection(response.body(), "The server refused the read.", true);
            return new ConnectionTestResultOutcome.Rejected(r.code(), r.message(), r.params(), r.diagnostic());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ConnectionTestResultOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new ConnectionTestResultOutcome.Unreachable();
        }
    }

    @Override
    public ConnectionDiscoverSchemaOutcome discoverSchema(
            URI baseUrl, String credential, String id, String connectorId, Map<String, Object> settings) {
        try {
            HttpRequest request = connectionRequest(baseUrl, "/api/connections:discover-schema", credential)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(
                            connectionBody(id, connectorId, settings), StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                ConnectionSchema schema = connectionSchema(response.body());
                // a 200 that is not a usable model (a proxy / non-Tapstate reply) is treated as unreachable
                return schema == null
                        ? new ConnectionDiscoverSchemaOutcome.Unreachable()
                        : new ConnectionDiscoverSchemaOutcome.Discovered(schema);
            }
            Rejection r = rejection(response.body(), "The server refused the schema discovery.");
            return new ConnectionDiscoverSchemaOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ConnectionDiscoverSchemaOutcome.Unreachable();
        } catch (HttpConnectTimeoutException e) {
            return new ConnectionDiscoverSchemaOutcome.Unreachable();   // never connected: not reachable
        } catch (HttpTimeoutException e) {
            return new ConnectionDiscoverSchemaOutcome.TimedOut();       // reached the server, but no answer in time
        } catch (IOException | RuntimeException e) {
            return new ConnectionDiscoverSchemaOutcome.Unreachable();
        }
    }

    @Override
    public ConnectionSchemaOutcome schema(URI baseUrl, String credential, String id) {
        try {
            HttpRequest request = authed(baseUrl, "/api/connections/" + id + "/schema", credential).GET().build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            int status = response.statusCode();
            if (status == 200) {
                ConnectionSchema schema = connectionSchema(response.body());
                // a 200 that is not a usable model (a proxy / non-Tapstate reply) is treated as unreachable
                return schema == null
                        ? new ConnectionSchemaOutcome.Unreachable()
                        : new ConnectionSchemaOutcome.Found(schema);
            }
            if (status == 404) {
                return new ConnectionSchemaOutcome.Absent();
            }
            Rejection r = rejection(response.body(), "The server refused the read.");
            return new ConnectionSchemaOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ConnectionSchemaOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new ConnectionSchemaOutcome.Unreachable();
        }
    }

    @Override
    public ConnectorRegisterOutcome register(URI baseUrl, String credential, byte[] artifact) {
        try {
            HttpRequest request = authed(baseUrl, "/api/connectors:register", credential, registerTimeout(artifact.length))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(registerBody(artifact), StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                RegisteredConnector registered = registeredConnector(response.body());
                // a 200 that is not a usable registration (a proxy / non-Tapstate reply) is treated as unreachable
                return registered == null
                        ? new ConnectorRegisterOutcome.Unreachable()
                        : new ConnectorRegisterOutcome.Registered(registered);
            }
            Rejection r = rejection(response.body(), "The server refused the connector registration.");
            return new ConnectorRegisterOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ConnectorRegisterOutcome.Unreachable();
        } catch (HttpConnectTimeoutException e) {
            return new ConnectorRegisterOutcome.Unreachable();   // never connected: the server is not reachable
        } catch (HttpTimeoutException e) {
            return new ConnectorRegisterOutcome.TimedOut();       // reached the server, but no answer in time
        } catch (IOException | RuntimeException e) {
            return new ConnectorRegisterOutcome.Unreachable();
        }
    }

    @Override
    public java.util.Optional<ConnectorRegisterOutcome> downloadConnector(URI baseUrl, String credential, String id) {
        if (!id.matches("[A-Za-z0-9][A-Za-z0-9_.-]*")) return java.util.Optional.empty();
        try {
            var request = authed(baseUrl, "/api/connector-center/" + id + ":download", credential)
                    .POST(HttpRequest.BodyPublishers.noBody()).build();
            var response = send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() != 200 && response.statusCode() != 202) {
                var rejected = rejection(response.body(), "The server refused the connector download.");
                if (response.statusCode() == 404
                        && !ConnectorCatalogErrorDefinitions.NOT_FOUND.code().equals(rejected.code())
                        && !"connector.not-found".equals(rejected.code()))
                    return java.util.Optional.empty();
                return java.util.Optional.of(new ConnectorRegisterOutcome.Rejected(rejected.code(), rejected.message()));
            }
            if (!(JsonReader.parse(response.body()) instanceof Map<?, ?> accepted)
                    || !(accepted.get("operationId") instanceof String operation)
                    || !operation.matches("[a-f0-9-]{36}")) {
                return java.util.Optional.of(new ConnectorRegisterOutcome.Unreachable());
            }
            return java.util.Optional.of(awaitConnectorDownload(baseUrl, credential, operation));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return java.util.Optional.of(new ConnectorRegisterOutcome.Unreachable());
        } catch (HttpTimeoutException timeout) {
            return java.util.Optional.of(new ConnectorRegisterOutcome.TimedOut());
        } catch (IOException | IllegalArgumentException unavailable) {
            return java.util.Optional.of(new ConnectorRegisterOutcome.Unreachable());
        }
    }

    private ConnectorRegisterOutcome awaitConnectorDownload(URI baseUrl, String credential, String operation)
            throws IOException, InterruptedException {
        String path = "/api/connector-center/operations/" + operation;
        long limit = System.nanoTime() + java.time.Duration.ofMinutes(5).toNanos();
        while (System.nanoTime() < limit) {
            var response = send(authed(baseUrl, path, credential).GET().build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() != 200 || !(JsonReader.parse(response.body()) instanceof Map<?, ?> value))
                return new ConnectorRegisterOutcome.Unreachable();
            if ("INSTALLED".equals(value.get("state")) && value.get("connectorId") instanceof String connector
                    && value.get("sha256") instanceof String hash) {
                return new ConnectorRegisterOutcome.Registered(new RegisteredConnector(connector, hash,
                        stringOrNull(value.get("pdkApiVersion")), Boolean.TRUE.equals(value.get("newlyRegistered"))));
            }
            if ("FAILED".equals(value.get("state")) && value.get("errorCode") instanceof String error)
                return new ConnectorRegisterOutcome.Rejected(error, "The connector download or installation failed.");
            Thread.sleep(500);
        }
        return new ConnectorRegisterOutcome.TimedOut();
    }

    @Override
    public ConnectorListOutcome connectorList(URI baseUrl, String credential) {
        try {
            HttpRequest request = authed(baseUrl, "/api/connectors", credential).GET().build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                return new ConnectorListOutcome.Listed(catalogConnectors(response.body()));
            }
            Rejection r = rejection(response.body(), "The server refused the read.");
            return new ConnectorListOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ConnectorListOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new ConnectorListOutcome.Unreachable();
        }
    }

    @Override
    public ClusterMembersOutcome clusterMembers(URI baseUrl, String credential) {
        try {
            HttpRequest request = authed(baseUrl, "/api/cluster/members", credential).GET().build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                return topology(response.body());
            }
            Rejection r = rejection(response.body(), "The server refused the read.");
            return new ClusterMembersOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ClusterMembersOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new ClusterMembersOutcome.Unreachable();
        }
    }

    /** The topology decoded from a 200 body; a field the server did not send stays null, never a default. */
    private static ClusterMembersOutcome.Listed topology(String body) {
        List<RemoteClusterMember> members = new ArrayList<>();
        List<RemotePipeline> pipelines = new ArrayList<>();
        String clusterId = null;
        Long revision = null;
        RemoteClusterDetails details = null;
        if (JsonReader.parse(body) instanceof Map<?, ?> map) {
            clusterId = stringOrNull(map.get("clusterId"));
            revision = map.get("topologyRevision") instanceof Number n ? n.longValue() : null;
            details = clusterDetails(map);
            if (map.get("members") instanceof List<?> list) {
                for (Object o : list) {
                    if (o instanceof Map<?, ?> m) {
                        members.add(new RemoteClusterMember(
                                stringOrNull(m.get("nodeId")),
                                stringOrNull(m.get("memberUuid")),
                                stringOrNull(m.get("bootId")),
                                stringOrNull(m.get("hzAddress")),
                                stringOrNull(m.get("controlUrl")),
                                stringOrNull(m.get("state")), stringOrNull(m.get("heartbeatDeadline")),
                                m.get("sessionLeased") instanceof Boolean leased ? leased : null, stringOrNull(m.get("source"))));
                    }
                }
            }
            pipelines.addAll(pipelines(map));
        }
        return new ClusterMembersOutcome.Listed(clusterId, revision, members, pipelines, details);
    }

    private static RemoteClusterDetails clusterDetails(Map<?, ?> body) {
        var observation = body.get("observation") instanceof Map<?, ?> o ? new RemoteClusterDetails.Observation(
                stringOrNull(o.get("revision")), stringOrNull(o.get("measuredAt")),
                o.get("quorumPresent") instanceof Boolean quorum ? quorum : null,
                o.get("qualified") instanceof Boolean eligible ? eligible : null, stringOrNull(o.get("source"))) : null;
        var recovery = body.get("recovery") instanceof Map<?, ?> r ? new RemoteClusterDetails.Recovery(
                stringOrNull(r.get("status")), stringOrNull(r.get("cause"))) : null;
        var rejection = body.get("lastProfileRejection") instanceof Map<?, ?> r ? new RemoteClusterDetails.ProfileRejection(
                stringOrNull(r.get("nodeId")), stringOrNull(r.get("bootId")), stringOrNull(r.get("candidateProfileHash")),
                stringOrNull(r.get("observedAt")), stringOrNull(r.get("state")), stringOrNull(r.get("code"))) : null;
        return new RemoteClusterDetails(longOrNull(body.get("profileGeneration")), stringOrNull(body.get("profileHash")),
                clusterCapacity(body.get("capacity")), observation, recovery, rejection);
    }

    private static RemoteClusterDetails.Capacity clusterCapacity(Object value) {
        if (!(value instanceof Map<?, ?> capacity)) return null;
        var inputs = new java.util.TreeMap<String, String>();
        if (capacity.get("inputs") instanceof Map<?, ?> map) map.forEach((key, input) -> {
            if (key instanceof String name && input instanceof String text) inputs.put(name, text);
        });
        var used = new java.util.TreeMap<String, Map<String, Long>>();
        if (capacity.get("used") instanceof Map<?, ?> map) map.forEach((key, counters) -> {
            if (key instanceof String name) used.put(name, longsByName(counters));
        });
        var refusal = capacity.get("lastRefusal") instanceof Map<?, ?> r ? new RemoteClusterDetails.Refusal(
                stringOrNull(r.get("pipeline")), stringOrNull(r.get("member")), stringOrNull(r.get("dimension"))) : null;
        return new RemoteClusterDetails.Capacity(longOrNull(capacity.get("profileGeneration")),
                stringOrNull(capacity.get("profileHash")), inputs, longsByName(capacity.get("limits")), used, refusal);
    }

    private static RemoteClusterDetails.QueueItem queueItem(Object value) {
        if (!(value instanceof Map<?, ?> item)) return null;
        RemoteClusterDetails.Reason reason = null;
        if (item.get("reason") instanceof Map<?, ?> r) {
            Map<String, Object> params = new java.util.TreeMap<>();
            if (r.get("params") instanceof Map<?, ?> arguments) arguments.forEach((key, argument) -> {
                if (key instanceof String name) params.put(name, argument);
            });
            reason = new RemoteClusterDetails.Reason(stringOrNull(r.get("kind")), stringOrNull(r.get("code")), params);
        }
        return new RemoteClusterDetails.QueueItem(stringOrNull(item.get("cause")), stringOrNull(item.get("status")),
                stringOrNull(item.get("phase")), longOrNull(item.get("sequence")), longOrNull(item.get("queuePosition")),
                longOrNull(item.get("attempt")), longOrNull(item.get("intentRevision")), longOrNull(item.get("profileGeneration")),
                longOrNull(item.get("oldExecutionGeneration")), longOrNull(item.get("newExecutionGeneration")),
                stringOrNull(item.get("retryEligibleAt")), reason, stringOrNull(item.get("source")));
    }

    /** The pipeline half of a topology body; a field the server did not send stays null. */
    private static List<RemotePipeline> pipelines(Map<?, ?> map) {
        List<RemotePipeline> pipelines = new ArrayList<>();
        if (!(map.get("pipelines") instanceof List<?> list)) {
            return pipelines;
        }
        for (Object entry : list) {
            if (!(entry instanceof Map<?, ?> m)) {
                continue;
            }
            List<RemoteClaim> captures = new ArrayList<>();
            if (m.get("captureClaims") instanceof List<?> claims) {
                for (Object claim : claims) {
                    if (claim instanceof Map<?, ?> c) {
                        captures.add(claim(c));
                    }
                }
            }
            List<String> measuredFrom = new ArrayList<>();
            if (m.get("measuredFrom") instanceof List<?> from) {
                for (Object member : from) {
                    measuredFrom.add(stringOrNull(member));
                }
            }
            List<String> awaiting = new ArrayList<>();
            if (m.get("awaitingRebalance") instanceof List<?> waiting) {
                for (Object member : waiting) {
                    awaiting.add(stringOrNull(member));
                }
            }
            List<RemoteVertex> vertices = new ArrayList<>();
            if (m.get("vertices") instanceof List<?> list2) {
                for (Object vertex : list2) {
                    if (vertex instanceof Map<?, ?> v) {
                        vertices.add(vertex(v));
                    }
                }
            }
            pipelines.add(new RemotePipeline(
                    stringOrNull(m.get("pipelineId")),
                    m.get("controllerClaim") instanceof Map<?, ?> c ? claim(c) : null,
                    captures,
                    stringOrNull(m.get("measuredAt")),
                    measuredFrom,
                    awaiting,
                    vertices, strings(m.get("participating")), stringOrNull(m.get("participationSource")),
                    longOrNull(m.get("executionGeneration")), queueItem(m.get("recovery"))));
        }
        return pipelines;
    }

    private static RemoteClaim claim(Map<?, ?> claim) {
        return new RemoteClaim(
                stringOrNull(claim.get("resourceId")),
                stringOrNull(claim.get("ownerNodeId")),
                stringOrNull(claim.get("ownerBootId")),
                claim.get("claimGeneration") instanceof Number n ? n.longValue() : null,
                claim.get("executionGeneration") instanceof Number n ? n.longValue() : null,
                claim.get("leased") instanceof Boolean b ? b : null,
                longOrNull(claim.get("topologyRevision")), stringOrNull(claim.get("leaseUntil")));
    }

    /** A map of names to whole numbers as the server sent it, keeping only the entries that are both. */
    private static Map<String, Long> longsByName(Object raw) {
        Map<String, Long> out = new java.util.TreeMap<>();
        if (raw instanceof Map<?, ?> map) {
            map.forEach((name, value) -> {
                if (name instanceof String key && value instanceof Number number) {
                    out.put(key, number.longValue());
                }
            });
        }
        return out;
    }

    private static RemoteVertex vertex(Map<?, ?> vertex) {
        List<RemoteProcessor> processors = new ArrayList<>();
        if (vertex.get("processors") instanceof List<?> list) {
            for (Object processor : list) {
                if (processor instanceof Map<?, ?> p) {
                    processors.add(new RemoteProcessor(
                            p.get("index") instanceof Number n ? n.intValue() : null,
                            p.get("localIndex") instanceof Number n ? n.intValue() : null,
                            stringOrNull(p.get("memberUuid")),
                            stringOrNull(p.get("nodeId")),
                            p.get("backlog") instanceof Number n ? n.longValue() : null,
                            longsByName(p.get("frontierGaps")),
                            longsByName(p.get("frontierStalledMillis")),
                            longsByName(p.get("queuedByStream")),
                            longsByName(p.get("inFlightByTable")),
                            p.get("context") instanceof Map<?, ?> c ? new RemoteProcessor.Context(
                                    stringOrNull(c.get("source")), stringOrNull(c.get("measuredAt")),
                                    strings(c.get("measuredFrom")), stringOrNull(c.get("localIndexSource"))) : null));
                }
            }
        }
        return new RemoteVertex(
                stringOrNull(vertex.get("name")),
                vertex.get("requested") instanceof Number n ? n.intValue() : null,
                vertex.get("effective") instanceof Number n ? n.intValue() : null,
                vertex.get("computedLocal") instanceof Number n ? n.intValue() : null,
                stringOrNull(vertex.get("executionId")),
                processors);
    }

    /** The connectors decoded from a 200 body's {@code connectors} array; empty if the shape is unexpected. */
    private static List<CatalogConnector> catalogConnectors(String body) {
        List<CatalogConnector> connectors = new ArrayList<>();
        if (JsonReader.parse(body) instanceof Map<?, ?> map && map.get("connectors") instanceof List<?> list) {
            for (Object o : list) {
                if (o instanceof Map<?, ?> m && m.get("id") instanceof String id) {
                    connectors.add(new CatalogConnector(
                            id,
                            stringOrNull(m.get("name")),
                            stringOrNull(m.get("group")),
                            stringList(m.get("modes")),
                            m.get("sink") instanceof Boolean sink && sink,
                            stringOrNull(m.get("origin"))));
                }
            }
        }
        return connectors;
    }

    /** The register request body: {@code {"artifact":"<base64 of the jar bytes>"}}. */
    private static String registerBody(byte[] artifact) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("artifact", Base64.getEncoder().encodeToString(artifact));
        return JsonOut.write(body);
    }

    /** The registration decoded from a 200 body, or {@code null} if the body is not a usable registration. */
    private static RegisteredConnector registeredConnector(String body) {
        if (JsonReader.parse(body) instanceof Map<?, ?> m
                && m.get("connectorId") instanceof String connectorId
                && m.get("contentHash") instanceof String contentHash) {
            boolean newlyRegistered = m.get("newlyRegistered") instanceof Boolean b && b;
            return new RegisteredConnector(connectorId, contentHash, stringOrNull(m.get("pdkApiVersion")), newlyRegistered);
        }
        return null;
    }

    /** The discovered model decoded from a 200 body, or {@code null} if the body is not a usable model. */
    private static ConnectionSchema connectionSchema(String body) {
        if (JsonReader.parse(body) instanceof Map<?, ?> m
                && m.get("connectionId") instanceof String connectionId
                && m.get("connectorId") instanceof String connectorId
                && m.get("tables") instanceof List<?> rawTables) {
            long discoveredAt = m.get("discoveredAt") instanceof Number n ? n.longValue() : 0L;
            List<ConnectionSchema.Table> tables = new ArrayList<>();
            for (Object o : rawTables) {
                // a malformed table entry is skipped, same policy as a malformed check in a test report
                if (!(o instanceof Map<?, ?> t) || !(t.get("name") instanceof String name)) {
                    continue;
                }
                List<ConnectionSchema.Field> fields = new ArrayList<>();
                if (t.get("fields") instanceof List<?> rawFields) {
                    for (Object f : rawFields) {
                        if (f instanceof Map<?, ?> fm && fm.get("name") instanceof String fieldName) {
                            fields.add(new ConnectionSchema.Field(fieldName, stringOrNull(fm.get("type"))));
                        }
                    }
                }
                List<ConnectionSchema.Index> indexes = new ArrayList<>();
                if (t.get("indexes") instanceof List<?> rawIndexes) {
                    for (Object i : rawIndexes) {
                        if (i instanceof Map<?, ?> im && im.get("name") instanceof String indexName) {
                            indexes.add(new ConnectionSchema.Index(indexName,
                                    stringList(im.get("fields")),
                                    im.get("unique") instanceof Boolean unique && unique));
                        }
                    }
                }
                tables.add(new ConnectionSchema.Table(name, fields, stringList(t.get("primaryKey")), indexes));
            }
            return new ConnectionSchema(connectionId, connectorId, tables, discoveredAt);
        }
        return null;
    }

    /** The value's string elements when it is a list, else empty (an absent / malformed optional field). */
    private static List<String> stringList(Object value) {
        List<String> strings = new ArrayList<>();
        if (value instanceof List<?> list) {
            for (Object element : list) {
                if (element instanceof String string) {
                    strings.add(string);
                }
            }
        }
        return strings;
    }

    /** A discovery auth-mode array must contain strings only; malformed entries cannot be ignored. */
    private static List<String> requiredStringList(Object value) {
        if (!(value instanceof List<?> list)) {
            throw new IllegalArgumentException("authModes must be an array");
        }
        List<String> strings = new ArrayList<>(list.size());
        for (Object element : list) {
            if (!(element instanceof String string)) {
                throw new IllegalArgumentException("authModes must contain strings only");
            }
            strings.add(string);
        }
        return strings;
    }

    /** The connection-verb request body: {@code {"id":..,"connectorId":..,"settings":{..}}}. */
    private static String connectionBody(String id, String connectorId, Map<String, Object> settings) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", id);
        body.put("connectorId", connectorId);
        body.put("settings", settings == null ? Map.of() : settings);
        return JsonOut.write(body);
    }

    /** The connection report decoded from a 200 body, or {@code null} if the body is not a usable report. */
    private static ConnectionReport connectionReport(String body) {
        if (JsonReader.parse(body) instanceof Map<?, ?> m
                && m.get("connectionId") instanceof String connectionId
                && m.get("connectorId") instanceof String connectorId
                && m.get("outcome") instanceof String outcome) {
            long testedAt = m.get("testedAt") instanceof Number n ? n.longValue() : 0L;
            List<ConnectionReport.Check> checks = new ArrayList<>();
            if (m.get("checks") instanceof List<?> items) {
                for (Object o : items) {
                    if (o instanceof Map<?, ?> c
                            && c.get("name") instanceof String name
                            && c.get("status") instanceof String status) {
                        checks.add(new ConnectionReport.Check(name, status,
                                stringOrNull(c.get("message")), stringOrNull(c.get("reason")),
                                stringOrNull(c.get("solution")), stringOrNull(c.get("connectorErrorCode")),
                                DiagnosticProjection.read(c.get("diagnostic"))));
                    }
                }
            }
            return new ConnectionReport(connectionId, connectorId, outcome, checks, testedAt);
        }
        return null;
    }

    /** The value as a string when it is one, else {@code null} (an absent / JSON-null optional field). */
    private static String stringOrNull(Object value) {
        return value instanceof String s ? s : null;
    }

    @Override
    public LifecycleOutcome lifecycle(
            URI baseUrl, String credential, String pipelineId, String verb, Boolean purgeState) {
        try {
            // Only a stop has anything to say in a body, and it is refused by the server without one.
            // The other three send none at all rather than an empty object, which keeps them the
            // requests they already were.
            HttpRequest.BodyPublisher body = purgeState == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(
                            "{\"purgeState\":" + purgeState + "}", StandardCharsets.UTF_8);
            HttpRequest.Builder builder =
                    authed(baseUrl, "/api/pipelines/" + pipelineId + ":" + verb, credential).POST(body);
            if (purgeState != null) {
                builder = builder.header("Content-Type", "application/json");
            }
            HttpRequest request = builder.build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                LifecycleOutcome.Accepted accepted = desiredState(response.body());
                // a 200 that is not a usable desired-state reply (a proxy / non-Tapstate answer) is unreachable
                return accepted == null ? new LifecycleOutcome.Unreachable() : accepted;
            }
            Rejection r = rejection(response.body(), "The server refused the lifecycle verb.");
            return new LifecycleOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new LifecycleOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new LifecycleOutcome.Unreachable();
        }
    }

    @Override
    public StartAttempt start(URI baseUrl, String credential, String pipelineId, List<StartDecision> decisions,
            String ifMatch) {
        try {
            HttpRequest.Builder builder = authed(baseUrl, "/api/pipelines/" + pipelineId + ":start", credential,
                    heavyTimeout);
            if (decisions != null && !decisions.isEmpty()) {
                List<Map<String, Object>> answers = new ArrayList<>();
                for (StartDecision decision : decisions) {
                    Map<String, Object> answer = new LinkedHashMap<>();
                    answer.put("finding", decision.finding());
                    answer.put("action", decision.action());
                    answers.add(answer);
                }
                builder = builder.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers
                        .ofString(JsonOut.compact(Map.of("decisions", answers)), StandardCharsets.UTF_8));
            } else {
                builder = builder.POST(HttpRequest.BodyPublishers.noBody());
            }
            if (ifMatch != null) {
                builder = builder.header("If-Match", "\"" + ifMatch + "\"");
            }
            HttpResponse<String> response =
                    send(builder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            Object json = parseOrNull(response.body());
            if (response.statusCode() == 200) {
                LifecycleOutcome.Accepted accepted = desiredState(response.body());
                if (accepted == null || !(json instanceof Map<?, ?> body)) {
                    return new StartAttempt.Unreachable(true);
                }
                return new StartAttempt.Started(accepted.pipelineId(), accepted.targetState(), accepted.revision(),
                        StartChecks.parse(body.get("startChecks")), maps(body.get("decisionsApplied")),
                        maps(body.get("staleDecisions")), stringKeyed(body));
            }
            Rejection r = rejection(response.body(), "The server refused the start.");
            if (json instanceof Map<?, ?> body) {
                StartChecks checks = StartChecks.parse(body.get("startChecks"));
                if (checks != null) {
                    return new StartAttempt.Stopped(r.code(), r.params(), r.message(), checks);
                }
                return new StartAttempt.Rejected(r.code(), r.params(), r.message(), maps(body.get("decisionsApplied")));
            }
            return new StartAttempt.Rejected(r.code(), r.params(), r.message(), List.of());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new StartAttempt.Unreachable(true);
        } catch (java.net.ConnectException | HttpConnectTimeoutException notConnected) {
            // No connection was made, so nothing was sent: another member may be asked instead.
            return new StartAttempt.Unreachable(false);
        } catch (IOException | RuntimeException e) {
            return new StartAttempt.Unreachable(true);
        }
    }

    @Override
    public StartChecksOutcome startChecks(URI baseUrl, String credential, String pipelineId, String intent) {
        try {
            HttpRequest request = authed(baseUrl, "/api/pipelines/" + pipelineId + "/start-checks?intent="
                    + URLEncoder.encode(intent, StandardCharsets.UTF_8), credential, heavyTimeout).GET().build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                StartChecks checks = StartChecks.parse(parseOrNull(response.body()));
                return checks == null ? new StartChecksOutcome.Unreachable() : new StartChecksOutcome.Found(checks);
            }
            Rejection r = rejection(response.body(), "The server refused to read the start checks.");
            // A server released before start checks has no such resource at all: its 404 carries no code of
            // ours, which is what tells it apart from a pipeline this server does not have.
            if (response.statusCode() == 404 && !r.code().startsWith("lifecycle.")
                    && !io.tapstate.core.common.LifecycleErrorDefinitions.UNKNOWN_PIPELINE.code().equals(r.code())) {
                return new StartChecksOutcome.NotSupported();
            }
            return new StartChecksOutcome.Rejected(r.code(), r.params(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new StartChecksOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new StartChecksOutcome.Unreachable();
        }
    }

    private static Object parseOrNull(String body) {
        try {
            return body == null || body.isBlank() ? null : JsonReader.parse(body);
        } catch (RuntimeException malformed) {
            return null;
        }
    }

    private static List<Map<String, Object>> maps(Object value) {
        List<Map<String, Object>> maps = new ArrayList<>();
        if (value instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof Map<?, ?> map) {
                    maps.add(stringKeyed(map));
                }
            }
        }
        return maps;
    }

    private static Map<String, Object> stringKeyed(Map<?, ?> map) {
        Map<String, Object> keyed = new LinkedHashMap<>();
        map.forEach((key, value) -> keyed.put(String.valueOf(key), value));
        return keyed;
    }

    /** The new desired state decoded from a 200 body, or {@code null} unless it carries all three string fields. */
    private static LifecycleOutcome.Accepted desiredState(String body) {
        if (JsonReader.parse(body) instanceof Map<?, ?> m
                && m.get("pipelineId") instanceof String id
                && m.get("targetState") instanceof String state
                && m.get("revision") instanceof String revision) {
            return new LifecycleOutcome.Accepted(id, state, revision);
        }
        return null;
    }

    @Override
    public StatusOutcome status(URI baseUrl, String credential, String pipelineId) {
        try {
            HttpRequest request =
                    authed(baseUrl, "/api/pipelines/" + pipelineId + "/status", credential).GET().build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                StatusOutcome found = statusFound(response.body());
                // a 200 that is not a usable status reply (a proxy / non-Tapstate answer) is unreachable
                return found == null ? new StatusOutcome.Unreachable() : found;
            }
            Rejection r = rejection(response.body(), "The server refused the read.");
            return new StatusOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new StatusOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new StatusOutcome.Unreachable();
        }
    }

    @Override
    public MetricsOutcome metrics(URI baseUrl, String credential, String pipelineId) {
        try {
            HttpRequest request =
                    authed(baseUrl, "/api/pipelines/" + pipelineId + "/metrics", credential).GET().build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                MetricsOutcome.Found found = metricsFound(response.body());
                return found == null ? new MetricsOutcome.Unreachable() : found;
            }
            Rejection r = rejection(response.body(), "The server refused the read.");
            return new MetricsOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new MetricsOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new MetricsOutcome.Unreachable();
        }
    }

    @Override
    public HistoryOutcome history(
            URI baseUrl, String credential, String pipelineId, HistoryRequest request) {
        StringBuilder path = new StringBuilder("/api/pipelines/")
                .append(urlSegment(pipelineId))
                .append("/metrics/history?from=")
                .append(encode(request.from()))
                .append("&to=")
                .append(encode(request.to()));
        if (request.resolution() != null) {
            path.append("&resolution=").append(encode(request.resolution()));
        }
        if (request.limit() != null) {
            path.append("&limit=").append(request.limit());
        }
        request.tables().forEach(table -> path.append("&table=").append(encode(table)));
        if (request.cursor() != null) {
            path.append("&cursor=").append(encode(request.cursor()));
        }
        ControlResponse response = sharedClient.get(baseUrl, credential, path.toString());
        return switch (response) {
            case ControlResponse.Success success -> {
                HistoryOutcome.Found found = historyFound(success.body());
                yield found == null ? new HistoryOutcome.Unreachable() : found;
            }
            case ControlResponse.Rejected rejected ->
                    new HistoryOutcome.Rejected(rejected.code(), rejected.message());
            case ControlResponse.Unreachable ignored -> new HistoryOutcome.Unreachable();
            default -> new HistoryOutcome.Unreachable();
        };
    }

    @Override
    public ExplainOutcome explain(URI baseUrl, String credential, String pipelineId) {
        ControlResponse response = sharedClient.get(
                baseUrl, credential, "/api/pipelines/" + urlSegment(pipelineId) + "/explain");
        return switch (response) {
            case ControlResponse.Success success -> {
                ExplainOutcome.Found found = explanationFound(success.body());
                yield found == null ? new ExplainOutcome.Unreachable() : found;
            }
            case ControlResponse.Rejected rejected ->
                    new ExplainOutcome.Rejected(rejected.code(), rejected.message());
            case ControlResponse.Unreachable ignored -> new ExplainOutcome.Unreachable();
            default -> new ExplainOutcome.Unreachable();
        };
    }

    private static HistoryOutcome.Found historyFound(Object body) {
        if (!(body instanceof Map<?, ?> map)
                || !(map.get("pipelineId") instanceof String pipelineId)
                || !(map.get("from") instanceof String from)
                || !(map.get("to") instanceof String to)
                || !(map.get("effectiveFrom") instanceof String effectiveFrom)
                || !(map.get("effectiveTo") instanceof String effectiveTo)
                || !(map.get("retentionCutoff") instanceof String retentionCutoff)
                || !(map.get("effectiveResolution") instanceof String effectiveResolution)
                || !(map.get("status") instanceof String status)
                || !(map.get("consistency") instanceof String consistency)
                || !map.containsKey("nextCursor")) {
            return null;
        }
        List<HistoryOutcome.Segment> segments = historySegments(map.get("segments"));
        List<HistoryOutcome.Gap> gaps = historyGaps(map.get("gaps"));
        List<HistoryOutcome.Unavailable> unavailable = unavailable(map.get("unavailable"));
        Object rawCursor = map.get("nextCursor");
        if (segments == null || gaps == null || unavailable == null
                || rawCursor != null && !(rawCursor instanceof String)) {
            return null;
        }
        return new HistoryOutcome.Found(pipelineId, from, to, effectiveFrom, effectiveTo,
                retentionCutoff, effectiveResolution, status, consistency, segments, gaps,
                unavailable, (String) rawCursor);
    }

    private static List<HistoryOutcome.Segment> historySegments(Object raw) {
        if (!(raw instanceof List<?> list)) {
            return null;
        }
        List<HistoryOutcome.Segment> out = new ArrayList<>();
        for (Object item : list) {
            if (!(item instanceof Map<?, ?> segment)
                    || !(segment.get("intervalStart") instanceof String start)
                    || !(segment.get("intervalEnd") instanceof String end)
                    || !(segment.get("startReason") instanceof String reason)) {
                return null;
            }
            List<HistoryOutcome.Point> points = historyPoints(segment.get("points"));
            if (points == null) {
                return null;
            }
            out.add(new HistoryOutcome.Segment(start, end, reason, points));
        }
        return List.copyOf(out);
    }

    private static List<HistoryOutcome.Point> historyPoints(Object raw) {
        if (!(raw instanceof List<?> list)) {
            return null;
        }
        List<HistoryOutcome.Point> out = new ArrayList<>();
        for (Object item : list) {
            HistoryOutcome.Point point = historyPoint(item);
            if (point == null) {
                return null;
            }
            out.add(point);
        }
        return List.copyOf(out);
    }

    private static HistoryOutcome.Point historyPoint(Object raw) {
        if (!(raw instanceof Map<?, ?> point)
                || !(point.get("intervalStart") instanceof String start)
                || !(point.get("intervalEnd") instanceof String end)) {
            return null;
        }
        HistoryOutcome.Rate records = rate(point, "recordsOut");
        HistoryOutcome.Rate bytes = rate(point, "bytesOut");
        List<HistoryOutcome.Lag> lag = historyLag(point.get("lag"));
        HistoryOutcome.CdcDelivery cdc = historyCdcDelivery(point.get("cdcDelivery"));
        if (lag == null || point.containsKey("recordsOut") && records == null
                || point.containsKey("bytesOut") && bytes == null
                || point.containsKey("cdcDelivery") && cdc == null) {
            return null;
        }
        return new HistoryOutcome.Point(start, end, records, bytes, lag, cdc);
    }

    private static HistoryOutcome.CdcDelivery historyCdcDelivery(Object raw) {
        if (raw instanceof Map<?, ?> delivery
                && delivery.get("sampleCount") instanceof Long count && count > 0
                && delivery.get("averageMillis") instanceof Number average && average.doubleValue() >= 0) {
            return new HistoryOutcome.CdcDelivery(count, average);
        }
        return null;
    }

    private static HistoryOutcome.Rate rate(Map<?, ?> point, String name) {
        Object raw = point.get(name);
        if (raw == null) {
            return null;
        }
        if (raw instanceof Map<?, ?> rate
                && rate.get("delta") instanceof Number delta
                && rate.get("averageRate") instanceof Number average
                && rate.get("maxRate") instanceof Number max) {
            return new HistoryOutcome.Rate(delta, average, max);
        }
        return null;
    }

    private static List<HistoryOutcome.Lag> historyLag(Object raw) {
        if (!(raw instanceof List<?> list)) {
            return null;
        }
        List<HistoryOutcome.Lag> out = new ArrayList<>();
        for (Object item : list) {
            if (!(item instanceof Map<?, ?> lag)
                    || !(lag.get("table") instanceof String table)
                    || !(lag.get("observedAt") instanceof String observedAt)
                    || !(lag.get("last") instanceof Number last)
                    || !(lag.get("max") instanceof Number max)) {
                return null;
            }
            out.add(new HistoryOutcome.Lag(table, observedAt, last.longValue(), max.longValue()));
        }
        return List.copyOf(out);
    }

    private static List<HistoryOutcome.Gap> historyGaps(Object raw) {
        if (!(raw instanceof List<?> list)) {
            return null;
        }
        List<HistoryOutcome.Gap> out = new ArrayList<>();
        for (Object item : list) {
            if (!(item instanceof Map<?, ?> gap)
                    || !(gap.get("intervalStart") instanceof String start)
                    || !(gap.get("intervalEnd") instanceof String end)
                    || !(gap.get("reason") instanceof String reason)) {
                return null;
            }
            out.add(new HistoryOutcome.Gap(start, end, reason));
        }
        return List.copyOf(out);
    }

    private static List<HistoryOutcome.Unavailable> unavailable(Object raw) {
        if (!(raw instanceof List<?> list)) {
            return null;
        }
        List<HistoryOutcome.Unavailable> out = new ArrayList<>();
        for (Object item : list) {
            if (!(item instanceof Map<?, ?> unavailable)
                    || !(unavailable.get("metric") instanceof String metric)) {
                return null;
            }
            Object table = unavailable.get("table");
            if (table != null && !(table instanceof String)) {
                return null;
            }
            out.add(new HistoryOutcome.Unavailable(metric, (String) table));
        }
        return List.copyOf(out);
    }

    private static ExplainOutcome.Found explanationFound(Object body) {
        if (!(body instanceof Map<?, ?> map)
                || !(map.get("pipelineId") instanceof String pipelineId)
                || !(map.get("state") instanceof String state)
                || !(map.get("kind") instanceof String kind)
                || !(map.get("message") instanceof String message)
                || !(map.get("freshness") instanceof String freshness)
                || !map.containsKey("next")) {
            return null;
        }
        List<ExplainOutcome.Evidence> evidence = explanationEvidence(map.get("evidence"));
        List<String> cannotSay = strings(map.get("cannotSay"));
        Object rawObservedAt = map.get("observedAt");
        Object rawAge = map.get("observedAgeMillis");
        if (evidence == null || cannotSay == null
                || rawObservedAt != null && !(rawObservedAt instanceof String)
                || rawAge != null && !(rawAge instanceof Number)
                || (rawObservedAt == null) != (rawAge == null)) {
            return null;
        }
        ExplainOutcome.Next next = explanationNext(map.get("next"));
        if (map.get("next") != null && next == null) {
            return null;
        }
        ExplainOutcome.Pending pending = explanationPending(map.get("pending"));
        if (map.get("pending") != null && pending == null) {
            return null;
        }
        ExplainOutcome.Plan plan = explanationPlan(map.get("plan"));
        List<String> awaitingRebalance = map.get("awaitingRebalance") == null ? List.of()
                : strings(map.get("awaitingRebalance"));
        if (map.get("plan") != null && plan == null || awaitingRebalance == null) {
            return null;
        }
        List<ExplainOutcome.Rollup> rollups = explanationRollups(map.get("rollups"));
        if (rollups == null) {
            return null;
        }
        List<ExplainOutcome.Aggregate> aggregates = explanationAggregates(map.get("aggregates"));
        if (aggregates == null) {
            return null;
        }
        return new ExplainOutcome.Found(pipelineId, state, kind, message, (String) rawObservedAt,
                rawAge == null ? null : ((Number) rawAge).longValue(), freshness,
                evidence, cannotSay, next, pending, plan, awaitingRebalance, rollups, aggregates);
    }

    /** The aggregate steps an explanation lists; absent is none, and anything malformed is no answer. */
    private static List<ExplainOutcome.Aggregate> explanationAggregates(Object raw) {
        if (raw == null) {
            return List.of();
        }
        if (!(raw instanceof List<?> list)) {
            return null;
        }
        List<ExplainOutcome.Aggregate> aggregates = new ArrayList<>();
        for (Object item : list) {
            if (!(item instanceof Map<?, ?> a) || !(a.get("step") instanceof String step)
                    || !(a.get("entriesPerRow") instanceof Number perRow)) {
                return null;
            }
            List<String> kept = a.get("keptInputFields") == null ? List.of() : strings(a.get("keptInputFields"));
            if (kept == null) {
                return null;
            }
            aggregates.add(new ExplainOutcome.Aggregate(step, perRow.intValue(), kept,
                    a.get("inputRows") instanceof Number rows ? rows.longValue() : null,
                    a.get("estimatedEntries") instanceof Number estimated ? estimated.longValue() : null,
                    a.get("storedEntries") instanceof Number stored ? stored.longValue() : null));
        }
        return aggregates;
    }

    /** The rollup fields an explanation lists; absent is none, and anything malformed is no answer. */
    private static List<ExplainOutcome.Rollup> explanationRollups(Object raw) {
        if (raw == null) {
            return List.of();
        }
        if (!(raw instanceof List<?> list)) {
            return null;
        }
        List<ExplainOutcome.Rollup> rollups = new ArrayList<>();
        for (Object item : list) {
            if (!(item instanceof Map<?, ?> r)) {
                return null;
            }
            List<String> references = r.get("references") == null ? List.of() : strings(r.get("references"));
            if (!(r.get("step") instanceof String step) || !(r.get("level") instanceof String level)
                    || !(r.get("embed") instanceof String embed) || !(r.get("field") instanceof String field)
                    || !(r.get("function") instanceof String function) || references == null) {
                return null;
            }
            rollups.add(new ExplainOutcome.Rollup(step, level, embed, field, function,
                    r.get("argument") instanceof String argument ? argument : null,
                    r.get("filter") instanceof String filter ? filter : null, references));
        }
        return rollups;
    }

    private static ExplainOutcome.Plan explanationPlan(Object raw) {
        if (!(raw instanceof Map<?, ?> plan)
                || !(plan.get("plannedAt") instanceof String plannedAt)
                || !(plan.get("nodes") instanceof List<?> rawNodes)
                || !absentOrNumber(plan.get("claimGeneration"))
                || !absentOrNumber(plan.get("executionGeneration"))
                || !absentOrNumber(plan.get("topologyRevision"))) {
            return null;
        }
        List<String> members = strings(plan.get("members"));
        ExplainOutcome.PlanReplaced replaces = explanationPlanReplaced(plan.get("replaces"));
        if (members == null || plan.get("replaces") != null && replaces == null) {
            return null;
        }
        List<ExplainOutcome.PlanNode> nodes = new ArrayList<>();
        for (Object item : rawNodes) {
            ExplainOutcome.PlanNode node = explanationPlanNode(item);
            if (node == null) {
                return null;
            }
            nodes.add(node);
        }
        return new ExplainOutcome.Plan(longOrNull(plan.get("claimGeneration")),
                longOrNull(plan.get("executionGeneration")), longOrNull(plan.get("topologyRevision")),
                members, nodes, plannedAt, replaces);
    }

    private static ExplainOutcome.PlanReplaced explanationPlanReplaced(Object raw) {
        if (!(raw instanceof Map<?, ?> replaced)
                || !(replaced.get("plannedAt") instanceof String plannedAt)
                || !absentOrNumber(replaced.get("executionGeneration"))) {
            return null;
        }
        List<String> members = strings(replaced.get("members"));
        return members == null ? null
                : new ExplainOutcome.PlanReplaced(longOrNull(replaced.get("executionGeneration")), members, plannedAt);
    }

    private static ExplainOutcome.PlanChange explanationPlanChange(Object raw) {
        if (!(raw instanceof Map<?, ?> change) || !(change.get("previousEffective") instanceof Number previous)) {
            return null;
        }
        List<String> causes = strings(change.get("causes"));
        return causes == null ? null : new ExplainOutcome.PlanChange(previous.intValue(), causes);
    }

    private static ExplainOutcome.PlanNode explanationPlanNode(Object raw) {
        if (!(raw instanceof Map<?, ?> node)
                || !(node.get("node") instanceof String id)
                || !(node.get("requested") instanceof Number requested)
                || !(node.get("requestedOrigin") instanceof String origin)
                || !(node.get("scope") instanceof String scope)
                || !(node.get("memberCount") instanceof Number memberCount)
                || !absentOrNumber(node.get("computedLocal"))
                || !(node.get("effective") instanceof Number effective)
                || !(node.get("batch") instanceof Map<?, ?> batch)
                || !(batch.get("maxRecords") instanceof Number maxRecords)
                || !(batch.get("maxWaitMillis") instanceof Number maxWaitMillis)) {
            return null;
        }
        List<String> reasons = strings(node.get("reasons"));
        ExplainOutcome.PlanResources resources = explanationPlanResources(node.get("resources"));
        ExplainOutcome.PlanChange change = explanationPlanChange(node.get("change"));
        if (reasons == null || node.get("resources") != null && resources == null
                || node.get("change") != null && change == null) {
            return null;
        }
        return new ExplainOutcome.PlanNode(id, requested.intValue(), origin, scope, memberCount.intValue(),
                node.get("computedLocal") instanceof Number local ? local.intValue() : null, effective.intValue(),
                reasons, maxRecords.intValue(), maxWaitMillis.longValue(), resources, change);
    }

    private static ExplainOutcome.PlanResources explanationPlanResources(Object raw) {
        return raw instanceof Map<?, ?> resources
                && resources.get("writers") instanceof Number writers
                && resources.get("connectorMode") instanceof String mode
                && resources.get("connectorInstances") instanceof Number instances
                && resources.get("bufferedRecords") instanceof Number buffered
                && resources.get("edgeQueueRecords") instanceof Number queued
                ? new ExplainOutcome.PlanResources(writers.intValue(), mode, instances.intValue(),
                        buffered.longValue(), queued.longValue())
                : null;
    }

    private static boolean absentOrNumber(Object raw) {
        return raw == null || raw instanceof Number;
    }

    private static Long longOrNull(Object raw) {
        return raw instanceof Number number ? number.longValue() : null;
    }

    private static List<ExplainOutcome.Evidence> explanationEvidence(Object raw) {
        if (!(raw instanceof List<?> list)) {
            return null;
        }
        List<ExplainOutcome.Evidence> out = new ArrayList<>();
        for (Object item : list) {
            if (!(item instanceof Map<?, ?> evidence)
                    || !(evidence.get("source") instanceof String source)
                    || !(evidence.get("field") instanceof String field)
                    || !evidence.containsKey("value")) {
                return null;
            }
            out.add(new ExplainOutcome.Evidence(source, field, evidence.get("value")));
        }
        return List.copyOf(out);
    }

    private static ExplainOutcome.Next explanationNext(Object raw) {
        if (raw == null) {
            return null;
        }
        return raw instanceof Map<?, ?> next
                && next.get("action") instanceof String action
                && next.get("message") instanceof String message
                ? new ExplainOutcome.Next(action, message) : null;
    }

    private static ExplainOutcome.Pending explanationPending(Object raw) {
        if (raw == null) {
            return null;
        }
        return raw instanceof Map<?, ?> pending && pending.get("reason") instanceof String reason
                ? new ExplainOutcome.Pending(reason) : null;
    }

    private static List<String> strings(Object raw) {
        if (!(raw instanceof List<?> list)) {
            return null;
        }
        List<String> out = new ArrayList<>();
        for (Object item : list) {
            if (!(item instanceof String value)) {
                return null;
            }
            out.add(value);
        }
        return List.copyOf(out);
    }

    @Override
    public PositionOutcome position(URI baseUrl, String credential, String pipelineId) {
        return positionCall(() -> authed(
                baseUrl, "/api/pipelines/" + pipelineId + "/position", credential).GET().build());
    }

    @Override
    public PositionOutcome setPosition(
            URI baseUrl, String credential, String pipelineId, String document) {
        return positionCall(() -> authed(baseUrl, "/api/pipelines/" + pipelineId + "/position", credential)
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(document, StandardCharsets.UTF_8))
                .build());
    }

    /**
     * The read and the write-back differ only in the request they send: both answer with the same document
     * and are refused in the same shapes, so one place decides what a body and a status code mean.
     */
    private PositionOutcome positionCall(Supplier<HttpRequest> request) {
        try {
            HttpResponse<String> response =
                    send(request.get(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                PositionOutcome.Found found = positionFound(response.body());
                return found == null ? new PositionOutcome.Unreachable() : found;
            }
            Rejection r = rejection(response.body(), "The server refused the request.");
            return new PositionOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new PositionOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new PositionOutcome.Unreachable();
        }
    }

    /**
     * The document as it arrived, plus the little of it a sentence needs: for each chain, where it now
     * resumes and which other pipelines read it. Null unless the body is a document with a chains array,
     * so a 200 from something that is not this server reads as unreachable rather than as an empty answer.
     */
    private static PositionOutcome.Found positionFound(String body) {
        if (!(JsonReader.parse(body) instanceof Map<?, ?> m) || !(m.get("chains") instanceof List<?> raw)) {
            return null;
        }
        List<PositionOutcome.Chain> chains = new ArrayList<>();
        for (Object entry : raw) {
            if (entry instanceof Map<?, ?> chain && chain.get("chainId") instanceof String chainId) {
                String token = chain.get("resumeFrom") instanceof Map<?, ?> from
                        && from.get("token") instanceof String value ? value : null;
                List<String> shared = new ArrayList<>();
                if (chain.get("sharedWith") instanceof List<?> others) {
                    for (Object other : others) {
                        if (other instanceof String id) {
                            shared.add(id);
                        }
                    }
                }
                chains.add(new PositionOutcome.Chain(chainId, token, List.copyOf(shared)));
            }
        }
        return new PositionOutcome.Found(body, List.copyOf(chains));
    }

    @Override
    public SnapshotOutcome snapshot(URI baseUrl, String credential, String pipelineId) {
        try {
            HttpRequest request =
                    authed(baseUrl, "/api/pipelines/" + pipelineId + "/snapshot?view=current", credential).GET().build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                SnapshotOutcome.Found found = snapshotFound(response.body());
                return found == null ? new SnapshotOutcome.Unreachable() : found;
            }
            Rejection r = rejection(response.body(), "The server refused the read.");
            return new SnapshotOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new SnapshotOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new SnapshotOutcome.Unreachable();
        }
    }

    /**
     * The status decoded from a 200 body, or {@code null} unless it carries a string id and state. Aggregate
     * responses use {@code observedState} as the runtime fact and report {@link StatusOutcome.NoObservation}
     * when that field is absent. A malformed failure block is a contract error, not a healthy pipeline.
     */
    private static StatusOutcome statusFound(String body) {
        if (!(JsonReader.parse(body) instanceof Map<?, ?> payload)
                || !(payload.get("pipelineId") instanceof String id)) {
            return null;
        }
        var failure = readStatusFailure(payload.get("failure"));
        if (failure == null) return null;

        String stopState = stringOrNull(payload.get("stopState"));
        String clearingDisplayState = "CLEARING".equals(stopState) ? stringOrNull(payload.get(DISPLAY_STATE)) : null;
        var state = payload.get("state");
        return projectStatus(id, payload, state, stopState, clearingDisplayState, failure);
    }

    private static StatusOutcome projectStatus(String id, Map<?, ?> payload, Object state, String stopState,
            String clearingDisplayState, StatusFailure failure) {
        boolean hasProjection = payload.containsKey("desiredState") || payload.containsKey(DISPLAY_STATE);
        boolean aggregate = hasProjection || payload.containsKey("observedState");
        if (aggregate && (state instanceof String || state == null && hasProjection)) {
            Object observed = payload.get("observedState");
            if (observed == null) {
                return new StatusOutcome.NoObservation(new StatusOutcome.StopDetails(
                        stopState, clearingDisplayState, failure.code(), failure.message(), failure.params()));
            }
            if (state instanceof String) state = observed;
        }
        if (!(state instanceof String observedState)) return null;
        Long ageMillis = payload.get("observedAgeMillis") instanceof Number age ? age.longValue() : null;
        return new StatusOutcome.Found(id, observedState, failure.code(), failure.message(), ageMillis, failure.params(),
                failure.diagnostic(), stopState, clearingDisplayState);
    }

    private static StatusFailure readStatusFailure(Object rawFailure) {
        if (rawFailure == null) return new StatusFailure(null, null, Map.of(), Map.of());
        if (!(rawFailure instanceof Map<?, ?> failure) || !(failure.get("code") instanceof String code)) {
            return null;
        }
        String message = failure.get("message") instanceof String rendered ? rendered : code;
        var params = new LinkedHashMap<String, Object>();
        if (failure.get("params") instanceof Map<?, ?> supplied) {
            supplied.forEach((key, value) -> { if (key instanceof String name) params.put(name, value); });
        }
        var diagnostic = io.tapstate.core.common.RuntimeDiagnosticProjection.read(failure.get("diagnostic"));
        return new StatusFailure(code, message, params, diagnostic);
    }

    private record StatusFailure(String code, String message, Map<String, Object> params,
            Map<String, Object> diagnostic) { }

    /**
     * The metrics decoded from a 200 body's {@code metrics} object, or {@code null} unless the body carries a
     * string id and a metrics object. Each numeric cell is read as a long; the sibling
     * {@code targetAckedPosition} object carries how far the target has confirmed writes, per table, and is
     * absent until one is acked -- or, from a server that predates that name, under the older one. Any non-numeric metrics cell is dropped, so a malformed entry never crashes
     * the read. An empty object is a legitimate empty (no source wired yet).
     *
     * <p>{@code positionsNotCollected} is read from the body rather than known here. Which positions this
     * product records is the server's fact, and a CLI that carried its own copy would keep saying a position
     * is not collected for as long as it took to ship a CLI release after the server began collecting it.
     * An older server sends no such list and reads back as an empty one, which prints nothing extra.
     */
    private static MetricsOutcome.Found metricsFound(String body) {
        if (JsonReader.parse(body) instanceof Map<?, ?> m
                && m.get("pipelineId") instanceof String id
                && m.get("metrics") instanceof Map<?, ?> metrics) {
            Map<String, Long> stats = new LinkedHashMap<>();
            for (Map.Entry<?, ?> e : metrics.entrySet()) {
                if (e.getKey() instanceof String name && e.getValue() instanceof Number value) {
                    stats.put(name, value.longValue());
                }
            }
            Map<String, String> targetAckedPosition = new LinkedHashMap<>();
            // An older server sends the same map under its former name. Read that when the current name is
            // absent: without it this CLI reports a position that is acked as "nothing acked yet", which is
            // exactly the "recorded but empty" against "nobody records it" confusion this face was renamed
            // to end -- and it would report it against a server that is answering perfectly well.
            Object acked = m.get("targetAckedPosition") instanceof Map<?, ?> current
                    ? current : m.get("perTableOffset");
            if (acked instanceof Map<?, ?> positions) {
                for (Map.Entry<?, ?> e : positions.entrySet()) {
                    if (e.getKey() instanceof String table && e.getValue() instanceof String position) {
                        targetAckedPosition.put(table, position);
                    }
                }
            }
            List<String> notCollected = new ArrayList<>();
            if (m.get("positionsNotCollected") instanceof List<?> names) {
                for (Object name : names) {
                    if (name instanceof String named) {
                        notCollected.add(named);
                    }
                }
            }
            return new MetricsOutcome.Found(id, stats, targetAckedPosition, notCollected, factPoints(m.get("facts")));
        }
        return null;
    }

    /**
     * The single-valued points of the body's {@code facts}, or none from a server that sends no facts. A
     * point without a value is a distribution, which nothing here reads, and is passed over; a point whose
     * time does not parse keeps its value and loses its time, which the reader of the time treats as "not
     * said" rather than as now.
     */
    private static List<MetricsOutcome.FactPoint> factPoints(Object rawFacts) {
        List<MetricsOutcome.FactPoint> points = new ArrayList<>();
        if (!(rawFacts instanceof List<?> facts)) {
            return points;
        }
        for (Object rawFact : facts) {
            if (!(rawFact instanceof Map<?, ?> fact) || !(fact.get("name") instanceof String name)
                    || !(fact.get("points") instanceof List<?> rawPoints)) {
                continue;
            }
            for (Object rawPoint : rawPoints) {
                if (!(rawPoint instanceof Map<?, ?> point) || !(point.get("value") instanceof Number value)) {
                    continue;
                }
                Map<String, String> attributes = new LinkedHashMap<>();
                if (point.get("attributes") instanceof Map<?, ?> rawAttributes) {
                    for (Map.Entry<?, ?> attribute : rawAttributes.entrySet()) {
                        if (attribute.getKey() instanceof String key && attribute.getValue() instanceof String text) {
                            attributes.put(key, text);
                        }
                    }
                }
                points.add(new MetricsOutcome.FactPoint(name, attributes, instantOrNull(point.get("observedAt")),
                        value.longValue()));
            }
        }
        return points;
    }

    private static Instant instantOrNull(Object text) {
        if (!(text instanceof String iso)) {
            return null;
        }
        try {
            return Instant.parse(iso);
        } catch (java.time.format.DateTimeParseException malformed) {
            return null;
        }
    }

    /**
     * The per-table progress decoded from a 200 body's {@code snapshot} object, or {@code null} unless the body
     * carries a string id and a snapshot object. A table needs a numeric {@code rowsDone}; {@code rowsTotal} and
     * {@code donePct} are kept null when absent or null (unavailable), never faked, and so is {@code landed}, which
     * a server that predates it does not send. An empty object is a legitimate empty (outside a snapshot phase).
     */
    private static SnapshotOutcome.Found snapshotFound(String body) {
        if (JsonReader.parse(body) instanceof Map<?, ?> m
                && m.get("pipelineId") instanceof String id
                && m.get("snapshot") instanceof Map<?, ?> snapshot) {
            Map<String, RemoteTableSnapshot> tables = new LinkedHashMap<>();
            for (Map.Entry<?, ?> e : snapshot.entrySet()) {
                if (e.getKey() instanceof String table && e.getValue() instanceof Map<?, ?> t
                        && t.get("rowsDone") instanceof Number rowsDone) {
                    Long rowsTotal = t.get("rowsTotal") instanceof Number n ? n.longValue() : null;
                    Integer donePct = t.get("donePct") instanceof Number n ? n.intValue() : null;
                    Boolean landed = t.get("landed") instanceof Boolean said ? said : null;
                    tables.put(table, new RemoteTableSnapshot(rowsDone.longValue(), rowsTotal, donePct, landed));
                }
            }
            return new SnapshotOutcome.Found(id, tables, "current".equals(m.get("snapshotView")));
        }
        return null;
    }

    @Override
    public DerivedSchemaOutcome derivedSchema(URI baseUrl, String credential, String pipelineId) {
        HttpRequest.Builder request =
                authed(baseUrl, "/api/pipelines/" + pipelineId + "/derived-schema", credential);
        return derivedSchemaCall(pipelineId, request.GET().build());
    }

    @Override
    public DerivedSchemaOutcome acceptDerivedSchema(URI baseUrl, String credential, String pipelineId) {
        HttpRequest.Builder request =
                authed(baseUrl, "/api/pipelines/" + pipelineId + ":accept-derived-schema", credential);
        return derivedSchemaCall(pipelineId,
                request.POST(HttpRequest.BodyPublishers.noBody()).build());
    }

    /**
     * The read and the accept share this, because they answer with the same body: what a caller wants
     * back from an accept is the shape now on record, and returning nothing would leave a scripted
     * accept unable to say what it took.
     */
    private DerivedSchemaOutcome derivedSchemaCall(String pipelineId, HttpRequest request) {
        try {
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                List<RemoteDerivedStep> steps = derivedSteps(response.body());
                return steps == null
                        ? new DerivedSchemaOutcome.Unreachable()
                        : new DerivedSchemaOutcome.Found(pipelineId, steps);
            }
            Rejection r = rejection(response.body(), "The server refused the read.");
            return new DerivedSchemaOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new DerivedSchemaOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new DerivedSchemaOutcome.Unreachable();
        }
    }

    /**
     * The step reports decoded from a 200 body, or {@code null} when the body is not the array of step
     * objects this contract promises. An empty array is a legitimate empty answer - a pipeline with no
     * join step derives nothing - and decodes to an empty list rather than to a shape failure.
     */
    private static List<RemoteDerivedStep> derivedSteps(String body) {
        if (!(JsonReader.parse(body) instanceof List<?> reports)) {
            return null;
        }
        List<RemoteDerivedStep> steps = new ArrayList<>();
        for (Object entry : reports) {
            if (!(entry instanceof Map<?, ?> report) || !(report.get("step") instanceof String step)) {
                return null;
            }
            List<RemoteDerivedColumn> columns = new ArrayList<>();
            if (report.get("columns") instanceof List<?> cells) {
                for (Object cell : cells) {
                    if (cell instanceof Map<?, ?> c && c.get("column") instanceof String column) {
                        columns.add(new RemoteDerivedColumn(column, string(c.get("recorded")),
                                string(c.get("derived")), string(c.get("target"))));
                    }
                }
            }
            steps.add(new RemoteDerivedStep(step, string(report.get("targetTable")),
                    Boolean.TRUE.equals(report.get("targetKnown")), columns));
        }
        return steps;
    }

    @Override
    public AggregateCheckOutcome aggregateCheck(URI baseUrl, String credential, String pipelineId, String step,
            boolean repair, Map<String, String> group, String after) {
        Map<String, Object> body = new LinkedHashMap<>();
        if (group != null) {
            body.put("group", group);
        }
        if (after != null) {
            body.put("after", after);
        }
        try {
            HttpRequest request = authed(baseUrl, "/api/pipelines/" + pipelineId + "/aggregates/" + encode(step)
                            + (repair ? ":repair" : ":check"), credential)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(JsonOut.compact(body), StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                AggregateCheckOutcome.Found found = aggregateReport(response.body());
                return found == null ? new AggregateCheckOutcome.Unreachable() : found;
            }
            Rejection r = rejection(response.body(), repair ? "The server refused the repair." : "The server refused the check.");
            return new AggregateCheckOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new AggregateCheckOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new AggregateCheckOutcome.Unreachable();
        }
    }

    /**
     * The step's answer decoded from a 200 body, or {@code null} when the body is not the object this
     * contract promises. A group's key value that is JSON null stays a null: it is the null of that
     * column, not a missing answer.
     */
    static AggregateCheckOutcome.Found aggregateReport(String body) {
        if (!(JsonReader.parse(body) instanceof Map<?, ?> report) || !(report.get("groups") instanceof Number groups)
                || !(report.get("findings") instanceof List<?> listed)) {
            return null;
        }
        List<AggregateCheckOutcome.Finding> findings = new ArrayList<>();
        for (Object entry : listed) {
            if (!(entry instanceof Map<?, ?> finding) || !(finding.get("group") instanceof Map<?, ?> named)
                    || !(finding.get("verdict") instanceof String verdict)) {
                return null;
            }
            Map<String, String> group = new LinkedHashMap<>();
            named.forEach((name, value) -> group.put(String.valueOf(name), value == null ? null : String.valueOf(value)));
            List<String> fields = new ArrayList<>();
            if (finding.get("fields") instanceof List<?> names) {
                names.forEach(name -> fields.add(String.valueOf(name)));
            }
            findings.add(new AggregateCheckOutcome.Finding(group, verdict, fields, string(finding.get("code")),
                    string(finding.get("field"))));
        }
        return new AggregateCheckOutcome.Found(groups.intValue(), findings, string(report.get("next")),
                report.get("conflicts") instanceof Number conflicts ? conflicts.longValue() : 0,
                report.get("withheld") instanceof Number withheld ? withheld.longValue() : 0);
    }

    /** A JSON cell as a string, or null where it is absent - which is what an absent side means here. */
    private static String string(Object value) {
        return value instanceof String s ? s : null;
    }

    @Override
    public LogsOutcome logs(URI baseUrl, String credential, String pipelineId) {
        return logs(baseUrl, credential, pipelineId, null);
    }

    @Override
    public LogsOutcome logs(URI baseUrl, String credential, String pipelineId, RemoteLogCursor after) {
        try {
            String suffix = after == null ? "" : "?after=" + encode(after.token());
            HttpRequest request =
                    authed(baseUrl, "/api/pipelines/" + pipelineId + "/logs" + suffix, credential).GET().build();
            HttpResponse<String> response =
                    send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200) {
                LogsOutcome.Found found = logsFound(response.body());
                return found == null ? new LogsOutcome.Unreachable() : found;
            }
            Rejection r = rejection(response.body(), "The server refused the read.");
            return new LogsOutcome.Rejected(r.code(), r.message());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new LogsOutcome.Unreachable();
        } catch (IOException | RuntimeException e) {
            return new LogsOutcome.Unreachable();
        }
    }

    private static LogsOutcome.Found logsFound(String body) {
        if (JsonReader.parse(body) instanceof Map<?, ?> m
                && m.get("pipelineId") instanceof String id
                && m.get("lines") instanceof List<?> lines) {
            List<RemoteLogLine> parsed = new ArrayList<>();
            for (Object element : lines) {
                if (element instanceof Map<?, ?> line
                        && line.get("timestampMillis") instanceof Number ts
                        && line.get("level") instanceof String level
                        && line.get("message") instanceof String message) {
                    parsed.add(new RemoteLogLine(ts.longValue(), level, message, io.tapstate.core.common.RuntimeDiagnosticProjection.read(line.get("diagnostic"))));
                }
            }
            RemoteLogCursor cursor = null;
            if (m.get("nextCursor") instanceof Map<?, ?> next
                    && next.get("generation") instanceof String generation
                    && next.get("sequence") instanceof Number sequence) {
                cursor = new RemoteLogCursor(generation, sequence.longValue());
            }
            boolean truncated = m.get("truncated") instanceof Boolean value && value;
            return new LogsOutcome.Found(id, parsed, cursor, truncated);
        }
        return null;
    }

    @Override
    public PipelineLogLevelOutcome logLevel(URI baseUrl, String credential, String pipelineId, String level) {
        try {
            HttpRequest request = authed(baseUrl, "/api/pipelines/" + pipelineId + ":log-level", credential)
                    .POST(HttpRequest.BodyPublishers.ofString(JsonOut.write(Map.of("level", level)), StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> response = send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200 && JsonReader.parse(response.body()) instanceof String changed) {
                return new PipelineLogLevelOutcome.Changed(changed);
            }
            Rejection rejection = rejection(response.body(), "The server refused the log level change.");
            return new PipelineLogLevelOutcome.Rejected(rejection.code(), rejection.message());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return new PipelineLogLevelOutcome.Unreachable();
        } catch (IOException | RuntimeException unavailable) {
            return new PipelineLogLevelOutcome.Unreachable();
        }
    }

    @Override
    public PipelineLogLevelOutcome logLevel(URI baseUrl, String credential, String pipelineId) {
        try {
            HttpRequest request = authed(baseUrl, "/api/pipelines/" + pipelineId + ":log-level", credential)
                    .GET()
                    .build();
            HttpResponse<String> response = send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() == 200 && JsonReader.parse(response.body()) instanceof String current) {
                return new PipelineLogLevelOutcome.Current(current);
            }
            Rejection rejection = rejection(response.body(), "The server refused the log level read.");
            return new PipelineLogLevelOutcome.Rejected(rejection.code(), rejection.message());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return new PipelineLogLevelOutcome.Unreachable();
        } catch (IOException | RuntimeException unavailable) {
            return new PipelineLogLevelOutcome.Unreachable();
        }
    }

    // --- streaming reads over a websocket (status --watch / logs --follow) -----------------------

    /** How long to wait after a live connection drops before the caller may attach anywhere again. */
    private static final Duration RECONNECT_BACKOFF = Duration.ofSeconds(1);

    /** How often the blocking stream loop wakes to check the stop signal while waiting. */
    private static final Duration STOP_POLL = Duration.ofMillis(200);

    @Override
    public String watchStatus(URI baseUrl, String credential, String pipelineId,
            StatusStream sink, BooleanSupplier stop) {
        return stream(wsUri(baseUrl, "/api/pipelines/" + pipelineId + "/status/watch"), credential, stop, frame -> {
            StatusOutcome decoded = statusFound(frame);
            if (decoded instanceof StatusOutcome.Found found) {
                sink.state(found);
            }
        });
    }

    @Override
    public String followLogs(URI baseUrl, String credential, String pipelineId,
            LogStream sink, BooleanSupplier stop) {
        return followLogs(baseUrl, credential, pipelineId, null, sink, stop);
    }

    @Override
    public String followLogs(URI baseUrl, String credential, String pipelineId, RemoteLogCursor after,
            LogStream sink, BooleanSupplier stop) {
        AtomicReference<RemoteLogCursor> cursor = new AtomicReference<>(after);
        return stream(() -> {
            RemoteLogCursor latest = cursor.get();
            String suffix = latest == null ? "" : "?after=" + encode(latest.token());
            return wsUri(baseUrl, "/api/pipelines/" + pipelineId + "/logs/follow" + suffix);
        }, credential, stop, frame -> {
            LogsOutcome.Found found = logsFound(frame);
            if (found != null && (!found.lines().isEmpty() || found.truncated())) {
                if (found.nextCursor() != null) {
                    cursor.set(found.nextCursor());
                }
                sink.page(found);
            }
        });
    }


    @Override
    public String tail(URI baseUrl, String credential, String sourceId, String collection, Object filter,
            TailStream sink, BooleanSupplier stop) {
        String path = "/api/data-browser/" + urlSegment(sourceId) + "/" + urlSegment(collection) + "/tail";
        // The filter travels in the handshake query because a handshake has no body. It goes as the same
        // JSON a read would have sent, so both faces meet the identical reading on the far side.
        String query = filter == null ? "" : "?filter=" + encode(JsonOut.compact(filter));
        return stream(wsUri(baseUrl, path + query), credential, stop, frame -> {
            TailChange change = tailChange(frame);
            if (change != null) {
                sink.change(change);
            }
        });
    }

    /** One streamed change frame, or null when the frame is not one. */
    private static TailChange tailChange(String frame) {
        Object parsed = JsonReader.parse(frame);
        if (!(parsed instanceof Map<?, ?> map) || !(map.get("kind") instanceof String kind)) {
            return null;
        }
        String at = TIME.format(Instant.ofEpochMilli(
                map.get("at") instanceof Number ms ? ms.longValue() : 0L).atZone(ZoneId.systemDefault()));
        // A row the frame did not carry stays absent here. Decoding it into an empty map would turn
        // "the connector did not say" into "the connector said there was nothing".
        return new TailChange(TailChange.Kind.valueOf(kind), at, row(map, "before"), row(map, "after"));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> row(Map<?, ?> frame, String side) {
        return frame.get(side) instanceof Map<?, ?> written ? (Map<String, Object>) written : null;
    }

    /** How a streamed change's time is shown: the clock, because a follow is read as it happens. */
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss");

    private static String encode(String segment) {
        return URLEncoder.encode(segment, StandardCharsets.UTF_8);
    }

    /** The websocket policy-violation close code, which the server sends carrying a coded refusal. */

    private static final int WS_POLICY_VIOLATION = 1008;

    /**
     * Opens a websocket to {@code wsUri}, delivering each decoded text frame to {@code onFrame}, and blocks
     * until {@code stop} signals or the connection ends. One close is terminal rather than a drop: the
     * server closing with {@code 1008} whose reason names a coded refusal — the stream can never be served
     * (e.g. a pipeline id that will never resolve), so attaching again would be refused identically
     * forever, churning the connection while the caller waits on something that cannot come. That
     * refusal's code is returned; every other ending returns {@code null}. Never throws.
     *
     * <p>A dropped connection ends this call rather than being re-attached here. The node behind
     * {@code wsUri} may be the one that went away, and this layer knows of no other: which member to
     * attach to next is the session's question, and answering it here by retrying the same address is how
     * a stream stays pointed at a member that is gone. The short pace before returning stays here,
     * though, so that every caller gets it without having to remember to.
     */
    private String stream(URI wsUri, String credential, BooleanSupplier stop, Consumer<String> onFrame) {
        return stream(() -> wsUri, credential, stop, onFrame);
    }

    /** Resolves the endpoint once so a cursor can be included when opening the stream. */
    private String stream(Supplier<URI> wsUri, String credential, BooleanSupplier stop, Consumer<String> onFrame) {
        if (stop.getAsBoolean()) {
            return null;
        }
        CountDownLatch closed = new CountDownLatch(1);
        AtomicReference<String> refusal = new AtomicReference<>();
        var liveness = new StreamLiveness(streamPingInterval, streamPongTimeout, closed);
        var listener = new StreamListener(onFrame, closed, refusal, liveness);
        long deadline = System.nanoTime() + probeTimeout.toNanos();
        CompletableFuture<WebSocket> upgrade;
        try {
            upgrade = client().newWebSocketBuilder()
                    .connectTimeout(probeTimeout)
                    .header("Authorization", "Bearer " + credential)
                    .buildAsync(wsUri.get(), listener);
        } catch (RuntimeException handshakeFailed) {
            // Member selection belongs to the caller; do not retry the same address here.
            sleepUnlessStopped(RECONNECT_BACKOFF, stop);
            return null;
        }
        WebSocket ws;
        try {
            ws = awaitUpgrade(upgrade, deadline, stop, listener);
        } catch (ExecutionException | TimeoutException handshakeFailed) {
            sleepUnlessStopped(RECONNECT_BACKOFF, stop);
            return null;
        }
        if (ws == null) {
            return null;
        }
        // Accept the upgrade before opening receive demand. The peer can send its first frame with
        // the upgrade response, while this thread can still abandon the attempt.
        ws.request(1);
        awaitClosedOrStop(closed, stop, ws, liveness);
        ws.abort();
        if (refusal.get() != null) {
            return refusal.get();
        }
        if (!stop.getAsBoolean()) {
            sleepUnlessStopped(RECONNECT_BACKOFF, stop);
        }
        return null;
    }

    private static WebSocket awaitUpgrade(CompletableFuture<WebSocket> upgrade, long deadline,
            BooleanSupplier stop, StreamListener listener) throws ExecutionException, TimeoutException {
        WebSocket socket = null;
        try {
            socket = waitForUpgrade(upgrade, deadline, stop);
            return socket;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return null;
        } finally {
            if (socket == null) {
                listener.abandon();
                cancelUnfinishedUpgrade(upgrade, deadline);
            }
        }
    }

    private static WebSocket waitForUpgrade(CompletableFuture<WebSocket> upgrade, long deadline,
            BooleanSupplier stop) throws ExecutionException, InterruptedException, TimeoutException {
        while (!stop.getAsBoolean()) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                throw new TimeoutException();
            }
            WebSocket socket = pollUpgrade(upgrade, Math.min(remaining, STOP_POLL.toNanos()));
            if (socket != null) {
                return Thread.currentThread().isInterrupted() || stop.getAsBoolean() ? null : socket;
            }
        }
        return null;
    }

    private static WebSocket pollUpgrade(CompletableFuture<WebSocket> upgrade, long nanos)
            throws InterruptedException, ExecutionException {
        try {
            return upgrade.get(nanos, TimeUnit.NANOSECONDS);
        } catch (TimeoutException stillUpgrading) {
            return null;
        }
    }

    private static void cancelUnfinishedUpgrade(CompletableFuture<WebSocket> upgrade, long deadline) {
        if (upgrade.isDone()) {
            return;
        }
        // The HTTP timeout can end at the headers. Bound the response body too.
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            upgrade.cancel(true);
        } else {
            CompletableFuture.delayedExecutor(remaining, TimeUnit.NANOSECONDS)
                    .execute(() -> upgrade.cancel(true));
        }
    }

    /** The {@code ws(s)} endpoint for {@code path} against an {@code http(s)} base, tolerating a trailing slash. */
    static URI wsUri(URI baseUrl, String path) {
        String base = baseUrl.toString();
        if (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        String wsBase;
        if (base.startsWith("https://")) {
            wsBase = "wss://" + base.substring("https://".length());
        } else if (base.startsWith("http://")) {
            wsBase = "ws://" + base.substring("http://".length());
        } else {
            wsBase = base;   // already a ws / wss base
        }
        return URI.create(wsBase + path);
    }

    /** Waits until the connection closes or {@code stop} is signalled, whichever comes first. */
    private static void awaitClosedOrStop(CountDownLatch closed, BooleanSupplier stop, WebSocket socket, StreamLiveness liveness) {
        try {
            while (!stop.getAsBoolean()) {
                liveness.tick(socket, System.nanoTime());
                if (closed.await(STOP_POLL.toMillis(), TimeUnit.MILLISECONDS)) {
                    return;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Sleeps {@code duration} in short chunks; returns {@code false} the moment {@code stop} is signalled. */
    private static boolean sleepUnlessStopped(Duration duration, BooleanSupplier stop) {
        long remaining = duration.toMillis();
        try {
            while (remaining > 0) {
                if (stop.getAsBoolean()) {
                    return false;
                }
                long chunk = Math.min(remaining, STOP_POLL.toMillis());
                Thread.sleep(chunk);
                remaining -= chunk;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        return !stop.getAsBoolean();
    }

    /** A websocket listener that reassembles text frames and hands each complete one to a decoder. */
    private static final class StreamListener implements WebSocket.Listener {
        private final Consumer<String> onFrame;
        private final CountDownLatch closed;
        private final AtomicReference<String> refusal;
        private final StringBuilder partial = new StringBuilder();
        private final StreamLiveness liveness;

        private volatile boolean abandoned;
        private final AtomicReference<WebSocket> opened = new AtomicReference<>();

        StreamListener(Consumer<String> onFrame, CountDownLatch closed, AtomicReference<String> refusal, StreamLiveness liveness) {
            this.onFrame = onFrame;
            this.closed = closed;
            this.refusal = refusal;
            this.liveness = liveness;
        }

        void abandon() {
            abandoned = true;
            WebSocket socket = opened.get();
            if (socket != null) socket.abort();
        }

        @Override
        public void onOpen(WebSocket socket) {
            opened.set(socket);
            if (abandoned) {
                socket.abort();
            }
        }

        @Override
        public CompletionStage<?> onPong(WebSocket socket, java.nio.ByteBuffer payload) {
            liveness.pong(payload, System.nanoTime());
            socket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            if (abandoned) {
                webSocket.abort();
            } else {
                receiveText(data, last);
                webSocket.request(1);
            }
            return null;
        }

        private void receiveText(CharSequence data, boolean last) {
            partial.append(data);
            if (last) {
                String frame = partial.toString();
                partial.setLength(0);
                try {
                    if (!abandoned) {
                        onFrame.accept(frame);
                    }
                } catch (RuntimeException malformed) {
                    // A malformed frame is dropped, never crashes the stream.
                }
            }
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            closed.countDown();
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            // A policy-violation close carries the server's coded refusal as its reason: the stream is
            // being ended deliberately, not dropped, so the reconnect loop must stop and surface it.
            if (statusCode == WS_POLICY_VIOLATION && reason != null && !reason.isBlank()) {
                refusal.set(reason);
            }
            closed.countDown();
            return null;
        }
    }

    /** A request builder for a light verb: the short probe read budget and the bearer credential. */
    private HttpRequest.Builder authed(URI baseUrl, String path, String credential) {
        return authed(baseUrl, path, credential, probeTimeout);
    }

    /** A request builder carrying an explicit read {@code timeout} — the heavy verbs pass a larger one. */
    private HttpRequest.Builder authed(URI baseUrl, String path, String credential, Duration timeout) {
        return HttpRequest.newBuilder(endpoint(baseUrl, path))
                .timeout(timeout)
                .header("Authorization", "Bearer " + credential);
    }

    private HttpRequest.Builder connectionRequest(URI baseUrl, String path, String credential) {
        HttpRequest.Builder request = HttpRequest.newBuilder(endpoint(baseUrl, path))
                .header("Authorization", "Bearer " + credential);
        connectionBudget.timeout(probeTimeout, heavyTimeout).ifPresent(request::timeout);
        return request;
    }

    /** Shares deadline enforcement and cancellation with the other control-plane frontends. */
    private <T> HttpResponse<T> send(
            HttpRequest request, HttpResponse.BodyHandler<T> handler)
            throws IOException, InterruptedException {
        return sharedClient.send(request, handler);
    }

    /** The absolute request URI for {@code path} against a base, tolerating a trailing slash on the base. */
    private static URI endpoint(URI baseUrl, String path) {
        String base = baseUrl.toString();
        if (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        return URI.create(base + path);
    }

    /**
     * The apply request body: {@code {"drafts":[{"source":..,"content":..}]}} in submission order, each
     * draft carrying {@code expectedContentHash} only when one was given. A draft with no precondition
     * omits the key rather than sending null, so a request that asked for no check stays exactly the shape
     * it has always been — and the published schema refuses properties it does not declare, which a null
     * would still be one of.
     */
    private static String applyBody(List<LocalDraft> drafts) {
        List<Object> array = new ArrayList<>();
        for (LocalDraft draft : drafts) {
            Map<String, Object> d = new LinkedHashMap<>();
            d.put("source", draft.source());
            d.put("content", draft.content());
            if (draft.expectedContentHash() != null) {
                d.put("expectedContentHash", draft.expectedContentHash());
            }
            array.add(d);
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("drafts", array);
        return JsonOut.write(body);
    }

    /**
     * A 200 apply body decoded into its two arrays: the per-artifact outcomes and the advisory warnings.
     * The body is parsed once and each array read from the same map, so the two never disagree about
     * which response they came from.
     */
    private static ApplyOutcome.Applied applied(String body) {
        if (JsonReader.parse(body) instanceof Map<?, ?> map) {
            return new ApplyOutcome.Applied(applyItems(map), applyWarnings(map));
        }
        return new ApplyOutcome.Applied(List.of(), List.of());
    }

    /** The apply outcomes decoded from a 200 body's {@code outcomes} array; empty if the shape is unexpected. */
    private static List<ApplyOutcome.Item> applyItems(Map<?, ?> map) {
        List<ApplyOutcome.Item> items = new ArrayList<>();
        if (map.get("outcomes") instanceof List<?> outcomes) {
            for (Object o : outcomes) {
                if (o instanceof Map<?, ?> m
                        && m.get("id") instanceof String id
                        && m.get("kind") instanceof String kind
                        && m.get("change") instanceof String change) {
                    items.add(new ApplyOutcome.Item(id, kind, change));
                }
            }
        }
        return items;
    }

    /**
     * The advisory findings decoded from a 200 body's {@code warnings} array. A server that sends none —
     * or one old enough not to send the array at all — decodes to no warnings rather than to a null the
     * caller has to guard. An entry with no code is skipped on its own: it costs its own line, never the
     * applied result, because the batch did land whatever the server said about it afterwards.
     */
    private static List<ApplyOutcome.Warning> applyWarnings(Map<?, ?> map) {
        List<ApplyOutcome.Warning> warnings = new ArrayList<>();
        if (map.get("warnings") instanceof List<?> entries) {
            for (Object o : entries) {
                if (o instanceof Map<?, ?> m && m.get("code") instanceof String code) {
                    warnings.add(new ApplyOutcome.Warning(code, warningParams(m.get("params"))));
                }
            }
        }
        return warnings;
    }

    /** One warning's named params, keyed by name; anything but a JSON object reads as none. */
    private static Map<String, Object> warningParams(Object params) {
        if (!(params instanceof Map<?, ?> map)) {
            return Map.of();
        }
        Map<String, Object> named = new LinkedHashMap<>();
        map.forEach((key, value) -> named.put(String.valueOf(key), value));
        return named;
    }

    /** One strictly readable artifact decoded from a 200 body, or {@code null} if it is not usable. */
    private static RemoteArtifact remoteArtifact(String body) {
        if (JsonReader.parse(body) instanceof Map<?, ?> m) {
            return readableArtifactOf(m);
        }
        return null;
    }

    /** The stored artifacts decoded from a 200 body's {@code artifacts} array; empty if the shape is unexpected. */
    private static List<RemoteArtifact> remoteArtifacts(String body) {
        List<RemoteArtifact> artifacts = new ArrayList<>();
        if (JsonReader.parse(body) instanceof Map<?, ?> map && map.get("artifacts") instanceof List<?> list) {
            for (Object o : list) {
                if (o instanceof Map<?, ?> m) {
                    RemoteArtifact artifact = artifactOf(m);
                    if (artifact != null) {
                        artifacts.add(artifact);
                    }
                }
            }
        }
        return artifacts;
    }

    /** One artifact from a decoded JSON object, or {@code null} unless it carries its id and kind. */
    private static RemoteArtifact artifactOf(Map<?, ?> m) {
        if (m.get("id") instanceof String id && m.get("kind") instanceof String kind) {
            String canonical = m.get("canonicalForm") instanceof String s ? s : null;
            String contentHash = m.get("contentHash") instanceof String h ? h : null;
            boolean readable = !(m.get("readable") instanceof Boolean b) || b;
            return new RemoteArtifact(id, kind, canonical, contentHash, readable);
        }
        return null;
    }

    /** One strictly readable artifact from a single-artifact response. */
    private static RemoteArtifact readableArtifactOf(Map<?, ?> m) {
        if (m.get("id") instanceof String id
                && m.get("kind") instanceof String kind
                && m.get("canonicalForm") instanceof String canonical
                && (!(m.get("readable") instanceof Boolean readable) || readable)) {
            return new RemoteArtifact(id, kind, canonical,
                    m.get("contentHash") instanceof String h ? h : null, true);
        }
        return null;
    }

    /** The string value of {@code key} in a JSON object body, or {@code null} if absent / not a string. */
    private static String stringField(String body, String key) {
        try {
            if (JsonReader.parse(body) instanceof Map<?, ?> map && map.get(key) instanceof String s) {
                return s;
            }
        } catch (RuntimeException malformed) {
            // a malformed body has no usable field
        }
        return null;
    }

    /** The successful {@code /auth/session} response, or null when the body cannot be trusted. */
    private static SessionExchangeOutcome.Success sessionExchange(String body) {
        try {
            if (JsonReader.parse(body) instanceof Map<?, ?> map
                    && map.get("token") instanceof String token
                    && map.get("accessExpiresAt") instanceof String accessExpiresAt
                    && map.get("issuer") instanceof String issuer
                    && map.get("principal") instanceof String principal
                    && map.get("scopes") instanceof List<?> rawScopes
                    && !token.isBlank()
                    && !issuer.isBlank()
                    && !principal.isBlank()) {
                List<String> scopes = new ArrayList<>();
                for (Object scope : rawScopes) {
                    if (!(scope instanceof String text) || text.isBlank()) {
                        return null;
                    }
                    scopes.add(text);
                }
                return new SessionExchangeOutcome.Success(
                        token, Instant.parse(accessExpiresAt), issuer, principal, scopes);
            }
        } catch (RuntimeException malformed) {
            // A malformed 200 body is not a usable exchange and must not authenticate the process.
        }
        return null;
    }

    /** A successful login response, with the incremental session contract when requested. */
    private static LoginOutcome.Success loginSuccess(String body, boolean requireSession, String password) {
        try {
            if (!(JsonReader.parse(body) instanceof Map<?, ?> map)
                    || !(map.get("token") instanceof String token) || token.isBlank()) {
                return null;
            }
            if (!requireSession) {
                return new LoginOutcome.Success(token);
            }
            if (!(map.get("accessExpiresAt") instanceof String accessExpiresAt)
                    || !(map.get("issuer") instanceof String issuer) || issuer.isBlank()
                    || !(map.get("principal") instanceof String principal) || principal.isBlank()
                    || !(map.get("scopes") instanceof List<?> rawScopes)
                    || !(map.get("sessionToken") instanceof String sessionToken)
                    || !LoginOutcome.isValidSessionToken(sessionToken)
                    || sessionToken.equals(token)
                    || sessionToken.equals(password)
                    || !(map.get("sessionIdleExpiresAt") instanceof String idleExpiresAt)
                    || !(map.get("sessionAbsoluteExpiresAt") instanceof String absoluteExpiresAt)) {
                return null;
            }
            List<String> scopes = new ArrayList<>();
            for (Object scope : rawScopes) {
                if (!(scope instanceof String text) || text.isBlank()) {
                    return null;
                }
                scopes.add(text);
            }
            return new LoginOutcome.Success(token, Instant.parse(accessExpiresAt), issuer, principal, scopes,
                    sessionToken, Instant.parse(idleExpiresAt), Instant.parse(absoluteExpiresAt));
        } catch (RuntimeException malformed) {
            return null;
        }
    }

    /** A parsed coded refusal: the server's code and message, or a fixed generic message if not coded. */
    private record Rejection(
            String code, String message, Map<String, Object> params, Map<String, Object> diagnostic) {
    }

    /**
     * Turns a non-2xx response body into a coded rejection ({@code {code, message}}), or a generic one
     * carrying {@code genericMessage} when the body is not coded / not parseable — a non-coded error body
     * (e.g. a container 500 page) is still a refusal, never a crash and never leaked raw to the user.
     */
    private static Rejection rejection(String body, String genericMessage) {
        return rejection(body, genericMessage, false);
    }

    private static Rejection rejection(String body, String genericMessage, boolean readDiagnostic) {
        try {
            if (JsonReader.parse(body) instanceof Map<?, ?> map && map.get("code") instanceof String code) {
                String message = map.get("message") instanceof String m ? m : code;
                // The parameters come across too. The message arrives rendered, but the catalog holds a
                // remedy for the same code, and rendering that on this side needs the values it names.
                Map<String, Object> params = new LinkedHashMap<>();
                if (map.get("params") instanceof Map<?, ?> raw) {
                    raw.forEach((key, value) -> params.put(String.valueOf(key), value));
                }
                Map<String, Object> diagnostic = readDiagnostic
                        ? DiagnosticProjection.read(map.get("diagnostic")) : Map.of();
                return new Rejection(code, message, Collections.unmodifiableMap(params), diagnostic);
            }
        } catch (RuntimeException malformed) {
            // fall through: a non-coded / unparseable error body is still a refusal, not a crash
        }
        return new Rejection("", genericMessage, Map.of(), Map.of());
    }

    private static RemoteCreatedToken createdToken(Object body) {
        if (body instanceof Map<?, ?> map
                && map.get("tokenId") instanceof String tokenId
                && map.get("scope") instanceof String scope
                && map.get("token") instanceof String token
                && map.get("createdAt") instanceof String createdAt) {
            return new RemoteCreatedToken(tokenId, scope, token, createdAt);
        }
        return null;
    }

    private static List<RemoteToken> tokens(Object body) {
        List<RemoteToken> out = new ArrayList<>();
        if (body instanceof Map<?, ?> map && map.get("tokens") instanceof List<?> rows) {
            for (Object row : rows) {
                if (row instanceof Map<?, ?> token
                        && token.get("tokenId") instanceof String tokenId
                        && token.get("scope") instanceof String scope
                        && token.get("revoked") instanceof Boolean revoked
                        && token.get("createdAt") instanceof String createdAt) {
                    out.add(new RemoteToken(tokenId, scope, revoked, createdAt));
                }
            }
        }
        return List.copyOf(out);
    }

    private static String urlSegment(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
