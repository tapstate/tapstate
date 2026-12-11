package io.tapstate.app;

import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.client.RequestBudget;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.mcpcore.ControlTransport;
import jakarta.servlet.AsyncContext;
import jakarta.servlet.AsyncEvent;
import jakarta.servlet.AsyncListener;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletConfig;
import jakarta.servlet.ServletContext;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.WriteListener;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.web.servlet.DispatcherServlet;

/**
 * In-process {@link ControlTransport} dispatching directly to Spring MVC's {@link DispatcherServlet}
 * under the caller's already-authenticated {@code SecurityContext}, avoiding loopback sockets and
 * duplicate authentication reads.
 */
final class InProcessMvcControlTransport implements ControlTransport {

    private static final Duration ASYNC_TIMEOUT = Duration.ofSeconds(55);
    private static final String ACCEPT_JSON = "application/json";
    private static final String ACCEPT_NDJSON = "application/x-ndjson, application/json";

    private final DispatcherServlet dispatcherServlet;
    private final ServletContext servletContext;
    private final Duration asyncTimeout;

    InProcessMvcControlTransport(DispatcherServlet dispatcherServlet, ServletContext servletContext) {
        this(dispatcherServlet, servletContext, ASYNC_TIMEOUT);
    }

    InProcessMvcControlTransport(
            DispatcherServlet dispatcherServlet, ServletContext servletContext, Duration asyncTimeout) {
        this.dispatcherServlet = Objects.requireNonNull(dispatcherServlet, "dispatcherServlet");
        this.servletContext = Objects.requireNonNull(servletContext, "servletContext");
        this.asyncTimeout = Objects.requireNonNull(asyncTimeout, "asyncTimeout");
    }

    @Override
    public ControlResponse get(String path) {
        return dispatch("GET", path, null, null, Map.of(), ACCEPT_JSON, false);
    }

    @Override
    public ControlResponse post(String path, Object body, RequestBudget budget) {
        return post(path, body, budget, null);
    }

    @Override
    public ControlResponse post(String path, Object body, RequestBudget budget, String expectedContentHash) {
        Objects.requireNonNull(budget, "budget");
        return dispatch("POST", path, body, expectedContentHash, Map.of(), ACCEPT_JSON, false);
    }

    @Override
    public ControlResponse postNdjson(String path, Object body, RequestBudget budget) {
        Objects.requireNonNull(budget, "budget");
        return dispatch("POST", path, body, null, Map.of(), ACCEPT_NDJSON, true);
    }

    @Override
    public ControlResponse put(String path, Object body, RequestBudget budget, String expectedContentHash) {
        Objects.requireNonNull(budget, "budget");
        return dispatch("PUT", path, body, expectedContentHash, Map.of(), ACCEPT_JSON, false);
    }

    @Override
    public ControlResponse delete(String path, String expectedContentHash) {
        return delete(path, expectedContentHash, Map.of());
    }

    @Override
    public ControlResponse delete(String path, String expectedContentHash, Map<String, String> extraHeaders) {
        return dispatch("DELETE", path, null, expectedContentHash, extraHeaders, ACCEPT_JSON, false);
    }

    @Override
    public ControlResponse executeStorage(String operationId, Map<String, Object> arguments) {
        throw new UnsupportedOperationException(
                "Storage lifecycle operations are not exposed on HTTP MCP transports: " + operationId);
    }

    private ControlResponse dispatch(
            String method,
            String path,
            Object body,
            String expectedContentHash,
            Map<String, String> extraHeaders,
            String accept,
            boolean ndjson) {
        Objects.requireNonNull(path, "path");
        if (!path.startsWith("/api/") && !"/version".equals(path)) {
            throw new IllegalArgumentException("unsupported in-process control path: " + path);
        }
        try {
            ensureInitialized();
            byte[] payload = body == null
                    ? new byte[0]
                    : JsonWriter.write(body).getBytes(StandardCharsets.UTF_8);
            ResponseState responseState = new ResponseState();
            HttpServletResponse response = responseState.proxy();
            RequestState requestState = new RequestState(
                    servletContext, method, path, payload, body != null, expectedContentHash, accept, response);
            requestState.addExtraHeaders(extraHeaders);
            HttpServletRequest request = requestState.proxy();
            dispatcherServlet.service(request, response);
            if (requestState.asyncStarted.get() && !finishAsyncDispatch(requestState, request, response)) {
                return new ControlResponse.Unreachable();
            }
            return ndjson
                    ? decodeNdjson(responseState.status, responseState.bodyAsString())
                    : decode(responseState.status, responseState.bodyAsString());
        } catch (ServletException | IOException failure) {
            return new ControlResponse.Unreachable();
        }
    }

    private boolean finishAsyncDispatch(
            RequestState requestState, HttpServletRequest request, HttpServletResponse response)
            throws ServletException, IOException {
        AsyncState asyncState = requestState.asyncState.get();
        if (asyncState == null) {
            return true;
        }
        try {
            if (!asyncState.await(asyncTimeout)) {
                asyncState.notifyTimeout();
                asyncState.complete();
                return false;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            asyncState.notifyError(interrupted);
            asyncState.complete();
            return false;
        }
        try {
            if (asyncState.dispatched.get()) {
                requestState.beginAsyncDispatch();
                dispatcherServlet.service(request, response);
            }
            return true;
        } finally {
            asyncState.complete();
        }
    }

    private void ensureInitialized() throws ServletException {
        if (dispatcherServlet.getServletConfig() != null) {
            return;
        }
        synchronized (dispatcherServlet) {
            if (dispatcherServlet.getServletConfig() == null) {
                dispatcherServlet.init(minimalServletConfig(servletContext));
            }
        }
    }

    private static ServletConfig minimalServletConfig(ServletContext context) {
        return proxyOf(ServletConfig.class, (proxy, method, args) -> switch (method.getName()) {
            case "getServletName" -> "dispatcherServlet";
            case "getServletContext" -> context;
            case "getInitParameterNames" -> Collections.emptyEnumeration();
            default -> handleObjectOrDefault(proxy, method, args);
        });
    }

    static ControlResponse decode(int status, String rawBody) {
        Object body;
        try {
            body = rawBody == null || rawBody.isBlank() ? null : JsonReader.parse(rawBody);
        } catch (RuntimeException malformed) {
            if (status >= 200 && status < 300) {
                return new ControlResponse.Unreachable();
            }
            body = null;
        }
        if (status >= 200 && status < 300) {
            return new ControlResponse.Success(status, body);
        }
        return decodeRejected(status, body);
    }

    static ControlResponse decodeNdjson(int status, String rawBody) {
        if (status < 200 || status >= 300) {
            return decode(status, rawBody);
        }
        if (rawBody == null || rawBody.isBlank()) {
            return new ControlResponse.Success(status, List.of());
        }
        List<Object> lines = new ArrayList<>();
        try {
            for (String line : rawBody.split("\\R")) {
                if (!line.isBlank()) {
                    lines.add(JsonReader.parse(line));
                }
            }
        } catch (RuntimeException malformed) {
            return new ControlResponse.Unreachable();
        }
        return new ControlResponse.Success(status, List.copyOf(lines));
    }

    private static ControlResponse decodeRejected(int status, Object body) {
        Map<?, ?> object = body instanceof Map<?, ?> map ? map : Map.of();
        String code = object.get("code") instanceof String value ? value : "";
        String message = object.get("message") instanceof String value
                ? value
                : "The server refused the request.";
        Map<String, Object> detail = new LinkedHashMap<>();
        object.forEach((key, value) -> {
            String name = String.valueOf(key);
            if (!name.equals("code") && !name.equals("message") && !name.equals("params")) {
                detail.put(name, value);
            }
        });
        return new ControlResponse.Rejected(status, code, message, params(object.get("params")), detail);
    }

    private static Map<String, Object> params(Object value) {
        if (!(value instanceof Map<?, ?> map)) {
            return Map.of();
        }
        Map<String, Object> out = new LinkedHashMap<>();
        map.forEach((key, item) -> out.put(String.valueOf(key), item));
        return out;
    }

    @SuppressWarnings("unchecked")
    private static <T> T proxyOf(Class<T> type, InvocationHandler handler) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler);
    }

    private static Object handleObjectOrDefault(Object proxy, Method method, Object[] args) throws Throwable {
        if (method.isDefault()) {
            return InvocationHandler.invokeDefault(proxy, method, args);
        }
        return switch (method.getName()) {
            case "equals" -> args != null && args.length == 1 && proxy == args[0];
            case "hashCode" -> System.identityHashCode(proxy);
            case "toString" -> proxy.getClass().getInterfaces()[0].getSimpleName() + "@in-process";
            default -> defaultReturn(method.getReturnType());
        };
    }

    private static Object defaultReturn(Class<?> returnType) {
        if (returnType == boolean.class) {
            return false;
        }
        if (returnType == int.class) {
            return 0;
        }
        if (returnType == long.class) {
            return 0L;
        }
        return null;
    }

    private static final class RequestState {
        private final ServletContext servletContext;
        private final String method;
        private final String requestUri;
        private final String queryString;
        private final Map<String, String[]> parameters;
        private final Map<String, List<String>> headers = new LinkedHashMap<>();
        private final Map<String, String> headerNames = new LinkedHashMap<>();
        private final Map<String, Object> attributes = new ConcurrentHashMap<>();
        private final byte[] body;
        private final String contentType;
        private final HttpServletResponse defaultResponse;
        private final AtomicReference<String> characterEncoding = new AtomicReference<>(StandardCharsets.UTF_8.name());
        private final AtomicReference<DispatcherType> dispatcherType = new AtomicReference<>(DispatcherType.REQUEST);
        private final AtomicBoolean asyncStarted = new AtomicBoolean();
        private final AtomicReference<AsyncState> asyncState = new AtomicReference<>();

        private RequestState(
                ServletContext servletContext,
                String method,
                String fullPath,
                byte[] body,
                boolean hasJsonBody,
                String expectedContentHash,
                String accept,
                HttpServletResponse defaultResponse) {
            this.servletContext = servletContext;
            this.method = method;
            int queryIndex = fullPath.indexOf('?');
            this.requestUri = queryIndex >= 0 ? fullPath.substring(0, queryIndex) : fullPath;
            this.queryString = queryIndex >= 0 ? fullPath.substring(queryIndex + 1) : null;
            this.parameters = parseQuery(queryString);
            this.body = body;
            this.contentType = hasJsonBody ? "application/json; charset=UTF-8" : null;
            this.defaultResponse = defaultResponse;
            addHeader("Accept", accept);
            addHeader("Accept-Language", "en");
            if (hasJsonBody) {
                addHeader("Content-Type", contentType);
                addHeader("Content-Length", String.valueOf(body.length));
            }
            if (expectedContentHash != null) {
                addHeader("If-Match", "\"" + expectedContentHash + "\"");
            }
        }

        private HttpServletRequest proxy() {
            return proxyOf(HttpServletRequest.class, this::invoke);
        }

        private Object invoke(Object proxy, Method m, Object[] args) throws Throwable {
            return switch (m.getName()) {
                case "getMethod" -> method;
                case "getRequestURI" -> requestUri;
                case "getRequestURL" -> new StringBuffer("http://localhost" + requestUri);
                case "getQueryString" -> queryString;
                case "getContextPath", "getServletPath", "getProtocolRequestId" -> "";
                case "getProtocol" -> "HTTP/1.1";
                case "getScheme" -> "http";
                case "getServerName", "getLocalName" -> "localhost";
                case "getRemoteAddr", "getRemoteHost", "getLocalAddr" -> "127.0.0.1";
                case "getServerPort", "getLocalPort" -> 80;
                case "getRequestId" -> "in-process-mcp";
                case "getLocale" -> Locale.ENGLISH;
                case "getLocales" -> Collections.enumeration(List.of(Locale.ENGLISH));
                case "getServletContext" -> servletContext;
                case "getHeader" -> header((String) args[0]);
                case "getHeaders" -> headerValues((String) args[0]);
                case "getHeaderNames" -> Collections.enumeration(headerNames.values());
                case "getIntHeader" -> intHeader((String) args[0]);
                case "getDateHeader" -> -1L;
                case "getParameter" -> parameter((String) args[0]);
                case "getParameterValues" -> parameters.get((String) args[0]);
                case "getParameterNames" -> Collections.enumeration(parameters.keySet());
                case "getParameterMap" -> parameters;
                case "getAttribute" -> args[0] == null ? null : attributes.get((String) args[0]);
                case "getAttributeNames" -> Collections.enumeration(attributes.keySet());
                case "setAttribute" -> { setAttribute((String) args[0], args[1]); yield null; }
                case "removeAttribute" -> {
                    if (args[0] != null) {
                        attributes.remove((String) args[0]);
                    }
                    yield null;
                }
                case "getCharacterEncoding" -> characterEncoding.get();
                case "setCharacterEncoding" -> { characterEncoding.set((String) args[0]); yield null; }
                case "getContentType" -> contentType;
                case "getContentLength" -> contentType == null ? 0 : body.length;
                case "getContentLengthLong" -> contentType == null ? 0L : (long) body.length;
                case "getInputStream" -> inputStream();
                case "getReader" -> new BufferedReader(new InputStreamReader(inputStream(), StandardCharsets.UTF_8));
                case "isAsyncSupported" -> true;
                case "isAsyncStarted" -> asyncStarted.get();
                case "getDispatcherType" -> dispatcherType.get();
                case "startAsync" -> startAsync(
                        args == null || args.length == 0 ? (ServletRequest) proxy : (ServletRequest) args[0],
                        args == null || args.length == 0 ? defaultResponse : (ServletResponse) args[1],
                        (ServletRequest) proxy);
                case "getAsyncContext" -> requireAsyncContext();
                case "getParts" -> List.of();
                default -> handleObjectOrDefault(proxy, m, args);
            };
        }

        private void beginAsyncDispatch() {
            dispatcherType.set(DispatcherType.ASYNC);
            asyncStarted.set(false);
        }

        private AsyncContext startAsync(ServletRequest req, ServletResponse res, ServletRequest ownerProxy) {
            AsyncState state = new AsyncState(this, ownerProxy, req, res);
            asyncState.set(state);
            asyncStarted.set(true);
            return state.proxy();
        }

        private AsyncContext requireAsyncContext() {
            AsyncState state = asyncState.get();
            if (state == null) {
                throw new IllegalStateException("Async mode has not been started");
            }
            return state.proxy();
        }

        private void addExtraHeaders(Map<String, String> extraHeaders) {
            if (extraHeaders == null || extraHeaders.isEmpty()) {
                return;
            }
            for (Map.Entry<String, String> entry : extraHeaders.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    addHeader(entry.getKey(), entry.getValue());
                }
            }
        }

        private void addHeader(String name, String value) {
            String key = name.toLowerCase(Locale.ROOT);
            headerNames.putIfAbsent(key, name);
            headers.computeIfAbsent(key, ignored -> new ArrayList<>()).add(value);
        }

        private String header(String name) {
            List<String> values = name == null ? null : headers.get(name.toLowerCase(Locale.ROOT));
            return values == null || values.isEmpty() ? null : values.getFirst();
        }

        private java.util.Enumeration<String> headerValues(String name) {
            List<String> values = name == null ? null : headers.get(name.toLowerCase(Locale.ROOT));
            return values == null ? Collections.emptyEnumeration() : Collections.enumeration(values);
        }

        private int intHeader(String name) {
            String value = header(name);
            return value == null ? -1 : Integer.parseInt(value);
        }

        private String parameter(String name) {
            String[] values = parameters.get(name);
            return values == null || values.length == 0 ? null : values[0];
        }

        private void setAttribute(String name, Object value) {
            if (name == null) {
                return;
            }
            if (value == null) {
                attributes.remove(name);
            } else {
                attributes.put(name, value);
            }
        }

        private ServletInputStream inputStream() {
            ByteArrayInputStream input = new ByteArrayInputStream(body);
            return new ServletInputStream() {
                @Override public int read() { return input.read(); }
                @Override public boolean isFinished() { return input.available() == 0; }
                @Override public boolean isReady() { return true; }
                @Override public void setReadListener(ReadListener readListener) {
                    throw new UnsupportedOperationException();
                }
            };
        }

        private static Map<String, String[]> parseQuery(String query) {
            if (query == null || query.isEmpty()) {
                return Map.of();
            }
            Map<String, List<String>> grouped = new LinkedHashMap<>();
            for (String pair : query.split("&")) {
                if (pair.isEmpty()) {
                    continue;
                }
                int eq = pair.indexOf('=');
                String name = URLDecoder.decode(eq >= 0 ? pair.substring(0, eq) : pair, StandardCharsets.UTF_8);
                String value = URLDecoder.decode(eq >= 0 ? pair.substring(eq + 1) : "", StandardCharsets.UTF_8);
                grouped.computeIfAbsent(name, ignored -> new ArrayList<>()).add(value);
            }
            Map<String, String[]> out = new LinkedHashMap<>();
            grouped.forEach((k, v) -> out.put(k, v.toArray(String[]::new)));
            return Collections.unmodifiableMap(out);
        }
    }

    private static final class AsyncState {
        private final RequestState owner;
        private final ServletRequest ownerProxy;
        private final ServletRequest request;
        private final ServletResponse response;
        private final List<AsyncListener> listeners = new CopyOnWriteArrayList<>();
        private final CountDownLatch done = new CountDownLatch(1);
        private final AtomicBoolean dispatched = new AtomicBoolean();
        private final AtomicBoolean completed = new AtomicBoolean();
        private final AtomicReference<AsyncContext> self = new AtomicReference<>();
        private volatile long timeoutMillis = ASYNC_TIMEOUT.toMillis();

        private AsyncState(
                RequestState owner, ServletRequest ownerProxy, ServletRequest request, ServletResponse response) {
            this.owner = owner;
            this.ownerProxy = ownerProxy;
            this.request = request;
            this.response = response;
        }

        private AsyncContext proxy() {
            AsyncContext existing = self.get();
            if (existing != null) {
                return existing;
            }
            AsyncContext created = proxyOf(AsyncContext.class, this::invoke);
            return self.compareAndSet(null, created) ? created : self.get();
        }

        private Object invoke(Object proxy, Method m, Object[] args) throws Throwable {
            return switch (m.getName()) {
                case "getRequest" -> request;
                case "getResponse" -> response;
                case "hasOriginalRequestAndResponse" -> request == ownerProxy;
                case "dispatch" -> { dispatched.set(true); done.countDown(); yield null; }
                case "complete" -> { complete(); yield null; }
                case "start" -> { Thread.ofVirtual().name("in-process-mcp-async").start((Runnable) args[0]); yield null; }
                case "addListener" -> {
                    if (args[0] != null) {
                        listeners.add((AsyncListener) args[0]);
                    }
                    yield null;
                }
                case "setTimeout" -> { timeoutMillis = (Long) args[0]; yield null; }
                case "getTimeout" -> timeoutMillis;
                default -> handleObjectOrDefault(proxy, m, args);
            };
        }

        private boolean await(Duration timeout) throws InterruptedException {
            return done.await(Math.max(1L, timeout.toMillis()), TimeUnit.MILLISECONDS);
        }

        private void notifyTimeout() {
            AsyncEvent event = new AsyncEvent(proxy(), request, response);
            for (AsyncListener listener : listeners) {
                try {
                    listener.onTimeout(event);
                } catch (IOException ignored) {
                    // Best-effort notification so remaining listeners can release resources.
                }
            }
        }

        private void notifyError(Throwable failure) {
            AsyncEvent event = new AsyncEvent(proxy(), request, response, failure);
            for (AsyncListener listener : listeners) {
                try {
                    listener.onError(event);
                } catch (IOException ignored) {
                    // Best-effort notification so remaining listeners can release resources.
                }
            }
        }

        private void complete() {
            if (!completed.compareAndSet(false, true)) {
                return;
            }
            owner.asyncStarted.set(false);
            AsyncEvent event = new AsyncEvent(proxy(), request, response);
            for (AsyncListener listener : listeners) {
                try {
                    listener.onComplete(event);
                } catch (IOException ignored) {
                    // Continue notifying all listeners so preview sessions always close.
                }
            }
            done.countDown();
        }
    }

    private static final class ResponseState {
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private final Map<String, List<String>> headers = new LinkedHashMap<>();
        private final Map<String, String> headerNames = new LinkedHashMap<>();
        private volatile int status = 200;
        private volatile String contentType;
        private volatile String characterEncoding = StandardCharsets.UTF_8.name();
        private final AtomicReference<Locale> locale = new AtomicReference<>(Locale.ENGLISH);
        private PrintWriter writer;
        private ServletOutputStream outputStream;
        private volatile boolean committed;

        private HttpServletResponse proxy() {
            return proxyOf(HttpServletResponse.class, this::invoke);
        }

        private Object invoke(Object proxy, Method m, Object[] args) throws Throwable {
            return switch (m.getName()) {
                case "setStatus" -> { status = (Integer) args[0]; yield null; }
                case "getStatus" -> status;
                case "sendError" -> { status = (Integer) args[0]; committed = true; yield null; }
                case "setHeader" -> { setHeader((String) args[0], (String) args[1]); yield null; }
                case "addHeader" -> { addHeader((String) args[0], (String) args[1]); yield null; }
                case "setIntHeader", "setDateHeader" -> { setHeader((String) args[0], String.valueOf(args[1])); yield null; }
                case "addIntHeader", "addDateHeader" -> { addHeader((String) args[0], String.valueOf(args[1])); yield null; }
                case "getHeader" -> header((String) args[0]);
                case "getHeaders" -> headerValues((String) args[0]);
                case "getHeaderNames" -> Collections.unmodifiableCollection(headerNames.values());
                case "containsHeader" -> args[0] != null && headers.containsKey(((String) args[0]).toLowerCase(Locale.ROOT));
                case "setContentType" -> { setContentType((String) args[0]); yield null; }
                case "getContentType" -> contentType;
                case "setCharacterEncoding" -> {
                    String charset = (String) args[0];
                    if (charset != null && !charset.isBlank()) {
                        characterEncoding = charset;
                    }
                    yield null;
                }
                case "getCharacterEncoding" -> characterEncoding;
                case "setContentLength", "setContentLengthLong" -> {
                    setHeader("Content-Length", String.valueOf(args[0]));
                    yield null;
                }
                case "getOutputStream" -> outputStream();
                case "getWriter" -> writer();
                case "flushBuffer" -> { flush(); yield null; }
                case "resetBuffer" -> { buffer.reset(); yield null; }
                case "reset" -> { buffer.reset(); headers.clear(); headerNames.clear(); status = 200; yield null; }
                case "isCommitted" -> committed;
                case "getBufferSize" -> 8192;
                case "setLocale" -> { locale.set(args[0] == null ? Locale.ENGLISH : (Locale) args[0]); yield null; }
                case "getLocale" -> locale.get();
                case "encodeURL", "encodeRedirectURL" -> args[0];
                default -> handleObjectOrDefault(proxy, m, args);
            };
        }

        synchronized String bodyAsString() {
            if (writer != null) {
                writer.flush();
            }
            return buffer.toString(StandardCharsets.UTF_8);
        }

        private synchronized void flush() {
            if (writer != null) {
                writer.flush();
            }
            committed = true;
        }

        private void setContentType(String type) {
            contentType = type;
            if (type != null) {
                setHeader("Content-Type", type);
            }
        }

        private void setHeader(String name, String value) {
            if (name == null) {
                return;
            }
            String key = name.toLowerCase(Locale.ROOT);
            if (value == null) {
                headers.remove(key);
                headerNames.remove(key);
                return;
            }
            headerNames.put(key, name);
            headers.put(key, new ArrayList<>(List.of(value)));
        }

        private void addHeader(String name, String value) {
            if (name == null || value == null) {
                return;
            }
            String key = name.toLowerCase(Locale.ROOT);
            headerNames.putIfAbsent(key, name);
            headers.computeIfAbsent(key, ignored -> new ArrayList<>()).add(value);
        }

        private String header(String name) {
            List<String> values = name == null ? null : headers.get(name.toLowerCase(Locale.ROOT));
            return values == null || values.isEmpty() ? null : values.getFirst();
        }

        private java.util.Collection<String> headerValues(String name) {
            List<String> values = name == null ? null : headers.get(name.toLowerCase(Locale.ROOT));
            return values == null ? List.of() : Collections.unmodifiableList(values);
        }

        private synchronized ServletOutputStream outputStream() {
            if (outputStream == null) {
                outputStream = new ServletOutputStream() {
                    @Override public boolean isReady() { return true; }
                    @Override public void setWriteListener(WriteListener writeListener) {
                        throw new UnsupportedOperationException();
                    }
                    @Override public void write(int b) {
                        synchronized (ResponseState.this) {
                            buffer.write(b);
                        }
                    }
                    @Override public void write(byte[] b, int off, int len) {
                        synchronized (ResponseState.this) {
                            buffer.write(b, off, len);
                        }
                    }
                };
            }
            return outputStream;
        }

        private synchronized PrintWriter writer() {
            if (writer == null) {
                writer = new PrintWriter(new OutputStreamWriter(outputStream(), StandardCharsets.UTF_8), true);
            }
            return writer;
        }
    }
}
