package io.tapstate.app;

import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.client.RequestBudget;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.mcpcore.ControlTransport;
import jakarta.servlet.AsyncContext;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.ReadListener;
import jakarta.servlet.RequestDispatcher;
import jakarta.servlet.ServletConfig;
import jakarta.servlet.ServletConnection;
import jakarta.servlet.ServletContext;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.WriteListener;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpSession;
import jakarta.servlet.http.HttpUpgradeHandler;
import jakarta.servlet.http.Part;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import org.springframework.web.servlet.DispatcherServlet;

/**
 * In-process {@link ControlTransport} dispatching directly to Spring MVC's {@link DispatcherServlet}
 * under the caller's already-authenticated {@code SecurityContext}, avoiding loopback sockets and
 * duplicate authentication reads.
 */
final class InProcessMvcControlTransport implements ControlTransport {

    private final DispatcherServlet dispatcherServlet;
    private final ServletContext servletContext;

    InProcessMvcControlTransport(DispatcherServlet dispatcherServlet, ServletContext servletContext) {
        this.dispatcherServlet = Objects.requireNonNull(dispatcherServlet, "dispatcherServlet");
        this.servletContext = Objects.requireNonNull(servletContext, "servletContext");
    }

    @Override
    public ControlResponse get(String path) {
        return dispatch("GET", path, null, null);
    }

    @Override
    public ControlResponse post(String path, Object body, RequestBudget budget) {
        return post(path, body, budget, null);
    }

    @Override
    public ControlResponse post(String path, Object body, RequestBudget budget, String expectedContentHash) {
        Objects.requireNonNull(budget, "budget");
        return dispatch("POST", path, body, expectedContentHash);
    }

    @Override
    public ControlResponse delete(String path, String expectedContentHash) {
        return dispatch("DELETE", path, null, expectedContentHash);
    }

    @Override
    public ControlResponse executeStorage(String operationId, Map<String, Object> arguments) {
        throw new UnsupportedOperationException(
                "Storage lifecycle operations are not exposed on HTTP MCP transports: " + operationId);
    }

    private ControlResponse dispatch(String method, String path, Object body, String expectedContentHash) {
        Objects.requireNonNull(path, "path");
        if (!path.startsWith("/api/") && !"/version".equals(path)) {
            throw new IllegalArgumentException("unsupported in-process control path: " + path);
        }
        try {
            ensureInitialized();
            byte[] payload = body == null
                    ? new byte[0]
                    : JsonWriter.write(body).getBytes(StandardCharsets.UTF_8);
            SyntheticRequest request = new SyntheticRequest(
                    servletContext, method, path, payload, body != null, expectedContentHash);
            SyntheticResponse response = new SyntheticResponse();
            dispatcherServlet.service(request, response);
            return decode(response.getStatus(), response.bodyAsString());
        } catch (ServletException | IOException failure) {
            return new ControlResponse.Unreachable();
        }
    }

    private void ensureInitialized() throws ServletException {
        if (dispatcherServlet.getServletConfig() != null) {
            return;
        }
        synchronized (dispatcherServlet) {
            if (dispatcherServlet.getServletConfig() == null) {
                dispatcherServlet.init(new MinimalServletConfig(servletContext));
            }
        }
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

    private static final class MinimalServletConfig implements ServletConfig {
        private final ServletContext context;

        private MinimalServletConfig(ServletContext context) {
            this.context = context;
        }

        @Override
        public String getServletName() {
            return "dispatcherServlet";
        }

        @Override
        public ServletContext getServletContext() {
            return context;
        }

        @Override
        public String getInitParameter(String name) {
            return null;
        }

        @Override
        public Enumeration<String> getInitParameterNames() {
            return Collections.emptyEnumeration();
        }
    }

    private static final class SyntheticRequest implements HttpServletRequest {
        private final ServletContext servletContext;
        private final String method;
        private final String requestUri;
        private final String queryString;
        private final Map<String, String[]> parameters;
        private final Map<String, List<String>> headers = new LinkedHashMap<>();
        private final Map<String, String> headerNames = new LinkedHashMap<>();
        private final Map<String, Object> attributes = new LinkedHashMap<>();
        private final byte[] body;
        private final String contentType;
        private String characterEncoding = StandardCharsets.UTF_8.name();

        private SyntheticRequest(
                ServletContext servletContext,
                String method,
                String fullPath,
                byte[] body,
                boolean hasJsonBody,
                String expectedContentHash) {
            this.servletContext = servletContext;
            this.method = method;
            int queryIndex = fullPath.indexOf('?');
            this.requestUri = queryIndex >= 0 ? fullPath.substring(0, queryIndex) : fullPath;
            this.queryString = queryIndex >= 0 ? fullPath.substring(queryIndex + 1) : null;
            this.parameters = parseQuery(queryString);
            this.body = body;
            this.contentType = hasJsonBody ? "application/json; charset=UTF-8" : null;
            addHeader("Accept", "application/json");
            addHeader("Accept-Language", "en");
            if (hasJsonBody) {
                addHeader("Content-Type", contentType);
                addHeader("Content-Length", String.valueOf(body.length));
            }
            if (expectedContentHash != null) {
                addHeader("If-Match", "\"" + expectedContentHash + "\"");
            }
        }

        private void addHeader(String name, String value) {
            String key = name.toLowerCase(Locale.ROOT);
            headerNames.putIfAbsent(key, name);
            headers.computeIfAbsent(key, ignored -> new ArrayList<>()).add(value);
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
                String rawName = eq >= 0 ? pair.substring(0, eq) : pair;
                String rawValue = eq >= 0 ? pair.substring(eq + 1) : "";
                String name = decodeQueryComponent(rawName);
                String value = decodeQueryComponent(rawValue);
                grouped.computeIfAbsent(name, ignored -> new ArrayList<>()).add(value);
            }
            Map<String, String[]> out = new LinkedHashMap<>();
            grouped.forEach((k, v) -> out.put(k, v.toArray(String[]::new)));
            return Collections.unmodifiableMap(out);
        }

        private static String decodeQueryComponent(String raw) {
            return URLDecoder.decode(raw, StandardCharsets.UTF_8);
        }

        @Override public String getAuthType() { return null; }
        @Override public Cookie[] getCookies() { return null; }
        @Override public long getDateHeader(String name) { return -1L; }

        @Override
        public String getHeader(String name) {
            List<String> values = name == null ? null : headers.get(name.toLowerCase(Locale.ROOT));
            return values == null || values.isEmpty() ? null : values.getFirst();
        }

        @Override
        public Enumeration<String> getHeaders(String name) {
            List<String> values = name == null ? null : headers.get(name.toLowerCase(Locale.ROOT));
            return values == null ? Collections.emptyEnumeration() : Collections.enumeration(values);
        }

        @Override
        public Enumeration<String> getHeaderNames() {
            return Collections.enumeration(headerNames.values());
        }

        @Override
        public int getIntHeader(String name) {
            String value = getHeader(name);
            return value == null ? -1 : Integer.parseInt(value);
        }

        @Override public String getMethod() { return method; }
        @Override public String getPathInfo() { return null; }
        @Override public String getPathTranslated() { return null; }
        @Override public String getContextPath() { return ""; }
        @Override public String getQueryString() { return queryString; }
        @Override public String getRemoteUser() { return null; }
        @Override public boolean isUserInRole(String role) { return false; }
        @Override public Principal getUserPrincipal() { return null; }
        @Override public String getRequestedSessionId() { return null; }
        @Override public String getRequestURI() { return requestUri; }
        @Override public StringBuffer getRequestURL() { return new StringBuffer("http://localhost" + requestUri); }
        @Override public String getServletPath() { return ""; }
        @Override public HttpSession getSession(boolean create) { return null; }
        @Override public HttpSession getSession() { return null; }
        @Override public String changeSessionId() { throw new UnsupportedOperationException(); }
        @Override public boolean isRequestedSessionIdValid() { return false; }
        @Override public boolean isRequestedSessionIdFromCookie() { return false; }
        @Override public boolean isRequestedSessionIdFromURL() { return false; }
        @Override public boolean authenticate(HttpServletResponse response) { return false; }
        @Override public void login(String username, String password) { throw new UnsupportedOperationException(); }
        @Override public void logout() { }
        @Override public Collection<Part> getParts() { return List.of(); }
        @Override public Part getPart(String name) { return null; }
        @Override public <T extends HttpUpgradeHandler> T upgrade(Class<T> handlerClass) { throw new UnsupportedOperationException(); }

        @Override public Object getAttribute(String name) { return attributes.get(name); }
        @Override public Enumeration<String> getAttributeNames() { return Collections.enumeration(attributes.keySet()); }
        @Override public String getCharacterEncoding() { return characterEncoding; }
        @Override public void setCharacterEncoding(String env) { this.characterEncoding = env; }
        @Override public int getContentLength() { return contentType == null ? 0 : body.length; }
        @Override public long getContentLengthLong() { return getContentLength(); }
        @Override public String getContentType() { return contentType; }

        @Override
        public ServletInputStream getInputStream() {
            ByteArrayInputStream input = new ByteArrayInputStream(body);
            return new ServletInputStream() {
                @Override public int read() { return input.read(); }
                @Override public boolean isFinished() { return input.available() == 0; }
                @Override public boolean isReady() { return true; }
                @Override public void setReadListener(ReadListener readListener) { throw new UnsupportedOperationException(); }
            };
        }

        @Override
        public String getParameter(String name) {
            String[] values = parameters.get(name);
            return values == null || values.length == 0 ? null : values[0];
        }

        @Override public Enumeration<String> getParameterNames() { return Collections.enumeration(parameters.keySet()); }
        @Override public String[] getParameterValues(String name) { return parameters.get(name); }
        @Override public Map<String, String[]> getParameterMap() { return parameters; }
        @Override public String getProtocol() { return "HTTP/1.1"; }
        @Override public String getScheme() { return "http"; }
        @Override public String getServerName() { return "localhost"; }
        @Override public int getServerPort() { return 80; }

        @Override
        public BufferedReader getReader() {
            return new BufferedReader(new InputStreamReader(getInputStream(), StandardCharsets.UTF_8));
        }

        @Override public String getRemoteAddr() { return "127.0.0.1"; }
        @Override public String getRemoteHost() { return "127.0.0.1"; }
        @Override public void setAttribute(String name, Object o) {
            if (o == null) {
                attributes.remove(name);
            } else {
                attributes.put(name, o);
            }
        }
        @Override public void removeAttribute(String name) { attributes.remove(name); }
        @Override public Locale getLocale() { return Locale.ENGLISH; }
        @Override public Enumeration<Locale> getLocales() { return Collections.enumeration(List.of(Locale.ENGLISH)); }
        @Override public boolean isSecure() { return false; }
        @Override public RequestDispatcher getRequestDispatcher(String path) { return null; }
        @Override public int getRemotePort() { return 0; }
        @Override public String getLocalName() { return "localhost"; }
        @Override public String getLocalAddr() { return "127.0.0.1"; }
        @Override public int getLocalPort() { return 80; }
        @Override public ServletContext getServletContext() { return servletContext; }
        @Override public AsyncContext startAsync() { throw new UnsupportedOperationException(); }
        @Override public AsyncContext startAsync(ServletRequest req, ServletResponse res) { throw new UnsupportedOperationException(); }
        @Override public boolean isAsyncStarted() { return false; }
        @Override public boolean isAsyncSupported() { return false; }
        @Override public AsyncContext getAsyncContext() { throw new IllegalStateException(); }
        @Override public DispatcherType getDispatcherType() { return DispatcherType.REQUEST; }
        @Override public String getRequestId() { return "in-process-mcp"; }
        @Override public String getProtocolRequestId() { return ""; }

        @Override
        public ServletConnection getServletConnection() {
            return new ServletConnection() {
                @Override public String getConnectionId() { return "in-process-mcp"; }
                @Override public String getProtocol() { return "HTTP/1.1"; }
                @Override public String getProtocolConnectionId() { return ""; }
                @Override public boolean isSecure() { return false; }
            };
        }
    }

    private static final class SyntheticResponse implements HttpServletResponse {
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private final Map<String, List<String>> headers = new LinkedHashMap<>();
        private final Map<String, String> headerNames = new LinkedHashMap<>();
        private int status = 200;
        private String contentType;
        private String characterEncoding = StandardCharsets.UTF_8.name();
        private Locale locale = Locale.ENGLISH;
        private PrintWriter writer;
        private ServletOutputStream outputStream;
        private boolean committed;

        String bodyAsString() {
            if (writer != null) {
                writer.flush();
            }
            return buffer.toString(StandardCharsets.UTF_8);
        }

        @Override public void addCookie(Cookie cookie) { }
        @Override public boolean containsHeader(String name) { return name != null && headers.containsKey(name.toLowerCase(Locale.ROOT)); }
        @Override public String encodeURL(String url) { return url; }
        @Override public String encodeRedirectURL(String url) { return url; }
        @Override public void sendError(int sc, String msg) { this.status = sc; this.committed = true; }
        @Override public void sendError(int sc) { this.status = sc; this.committed = true; }
        @Override public void sendRedirect(String location, int sc, boolean clearBuffer) { this.status = sc; setHeader("Location", location); this.committed = true; }
        @Override public void setDateHeader(String name, long date) { setHeader(name, String.valueOf(date)); }
        @Override public void addDateHeader(String name, long date) { addHeader(name, String.valueOf(date)); }

        @Override
        public void setHeader(String name, String value) {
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

        @Override
        public void addHeader(String name, String value) {
            if (name == null || value == null) {
                return;
            }
            String key = name.toLowerCase(Locale.ROOT);
            headerNames.putIfAbsent(key, name);
            headers.computeIfAbsent(key, ignored -> new ArrayList<>()).add(value);
        }

        @Override public void setIntHeader(String name, int value) { setHeader(name, String.valueOf(value)); }
        @Override public void addIntHeader(String name, int value) { addHeader(name, String.valueOf(value)); }
        @Override public void setStatus(int sc) { this.status = sc; }
        @Override public int getStatus() { return status; }

        @Override
        public String getHeader(String name) {
            List<String> values = name == null ? null : headers.get(name.toLowerCase(Locale.ROOT));
            return values == null || values.isEmpty() ? null : values.getFirst();
        }

        @Override
        public Collection<String> getHeaders(String name) {
            List<String> values = name == null ? null : headers.get(name.toLowerCase(Locale.ROOT));
            return values == null ? List.of() : Collections.unmodifiableList(values);
        }

        @Override
        public Collection<String> getHeaderNames() {
            return Collections.unmodifiableCollection(headerNames.values());
        }

        @Override public String getCharacterEncoding() { return characterEncoding; }
        @Override public String getContentType() { return contentType; }

        @Override
        public ServletOutputStream getOutputStream() {
            if (outputStream == null) {
                outputStream = new ServletOutputStream() {
                    @Override public boolean isReady() { return true; }
                    @Override public void setWriteListener(WriteListener writeListener) { throw new UnsupportedOperationException(); }
                    @Override public void write(int b) { buffer.write(b); }
                    @Override public void write(byte[] b, int off, int len) { buffer.write(b, off, len); }
                };
            }
            return outputStream;
        }

        @Override
        public PrintWriter getWriter() {
            if (writer == null) {
                writer = new PrintWriter(new OutputStreamWriter(buffer, StandardCharsets.UTF_8), true);
            }
            return writer;
        }

        @Override public void setCharacterEncoding(String charset) {
            if (charset != null && !charset.isBlank()) {
                this.characterEncoding = charset;
            }
        }

        @Override public void setContentLength(int len) { setHeader("Content-Length", String.valueOf(len)); }
        @Override public void setContentLengthLong(long len) { setHeader("Content-Length", String.valueOf(len)); }
        @Override public void setContentType(String type) {
            this.contentType = type;
            if (type != null) {
                setHeader("Content-Type", type);
            }
        }
        @Override public void setBufferSize(int size) { }
        @Override public int getBufferSize() { return 8192; }
        @Override public void flushBuffer() {
            if (writer != null) {
                writer.flush();
            }
            this.committed = true;
        }
        @Override public void resetBuffer() { buffer.reset(); }
        @Override public boolean isCommitted() { return committed; }
        @Override public void reset() { buffer.reset(); headers.clear(); headerNames.clear(); status = 200; }
        @Override public void setLocale(Locale loc) { this.locale = loc == null ? Locale.ENGLISH : loc; }
        @Override public Locale getLocale() { return locale; }
    }
}
