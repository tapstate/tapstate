package io.tapstate.mcphttp;

import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.TokenService;
import io.tapstate.core.common.TapstateException;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Semaphore;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Enforces transport boundaries, machine-token auth, scope checks, and concurrency limits on On-Prem {@code /mcp}. */
final class OnPremMcpRequestFilter extends OncePerRequestFilter {

    static final int MAX_BODY_BYTES = 262_144;
    static final Set<String> SUPPORTED_PROTOCOLS = Set.of("2025-11-25", "2025-06-18", "2025-03-26");
    private static final Set<String> REQUEST_METHODS = Set.of("initialize", "ping", "tools/list", "tools/call");
    private static final String NOTIFICATION_INITIALIZED = "notifications/initialized";
    private static final String REQUIRED_ACCEPT = "application/json, text/event-stream";

    private final OnPremMcpAuthenticator authenticator;
    private final OnPremMcpTools tools;
    private final JsonMapper json;
    private final Semaphore bulkhead;

    OnPremMcpRequestFilter(
            OnPremMcpAuthenticator authenticator,
            OnPremMcpTools tools,
            JsonMapper json,
            int maxConcurrentCalls) {
        this.authenticator = Objects.requireNonNull(authenticator, "authenticator");
        this.tools = Objects.requireNonNull(tools, "tools");
        this.json = Objects.requireNonNull(json, "json");
        this.bulkhead = new Semaphore(Math.max(1, maxConcurrentCalls), true);
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain chain) throws ServletException, IOException {
        response.setHeader("Cache-Control", "no-store");
        if (!"POST".equals(request.getMethod())) {
            response.setStatus(405);
            response.setHeader("Allow", "POST");
            return;
        }
        // Reject browser-initiated requests carrying Origin to prevent DNS-rebinding attacks on loopback or LAN.
        if (request.getHeaders("Origin").hasMoreElements()) {
            response.sendError(403);
            return;
        }
        if (request.getHeader("Cookie") != null) {
            refuseUnauthorized(response);
            return;
        }
        List<String> authorization = Collections.list(request.getHeaders("Authorization"));
        if (authorization.size() != 1 || !authorization.getFirst().startsWith("Bearer ")) {
            refuseUnauthorized(response);
            return;
        }
        String bearer = authorization.getFirst().substring("Bearer ".length());
        if (!TokenService.isMachineToken(bearer)) {
            refuseUnauthorized(response);
            return;
        }
        if (!validProtocolHeader(request)) {
            response.sendError(400);
            return;
        }
        if (!compatibleAcceptHeader(request)) {
            response.sendError(406);
            return;
        }
        byte[] body = request.getInputStream().readNBytes(MAX_BODY_BYTES + 1);
        if (body.length > MAX_BODY_BYTES) {
            response.sendError(413);
            return;
        }
        ParsedCall parsed = parseMessage(body);
        if (parsed == null) {
            response.sendError(400);
            return;
        }
        OnPremMcpAuthenticator.AuthenticatedSession session;
        try {
            Optional<OnPremMcpAuthenticator.AuthenticatedSession> verified = authenticator.authenticate(bearer);
            if (verified.isEmpty()) {
                refuseUnauthorized(response);
                return;
            }
            session = verified.orElseThrow();
        } catch (TapstateException failure) {
            if (failure.code() == ControlError.UNAUTHENTICATED || failure.code() == ControlError.AUTH_FAILED) {
                refuseUnauthorized(response);
            } else {
                response.setStatus(503);
            }
            return;
        }
        if ("tools/call".equals(parsed.method()) && tools.requiresWrite(parsed.tool()) && !session.allowsWrite()) {
            response.setStatus(403);
            response.setHeader("WWW-Authenticate", "Bearer error=\"insufficient_scope\", scope=\"write\"");
            return;
        }
        boolean acquired = false;
        if ("tools/call".equals(parsed.method())) {
            if (!bulkhead.tryAcquire()) {
                response.setStatus(503);
                response.setHeader("Retry-After", "1");
                return;
            }
            acquired = true;
        }
        try {
            request.setAttribute(OnPremMcpTools.AUTHENTICATED_SESSION, session);
            chain.doFilter(new ReplayRequest(request, body), response);
        } finally {
            if (acquired) {
                bulkhead.release();
            }
        }
    }

    private ParsedCall parseMessage(byte[] body) {
        if (body.length == 0) {
            return null;
        }
        try {
            JsonNode message = json.readTree(body);
            if (message == null || !message.isObject()
                    || !"2.0".equals(message.path("jsonrpc").asString(""))
                    || !message.path("method").isString()) {
                return null;
            }
            String method = message.get("method").asString();
            if (NOTIFICATION_INITIALIZED.equals(method)) {
                return message.hasNonNull("id") ? null : new ParsedCall(method, null);
            }
            if (!REQUEST_METHODS.contains(method) || !message.hasNonNull("id")) {
                return null;
            }
            if ("tools/call".equals(method)) {
                String tool = message.path("params").path("name").asString(null);
                if (!tools.supports(tool)) {
                    return null;
                }
                return new ParsedCall(method, tool);
            }
            return new ParsedCall(method, null);
        } catch (JacksonException malformed) {
            return null;
        }
    }

    private static boolean validProtocolHeader(HttpServletRequest request) {
        List<String> versions = Collections.list(request.getHeaders("MCP-Protocol-Version"));
        if (versions.isEmpty()) {
            return true;
        }
        if (versions.size() > 1) {
            return false;
        }
        String value = versions.getFirst();
        return value == null || value.isBlank() || SUPPORTED_PROTOCOLS.contains(value.trim());
    }

    private static boolean compatibleAcceptHeader(HttpServletRequest request) {
        String accept = request.getHeader("Accept");
        if (accept == null || accept.isBlank()) {
            return true;
        }
        String lower = accept.toLowerCase(Locale.ROOT);
        return lower.contains("application/json") || lower.contains("*/*");
    }

    private static void refuseUnauthorized(HttpServletResponse response) {
        response.setStatus(401);
        response.setHeader("WWW-Authenticate", "Bearer error=\"invalid_token\"");
    }

    private record ParsedCall(String method, String tool) { }

    private static final class ReplayRequest extends HttpServletRequestWrapper {
        private final byte[] body;

        private ReplayRequest(HttpServletRequest request, byte[] body) {
            super(request);
            this.body = body;
        }

        @Override
        public String getHeader(String name) {
            if ("Accept".equalsIgnoreCase(name)) {
                return normalizeAccept(super.getHeader(name));
            }
            return super.getHeader(name);
        }

        @Override
        public Enumeration<String> getHeaders(String name) {
            if ("Accept".equalsIgnoreCase(name)) {
                return Collections.enumeration(List.of(normalizeAccept(super.getHeader(name))));
            }
            return super.getHeaders(name);
        }

        private static String normalizeAccept(String current) {
            if (current == null || current.isBlank()) {
                return REQUIRED_ACCEPT;
            }
            String lower = current.toLowerCase(Locale.ROOT);
            if (lower.contains("application/json") && lower.contains("text/event-stream")) {
                return current;
            }
            if (lower.contains("application/json") || lower.contains("*/*")) {
                return REQUIRED_ACCEPT;
            }
            return current;
        }

        @Override
        public ServletInputStream getInputStream() {
            ByteArrayInputStream input = new ByteArrayInputStream(body);
            return new ServletInputStream() {
                @Override
                public int read() {
                    return input.read();
                }

                @Override
                public boolean isFinished() {
                    return input.available() == 0;
                }

                @Override
                public boolean isReady() {
                    return true;
                }

                @Override
                public void setReadListener(ReadListener listener) {
                    throw new IllegalStateException("On-Prem MCP body is consumed synchronously");
                }
            };
        }

        @Override
        public BufferedReader getReader() {
            return new BufferedReader(new InputStreamReader(getInputStream(), StandardCharsets.UTF_8));
        }
    }
}
