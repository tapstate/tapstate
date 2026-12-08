package io.tapstate.hostedmcp;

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
import org.springframework.security.oauth2.jwt.JwtException;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Authenticates the bounded raw request before the SDK sees or dispatches it. */
final class HostedMcpRequestFilter extends OncePerRequestFilter {
    private static final int MAX_BODY_BYTES = 262_144;
    private final HostedMcpCredentialVerifier credentials;
    private final HostedMcpTools tools;
    private final JsonMapper json;

    HostedMcpRequestFilter(HostedMcpCredentialVerifier credentials, HostedMcpTools tools, JsonMapper json) {
        this.credentials = credentials;
        this.tools = tools;
        this.json = json;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        if (!"POST".equals(request.getMethod())) {
            response.setStatus(405);
            response.setHeader("Allow", "POST");
            return;
        }
        if (!"2025-11-25".equals(request.getHeader("MCP-Protocol-Version"))) {
            response.sendError(400);
            return;
        }
        var authorization = Collections.list(request.getHeaders("Authorization"));
        if (authorization.size() != 1 || !authorization.getFirst().startsWith("Bearer ")
                || authorization.getFirst().length() <= 7 || request.getHeader("Cookie") != null) {
            refuse(response);
            return;
        }
        byte[] body = request.getInputStream().readNBytes(MAX_BODY_BYTES + 1);
        if (body.length > MAX_BODY_BYTES) {
            response.sendError(413);
            return;
        }
        String method;
        String tool = null;
        try {
            JsonNode message = json.readTree(body);
            if (message == null || !message.isObject() || !"2.0".equals(message.path("jsonrpc").asString(""))
                    || !message.hasNonNull("id") || !message.path("method").isString()) {
                response.sendError(400);
                return;
            }
            method = message.get("method").asString();
            if ("tools/call".equals(method)) {
                tool = message.path("params").path("name").asString(null);
                if (!tools.supports(tool)) {
                    response.sendError(400);
                    return;
                }
            } else if (!"tools/list".equals(method)) {
                response.sendError(400);
                return;
            }
        } catch (tools.jackson.core.JacksonException malformed) {
            response.sendError(400);
            return;
        }
        HostedMcpCredentialVerifier.VerifiedRequest verified;
        try {
            verified = credentials.verify(authorization.getFirst().substring(7), body, method, tool);
        } catch (JwtException | IllegalArgumentException refused) {
            refuse(response);
            return;
        }
        if ("tools/call".equals(method) && tools.requiresWrite(tool)
                && !verified.hasScope(HostedMcpCredentialVerifier.WRITE_SCOPE)) {
            response.setStatus(403);
            response.setHeader("WWW-Authenticate",
                    "Bearer error=\"insufficient_scope\", scope=\"workload:read workload:write\"");
            return;
        }
        request.setAttribute(HostedMcpTools.VERIFIED_REQUEST, verified);
        chain.doFilter(new BodyRequest(request, body), response);
    }

    private static void refuse(HttpServletResponse response) {
        response.setStatus(401);
        response.setHeader("WWW-Authenticate", "Bearer error=\"invalid_token\"");
    }

    private static final class BodyRequest extends HttpServletRequestWrapper {
        private final byte[] body;

        private BodyRequest(HttpServletRequest request, byte[] body) {
            super(request);
            this.body = body;
        }

        @Override
        public ServletInputStream getInputStream() {
            ByteArrayInputStream input = new ByteArrayInputStream(body);
            return new ServletInputStream() {
                @Override public int read() { return input.read(); }
                @Override public boolean isFinished() { return input.available() == 0; }
                @Override public boolean isReady() { return true; }
                @Override public void setReadListener(ReadListener listener) {
                    throw new IllegalStateException("Hosted MCP body is consumed synchronously");
                }
            };
        }

        @Override
        public BufferedReader getReader() {
            return new BufferedReader(new InputStreamReader(getInputStream(), StandardCharsets.UTF_8));
        }
    }
}
