package io.tapstate.hostedmcp;

import io.modelcontextprotocol.server.transport.HttpServletStatelessServerTransport;
import jakarta.servlet.ServletConfig;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Objects;

/** Routes verified hosted MCP requests to the read-only or read-write stateless MCP transport. */
final class DelegatingHostedMcpServlet extends HttpServlet {

    private final transient HttpServletStatelessServerTransport readTransport;
    private final transient HttpServletStatelessServerTransport writeTransport;

    DelegatingHostedMcpServlet(
            HttpServletStatelessServerTransport readTransport,
            HttpServletStatelessServerTransport writeTransport) {
        this.readTransport = Objects.requireNonNull(readTransport, "readTransport");
        this.writeTransport = Objects.requireNonNull(writeTransport, "writeTransport");
    }

    @Override
    public void init(ServletConfig config) throws ServletException {
        super.init(config);
        readTransport.init(config);
        writeTransport.init(config);
    }

    @Override
    protected void service(HttpServletRequest request, HttpServletResponse response)
            throws ServletException, IOException {
        Object attribute = request.getAttribute(HostedMcpTools.VERIFIED_REQUEST);
        if (!(attribute instanceof HostedMcpCredentialVerifier.VerifiedRequest verified)) {
            response.setStatus(401);
            response.setHeader("WWW-Authenticate", "Bearer error=\"invalid_token\"");
            return;
        }
        HttpServletStatelessServerTransport target = verified.hasScope(HostedMcpCredentialVerifier.WRITE_SCOPE)
                ? writeTransport
                : readTransport;
        target.service(request, response);
    }

    @Override
    public void destroy() {
        readTransport.destroy();
        writeTransport.destroy();
        super.destroy();
    }
}
