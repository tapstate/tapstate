package io.tapstate.hostedmcp;

import java.net.URI;
import java.util.Objects;

/** Deployment-owned trust, supplied only for an explicitly enabled managed runtime. */
public record HostedMcpTrust(String clusterId, String issuer, URI jwksUri) {
    public HostedMcpTrust {
        Objects.requireNonNull(clusterId, "clusterId");
        Objects.requireNonNull(issuer, "issuer");
        Objects.requireNonNull(jwksUri, "jwksUri");
        if (clusterId.isBlank() || issuer.isBlank() || !"https".equalsIgnoreCase(jwksUri.getScheme())
                || jwksUri.getHost() == null || jwksUri.getUserInfo() != null
                || jwksUri.getQuery() != null || jwksUri.getFragment() != null) {
            throw new IllegalArgumentException("Hosted MCP requires a Cluster identity and trusted HTTPS issuer");
        }
    }
}
