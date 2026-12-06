package io.tapstate.hostedmcp;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtException;

/** Verifies the distinct, short-lived credential for one exact gateway request. */
public final class HostedMcpCredentialVerifier {
    public static final String PROFILE = "tapstate-hosted-v1";
    private final HostedMcpTrust trust;
    private final JwtDecoder decoder;
    private final Clock clock;

    public HostedMcpCredentialVerifier(HostedMcpTrust trust, JwtDecoder decoder, Clock clock) {
        this.trust = Objects.requireNonNull(trust, "trust");
        this.decoder = Objects.requireNonNull(decoder, "decoder");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public VerifiedRequest verify(String token, byte[] body, String method, String tool) {
        Jwt jwt = decoder.decode(token);
        Instant now = clock.instant();
        Instant issued = jwt.getIssuedAt();
        Instant expiry = jwt.getExpiresAt();
        if (!"tapstate-mcp+jwt".equals(jwt.getHeaders().get("typ"))
                || !"RS256".equals(jwt.getHeaders().get("alg"))
                || !(jwt.getHeaders().get("kid") instanceof String kid) || kid.isBlank()
                || !trust.issuer().equals(jwt.getClaimAsString("iss"))
                || !List.of("urn:tapstate:cloud:mcp:cluster:" + trust.clusterId()).equals(jwt.getAudience())
                || !trust.clusterId().equals(jwt.getClaimAsString("cluster_id"))
                || !PROFILE.equals(jwt.getClaimAsString("profile"))
                || !method.equals(jwt.getClaimAsString("mcp_method"))
                || !Objects.equals(tool, jwt.getClaimAsString("mcp_tool"))
                || !digest(body).equals(jwt.getClaimAsString("body_sha256"))
                || issued == null || expiry == null || issued.isAfter(now)
                || !expiry.isAfter(now) || Duration.between(issued, expiry).compareTo(Duration.ofSeconds(30)) > 0
                || !expiry.isAfter(issued) || blank(jwt.getSubject()) || blank(jwt.getId())
                || blank(jwt.getClaimAsString("org_id"))
                || !(jwt.getClaims().get("scope") instanceof List<?> scopes)
                || !scopes.contains("workload:read")
                || scopes.stream().anyMatch(scope -> !List.of("workload:read", "workload:write").contains(scope))) {
            throw new JwtException("Invalid hosted MCP credential");
        }
        return new VerifiedRequest(jwt.getSubject(), jwt.getClaimAsString("org_id"), trust.clusterId(), expiry);
    }

    private static boolean blank(String text) {
        return text == null || text.isBlank();
    }

    public static String digest(byte[] body) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body));
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 is unavailable", unavailable);
        }
    }

    public record VerifiedRequest(String subject, String organizationId, String clusterId, Instant expiresAt) { }
}
