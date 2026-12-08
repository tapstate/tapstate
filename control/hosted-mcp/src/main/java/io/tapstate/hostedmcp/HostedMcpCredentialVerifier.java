package io.tapstate.hostedmcp;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtException;

/** Verifies the distinct, short-lived credential for one exact gateway request. */
public final class HostedMcpCredentialVerifier {
    public static final String PROFILE = "tapstate-hosted-v1";
    public static final String READ_SCOPE = "workload:read";
    public static final String WRITE_SCOPE = "workload:write";
    public static final Duration DEFAULT_CLOCK_SKEW = Duration.ofSeconds(60);
    private static final Set<String> SUPPORTED_SCOPES = Set.of(READ_SCOPE, WRITE_SCOPE);
    private static final String INVALID_CREDENTIAL = "Invalid hosted MCP credential";
    private final HostedMcpTrust trust;
    private final JwtDecoder decoder;
    private final Clock clock;
    private final Duration clockSkew;

    public HostedMcpCredentialVerifier(HostedMcpTrust trust, JwtDecoder decoder, Clock clock) {
        this(trust, decoder, clock, DEFAULT_CLOCK_SKEW);
    }

    public HostedMcpCredentialVerifier(HostedMcpTrust trust, JwtDecoder decoder, Clock clock, Duration clockSkew) {
        this.trust = Objects.requireNonNull(trust, "trust");
        this.decoder = Objects.requireNonNull(decoder, "decoder");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.clockSkew = Objects.requireNonNull(clockSkew, "clockSkew");
        if (clockSkew.isNegative()) {
            throw new IllegalArgumentException("clockSkew must not be negative");
        }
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
                || issued == null || expiry == null || issued.isAfter(now.plus(clockSkew))
                || !expiry.isAfter(now.minus(clockSkew))
                || Duration.between(issued, expiry).compareTo(Duration.ofSeconds(30)) > 0
                || !expiry.isAfter(issued) || blank(jwt.getSubject()) || blank(jwt.getId())
                || blank(jwt.getClaimAsString("org_id"))
                || !(jwt.getClaims().get("scope") instanceof List<?> rawScopes)) {
            throw new JwtException(INVALID_CREDENTIAL);
        }
        Set<String> verifiedScopes = new LinkedHashSet<>();
        for (Object item : rawScopes) {
            if (!(item instanceof String scope) || !SUPPORTED_SCOPES.contains(scope)) {
                throw new JwtException(INVALID_CREDENTIAL);
            }
            verifiedScopes.add(scope);
        }
        if (!verifiedScopes.contains(READ_SCOPE)) {
            throw new JwtException(INVALID_CREDENTIAL);
        }
        return new VerifiedRequest(jwt.getSubject(), jwt.getClaimAsString("org_id"), trust.clusterId(),
                jwt.getId(), verifiedScopes, effectiveDeadline(now, issued, expiry));
    }

    private Instant effectiveDeadline(Instant now, Instant issued, Instant expiry) {
        Duration ttl = Duration.between(issued, expiry);
        Instant upperBound = expiry.isAfter(now) ? expiry : expiry.plus(clockSkew);
        Instant localTtlBound = now.plus(ttl);
        return upperBound.isBefore(localTtlBound) ? upperBound : localTtlBound;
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

    public record VerifiedRequest(
            String subject,
            String organizationId,
            String clusterId,
            String callId,
            Set<String> scopes,
            Instant expiresAt) {

        public VerifiedRequest {
            Objects.requireNonNull(subject, "subject");
            Objects.requireNonNull(organizationId, "organizationId");
            Objects.requireNonNull(clusterId, "clusterId");
            Objects.requireNonNull(callId, "callId");
            scopes = Set.copyOf(Objects.requireNonNull(scopes, "scopes"));
            Objects.requireNonNull(expiresAt, "expiresAt");
        }

        public boolean hasScope(String scope) {
            return scopes.contains(scope);
        }
    }
}
