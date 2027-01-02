package io.tapstate.control.core;

import io.tapstate.spi.store.CloudSessionContext;
import io.tapstate.spi.store.CloudSessionIdentity;
import io.tapstate.spi.store.CloudSessionRecord;
import io.tapstate.spi.store.CloudSessionStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.core.common.TapstateException;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.Objects;
import java.util.Optional;
import java.util.Map;

/** Cluster-local sliding sessions bounded by an absolute lifetime ceiling. */
public final class CloudSessionService {

    public static final Duration IDLE_TTL = Duration.ofDays(7);
    public static final Duration ABSOLUTE_TTL = Duration.ofDays(7);
    private static final String PREFIX = "tcs_";
    private final CloudSessionStore sessions;
    private final CloudSessionIdentity identity;
    private final TokenSecrets secrets;
    private final Clock clock;
    private final CloudAuthenticationObserver observer;
    private final Duration idleTtl;
    private final Duration absoluteTtl;

    public CloudSessionService(
            CloudSessionStore sessions, CloudSessionIdentity identity, TokenSecrets secrets, Clock clock) {
        this(sessions, identity, secrets, clock, CloudAuthenticationObserver.NONE, IDLE_TTL, ABSOLUTE_TTL);
    }

    public CloudSessionService(CloudSessionStore sessions, CloudSessionIdentity identity, TokenSecrets secrets,
            Clock clock, CloudAuthenticationObserver observer) {
        this(sessions, identity, secrets, clock, observer, IDLE_TTL, ABSOLUTE_TTL);
    }

    public CloudSessionService(CloudSessionStore sessions, CloudSessionIdentity identity, TokenSecrets secrets,
            Clock clock, CloudAuthenticationObserver observer, Duration idleTtl, Duration absoluteTtl) {
        this.sessions = Objects.requireNonNull(sessions, "sessions");
        this.identity = Objects.requireNonNull(identity, "identity");
        this.secrets = Objects.requireNonNull(secrets, "secrets");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.observer = Objects.requireNonNull(observer, "observer");
        this.idleTtl = requirePositive(idleTtl, "idleTtl");
        this.absoluteTtl = requirePositive(absoluteTtl, "absoluteTtl");
        if (this.idleTtl.compareTo(this.absoluteTtl) > 0) {
            throw new IllegalArgumentException("Cloud session idleTtl must not exceed absoluteTtl");
        }
    }

    public Duration idleTtl() {
        return idleTtl;
    }

    public Duration absoluteTtl() {
        return absoluteTtl;
    }

    public CloudSessionIdentity identity() {
        return identity;
    }

    public static boolean isSessionToken(String presented) {
        return presented != null && presented.startsWith(PREFIX);
    }

    /** Creates one cookie only from a verified, still-in-window proof for this exact deployment. */
    public Optional<CreatedCloudSession> create(CloudLoginIdentity login) {
        return create(login, null);
    }

    public Optional<CreatedCloudSession> create(CloudLoginIdentity login, CloudSessionContext clusterContext) {
        Objects.requireNonNull(login, "login");
        var now = clock.instant();
        if (!identity.equals(login.deployment())) {
            observer.sessionRejected(CloudAuthenticationObserver.SessionRejection.DEPLOYMENT_MISMATCH);
            return Optional.empty();
        }
        if (!login.jwtExpiresAt().isAfter(now)) {
            observer.sessionRejected(CloudAuthenticationObserver.SessionRejection.JWT_EXPIRED);
            return Optional.empty();
        }
        if (login.scope() == Scope.ADMIN) {
            observer.sessionRejected(CloudAuthenticationObserver.SessionRejection.ADMIN_SCOPE);
            return Optional.empty();
        }
        if (clusterContext != null && (!Objects.equals(clusterContext.organizationId(), login.organizationId())
                || !Objects.equals(clusterContext.clusterId(), login.clusterId())
                || !identity.clusterId().equals(clusterContext.clusterId()))) {
            return Optional.empty();
        }
        if (clusterContext != null) {
            String email = login.userEmail();
            clusterContext = new CloudSessionContext(clusterContext.organizationId(), clusterContext.clusterId(),
                    clusterContext.organizationName(), clusterContext.clusterName(), clusterContext.region(),
                    clusterContext.ec2PublicIp(), clusterContext.egressAddressStatus(),
                    email == null || email.isBlank() ? null : email);
        }
        GeneratedSecret secret = secrets.generate();
        var idleExpires = now.plus(idleTtl);
        var absoluteExpires = now.plus(absoluteTtl);
        CloudSessionRecord record = new CloudSessionRecord(identity, login.jwtId(), secret.secretHash(),
                login.userId(), login.scope().name(), false, now, now, idleExpires, clusterContext);
        if (!sessions.create(record)) {
            observer.sessionRejected(CloudAuthenticationObserver.SessionRejection.DUPLICATE_OR_REVOKED_JTI);
            return Optional.empty();
        }
        String id = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(login.jwtId().getBytes(StandardCharsets.UTF_8));
        return Optional.of(new CreatedCloudSession(
                PREFIX + id + "." + secret.secret(), idleExpires, absoluteExpires, absoluteTtl));
    }

    /** Every successful local authentication refreshes idle expiry, without consulting Cloud or the JWT. */
    public Optional<VerifiedToken> authenticate(String cookie) {
        return authenticatedRecord(cookie).map(record -> new VerifiedToken(record.userId(), scopeOf(record.scope())));
    }

    public Optional<CloudSessionContext> clusterContext(String cookie) {
        return authenticatedRecord(cookie).map(CloudSessionRecord::clusterContext).filter(Objects::nonNull);
    }

    /** One store transaction validates both projections; the result is never cached across requests. */
    public Optional<AuthenticatedCloudSession> authenticateWithContext(String cookie) {
        return authenticatedRecord(cookie).filter(record -> record.clusterContext() != null)
                .map(record -> new AuthenticatedCloudSession(
                        new VerifiedToken(record.userId(), scopeOf(record.scope())), record.clusterContext()));
    }

    private Optional<CloudSessionRecord> authenticatedRecord(String cookie) {
        return parse(cookie).flatMap(parsed -> {
            var now = clock.instant();
            return sessions.authenticate(identity, parsed.jwtId(), secrets.hash(parsed.secret()),
                    now, now.plus(idleTtl), now.minus(absoluteTtl));
        });
    }

    private static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    /** Rechecks an asynchronous caller without extending the session or writing storage. */
    public void requireActiveSession(String cookie) {
        var now = clock.instant();
        boolean active = parse(cookie).flatMap(parts -> sessions.find(identity, parts.jwtId())
                .filter(session -> identity.equals(session.identity()) && !session.revoked()
                        && session.idleExpiresAt().isAfter(now)
                        && session.createdAt().isAfter(now.minus(absoluteTtl))
                        && secrets.matches(parts.secret(), session.secretHash())))
                .isPresent();
        if (!active) throw new TapstateException(ControlError.UNAUTHENTICATED, Map.of(), null);
    }

    public boolean logout(String cookie) {
        return parse(cookie).map(parsed -> sessions.logout(
                identity, parsed.jwtId(), secrets.hash(parsed.secret()), clock.instant())).orElse(false);
    }

    /** Caller must already have authenticated the Cloud back-channel callback. */
    public void invalidateJwt(String jwtId) {
        if (jwtId == null || jwtId.isBlank()) {
            throw new IllegalArgumentException("jwtId must be non-blank");
        }
        sessions.invalidate(identity, jwtId, clock.instant());
    }

    private static Optional<CookieParts> parse(String cookie) {
        if (cookie == null || !cookie.startsWith(PREFIX)) {
            return Optional.empty();
        }
        String body = cookie.substring(PREFIX.length());
        int split = body.indexOf('.');
        if (split <= 0 || split == body.length() - 1 || body.indexOf('.', split + 1) >= 0) {
            return Optional.empty();
        }
        String encodedId = body.substring(0, split);
        String secret = body.substring(split + 1);
        if (!tokenPart(encodedId) || !tokenPart(secret)) {
            return Optional.empty();
        }
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(encodedId);
            String jwtId = new String(decoded, StandardCharsets.UTF_8);
            if (jwtId.isBlank() || !encodedId.equals(Base64.getUrlEncoder().withoutPadding().encodeToString(
                    jwtId.getBytes(StandardCharsets.UTF_8)))) {
                return Optional.empty();
            }
            return Optional.of(new CookieParts(jwtId, secret));
        } catch (IllegalArgumentException malformed) {
            return Optional.empty();
        }
    }

    private static boolean tokenPart(String value) {
        return !value.isEmpty() && value.codePoints().allMatch(code -> code >= 'A' && code <= 'Z'
                || code >= 'a' && code <= 'z' || code >= '0' && code <= '9' || code == '-' || code == '_');
    }

    private static Scope scopeOf(String stored) {
        try {
            Scope scope = Scope.valueOf(stored);
            if (scope == Scope.ADMIN) {
                throw unreadableScope();
            }
            return scope;
        } catch (IllegalArgumentException unknown) {
            // A persisted value is untrusted storage data, not a programmer invariant. Enum parser
            // messages quote that value, so never attach the parser cause or value to the diagnostic.
            throw unreadableScope();
        }
    }

    private static TapstateException unreadableScope() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE,
                Map.of("id", "cloud-session", "field", "scope"), null);
    }

    private record CookieParts(String jwtId, String secret) { }
}
