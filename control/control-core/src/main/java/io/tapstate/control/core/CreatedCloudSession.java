package io.tapstate.control.core;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** The one-time local cookie credential, never a Cloud JWT or a persisted plaintext secret. */
public record CreatedCloudSession(
        String token, Instant idleExpiresAt, Instant absoluteExpiresAt, Duration cookieMaxAge) {

    public CreatedCloudSession(String token, Instant idleExpiresAt) {
        this(token, idleExpiresAt, idleExpiresAt, CloudSessionService.ABSOLUTE_TTL);
    }

    public CreatedCloudSession {
        if (token == null || token.isBlank()) {
            throw new IllegalArgumentException("Cloud session token must be non-blank");
        }
        Objects.requireNonNull(idleExpiresAt, "idleExpiresAt");
        Objects.requireNonNull(absoluteExpiresAt, "absoluteExpiresAt");
        Objects.requireNonNull(cookieMaxAge, "cookieMaxAge");
        if (cookieMaxAge.isZero() || cookieMaxAge.isNegative()) {
            throw new IllegalArgumentException("Cloud session cookie max age must be positive");
        }
        if (idleExpiresAt.isAfter(absoluteExpiresAt)) {
            throw new IllegalArgumentException("Cloud session idle expiry must not exceed absolute expiry");
        }
    }

    @Override
    public String toString() {
        return "CreatedCloudSession[token=<redacted>, idleExpiresAt=" + idleExpiresAt
                + ", absoluteExpiresAt=" + absoluteExpiresAt + "]";
    }
}
