package io.tapstate.app;

import io.tapstate.control.core.CloudSessionService;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * The externalized control-plane authentication settings, bound from {@code tapstate.control.auth.*}. The
 * distribution's {@code conf/} and environment variables override the defaults (build once, run anywhere).
 */
@ConfigurationProperties("tapstate.control.auth")
public class ControlAuthProperties {

    /**
     * The secret the session-token signer signs and verifies with. Left unset, the server mints a fresh
     * random secret at startup — fine for a single node, but session tokens then do not survive a restart
     * and are not shared across nodes, so a multi-instance or restart-stable deployment sets one here.
     */
    private String jwtSecret;

    /**
     * Sliding idle lifetime for managed Cloud browser sessions, defaulting to 7 days.
     */
    private Duration cloudSessionIdleTtl = CloudSessionService.IDLE_TTL;

    /**
     * Absolute lifetime ceiling for managed Cloud browser sessions, defaulting to 7 days.
     */
    private Duration cloudSessionAbsoluteTtl = CloudSessionService.ABSOLUTE_TTL;

    public String getJwtSecret() {
        return jwtSecret;
    }

    public void setJwtSecret(String jwtSecret) {
        this.jwtSecret = jwtSecret;
    }

    public Duration getCloudSessionIdleTtl() {
        return cloudSessionIdleTtl;
    }

    public void setCloudSessionIdleTtl(Duration cloudSessionIdleTtl) {
        this.cloudSessionIdleTtl = cloudSessionIdleTtl;
    }

    public Duration getCloudSessionAbsoluteTtl() {
        return cloudSessionAbsoluteTtl;
    }

    public void setCloudSessionAbsoluteTtl(Duration cloudSessionAbsoluteTtl) {
        this.cloudSessionAbsoluteTtl = cloudSessionAbsoluteTtl;
    }

    /** Validates and returns the effective managed Cloud session lifetimes. */
    CloudSessionLifetimes resolveCloudSessionLifetimes() {
        Duration idle = cloudSessionIdleTtl;
        Duration absolute = cloudSessionAbsoluteTtl;
        if (idle == null || idle.isZero() || idle.isNegative()) {
            throw new IllegalArgumentException("tapstate.control.auth.cloud-session-idle-ttl must be positive");
        }
        if (absolute == null || absolute.isZero() || absolute.isNegative()) {
            throw new IllegalArgumentException("tapstate.control.auth.cloud-session-absolute-ttl must be positive");
        }
        if (idle.compareTo(absolute) > 0) {
            throw new IllegalArgumentException(
                    "tapstate.control.auth.cloud-session-idle-ttl must not exceed cloud-session-absolute-ttl");
        }
        return new CloudSessionLifetimes(idle, absolute);
    }

    record CloudSessionLifetimes(Duration idleTtl, Duration absoluteTtl) {
        static final CloudSessionLifetimes DEFAULT =
                new CloudSessionLifetimes(CloudSessionService.IDLE_TTL, CloudSessionService.ABSOLUTE_TTL);

        CloudSessionLifetimes {
            if (idleTtl == null || idleTtl.isZero() || idleTtl.isNegative()) {
                throw new IllegalArgumentException("Cloud session idleTtl must be positive");
            }
            if (absoluteTtl == null || absoluteTtl.isZero() || absoluteTtl.isNegative()) {
                throw new IllegalArgumentException("Cloud session absoluteTtl must be positive");
            }
            if (idleTtl.compareTo(absoluteTtl) > 0) {
                throw new IllegalArgumentException("Cloud session idleTtl must not exceed absoluteTtl");
            }
        }
    }
}
