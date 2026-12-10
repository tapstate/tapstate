package io.tapstate.mcphttp;

import io.tapstate.control.core.CredentialAuthentication;
import io.tapstate.control.core.Scope;
import java.util.Objects;
import java.util.Optional;

/** Verifies an On-Prem machine token for one Streamable HTTP MCP request and clamps its effective scope. */
@FunctionalInterface
public interface OnPremMcpAuthenticator {

    Optional<AuthenticatedSession> authenticate(String bearerToken);

    /** Verified On-Prem MCP caller whose effective scope never exceeds {@link Scope#WRITE}. */
    record AuthenticatedSession(CredentialAuthentication authentication, Scope effectiveScope) {

        public AuthenticatedSession {
            Objects.requireNonNull(authentication, "authentication");
            Objects.requireNonNull(effectiveScope, "effectiveScope");
            if (effectiveScope == Scope.ADMIN) {
                effectiveScope = Scope.WRITE;
            }
        }

        public boolean allowsWrite() {
            return effectiveScope.permits(Scope.WRITE);
        }

        public static AuthenticatedSession of(CredentialAuthentication authentication) {
            Objects.requireNonNull(authentication, "authentication");
            Scope raw = authentication.token().scope();
            Scope clamped = raw == Scope.ADMIN ? Scope.WRITE : raw;
            return new AuthenticatedSession(authentication, clamped);
        }
    }
}
