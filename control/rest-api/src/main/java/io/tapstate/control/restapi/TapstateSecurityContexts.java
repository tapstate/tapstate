package io.tapstate.control.restapi;

import io.tapstate.control.core.CredentialAuthentication;
import io.tapstate.control.core.TapstatePrincipal;
import java.util.Objects;
import java.util.function.Supplier;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.core.context.SecurityContextHolder;

/** Binds a pre-verified Tapstate identity into Spring Security for in-process MVC dispatch. */
public final class TapstateSecurityContexts {

    private TapstateSecurityContexts() {
    }

    public static <T> T runAs(TapstatePrincipal principal, CredentialAuthentication original, Supplier<T> action) {
        Objects.requireNonNull(principal, "principal");
        Objects.requireNonNull(action, "action");
        SecurityContext previous = SecurityContextHolder.getContext();
        SecurityContext next = SecurityContextHolder.createEmptyContext();
        next.setAuthentication(new TapstateAuthentication(principal, original));
        SecurityContextHolder.setContext(next);
        try {
            return action.get();
        } finally {
            if (previous == null || previous.getAuthentication() == null) {
                SecurityContextHolder.clearContext();
            } else {
                SecurityContextHolder.setContext(previous);
            }
        }
    }
}
