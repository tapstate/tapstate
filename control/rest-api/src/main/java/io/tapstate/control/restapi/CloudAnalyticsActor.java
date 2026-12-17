package io.tapstate.control.restapi;

import io.tapstate.control.core.AnalyticsContext;
import io.tapstate.control.core.CredentialType;
import io.tapstate.control.core.TapstatePrincipal;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Locale;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;

/** Extracts a consented Cloud user's actor id on managed Cloud cluster hosts, or null otherwise. */
final class CloudAnalyticsActor {
    static final String PROD_CONSENT_COOKIE = "tapstate-analytics-consent-v1";
    static final String DEV_CONSENT_COOKIE = "tapstate-dev-analytics-consent-v1";
    private static final String CLOUD_HOST_SUFFIX = ".cloud.tapstate.com";
    private static final String DEV_CLOUD_HOST_SUFFIX = ".dev.cloud.tapstate.com";

    private CloudAnalyticsActor() {}

    static String resolve(HttpServletRequest request) {
        Authentication authentication = SecurityContextHolder.getContext().getAuthentication();
        TapstatePrincipal principal = authentication != null && authentication.getPrincipal() instanceof TapstatePrincipal value
                ? value : null;
        return resolve(request, principal);
    }

    static String resolve(HttpServletRequest request, TapstatePrincipal principal) {
        if (request == null || principal == null || principal.credentialType() != CredentialType.CLOUD_SESSION) {
            return null;
        }
        String actorId = AnalyticsContext.sanitizeActorId(principal.subject());
        if (actorId == null) {
            return null;
        }
        return consentGranted(request.getServerName(), request.getCookies()) ? actorId : null;
    }

    static boolean consentGranted(String serverName, Cookie[] cookies) {
        if (serverName == null || cookies == null || cookies.length == 0) {
            return false;
        }
        String host = serverName.trim().toLowerCase(Locale.ROOT);
        while (host.endsWith(".")) {
            host = host.substring(0, host.length() - 1);
        }
        if (!host.endsWith(CLOUD_HOST_SUFFIX)) {
            return false;
        }
        String expectedCookie = host.endsWith(DEV_CLOUD_HOST_SUFFIX) ? DEV_CONSENT_COOKIE : PROD_CONSENT_COOKIE;
        int matched = 0;
        String value = null;
        for (Cookie cookie : cookies) {
            if (cookie != null && expectedCookie.equals(cookie.getName())) {
                matched++;
                value = cookie.getValue();
            }
        }
        return matched == 1 && "granted".equals(value);
    }
}
