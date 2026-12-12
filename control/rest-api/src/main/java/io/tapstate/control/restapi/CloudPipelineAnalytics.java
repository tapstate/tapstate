package io.tapstate.control.restapi;

import io.tapstate.control.core.CredentialType;
import io.tapstate.control.core.TapstatePrincipal;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.regex.Pattern;

/** Reads the browser's choice and derives the same pseudonym as the Cloud login response. */
public final class CloudPipelineAnalytics {
    private static final String ACTION_HEADER = "X-Tapstate-Analytics-Action";
    private static final Map<String, String> ACTIONS = Map.of(
            "connection.test", "data_source_connection_clicked",
            "pipeline-draft.publish", "pipeline_publish_clicked",
            "pipeline.start", "pipeline_start_clicked");
    private static final Pattern CLOUD_USER = Pattern.compile("[a-f0-9]{24}");
    private static final byte[] NAMESPACE = "tapstate-cloud-analytics:v1:".getBytes(StandardCharsets.US_ASCII);

    private CloudPipelineAnalytics() {}

    public static HandlerInterceptor actions(BiConsumer<String, String> report) {
        return new HandlerInterceptor() {
            @Override
            public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
                String action = request.getHeader(ACTION_HEADER);
                if (!(handler instanceof HandlerMethod method) || action == null) return true;
                Verb verb = method.getMethodAnnotation(Verb.class);
                if (verb == null || !action.equals(ACTIONS.get(verb.value()))) return true;
                var authentication = SecurityContextHolder.getContext().getAuthentication();
                if (authentication != null && authentication.getPrincipal() instanceof TapstatePrincipal principal) {
                    String userId = userId(request, principal);
                    if (userId != null) report.accept(action, userId);
                }
                return true;
            }
        };
    }

    static String userId(HttpServletRequest request) {
        return userId(request, AuthenticatedCaller.principal());
    }

    static String userId(HttpServletRequest request, TapstatePrincipal principal) {
        if (principal.credentialType() != CredentialType.CLOUD_SESSION
                || !CLOUD_USER.matcher(principal.subject()).matches()
                || !consented(request.getServerName(), request.getCookies())) {
            return null;
        }
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            digest.update(NAMESPACE);
            return HexFormat.of().formatHex(digest.digest(HexFormat.of().parseHex(principal.subject())));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    private static boolean consented(String host, Cookie[] cookies) {
        if (cookies == null || !host.endsWith(".cloud.tapstate.com")) return false;
        String name = host.endsWith(".dev.cloud.tapstate.com") ? "tapstate-dev-analytics-consent-v1"
                : "tapstate-analytics-consent-v1";
        var consent = Arrays.stream(cookies).filter(cookie -> name.equals(cookie.getName())).toList();
        return consent.size() == 1 && "granted".equals(consent.getFirst().getValue());
    }
}
