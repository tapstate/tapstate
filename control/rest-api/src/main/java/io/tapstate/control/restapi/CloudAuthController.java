package io.tapstate.control.restapi;

import io.tapstate.control.core.AuthenticationMode;
import io.tapstate.control.core.CloudAuthenticationService;
import io.tapstate.control.core.CloudSessionCallbackVerifier;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ManagedAuthenticationContext;
import io.tapstate.core.common.TapstateException;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;

import java.net.URI;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;

/** Managed login and the separately authenticated back-channel invalidation surface. */
@Controller
class CloudAuthController {

    static final String EXCHANGE_PATH = "/auth/exchange";
    static final String INVALIDATE_PATH = "/auth/invalidate-session";
    private static final int MAX_JTI_LENGTH = 512;
    private static final int MAX_TIMESTAMP_LENGTH = 32;
    private static final int MAX_NONCE_LENGTH = 256;
    private static final int MAX_SIGNATURE_LENGTH = 2048;

    private final AuthenticationMode mode;
    private final ObjectProvider<CloudAuthenticationService> authentication;
    private final ObjectProvider<CloudSessionCallbackVerifier> callbacks;
    private final ObjectProvider<ManagedAuthenticationContext.Provider> contexts;

    CloudAuthController(ObjectProvider<AuthenticationMode> modes,
            ObjectProvider<CloudAuthenticationService> authentication,
            ObjectProvider<CloudSessionCallbackVerifier> callbacks) {
        this(modes, authentication, callbacks, null);
    }

    @org.springframework.beans.factory.annotation.Autowired
    CloudAuthController(ObjectProvider<AuthenticationMode> modes,
            ObjectProvider<CloudAuthenticationService> authentication,
            ObjectProvider<CloudSessionCallbackVerifier> callbacks,
            ObjectProvider<ManagedAuthenticationContext.Provider> contexts) {
        mode = modes.getIfAvailable(() -> AuthenticationMode.ON_PREM);
        this.authentication = authentication;
        this.callbacks = callbacks;
        this.contexts = contexts;
    }

    ResponseEntity<Void> exchange(HttpServletRequest request, String code) {
        return exchange(request, code, null);
    }

    @GetMapping(EXCHANGE_PATH)
    ResponseEntity<Void> exchange(HttpServletRequest request,
            @RequestParam(name = "code", required = false) String code,
            @RequestParam(name = "next", required = false) String next) {
        var original = requireCloud(); original.requireActive().run();
        var session = original.service().exchangeCode(code, requestAudience(request));
        original.requireActive().run();
        return ResponseEntity.status(302).location(ExchangeRedirectTarget.resolve(next))
                .header(HttpHeaders.SET_COOKIE, CloudSessionCookies.set(session.token(), session.cookieMaxAge()))
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .header("Referrer-Policy", "no-referrer").build();
    }

    @PostMapping(INVALIDATE_PATH)
    ResponseEntity<Void> invalidate(HttpServletRequest request,
            @RequestParam(name = "jti", required = false) String jti,
            @RequestParam(name = "ts", required = false) String timestamp,
            @RequestParam(name = "nonce", required = false) String nonce,
            @RequestParam(name = "sign", required = false) String signature) {
        var original = requireCloud(); original.requireActive().run();
        CloudAuthenticationService service = original.service();
        CloudSessionCallbackVerifier verifier = callbacks.getIfAvailable();
        if (verifier == null) {
            throw CloudAuthenticationService.unavailable();
        }
        if (!bounded(jti, MAX_JTI_LENGTH)
                || !bounded(timestamp, MAX_TIMESTAMP_LENGTH)
                || !bounded(nonce, MAX_NONCE_LENGTH)
                || !bounded(signature, MAX_SIGNATURE_LENGTH)) {
            throw malformed();
        }
        // The provider signs exactly POST|ts|nonce|jti and sends an empty body. The SDK adapter owns
        // signature/JWKS details; this controller only preserves the signed fields without inventing
        // a second callback format or accepting a user credential as proof.
        if (!service.authorizeCallback(verifier, request.getMethod(), timestamp, nonce, jti, signature)) {
            throw new TapstateException(ControlError.UNAUTHENTICATED, Map.of(), null);
        }
        original.requireActive().run();
        service.invalidateJwt(jti);
        original.requireActive().run();
        return ResponseEntity.noContent().header(HttpHeaders.CACHE_CONTROL, "no-store").build();
    }

    private ManagedAuthenticationContext requireCloud() {
        if (mode != AuthenticationMode.CLOUD) {
            throw new TapstateException(ControlError.AUTH_MODE_UNAVAILABLE, Map.of("mode", "on-prem"), null);
        }
        var provider = contexts == null ? null : contexts.getIfAvailable();
        if (provider != null) return provider.current();
        CloudAuthenticationService service = authentication.getIfAvailable();
        if (service == null) {
            throw CloudAuthenticationService.unavailable();
        }
        return new ManagedAuthenticationContext(service, () -> {});
    }

    private static TapstateException malformed() {
        return new TapstateException(ControlError.MALFORMED_REQUEST,
                Map.of("reason", "valid jti, ts, nonce, and sign callback parameters are required"), null);
    }

    private static boolean bounded(String value, int maximumLength) {
        return value != null && !value.isBlank() && value.length() <= maximumLength;
    }

    private static String requestAudience(HttpServletRequest request) {
        // The deployment proxy owns the Host allow-list. Forwarded headers are not audience inputs.
        var hosts = Collections.list(request.getHeaders(HttpHeaders.HOST));
        if (hosts.size() != 1) throw malformedHost();
        String authority = hosts.getFirst();
        if (authority == null || authority.isEmpty() || authority.length() > 260
                || !authority.matches("[A-Za-z0-9.\\-:\\[\\]]+")) {
            throw malformedHost();
        }
        URI uri;
        try {
            uri = URI.create("http://" + authority);
        } catch (IllegalArgumentException invalid) {
            throw malformedHost();
        }
        String host = uri.getHost();
        if (host == null || uri.getRawUserInfo() != null || !authority.equals(uri.getRawAuthority())
                || !uri.getRawPath().isEmpty() || uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw malformedHost();
        }
        String port = authority.substring(host.length());
        if (!port.isEmpty() && (!port.matches(":[0-9]{1,5}") || uri.getPort() < 1 || uri.getPort() > 65535)) {
            throw malformedHost();
        }
        host = host.toLowerCase(Locale.ROOT);
        if (!host.startsWith("[")) {
            if (host.endsWith(".")) host = host.substring(0, host.length() - 1);
            if (host.isEmpty() || host.length() > 253) throw malformedHost();
            for (String label : host.split("\\.", -1)) {
                if (!label.matches("[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")) throw malformedHost();
            }
        }
        return host;
    }

    private static TapstateException malformedHost() {
        return new TapstateException(ControlError.MALFORMED_REQUEST,
                Map.of("reason", "a single valid Host header is required"), null);
    }
}
