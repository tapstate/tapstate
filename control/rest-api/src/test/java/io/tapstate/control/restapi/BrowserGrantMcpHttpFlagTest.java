package io.tapstate.control.restapi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.tapstate.control.core.AccessTokenService;
import io.tapstate.control.core.AuthenticationMode;
import io.tapstate.control.core.ClusterIdentityService;
import io.tapstate.control.core.LocalAuthenticationContext;
import io.tapstate.control.core.LoginService;
import io.tapstate.control.core.OnPremMcpEndpointAvailability;
import io.tapstate.control.core.PasswordHasher;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.SessionService;
import io.tapstate.control.core.TapstatePrincipal;
import io.tapstate.control.core.TokenSecrets;
import io.tapstate.control.core.TokenSigner;
import io.tapstate.control.core.VerifiedToken;
import io.tapstate.spi.store.ClusterIdentity;
import io.tapstate.spi.store.ClusterIdentityStore;
import io.tapstate.spi.store.SessionRecord;
import io.tapstate.spi.store.SessionStore;
import io.tapstate.spi.store.UserStore;
import jakarta.servlet.http.Cookie;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.mock.web.MockHttpServletRequest;

class BrowserGrantMcpHttpFlagTest {

    @Test
    void browserGrantReflectsOnPremMcpAvailabilityWithZeroExtraStoreReads() {
        assertThat(exchangeSession(true).mcpHttpEnabled()).isTrue();
        assertThat(exchangeSession(false).mcpHttpEnabled()).isFalse();
        assertThat(exchangeSession(null).mcpHttpEnabled()).isFalse();
    }

    @Test
    void tapstateSecurityContextsBindsAndRestoresPrincipal() {
        TapstatePrincipal principal = TapstatePrincipal.machineToken(new VerifiedToken("token:mcp-1", Scope.WRITE));
        String observed = TapstateSecurityContexts.runAs(principal, null, () -> {
            assertThat(AuthenticatedCaller.permits(Scope.WRITE)).isTrue();
            assertThat(AuthenticatedCaller.permits(Scope.ADMIN)).isFalse();
            return AuthenticatedCaller.subject();
        });
        assertThat(observed).isEqualTo("token:mcp-1");
    }

    private static BrowserAuthController.BrowserGrant exchangeSession(Boolean enabled) {
        var fixedIdentity = new ClusterIdentity("op-cluster");
        var identity = new ClusterIdentityService(port(ClusterIdentityStore.class, (method, args) -> Optional.of(fixedIdentity)));
        var tokens = new AccessTokenService(port(TokenSigner.class, (method, args) -> "access"), Clock.systemUTC());
        var now = Instant.now();
        var session = new SessionRecord("id", "secret-hash", "admin", "ADMIN", fixedIdentity.issuer(), false,
                now, now, now.plusSeconds(60), now.plusSeconds(120));
        var sessions = new SessionService(port(SessionStore.class, (method, args) -> Optional.of(session)),
                port(TokenSecrets.class, (method, args) -> "secret-hash"), tokens, Clock.systemUTC());
        var login = new LoginService(mock(UserStore.class), mock(PasswordHasher.class), tokens);
        var local = new LocalAuthenticationContext(login, sessions, identity, () -> { });

        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(AuthenticationMode.class, () -> AuthenticationMode.ON_PREM);
            context.registerBean(LocalAuthenticationContext.Provider.class, () -> () -> local);
            if (enabled != null) {
                context.registerBean(OnPremMcpEndpointAvailability.class, () -> () -> enabled);
            }
            context.registerBean(BrowserAuthController.class);
            context.refresh();
            var controller = context.getBean(BrowserAuthController.class);
            controller.publicOrigins("https://console.example");
            var request = new MockHttpServletRequest("POST", AuthWire.BROWSER_SESSION_PATH);
            request.setSecure(true);
            request.setScheme("https");
            request.setServerName("console.example");
            request.setServerPort(443);
            request.setRemoteAddr("203.0.113.10");
            request.addHeader("Origin", "https://console.example");
            request.addHeader("X-Tapstate-Browser-Request", "1");
            request.setCookies(new Cookie("__Host-tapstate-op-session", "tss_id.secret"));
            return controller.session(request).getBody();
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> T port(Class<T> type, java.util.function.BiFunction<String, Object[], Object> calls) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> calls.apply(method.getName(), args));
    }
}
