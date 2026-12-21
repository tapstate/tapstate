package io.tapstate.control.restapi;

import io.tapstate.control.core.AuthenticationMode;
import io.tapstate.control.core.CloudAuthenticationService;
import io.tapstate.control.core.CloudClusterContextView;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ManagedAuthenticationContext;
import io.tapstate.core.common.TapstateException;
import jakarta.servlet.http.Cookie;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.mock.web.MockHttpServletRequest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class ClusterContextNativeContextTest {
    private static final CloudClusterContextView VIEW = new CloudClusterContextView(
            "org-1", "cluster-1", "Org", "Cluster", "region", "198.51.100.1", "DYNAMIC", "readonly@example.test", null);

    @Test
    void contextUsesReadOnlyProviderWithoutCallingFullPublicationCheck() {
        var nativeService = mock(CloudAuthenticationService.class);
        var fullService = mock(CloudAuthenticationService.class);
        var legacy = mock(CloudAuthenticationService.class);
        var readOnlyCalls = new AtomicInteger();
        var fullCalls = new AtomicInteger();
        var trailingChecks = new AtomicInteger();
        when(nativeService.clusterContextView("cookie")).thenReturn(Optional.of(VIEW));
        ManagedAuthenticationContext.Provider contexts = new ManagedAuthenticationContext.Provider() {
            @Override
            public ManagedAuthenticationContext current() {
                fullCalls.incrementAndGet();
                return new ManagedAuthenticationContext(fullService, () -> {
                    throw new AssertionError("read-only endpoint must not call current()");
                });
            }

            @Override
            public ManagedAuthenticationContext currentActive() {
                fullCalls.incrementAndGet();
                return new ManagedAuthenticationContext(fullService, () -> {
                    throw new AssertionError("read-only endpoint must not call currentActive()");
                });
            }

            @Override
            public ManagedAuthenticationContext currentReadOnly() {
                readOnlyCalls.incrementAndGet();
                return new ManagedAuthenticationContext(nativeService, trailingChecks::incrementAndGet);
            }
        };
        var response = controller(legacy, contexts).current(request());
        assertThat(response.getBody().clusterId()).isEqualTo("cluster-1");
        assertThat(response.getBody().userEmail()).isEqualTo("readonly@example.test");
        assertThat(readOnlyCalls).hasValue(1);
        assertThat(trailingChecks).hasValue(1);
        assertThat(fullCalls).hasValue(0);
        verifyNoInteractions(legacy, fullService);
    }

    @Test
    void replacingTheContextDuringClusterContextReadCannotPublishOrAdoptTheSuccessor() {
        var nativeService = mock(CloudAuthenticationService.class);
        var legacy = mock(CloudAuthenticationService.class);
        var successor = mock(CloudAuthenticationService.class);
        var live = new AtomicBoolean(true);
        var captures = new AtomicInteger();
        var selected = new AtomicReference<>(new ManagedAuthenticationContext(nativeService, () -> {
            if (!live.get()) {
                throw new TapstateException(ControlError.UNAUTHENTICATED, Map.of(), null);
            }
        }));
        when(nativeService.clusterContextView("cookie")).thenAnswer(ignored -> {
            live.set(false);
            selected.set(new ManagedAuthenticationContext(successor, () -> {}));
            return Optional.of(VIEW);
        });
        var controller = controller(legacy, () -> {
            captures.incrementAndGet();
            return selected.get();
        });
        assertThatThrownBy(() -> controller.current(request()))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ControlError.UNAUTHENTICATED));
        assertThat(captures).hasValue(1);
        verifyNoInteractions(legacy, successor);
    }

    @Test
    void anUnavailableNativeAndLegacyContextThrowsUnavailable() {
        var controller = controller(null, () -> null);
        assertThatThrownBy(() -> controller.current(request()))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(CloudAuthenticationService.unavailable().code()));
    }

    private static ClusterContextController controller(
            CloudAuthenticationService legacy, ManagedAuthenticationContext.Provider contexts) {
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("mode", AuthenticationMode.CLOUD);
        if (legacy != null) {
            beans.registerSingleton("legacy", legacy);
        }
        beans.registerSingleton("native", contexts);
        return new ClusterContextController(
                beans.getBeanProvider(AuthenticationMode.class),
                beans.getBeanProvider(CloudAuthenticationService.class),
                beans.getBeanProvider(ManagedAuthenticationContext.Provider.class));
    }

    private static MockHttpServletRequest request() {
        var request = new MockHttpServletRequest();
        request.setCookies(new Cookie(CloudSessionCookies.NAME, "cookie"));
        return request;
    }
}
