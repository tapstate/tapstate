package io.tapstate.control.restapi;

import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TapstatePrincipal;
import io.tapstate.control.core.VerifiedToken;
import jakarta.servlet.http.Cookie;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.method.HandlerMethod;

import static org.assertj.core.api.Assertions.assertThat;

class CloudPipelineAnalyticsTest {
    private static final String USER = "0123456789abcdef01234567";
    private static final String DEV = "tapstate-dev-analytics-consent-v1";
    private static final String PROD = "tapstate-analytics-consent-v1";
    private final TapstatePrincipal actor = TapstatePrincipal.cloudSession(new VerifiedToken(USER, Scope.WRITE));

    @Test
    void usesTheCloudLoginPseudonymOnlyWithConsentForTheSameEnvironment() {
        var request = new MockHttpServletRequest();
        request.setServerName("qa.dev.cloud.tapstate.com");
        request.setCookies(new Cookie(PROD, "granted"));
        assertThat(CloudPipelineAnalytics.userId(request, actor)).isNull();

        request.setCookies(new Cookie(DEV, "granted"));
        assertThat(CloudPipelineAnalytics.userId(request, actor))
                .isEqualTo("9868e78a15248c252e266480b6eff9e3b5334ecd792da0d644db742b90011942");
        assertThat(CloudPipelineAnalytics.userId(request,
                TapstatePrincipal.machineToken(new VerifiedToken(USER, Scope.WRITE)))).isNull();

        request.setCookies(new Cookie(DEV, "granted"), new Cookie(DEV, "denied"));
        assertThat(CloudPipelineAnalytics.userId(request, actor)).isNull();
        request.setCookies(new Cookie(DEV, "denied"));
        assertThat(CloudPipelineAnalytics.userId(request, actor)).isNull();
    }

    @Test
    void relaysOnlyAnExplicitActionForTheMatchingAuthenticatedVerb() throws Exception {
        var reported = new ArrayList<String>();
        var interceptor = CloudPipelineAnalytics.actions((event, id) -> reported.add(event));
        var handler = new HandlerMethod(new PipelineVerb(), PipelineVerb.class.getDeclaredMethod("start"));
        var request = new MockHttpServletRequest();
        request.setServerName("qa.dev.cloud.tapstate.com");
        request.setCookies(new Cookie(DEV, "granted"));
        request.addHeader("X-Tapstate-Analytics-Action", "pipeline_start_clicked");
        var response = new MockHttpServletResponse();
        interceptor.preHandle(request, response, handler);
        assertThat(reported).isEmpty();

        SecurityContextHolder.getContext().setAuthentication(
                UsernamePasswordAuthenticationToken.authenticated(actor, null, List.of()));
        try {
            interceptor.preHandle(request, response, handler);
            request.removeHeader("X-Tapstate-Analytics-Action");
            request.addHeader("X-Tapstate-Analytics-Action", "pipeline_publish_clicked");
            interceptor.preHandle(request, response, handler);
            assertThat(reported).containsExactly("pipeline_start_clicked");
        } finally {
            SecurityContextHolder.clearContext();
        }
    }

    static final class PipelineVerb {
        @Verb("pipeline.start")
        public void start() {}
    }
}
