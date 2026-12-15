package io.tapstate.control.restapi;

import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TapstatePrincipal;
import io.tapstate.control.core.VerifiedToken;
import jakarta.servlet.http.Cookie;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import static org.assertj.core.api.Assertions.assertThat;

class CloudAnalyticsActorTest {
    private static final String VALID_USER_ID = "67f123456789abcdef012345";
    private static final TapstatePrincipal CLOUD_USER = TapstatePrincipal.cloudSession(
            new VerifiedToken(VALID_USER_ID, Scope.WRITE));

    @Test
    void returnsActorIdOnlyForConsentedCloudSessionOnManagedCloudHost() {
        var prod = request("demo.cloud.tapstate.com", new Cookie(CloudAnalyticsActor.PROD_CONSENT_COOKIE, "granted"));
        assertThat(CloudAnalyticsActor.resolve(prod, CLOUD_USER)).isEqualTo(VALID_USER_ID);

        var dev = request("demo.dev.cloud.tapstate.com", new Cookie(CloudAnalyticsActor.DEV_CONSENT_COOKIE, "granted"));
        assertThat(CloudAnalyticsActor.resolve(dev, CLOUD_USER)).isEqualTo(VALID_USER_ID);

        var wrongEnvCookie = request("demo.dev.cloud.tapstate.com",
                new Cookie(CloudAnalyticsActor.PROD_CONSENT_COOKIE, "granted"));
        assertThat(CloudAnalyticsActor.resolve(wrongEnvCookie, CLOUD_USER)).isNull();

        var denied = request("demo.cloud.tapstate.com", new Cookie(CloudAnalyticsActor.PROD_CONSENT_COOKIE, "denied"));
        assertThat(CloudAnalyticsActor.resolve(denied, CLOUD_USER)).isNull();

        var duplicated = request("demo.cloud.tapstate.com",
                new Cookie(CloudAnalyticsActor.PROD_CONSENT_COOKIE, "granted"),
                new Cookie(CloudAnalyticsActor.PROD_CONSENT_COOKIE, "granted"));
        assertThat(CloudAnalyticsActor.resolve(duplicated, CLOUD_USER)).isNull();

        var onPremHost = request("tapstate.internal.local",
                new Cookie(CloudAnalyticsActor.PROD_CONSENT_COOKIE, "granted"));
        assertThat(CloudAnalyticsActor.resolve(onPremHost, CLOUD_USER)).isNull();

        var humanJwt = TapstatePrincipal.humanJwt(new VerifiedToken(VALID_USER_ID, Scope.WRITE));
        assertThat(CloudAnalyticsActor.resolve(prod, humanJwt)).isNull();

        var machineToken = TapstatePrincipal.machineToken(new VerifiedToken(VALID_USER_ID, Scope.WRITE));
        assertThat(CloudAnalyticsActor.resolve(prod, machineToken)).isNull();

        var invalidSubject = TapstatePrincipal.cloudSession(new VerifiedToken("user@example.com", Scope.WRITE));
        assertThat(CloudAnalyticsActor.resolve(prod, invalidSubject)).isNull();
    }

    private static MockHttpServletRequest request(String serverName, Cookie... cookies) {
        var req = new MockHttpServletRequest();
        req.setServerName(serverName);
        if (cookies != null && cookies.length > 0) {
            req.setCookies(cookies);
        }
        return req;
    }
}
