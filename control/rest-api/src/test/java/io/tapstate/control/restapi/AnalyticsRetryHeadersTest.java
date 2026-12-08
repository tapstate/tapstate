package io.tapstate.control.restapi;

import io.tapstate.control.core.AnalyticsRetry;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import static org.assertj.core.api.Assertions.assertThat;

class AnalyticsRetryHeadersTest {
    @Test void acceptsOnlyCanonicalAnonymousCorrelation() {
        var operation = UUID.randomUUID();
        assertThat(AnalyticsRetryHeaders.read(request(operation.toString(), "1")))
                .isEqualTo(new AnalyticsRetry(operation, 1));
        assertThat(AnalyticsRetryHeaders.read(request(operation.toString(), "2147483648"))).isNull();
        assertThat(AnalyticsRetryHeaders.read(request(operation.toString(), "-1"))).isNull();
        assertThat(AnalyticsRetryHeaders.read(request("user@example.invalid", "1"))).isNull();
        assertThat(AnalyticsRetryHeaders.read(request("12345678-1234-1234-8123-123456789012", "1"))).isNull();
        assertThat(AnalyticsRetryHeaders.read(new MockHttpServletRequest())).isNull();
    }

    private static MockHttpServletRequest request(String operation, String retries) {
        var request = new MockHttpServletRequest();
        request.addHeader("X-Tapstate-Analytics-Operation-Id", operation);
        request.addHeader("X-Tapstate-Analytics-Retry-Count", retries);
        return request;
    }
}
