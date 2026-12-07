package io.tapstate.control.restapi;

import io.tapstate.control.core.AnalyticsRetry;
import jakarta.servlet.http.HttpServletRequest;
import java.util.UUID;

final class AnalyticsRetryHeaders {
    private AnalyticsRetryHeaders() {}

    static AnalyticsRetry read(HttpServletRequest request) {
        String operation = request.getHeader("X-Tapstate-Analytics-Operation-Id");
        String count = request.getHeader("X-Tapstate-Analytics-Retry-Count");
        if (operation == null || operation.length() != 36 || count == null
                || count.isEmpty() || count.length() > 10
                || !count.chars().allMatch(c -> c >= '0' && c <= '9')) return null;
        try {
            UUID id = UUID.fromString(operation);
            return operation.equals(id.toString()) ? new AnalyticsRetry(id, Integer.parseInt(count)) : null;
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }
}
