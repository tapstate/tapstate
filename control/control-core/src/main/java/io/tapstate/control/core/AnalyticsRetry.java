package io.tapstate.control.core;

import java.util.Objects;
import java.util.UUID;

/** Optional anonymous correlation supplied by the client for an explicit retry. */
public record AnalyticsRetry(UUID operationId, int retryCount) {
    public AnalyticsRetry {
        Objects.requireNonNull(operationId, "operationId");
        if (operationId.version() != 4 || operationId.variant() != 2 || retryCount < 0) {
            throw new IllegalArgumentException("invalid analytics retry");
        }
    }
}
