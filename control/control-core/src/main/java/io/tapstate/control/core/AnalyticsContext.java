package io.tapstate.control.core;

import io.tapstate.spi.store.PipelineRunAttempt;

/** Optional retry correlation and consented actor identity for a product analytics outcome. */
public record AnalyticsContext(AnalyticsRetry retry, String actorId) {
    public AnalyticsContext {
        actorId = sanitizeActorId(actorId);
    }

    public static AnalyticsContext of(AnalyticsRetry retry, String actorId) {
        String validActor = sanitizeActorId(actorId);
        return retry == null && validActor == null ? null : new AnalyticsContext(retry, validActor);
    }

    public static String sanitizeActorId(String value) {
        return PipelineRunAttempt.sanitizeActorId(value);
    }
}
