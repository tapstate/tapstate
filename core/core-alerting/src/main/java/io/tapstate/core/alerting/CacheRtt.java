package io.tapstate.core.alerting;

import java.time.Duration;

/** Timing and catalog contract for the background CACHE round-trip measurement. */
public final class CacheRtt {
    public static final String TYPE = "cluster.cache-rtt-high";
    public static final String DEFAULT_RULE_ID = "builtin-" + TYPE;
    public static final String WARNING = "warning-ms";
    public static final String MAJOR = "major-ms";
    public static final Duration INTERVAL = Duration.ofMinutes(5);
    public static final Duration MAX_GAP = Duration.ofMinutes(7);
    public static final Duration MAX_AGE = Duration.ofMinutes(15);

    private CacheRtt() { }
}
