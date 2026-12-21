package io.tapstate.core.alerting;

import java.math.BigDecimal;
import java.util.List;
import java.util.Set;

/** The built-in type descriptions. Actual provider capabilities must be supplied separately. */
public final class BuiltinAlarmTypes {
    public static final String SRS_LOG_GAP = "srs.log-gap";
    public static final String ENGINE_UNAVAILABLE = "cluster.engine-unavailable";
    public static final String VALIDATION_FAILED = "validation.failed";
    public static final String VALIDATION_SUCCEEDED = "validation.succeeded";
    private static final String RETIRED_NODE_UNAVAILABLE = "cluster.node-unavailable";

    private BuiltinAlarmTypes() { }

    /** A known retired type is still recognizable in historical configuration and delivery records. */
    public static boolean retired(String typeId) {
        return RETIRED_NODE_UNAVAILABLE.equals(typeId);
    }
    public static AlarmTypeCatalog catalog() {
        return new AlarmTypeCatalog(List.of(
                state("pipeline.failed", "pipeline", "pipeline-lifecycle", "condition", AlarmSeverity.MAJOR),
                new AlarmTypeCatalog.Type("pipeline.observation-stale", 1, AlarmTypeCatalog.Kind.STATEFUL, Set.of("pipeline"),
                        "pipeline-observations", "freshness", List.of(seconds("max-age", 5, 3600, 120),
                        seconds("startup-grace", 0, 3600, 120)), AlarmSeverity.WARNING, true,
                        "pipeline.observation-stale.condition", "pipeline.observation-stale.recovery", "pipeline.observation-stale.guidance"),
                state("source.connection-failed", "source", "source-operational-health", "condition", AlarmSeverity.MAJOR),
                state("cluster.storage-unavailable", "cluster-storage", "cluster-storage-health", "condition", AlarmSeverity.CRITICAL),
                new AlarmTypeCatalog.Type(CacheRtt.TYPE, 1, AlarmTypeCatalog.Kind.STATEFUL, Set.of("cluster-storage"),
                        "cluster-cache-rtt", "condition", List.of(milliseconds(CacheRtt.WARNING, 5),
                        milliseconds(CacheRtt.MAJOR, 20), seconds("trigger-for", 0, 3600, 900),
                        seconds("resolve-for", 0, 3600, 900)), AlarmSeverity.WARNING, true,
                        CacheRtt.TYPE + ".condition", CacheRtt.TYPE + ".recovery", CacheRtt.TYPE + ".guidance"),
                state("cluster.config-structure-drift", "cluster", "cluster-structure-inspection", "condition", AlarmSeverity.MAJOR),
                state("cluster.cache-structure-drift", "cluster", "cluster-structure-inspection", "condition", AlarmSeverity.MAJOR),
                state(SRS_LOG_GAP, "srs-log", "srs-log-integrity", "condition", AlarmSeverity.MAJOR),
                state(ENGINE_UNAVAILABLE, "cluster-node", "node-engine-health", "condition", AlarmSeverity.MAJOR),
                state(VALIDATION_FAILED, "validation-task", "validation-run-health", "condition", AlarmSeverity.MAJOR),
                new AlarmTypeCatalog.Type(VALIDATION_SUCCEEDED,1,AlarmTypeCatalog.Kind.EVENT,Set.of("validation-task"),
                        "validation-run-health","event",List.of(),AlarmSeverity.INDETERMINATE,false,
                        "validation.succeeded.condition",null,"validation.succeeded.guidance")));
    }
    private static AlarmTypeCatalog.Type state(String id, String resource, String provider, String evaluator, AlarmSeverity severity) {
        return new AlarmTypeCatalog.Type(id, 1, AlarmTypeCatalog.Kind.STATEFUL, Set.of(resource), provider, evaluator,
                List.of(seconds("trigger-for", 0, 3600, 0), seconds("resolve-for", 0, 3600, 0)), severity, true,
                id + ".condition", id + ".recovery", id + ".guidance");
    }
    private static AlarmTypeCatalog.Parameter seconds(String name, int min, int max, int defaultValue) {
        return new AlarmTypeCatalog.Parameter(name, AlarmTypeCatalog.ParameterKind.DURATION_SECONDS, "s",
                BigDecimal.valueOf(min), BigDecimal.valueOf(max), BigDecimal.valueOf(defaultValue));
    }

    private static AlarmTypeCatalog.Parameter milliseconds(String name, int defaultValue) {
        return new AlarmTypeCatalog.Parameter(name, AlarmTypeCatalog.ParameterKind.DECIMAL, "ms",
                BigDecimal.ZERO, BigDecimal.valueOf(2000), BigDecimal.valueOf(defaultValue));
    }
}
