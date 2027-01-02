package io.tapstate.core.common;

import java.util.List;
import java.util.Set;

/** Shared diagnostic identities retain their owners' existing behavioral contracts. */
public final class IoErrorDefinitions {
    private static final ProductErrorDefinitionSet DEFINITIONS = new ProductErrorDefinitionSet(ProductErrorModule.IO);
    private static final String PIPELINE = "pipeline";
    private static final String BYTES = "bytes";

    public static final ProductErrorDefinition STORE_UNAVAILABLE =
            DEFINITIONS.define(1, Severity.ERROR, Set.of("detail"));
    public static final ProductErrorDefinition STORE_QUOTA_EXCEEDED =
            DEFINITIONS.define(2, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition STORE_UNAUTHORIZED =
            DEFINITIONS.define(3, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition DOCUMENT_UNREADABLE =
            DEFINITIONS.define(4, Severity.ERROR, Set.of("id", "field"));
    public static final ProductErrorDefinition CONNECTOR_ARTIFACT_CLEANUP_UNCONFIRMED =
            DEFINITIONS.define(5, Severity.ERROR, Set.of("hash", "upload"));
    public static final ProductErrorDefinition DOCUMENT_INVALID =
            DEFINITIONS.define(6, Severity.ERROR, Set.of("id", "field"));
    public static final ProductErrorDefinition SCHEMA_READ_CONTENTION =
            DEFINITIONS.define(7, Severity.ERROR, Set.of("connectionId"));
    public static final ProductErrorDefinition SCHEMA_WRITE_CONTENTION =
            DEFINITIONS.define(8, Severity.ERROR, Set.of("connectionId"));
    public static final ProductErrorDefinition WORKLOAD_CLAIM_FENCED =
            DEFINITIONS.define(9, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition SINK_WRITER_PROGRESS_AMBIGUOUS =
            DEFINITIONS.define(10, Severity.ERROR, Set.of(PIPELINE));
    public static final ProductErrorDefinition NOTE_WRITE_CONFLICT =
            DEFINITIONS.define(11, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition REQUIRED_DEAD_LETTER_FENCED =
            DEFINITIONS.define(12, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition REQUIRED_DEAD_LETTER_CONFLICT =
            DEFINITIONS.define(13, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition CACHE_AUTH_FENCED =
            DEFINITIONS.define(14, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition PIPELINE_INTENT_FENCED =
            DEFINITIONS.define(15, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition PIPELINE_STATE_REBUILD_REQUIRED =
            DEFINITIONS.define(16, Severity.ERROR, Set.of(PIPELINE));
    public static final ProductErrorDefinition CAPTURE_STATE_REBUILD_REQUIRED =
            DEFINITIONS.define(17, Severity.ERROR, Set.of("capture"));
    public static final ProductErrorDefinition CACHE_BUSINESS_FENCED =
            DEFINITIONS.define(18, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition SRS_EVENT_MODEL_UNAVAILABLE =
            DEFINITIONS.define(19, Severity.ERROR, Set.of("ring", "epoch", "version"));
    public static final ProductErrorDefinition SRS_CONSUMER_UNAVAILABLE =
            DEFINITIONS.define(20, Severity.ERROR, Set.of("chain"));
    public static final ProductErrorDefinition SRS_CHECKPOINT_UNPROVEN =
            DEFINITIONS.define(21, Severity.ERROR, Set.of("chain"));
    public static final ProductErrorDefinition SRS_MODEL_UNAVAILABLE =
            DEFINITIONS.define(22, Severity.ERROR, Set.of("chain", "table", "version"));
    public static final ProductErrorDefinition SRS_MODEL_CAPACITY =
            DEFINITIONS.define(23, Severity.ERROR, Set.of("chain", BYTES));
    public static final ProductErrorDefinition SRS_FULL_PREPARATION_CAPACITY =
            DEFINITIONS.define(24, Severity.ERROR, Set.of("chain", BYTES));
    public static final ProductErrorDefinition SRS_FULL_PREPARATION_UNPROVEN =
            DEFINITIONS.define(25, Severity.ERROR, Set.of("chain"));
    public static final ProductErrorDefinition SRS_POSITION_MODEL_UNPROVEN =
            DEFINITIONS.define(26, Severity.ERROR, Set.of("chain"));
    public static final ProductErrorDefinition SRS_MODEL_CONFLICT =
            DEFINITIONS.define(27, Severity.ERROR, Set.of("chain", "table", "version"));
    public static final ProductErrorDefinition NOTE_ORIGIN_MISMATCH =
            DEFINITIONS.define(28, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition NOTE_REFERENCED =
            DEFINITIONS.define(29, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition NOTE_SCOPE_UNAVAILABLE =
            DEFINITIONS.define(30, Severity.ERROR, Set.of());
    public static final ProductErrorDefinition SRS_PROGRESS_UNPROVEN =
            DEFINITIONS.define(31, Severity.ERROR, Set.of(PIPELINE));
    public static final ProductErrorDefinition DIRECT_CHANNEL_UNAVAILABLE =
            DEFINITIONS.define(32, Severity.ERROR, Set.of("channel"));
    public static final ProductErrorDefinition PIPELINE_CAPTURE_IDENTITY_UNPROVEN =
            DEFINITIONS.define(33, Severity.ERROR, Set.of(PIPELINE));
    public static final ProductErrorDefinition PIPELINE_TABLE_SELECTION_REBUILD_REQUIRED =
            DEFINITIONS.define(34, Severity.ERROR, Set.of(PIPELINE, "tables"));
    public static final ProductErrorDefinition CONFIGURATION_IMPORT_REFUSED =
            DEFINITIONS.define(35, Severity.ERROR, Set.of("reason"));
    public static final ProductErrorDefinition CONFIGURATION_IMPORT_LIMIT =
            DEFINITIONS.define(36, Severity.ERROR, Set.of("limit"));
    public static final ProductErrorDefinition DOCUMENT_TOO_LARGE =
            DEFINITIONS.define(37, Severity.ERROR, Set.of("id"));
    public static final ProductErrorDefinition SINK_MODEL_CAPACITY =
            DEFINITIONS.define(38, Severity.ERROR, Set.of(PIPELINE, "target", BYTES, "limit"));
    public static final ProductErrorDefinition CONNECTOR_UPLOAD_UNSETTLED =
            DEFINITIONS.define(39, Severity.ERROR, Set.of("hash", "attempt"));
    public static final ProductErrorDefinition SOURCE_IDENTITY_UNAVAILABLE =
            DEFINITIONS.define(40, Severity.ERROR, Set.of("id"));
    public static final ProductErrorDefinition SOURCE_IDENTITY_EXHAUSTED =
            DEFINITIONS.define(41, Severity.ERROR, Set.of("id"));
    public static final ProductErrorDefinition PIPELINE_COMMIT_OUTCOME_UNKNOWN =
            DEFINITIONS.define(42, Severity.ERROR, Set.of(PIPELINE));

    public static final ProductErrorDefinition KEY_MOVE_RECOVERY_UNCERTAIN =
            DEFINITIONS.define(43, Severity.ERROR, Set.of(PIPELINE));

    public static final ProductErrorDefinition KEY_MOVE_NOT_INSTALLED =
            DEFINITIONS.define(44, Severity.ERROR, Set.of(PIPELINE));

    public static final ProductErrorDefinition PIPELINE_CLEAR_UNPROVEN =
            DEFINITIONS.define(45, Severity.ERROR, Set.of(PIPELINE));

    public static final ProductErrorDefinition SHARED_CAPTURE_SETTINGS_CONFLICT =
            DEFINITIONS.define(46, Severity.ERROR, Set.of("source", "capture", "pipelines"));

    public static final ProductErrorDefinition CLEARED_PIPELINE_START_VERSION_CONFLICT =
            DEFINITIONS.define(47, Severity.ERROR, Set.of(PIPELINE, "requested", "latest"));

    public static final ProductErrorDefinition CLEARING_PIPELINE_INPUT_CONFLICT =
            DEFINITIONS.define(48, Severity.ERROR, Set.of(PIPELINE, "id"));

    public static final ProductErrorDefinition SHARED_CDC_START_CHECKPOINT_UNPROVEN =
            DEFINITIONS.define(49, Severity.ERROR, Set.of("chain"));
    public static final ProductErrorDefinition SRS_TO_DIRECT_UNPROVEN =
            DEFINITIONS.define(68, Severity.ERROR, Set.of(PIPELINE, "source", "reason"));
    public static final ProductErrorDefinition DIRECT_TO_SRS_WINDOW_EXPIRED =
            DEFINITIONS.define(69, Severity.ERROR, Set.of(PIPELINE, "source", "table", "sequence", "firstRetained"));
    public static final ProductErrorDefinition SRS_REPLICA_IN_USE =
            DEFINITIONS.define(52, Severity.ERROR, Set.of("source", "table", "pipelines"));
    public static final ProductErrorDefinition SRS_LOG_HAS_RUNNING_CONSUMERS =
            DEFINITIONS.define(53, Severity.ERROR, Set.of("source", "pipelines"));
    public static final ProductErrorDefinition SRS_REPLICA_IMAGE_UNPROVEN =
            DEFINITIONS.define(54, Severity.ERROR, Set.of("source", "table"));
    public static final ProductErrorDefinition SRS_REPLICA_KEY_REQUIRED =
            DEFINITIONS.define(55, Severity.ERROR, Set.of("source", "table"));
    public static final ProductErrorDefinition SRS_SOURCE_LOG_DISABLED =
            DEFINITIONS.define(56, Severity.ERROR, Set.of(PIPELINE, "source"));
    public static final ProductErrorDefinition SRS_REPLICA_EVENT_UNPROVEN =
            DEFINITIONS.define(57, Severity.ERROR, Set.of("source", "table", "sequence", "reason"));
    public static final ProductErrorDefinition SRS_TO_DIRECT_SOURCE_WINDOW_EXPIRED =
            DEFINITIONS.define(58, Severity.ERROR, Set.of(PIPELINE, "source", "node"));
    public static final ProductErrorDefinition DIRECT_SOURCE_WINDOW_EXPIRED =
            DEFINITIONS.define(59, Severity.ERROR, Set.of(PIPELINE, "source", "node"));
    public static final ProductErrorDefinition SRS_REPLICA_UPDATE_KEY_UNPROVEN =
            DEFINITIONS.define(60, Severity.ERROR, Set.of("source", "table", "sequence", "fields"));
    public static final ProductErrorDefinition SRS_REPLICA_UPDATE_OLD_KEY_MISSING =
            DEFINITIONS.define(61, Severity.ERROR, Set.of("source", "table", "sequence", "fields"));
    public static final ProductErrorDefinition SRS_REPLICA_DELETE_KEY_MISSING =
            DEFINITIONS.define(62, Severity.ERROR, Set.of("source", "table", "sequence", "fields"));
    public static final ProductErrorDefinition SRS_REPLICA_INSERT_AFTER_INCOMPLETE =
            DEFINITIONS.define(63, Severity.ERROR, Set.of("source", "table", "sequence", "fields"));
    public static final ProductErrorDefinition SRS_REPLICA_UPDATE_AFTER_INCOMPLETE =
            DEFINITIONS.define(64, Severity.ERROR, Set.of("source", "table", "sequence", "fields"));
    public static final ProductErrorDefinition SRS_REPLICA_DELTA_SEMANTICS_UNPROVEN =
            DEFINITIONS.define(65, Severity.ERROR, Set.of("source", "table", "sequence", "fields"));
    public static final ProductErrorDefinition SRS_REPLICA_PREDECESSOR_UNAVAILABLE =
            DEFINITIONS.define(66, Severity.ERROR, Set.of("source", "table", "sequence", "fields"));
    public static final ProductErrorDefinition DIRECT_TO_SRS_UNPROVEN =
            DEFINITIONS.define(67, Severity.ERROR, Set.of(PIPELINE, "source", "reason"));

    public static final ProductErrorDefinition SYNC_MATCH_CHANGE_UNVERIFIED =
            DEFINITIONS.define(50, Severity.ERROR, Set.of(PIPELINE, "node", "table"));

    public static final ProductErrorDefinition NEST_REPLACEMENT_CAPACITY =
            DEFINITIONS.define(51, Severity.ERROR, Set.of(PIPELINE, "target", "roots", "maxRoots", BYTES, "maxBytes"));

    public static final ProductErrorDefinition JOIN_STATE_REBUILD_REQUIRED =
            DEFINITIONS.define(70, Severity.ERROR, Set.of(PIPELINE));

    public static final ProductErrorDefinition JOIN_TARGET_UNPROVEN =
            DEFINITIONS.define(71, Severity.ERROR, Set.of(PIPELINE));

    public static final ProductErrorDefinition JOIN_STAGING_CAPACITY =
            DEFINITIONS.define(72, Severity.ERROR, Set.of(PIPELINE));

    public static final ProductErrorDefinition JOIN_RESULT_KEY_CONFLICT =
            DEFINITIONS.define(73, Severity.ERROR, Set.of(PIPELINE));

    public static final ProductErrorDefinition NEST_STATE_REBUILD_REQUIRED =
            DEFINITIONS.define(74, Severity.ERROR, Set.of(PIPELINE));

    public static final ProductErrorDefinition CONVERSATION_HISTORY_LIMIT =
            DEFINITIONS.define(75, Severity.ERROR, Set.of());

    public static final ProductErrorDefinition CONVERSATION_REPLY_LIMIT =
            DEFINITIONS.define(76, Severity.ERROR, Set.of());

    private IoErrorDefinitions() {}

    public static List<ProductErrorDefinition> registered() {
        return DEFINITIONS.registered();
    }
}
