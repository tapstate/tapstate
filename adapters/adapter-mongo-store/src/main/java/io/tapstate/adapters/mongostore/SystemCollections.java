package io.tapstate.adapters.mongostore;

import com.mongodb.WriteConcern;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.gridfs.GridFSBucket;
import com.mongodb.client.gridfs.GridFSBuckets;
import org.bson.Document;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/**
 * Every collection this product keeps, written out one row per collection — and the only place in the
 * repository that turns a database into a collection handle.
 *
 * <p>Both halves of that sentence are load-bearing. The rows are what lets "a collection nobody
 * declared" be noticed at all: without them, a store that has grown an eighteenth collection and a
 * store that has not look exactly alike from in here. And making this the only place a handle is taken
 * is what keeps the rows honest — a second {@code getCollection} elsewhere would be a collection that
 * exists without a row, which is the state the rows exist to rule out.
 *
 * <p>That is also why rows sit here for collections this class has no other business with. The two
 * operator-state collections live in a different database and are not versioned with the rest
 * ({@link Strategy#NEST_EXCLUDED}), but their handles are taken here anyway: the architecture rule that
 * guards the closure matches a call by the method being called, not by the database it happens to
 * reach, so an exception written by hand would leave nothing closed at all.
 *
 * <p>Three gates read this class, and each catches what the others cannot: an architecture rule
 * catches a handle taken somewhere else, an integration test catches a live database holding a
 * collection with no row, and a checked-in rendering catches a row that changed meaning. Rows are
 * appended, not edited: an existing row's meaning is a thing already-deployed stores depend on.
 */
public enum SystemCollections {

    // ---- the store database: what the product keeps about itself ----

    /**
     * The applied resources, one document each, held as structure rather than text. The index below is
     * what a browse filtered to one kind reads; without it that read is a scan of every resource in the
     * workspace to keep a fraction of them.
     */
    ARTIFACTS(MongoStorePort.ARTIFACTS, Database.STORE, MongoArtifactStore.class, Strategy.MIGRATED, 0,
            new IndexSpec(List.of("kind"), false)),
    PIPELINE_STATE(MongoStorePort.PIPELINE_STATE, Database.STORE, MongoStateStore.class, Strategy.MIGRATED, 0),
    PIPELINE_DESIRED(MongoStorePort.PIPELINE_DESIRED, Database.STORE, MongoDesiredStore.class, Strategy.MIGRATED, 0),
    PIPELINE_OBSERVATION(
            MongoStorePort.PIPELINE_OBSERVATION, Database.STORE, MongoObservationStore.class, Strategy.MIGRATED, 0),
    WORKLOAD_CLAIMS(
            MongoStorePort.WORKLOAD_CLAIMS, Database.STORE, MongoWorkloadClaimStore.class,
            Strategy.OWNED_ELSEWHERE, 0),
    CLUSTER_MEMBERSHIP(
            MongoStorePort.CLUSTER_MEMBERSHIP, Database.STORE, MongoClusterMembershipStore.class,
            Strategy.OWNED_ELSEWHERE, 0),
    CONNECTIONS(MongoStorePort.CONNECTIONS, Database.STORE, MongoCatalogStore.class, Strategy.MIGRATED, 0),
    SOURCE_SCHEMAS(MongoStorePort.SOURCE_SCHEMAS, Database.STORE, MongoSchemaStore.class, Strategy.MIGRATED, 0),
    CONNECTOR_CATALOG(
            MongoStorePort.CONNECTOR_CATALOG, Database.STORE, MongoConnectorCatalogStore.class, Strategy.MIGRATED, 0),
    CONNECTOR_SPECS(
            MongoStorePort.CONNECTOR_SPECS, Database.STORE, MongoConnectorSpecStore.class, Strategy.MIGRATED, 0),
    CONNECTION_TEST_RESULTS(
            MongoStorePort.CONNECTION_TEST_RESULTS, Database.STORE, MongoConnectionTestResultStore.class,
            Strategy.MIGRATED, 0),

    // ---- the store database: who may talk to it ----

    USERS(MongoAuthStores.USERS, Database.STORE, MongoAuthStores.class, Strategy.MIGRATED, 0),
    TOKENS(MongoAuthStores.TOKENS, Database.STORE, MongoAuthStores.class, Strategy.MIGRATED, 0),
    /**
     * The one collection with an index that is not optional: every request carrying a session credential
     * looks a session up by the pair below, so without it each of those requests is a collection scan.
     */
    SESSIONS(MongoAuthStores.SESSIONS, Database.STORE, MongoAuthStores.class, Strategy.MIGRATED, 0,
            new IndexSpec(List.of("secretHash", "issuer"), false)),
    AUDIT(MongoAuthStores.AUDIT, Database.STORE, MongoAuthStores.class, Strategy.MIGRATED, 0),
    CLUSTER_IDENTITY(MongoAuthStores.CLUSTER_IDENTITY, Database.STORE, MongoAuthStores.class, Strategy.MIGRATED, 0),

    /**
     * Registered connector artifacts, addressed by the hash of what is in them. A GridFS bucket rather
     * than a collection, so it is two physical collections; the index below lands on the metadata one,
     * which is the half a lookup by connector id reads. Nothing rewrites a document here — a different
     * artifact is a different hash — so it is outside the version scheme.
     */
    CONNECTOR_ARTIFACTS(MongoStorePort.CONNECTOR_ARTIFACTS, Database.STORE, MongoConnectorRegistry.class,
            Strategy.IMMUTABLE, 0, Kind.GRIDFS_BUCKET,
            new IndexSpec(List.of("metadata.connectorId"), false),
            new IndexSpec(List.of("filename"), true)),

    /**
     * One coordination record per mining chain. Another line owns what this record means and how its
     * shape moves on, and changesets here still leave that alone. What they do reach is a value an
     * earlier build of this product wrote into it and no longer stands behind: the positions it made up
     * before anything asked a connector for one. Erasing those is not a say in how the record evolves,
     * and it cannot be done from the outside, so it is done here.
     */
    SRS_META(MongoStorePort.SRS_META, Database.STORE, MongoSrsMetaStore.class, Strategy.MIGRATED, 0),

    /**
     * The one document recording which schema version the store has been brought to, and the lock the
     * member doing the bringing holds while it works. Created by the first changeset, which is why this
     * is the only row that was introduced by one rather than predating the whole scheme.
     */
    SYSTEM_META("system_meta", Database.STORE, MongoConnection.class, Strategy.MIGRATED, 1),

    /**
     * Where an editor put a pipeline's nodes, one document per pipeline. Nothing the product runs reads
     * it, so its shape follows the editor rather than the model - but it is kept about the product's own
     * workspace, so the version scheme carries it like the rest of this database.
     */
    PIPELINE_LAYOUTS(MongoStorePort.PIPELINE_LAYOUTS, Database.STORE, MongoPipelineLayoutStore.class,
            Strategy.MIGRATED, 0),

    /** The authoring document kept independently from the artifact it compiles into. */
    PIPELINE_DRAFTS(MongoStorePort.PIPELINE_DRAFTS, Database.STORE, MongoPipelineDraftStore.class,
            Strategy.MIGRATED, 0,
            new IndexSpec(List.of("revision"), false, "pipeline_drafts_revision"),
            new IndexSpec(List.of("updatedAt"), false, "pipeline_drafts_updated_at")),

    /**
     * The durable change log, one document per change, keyed by the ring it was written to and the
     * sequence that ring gave it. It needs no index of its own - that compound key is the index. Another
     * line owns how this one evolves, the same one that owns the record above it.
     */
    SRS_LOG(MongoStorePort.SRS_LOG, Database.STORE, MongoSrsLogStore.class, Strategy.OWNED_ELSEWHERE, 0),

    /**
     * What a pipeline's steps worked out their own columns to be, one document per step holding its
     * version history. Both questions it is asked are answered by the id alone, so it adds no index.
     * Startup changesets preserve its history when the stored shape changes.
     */
    DERIVED_SCHEMAS(MongoStorePort.DERIVED_SCHEMAS, Database.STORE, MongoDerivedSchemaStore.class,
            Strategy.MIGRATED, 0),

    /**
     * The per-pipeline history of movement samples, one document per sample. The first index is what lets
     * the samples leave: the server drops a document once its {@code observedAt} is older than the expiry,
     * on a sweep of its own, so a pipeline that stopped writing still has its history bounded. The expiry
     * declared here is the default retention; a configured one is written over it at startup, in place.
     * The second index is the one read shape this collection allows -- one pipeline, one time range,
     * with the generated id as the stable tie-breaker for samples taken at the same instant.
     */
    PIPELINE_RATE_HISTORY(MongoStorePort.PIPELINE_RATE_HISTORY, Database.STORE, MongoRateHistoryStore.class,
            Strategy.MIGRATED, 9,
            new IndexSpec(List.of("observedAt"), false, MongoRateHistoryStore.DEFAULT_RETENTION.toSeconds()),
            new IndexSpec(List.of("pipelineId", "observedAt", "_id"), false)),

    /**
     * Durable SRS cursors, one document per consumer pipeline on a mining chain. Keeping each pipeline's
     * table state out of the chain root prevents aggregate cursor growth from exhausting that root's room
     * for source progress. The first index reads every cursor for one chain; the second finds every chain a
     * departing pipeline must detach from.
     */
    SRS_CONSUMER_OFFSETS(MongoStorePort.SRS_CONSUMER_OFFSETS, Database.STORE, MongoSrsMetaStore.class,
            Strategy.MIGRATED, 10,
            new IndexSpec(List.of("miningChainId"), false),
            new IndexSpec(List.of("pipelineId"), false)),

    // ---- the operator-state database: not versioned here, but still taken from here ----

    OPERATOR_STATE(MongoStorePort.OPERATOR_STATE, Database.NEST, MongoKeyedStateStore.class,
            Strategy.NEST_EXCLUDED, 0),
    NEST_DEAD_LETTERS(MongoStorePort.NEST_DEAD_LETTERS, Database.NEST, MongoNestDeadLetterStore.class,
            Strategy.NEST_EXCLUDED, 0),

    // Configuration resources in the independently initialized storage layout.
    SOURCES("sources", Database.CONFIG, MongoConfigurationArtifactStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("systemRole"), true, null, "system_default_target", "{\"systemRole\":\"DEFAULT_TARGET\"}")),
    PIPELINES("pipelines", Database.CONFIG, MongoConfigurationArtifactStore.class, Strategy.MIGRATED, 1),
    CONFIGURATION_VERSION("configuration_version", Database.CONFIG, MongoConfigurationArtifactStore.class,
            Strategy.MIGRATED, 1),
    CONFIGURATION_IMPORTS("configuration_imports", Database.CONFIG, MongoConfigurationImportStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("activeSlot"), true, null, "configuration_import_active_slot", "{\"activeSlot\":{\"$exists\":true}}"),
            new IndexSpec(List.of("historySlot"), true, null, "configuration_import_history_slot", "{\"historySlot\":{\"$exists\":true}}")),
    CONFIG_CLUSTER_IDENTITY("cluster_identity", Database.CONFIG, MongoConfigurationDomain.class, Strategy.MIGRATED, 1),
    SCHEMA_MIGRATIONS("schema_migrations", Database.CONFIG, MongoConfigurationDomain.class, Strategy.MIGRATED, 1),
    CLUSTER_KEYS("cluster_keys", Database.CONFIG, MongoConfigurationDomain.class, Strategy.MIGRATED, 1),
    STORAGE_SETUP("storage_setup", Database.CONFIG, MongoConfigurationBootstrap.class, Strategy.MIGRATED, 1),
    CONFIG_PIPELINE_LAYOUTS("pipeline_layouts", Database.CONFIG, MongoPipelineLayoutStore.class, Strategy.MIGRATED, 1),
    PDK_NOTE_SCOPES("pdk_note_scopes", Database.CONFIG, MongoRequiredNoteStore.class, Strategy.MIGRATED, 1),
    PDK_NOTES("pdk_notes", Database.CONFIG, MongoRequiredNoteStore.class, Strategy.MIGRATED, 1),
    PDK_NOTE_MIGRATIONS("pdk_note_migrations", Database.CONFIG, MongoRequiredNoteStore.class, Strategy.MIGRATED, 1),
    OPERATOR_GENERATIONS("operator_generations", Database.CONFIG, MongoPipelineStateMappings.class, Strategy.MIGRATED, 1),
    STORAGE_BINDING("storage_binding", Database.CONFIG, MongoStorageBindingStore.class, Strategy.MIGRATED, 1),
    STORAGE_RECOVERY("storage_recovery", Database.CONFIG, MongoStorageRecoveryStore.class, Strategy.MIGRATED, 1),
    PDK_NOTE_ORIGINS("pdk_note_origins", Database.CONFIG, MongoRequiredNoteStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.bindingVersion", "_id.namespace"), true, "pdk_note_origin_scope")),
    PDK_NOTE_CARRIES("pdk_note_carries", Database.CONFIG, MongoRequiredNoteStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.sharedBindingVersion", "_id.sharedNamespace"), false, "pdk_note_carry_target"),
            new IndexSpec(List.of("_id.sourceBindingVersion", "_id.sourceNamespace", "_id.sourceGeneration"), false, "pdk_note_carry_source")),
    TRANSFORM_DEFINITIONS("transform_definitions", Database.CONFIG, MongoConfigurationArtifactStore.class, Strategy.MIGRATED, 1),
    VIEW_DEFINITIONS("view_definitions", Database.CONFIG, MongoConfigurationArtifactStore.class, Strategy.MIGRATED, 1),
    SERVE_DEFINITIONS("serve_definitions", Database.CONFIG, MongoConfigurationArtifactStore.class, Strategy.MIGRATED, 1),
    CONFIG_CONNECTIONS("connections", Database.CONFIG, MongoConfigurationCatalogStore.class, Strategy.MIGRATED, 1),
    CONFIG_TOKENS("tokens", Database.CONFIG, MongoConfigurationSecurityStores.class, Strategy.MIGRATED, 1),
    CONFIG_AUDIT("audit", Database.CONFIG, MongoConfigurationSecurityStores.class, Strategy.MIGRATED, 1),
    CONFIG_USERS("users", Database.CONFIG, MongoFirstAdminStore.class, Strategy.MIGRATED, 1),
    OP_BOOTSTRAP("op_bootstrap", Database.CONFIG, MongoFirstAdminStore.class, Strategy.MIGRATED, 1),
    CONFIG_PIPELINE_DRAFTS("pipeline_drafts", Database.CONFIG, MongoConfigurationDraftStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("revision"), false, "pipeline_drafts_revision"),
            new IndexSpec(List.of("updatedAt"), false, "pipeline_drafts_updated_at")),
    VALIDATION_TASKS("validation_tasks", Database.CONFIG, MongoValidationAdmissionStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.clusterId", "_id.pipelineId", "_id.taskId"), false, "validation_tasks_pipeline_task")),
    VALIDATION_REPORTS("validation_reports", Database.CONFIG, MongoValidationAdmissionStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.clusterId", "_id.pipelineId", "_id.taskId", "admission.mode",
                    "terminalMetadata.endedAt.seconds", "terminalMetadata.endedAt.nanos", "_id.runId"),
                    List.of(1, 1, 1, 1, -1, -1, 1), false, "validation_reports_history")),
    VALIDATION_DIFFERENCES("validation_differences", Database.CONFIG, MongoValidationResultStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.report"), false, "validation_differences_report"),
            new IndexSpec(List.of("_id.report", "openVersion", "_id.rootHash"), false, "validation_differences_page")),
    VALIDATION_RUNS("validation_runs", Database.CACHE, MongoValidationControlStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.clusterId", "_id.pipelineId"), false, "validation_runs_pipeline")),
    CACHE_IDENTITY("cache_identity", Database.CACHE, MongoCacheIdentity.class, Strategy.MIGRATED, 1),
    CACHE_SCHEMA_MIGRATIONS("schema_migrations", Database.CACHE, MongoCacheIdentity.class, Strategy.MIGRATED, 1),
    OP_SESSIONS("op_sessions", Database.CACHE, MongoCacheDomain.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("secretHash", "issuer"), false)),
    CLOUD_SESSIONS("cloud_sessions", Database.CACHE, MongoCacheDomain.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("secretHash", "issuer"), false)),
    CLOUD_REVOCATIONS("cloud_revocations", Database.CACHE, MongoCacheDomain.class, Strategy.MIGRATED, 1),
    PIPELINE_INTENTS("pipeline_intents", Database.CONFIG, MongoPipelineIntentStore.class, Strategy.MIGRATED, 1),
    PIPELINE_KEY_MOVE_WINDOWS("pipeline_key_move_windows", Database.CONFIG, MongoKeyMoveWindowStore.class, Strategy.MIGRATED, 1),
    SRS_EVENTS("srs_events", Database.CACHE, MongoSrsLogStore.class, Strategy.MIGRATED, 1),
    SRS_LOG_BOUNDS("srs_log_bounds", Database.CACHE, MongoSrsLogStore.class, Strategy.MIGRATED, 1),
    CACHE_WORKLOAD_CLAIMS("workload_claims", Database.CACHE, MongoWorkloadClaimStore.class, Strategy.OWNED_ELSEWHERE, 1),
    SRS_CHAINS("srs_chains", Database.CACHE, MongoSrsChainStore.class, Strategy.MIGRATED, 1),
    SRS_MODELS("srs_models", Database.CACHE, MongoSrsModelStore.class, Strategy.IMMUTABLE, 1,
            new IndexSpec(List.of("cacheIncarnation", "ringName", "_id.captureContext.epoch", "_id.modelVersion"), true, "srs_models_ring_version")),
    CONFIG_NEST_DEAD_LETTERS("nest_dead_letters", Database.CONFIG, MongoRequiredDeadLetterStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.clusterId", "_id.bindingVersion", "_id.pipelineId", "_id.stepId", "_id.pathId", "_id.stateGeneration", "_id.namespace", "fact.discardedAt"), false, "required_dead_letters_recent")),
    SRS_MODEL_CONTEXTS("srs_model_contexts", Database.CACHE, MongoSrsModelStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("cacheIncarnation", "ringName", "_id.captureContext.epoch"), true, "srs_model_contexts_ring")),
    SRS_CONSUMERS("srs_consumers", Database.CACHE, MongoSrsConsumerStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.cacheIncarnation", "_id.chain"), false, "srs_consumers_chain"),
            new IndexSpec(List.of("pipelineId"), false, "srs_consumers_pipeline")),
    CACHE_SRS_CONSUMER_OFFSETS("srs_consumer_offsets", Database.CACHE, MongoSrsConsumerStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.cacheIncarnation", "_id.chain"), false, "srs_offsets_chain")),
    DIRECT_CHANNEL_OFFSETS("direct_channel_offsets", Database.CACHE, MongoDirectChannelStore.class, Strategy.MIGRATED, 1),
    DIRECT_BATCHES("direct_batches", Database.CACHE, MongoDirectChannelStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.channel", "_id.epoch", "_id.ordinal"), false, "direct_batches_channel_order")),
    CACHE_PIPELINE_STATE("pipeline_state", Database.CACHE, MongoCachePipelineStateStore.class, Strategy.MIGRATED, 1),
    CACHE_PIPELINE_OBSERVATION("pipeline_observation", Database.CACHE, MongoCachePipelineObservationStore.class, Strategy.MIGRATED, 1),
    CACHE_PIPELINE_RUN_PROGRESS("pipeline_run_progress", Database.CACHE, MongoCachePipelineRunProgressStore.class, Strategy.MIGRATED, 1),
    CACHE_SOURCE_SCHEMAS("source_schemas", Database.CACHE, MongoCacheSchemaStore.class, Strategy.MIGRATED, 1),
    CACHE_CONNECTOR_CATALOG("connector_catalog", Database.CACHE, MongoCacheConnectorCatalogStore.class, Strategy.MIGRATED, 1),
    CACHE_CONNECTOR_SPECS("connector_specs", Database.CACHE, MongoCacheConnectorSpecStore.class, Strategy.MIGRATED, 1),
    CACHE_CONNECTOR_ARTIFACT_HOLDINGS("connector_artifact_holdings", Database.CACHE,
            MongoCacheConnectorArtifactHoldings.class, Strategy.OWNED_ELSEWHERE, 0),
    CACHE_CONNECTION_TEST_RESULTS("connection_test_results", Database.CACHE, MongoCacheConnectionTestResultStore.class, Strategy.MIGRATED, 1),
    CACHE_CONNECTOR_ARTIFACTS("connector_artifacts", Database.CACHE, MongoCacheConnectorRegistry.class, Strategy.IMMUTABLE, 1, Kind.GRIDFS_BUCKET,
            new IndexSpec(List.of("metadata.connectorId"), false)),
    CACHE_DERIVED_SCHEMAS("derived_schemas", Database.CACHE, MongoCacheDerivedSchemaStore.class, Strategy.MIGRATED, 1),
    CACHE_PIPELINE_RATE_HISTORY("pipeline_rate_history", Database.CACHE, MongoCacheRateHistoryStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("observedAt"), false, MongoRateHistoryStore.DEFAULT_RETENTION.toSeconds()),
            new IndexSpec(List.of("pipelineId", "observedAt", "_id"), false)),
    CACHE_PIPELINE_NODE_MINUTES("pipeline_node_minutes", Database.CACHE, MongoCacheNodeMetricsStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("expiresAt"), false, 0L),
            new IndexSpec(List.of("_id.scope", "_id.execution", "_id.node", "_id.minute", "_id.collector"), false,
                    "pipeline_node_minutes_by_window"),
            new IndexSpec(List.of("_id.scope.pipelineId"), false, "pipeline_node_minutes_by_pipeline")),
    CACHE_PIPELINE_EXECUTION_GRAPHS("pipeline_execution_graphs", Database.CACHE, MongoCacheNodeMetricsStore.class,
            Strategy.MIGRATED, 1, new IndexSpec(List.of("expiresAt"), false, 0L),
            new IndexSpec(List.of("_id.scope", "startedAt", "_id"), false, "pipeline_execution_graphs_by_start"),
            new IndexSpec(List.of("_id.scope.pipelineId"), false, "pipeline_execution_graphs_by_pipeline")),
    CACHE_CLUSTER_MEMBERSHIP("cluster_membership", Database.CACHE, MongoCacheClusterMembershipStore.class, Strategy.OWNED_ELSEWHERE, 1),
    CACHE_CLUSTER_EXECUTION_PROFILES("cluster_execution_profiles", Database.CACHE, MongoCacheClusterHistory.class, Strategy.MIGRATED, 2),
    CACHE_CLUSTER_NODE_REGISTRY("cluster_node_registry", Database.CACHE, MongoCacheClusterHistory.class, Strategy.MIGRATED, 2),
    CACHE_CLUSTER_CAPACITY_OCCUPANCY("cluster_capacity_occupancy", Database.CACHE, MongoCacheClusterHistory.class, Strategy.MIGRATED, 2),
    CACHE_CLUSTER_RECOVERY_QUEUE("cluster_recovery_queue", Database.CACHE, MongoCacheClusterHistory.class, Strategy.MIGRATED, 2),
    CACHE_NEST_STATE("nest_state", Database.CACHE, MongoCacheOperatorStateStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.placement"), false, "operator_placement"),
            new IndexSpec(List.of("_id.placement", "_id.key"), false, null, "nest_pending_releases", "{\"pendingRelease\":true}")),
    CACHE_JOIN_FACTS("join_facts", Database.CACHE, MongoCacheOperatorStateStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.placement"), false, "operator_placement")),
    CACHE_JOIN_DIMENSIONS("join_dimensions", Database.CACHE, MongoCacheOperatorStateStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.placement"), false, "operator_placement")),
    CACHE_JOIN_INDEXES("join_indexes", Database.CACHE, MongoCacheOperatorStateStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.placement"), false, "operator_placement")),
    CACHE_JOIN_WRITERS("join_writers", Database.CACHE, MongoCacheOperatorStateStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.placement"), false, "operator_placement")),
    CACHE_AGGREGATE_STATE("aggregate_state", Database.CACHE, MongoCacheOperatorStateStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.placement"), false, "operator_placement")),
    CACHE_NEST_FULL_LOAD_PROGRESS("nest_full_load_progress", Database.CACHE, MongoNestFullLoadStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.scope"), false, "nest_load_scope")),
    CACHE_NEST_FULL_LOAD_REPLAY("nest_full_load_replay", Database.CACHE, MongoNestFullLoadStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.scope", "_id.step", "_id.source", "_id.root", "_id.ordinal"), false, "nest_replay_scope")),
    CACHE_NEST_SHAPES("nest_shapes", Database.CACHE, MongoCacheNestShapeStore.class, Strategy.MIGRATED, 1),
    CACHE_OPERATOR_CLEANUP("operator_cleanup", Database.CACHE, MongoOperatorInventory.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.clusterId", "_id.bindingVersion", "_id.cacheIncarnation", "databases.database"), false, "operator_database_history")),

    /** Target preparation results remain distinct from operators and necessary connector notes. */
    CACHE_SINK_PREPARATIONS("sink_preparations",Database.CACHE,MongoSinkPreparationStore.class,Strategy.MIGRATED,1,
            new IndexSpec(List.of("_id.scope.clusterId","_id.scope.bindingVersion","_id.scope.cacheIncarnation","_id.scope.pipelineId","_id.scope.stateGeneration"),false,"sink_preparation_scope")),
    CAPTURE_PREPARATIONS("capture_preparations", Database.CONFIG, MongoCaptureStatePreparations.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.clusterId","_id.bindingVersion","_id.capture"),false,"capture_preparation_history")),
    CAPTURE_CANCELLATIONS("capture_cancellations", Database.CONFIG, MongoCaptureStatePreparations.class, Strategy.MIGRATED, 1),
    CACHE_CAPTURE_CANCELLATION_RECEIPTS("capture_cancellation_receipts", Database.CACHE, MongoCaptureCachePreparations.class, Strategy.MIGRATED, 1),
    CACHE_SNAPSHOT_ORDERS("snapshot_orders",Database.CACHE,MongoSnapshotStateStore.class,Strategy.MIGRATED,1),
    CACHE_SNAPSHOT_COUNTS("snapshot_counts",Database.CACHE,MongoSnapshotStateStore.class,Strategy.MIGRATED,1,
            new IndexSpec(List.of("_id.scope"),false,"snapshot_scope")),
    CACHE_NEST_WRITE_FENCES("nest_write_fences", Database.CACHE, MongoLocalNestWrites.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.scope.clusterId", "_id.scope.bindingVersion", "_id.scope.cacheIncarnation",
                    "_id.scope.pipelineId", "_id.scope.stateGeneration"), false, "nest_fence_scope")),
    ALERT_RULES("alert_rules", Database.CONFIG, MongoAlertConfigurationStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "cleanupAt", "_id"), false, "alert_cleanup")),
    ALERT_RECEIVERS("alert_receivers", Database.CONFIG, MongoAlertConfigurationStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "cleanupAt", "_id"), false, "alert_cleanup")),
    ALERT_SUBSCRIPTIONS("alert_subscriptions", Database.CONFIG, MongoAlertConfigurationStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "cleanupAt", "_id"), false, "alert_cleanup")),
    ALERT_SILENCES("alert_silences", Database.CONFIG, MongoAlertConfigurationStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "cleanupAt", "_id"), false, "alert_cleanup")),
    ALERT_INSTANCES("alert_instances", Database.CONFIG, MongoAlertStateStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "cleanupAt", "_id"), false, "alert_cleanup"),
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "formatVersion", "status", "severityRank", "recentSecondOrder", "recentNanoOrder", "_id"), false, "alert_query_active")),
    ALERT_EPISODES("alert_episodes", Database.CONFIG, MongoAlertStateStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.alarm.authorityId", "_id.alarm.clusterId", "cleanupAt", "_id"), false, "alert_cleanup"),
            new IndexSpec(List.of("_id.alarm"), false, "alert_alarm_history"),
            new IndexSpec(List.of("_id.alarm.authorityId", "_id.alarm.clusterId", "formatVersion", "endReason", "endedSecondOrder", "endedNanoOrder", "_id"), false, "alert_query_ended")),
    ALERT_TRANSITIONS("alert_transitions", Database.CONFIG, MongoAlertStateStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.alarm.authorityId", "_id.alarm.clusterId", "cleanupAt", "_id"), false, "alert_cleanup"),
            new IndexSpec(List.of("_id.alarm"), false, "alert_alarm_history")),
    ALERT_NOTIFICATION_SCHEDULES("alert_notification_schedules", Database.CONFIG, MongoAlertNotificationStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "cleanupAt", "_id"), false, "alert_cleanup"),
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "formatVersion", "nextCheckAt", "_id"), false, "alert_query_schedule_due")),
    ALERT_DELIVERY_INTENTS("alert_delivery_intents", Database.CONFIG, MongoAlertNotificationStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "cleanupAt", "_id"), false, "alert_cleanup"),
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "formatVersion", "nextCheckAt", "_id"), false, "alert_query_delivery_due"),
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "_id.purpose", "quotaMinute"), false, "alert_query_test_window")),
    ALERT_TARGET_LIMITS("alert_target_limits", Database.CONFIG, MongoAlertNotificationStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "cleanupAt", "_id"), false, "alert_cleanup")),
    ALERT_TEST_QUOTAS("alert_test_quotas", Database.CONFIG, MongoAlertNotificationStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("_id.authorityId", "_id.clusterId", "cleanupAt", "_id"), false, "alert_cleanup")),
    ALERT_NODE_LIFECYCLES("alert_node_lifecycles", Database.CONFIG, MongoAlertNodeLifecycleStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("authorityId","clusterId","phase","nodeId","bootId"), false, "alert_query_node_lifecycle")),
    AI_PIPELINE_BINDINGS("ai_pipeline_bindings", Database.CONFIG, MongoAiConversationStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("retired"), false, "ai_retired_epoch"),
            new IndexSpec(List.of("epoch"), false, "ai_binding_epoch")),
    AI_CONVERSATIONS("ai_conversations", Database.CONFIG, MongoAiConversationStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("scope", "createKey"), true, "ai_create_key"),
            new IndexSpec(List.of("scope", "deleted", "activity", "_id"), false, "ai_recent"),
            new IndexSpec(List.of("deleted", "cleaned", "activity"), false, "ai_retired"),
            new IndexSpec(List.of("epoch", "deleted"), false, "ai_epoch")),
    AI_TURNS("ai_turns", Database.CONFIG, MongoAiConversationStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("scope", "conversation", "clientKey"), true, "ai_client_turn"),
            new IndexSpec(List.of("scope", "conversation", "seq"), true, "ai_turn_seq")),
    AI_ATTEMPTS("ai_attempts", Database.CONFIG, MongoAiConversationStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("scope", "conversation", "turn", "attempt"), true, "ai_attempt"),
            new IndexSpec(List.of("leaseUntil"), false, "ai_lease")),
    AI_PARTS("ai_parts", Database.CONFIG, MongoAiConversationStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("scope", "conversation", "turn", "attempt", "seq"), true, "ai_part_seq")),
    AI_ACTIONS("ai_actions", Database.CONFIG, MongoAiConversationStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("scope", "conversation", "actionKey"), true, "ai_action")),
    AI_USAGE_LIMITS("ai_usage_limits", Database.CONFIG, MongoAiConversationStore.class, Strategy.MIGRATED, 1),
    CONFIG_AI_PROVIDER_SETTINGS("ai_provider_settings", Database.CONFIG, MongoConfigurationAiProviderSettingsStore.class, Strategy.MIGRATED, 2),
    CONFIG_RETRY_SETTINGS("retry_settings", Database.CONFIG, MongoRetrySettingsStore.class, Strategy.MIGRATED, 1),
    SRS_REPLICA_CONTROL("srs_replica_control", Database.CACHE, MongoSrsReplicaControlStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("collection"), true, "srs_replica_control_collection"),
            new IndexSpec(List.of("_id.cacheIncarnation", "replayAnchor.chain", "replayAnchor.table"), false,
                    "srs_replica_control_replay")),
    SRS_LOG_DAILY("srs_log_daily", Database.CACHE, MongoSrsLogStore.class, Strategy.MIGRATED, 1),
    SRS_BATCH_CHECKPOINTS("srs_batch_checkpoints", Database.CACHE, MongoSrsBatchCheckpointStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("captureId", "tokenHash"), false, MongoSrsBatchCheckpointStore.TOKEN_INDEX)),
    SRS_REPLICA_SETTINGS("srs_replica_settings", Database.CONFIG, MongoSrsReplicaSettingsStore.class, Strategy.MIGRATED, 1),
    SRS_CDC_CAPABILITIES("srs_cdc_capabilities", Database.CACHE, MongoSrsCdcCapabilities.class, Strategy.OWNED_ELSEWHERE, 1,
            new IndexSpec(List.of("_id.cacheIncarnation", "_id.ring", "through"), false, "srs_capability_range")),
    VALIDATION_SUCCESS_HANDOFFS("validation_success_handoffs", Database.CONFIG,
            MongoValidationSuccessHandoffStore.class, Strategy.MIGRATED, 2,
            new IndexSpec(List.of("phase", "_id"), false, MongoValidationSuccessHandoffStore.SCAN_INDEX)),
    CACHE_JOIN_RESULTS("join_results", Database.CACHE, MongoJoinResultStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("run", "fact", "revision", "_id"), false, "join_fact"),
            new IndexSpec(List.of("run", "value", "active"), false, "join_total")),
    CACHE_JOIN_PROGRESS("join_progress", Database.CACHE, MongoJoinResultStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("_id.scope"), false, "join_scope")),
    CACHE_JOIN_REPLAY("join_replay", Database.CACHE, MongoJoinResultStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("run", "batch", "fragment"), true, "join_fragment"),
            new IndexSpec(List.of("run", "fact"), false, "join_pending")),
    CACHE_JOIN_TARGET_OWNERS("join_target_owners", Database.CACHE, MongoJoinResultStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("run"), true, "join_target"),
            new IndexSpec(List.of("run.scope", "run.step", "application.contract"), false, "join_application")),
    SRS_LOG_GAPS("srs_log_gaps", Database.CACHE, MongoSrsLogStore.class, Strategy.MIGRATED, 1,
            new IndexSpec(List.of("due", "_id"), false, "srs_gap_delivery"),
            new IndexSpec(List.of("retireAt"), false, 0L, "srs_gap_retention"));

    /** What happens to a collection's documents as the product's shape moves on. */
    public enum Strategy {
        /** Reshaped by changesets as the model changes; the version scheme covers it. */
        MIGRATED,
        /** Addressed by the hash of its content, so nothing in it is ever rewritten. */
        IMMUTABLE,
        /** Another line of work owns how this one evolves; changesets here leave it alone. */
        OWNED_ELSEWHERE,
        /**
         * Outside the version scheme entirely: operator state is rebuilt from its sources when its shape
         * no longer fits, rather than being carried forward.
         */
        NEST_EXCLUDED
    }

    /** Whether a row is one collection or a GridFS bucket, which is two. */
    public enum Kind { COLLECTION, GRIDFS_BUCKET }

    /** Which of the two databases a row lives in. */
    public enum Database { STORE, NEST, CONFIG, CACHE }

    /**
     * An index a query shape needs. Existing declarations default to ascending keys; ordered
     * declarations also describe mixed-direction query sorts.
     */
    public record IndexSpec(List<String> keys, boolean unique, Long expireAfterSeconds, String declaredName,
            String partialFilterJson, List<Integer> directions) {
        public IndexSpec {
            keys = List.copyOf(keys);
            directions = List.copyOf(directions);
            if (directions.size() != keys.size() || directions.stream().anyMatch(value -> value != 1 && value != -1))
                throw new IllegalArgumentException("index directions must match its keys");
            if (expireAfterSeconds != null && (expireAfterSeconds < 0 || keys.size() != 1)) {
                throw new IllegalArgumentException("an expiring index is over one date field and a non-negative"
                        + " number of seconds: " + keys + " / " + expireAfterSeconds);
            }
            if (declaredName != null && declaredName.isBlank()) {
                throw new IllegalArgumentException("an explicit index name must not be blank");
            }
        }

        public IndexSpec(List<String> keys, boolean unique, Long expiry, String name, String partial) {
            this(keys, unique, expiry, name, partial, java.util.Collections.nCopies(keys.size(), 1));
        }

        public IndexSpec(List<String> keys, List<Integer> directions, boolean unique, String name) {
            this(keys, unique, null, name, null, directions);
        }

        public Document keyDocument() {
            var result = new Document();
            for (int i = 0; i < keys.size(); i++) result.append(keys.get(i), directions.get(i));
            return result;
        }

        public IndexSpec(List<String> keys, boolean unique, Long expireAfterSeconds, String declaredName) {
            this(keys, unique, expireAfterSeconds, declaredName, null);
        }

        /** An index whose existing name is part of the persisted MongoDB contract. */
        public IndexSpec(List<String> keys, boolean unique, String declaredName) {
            this(keys, unique, null, declaredName);
        }

        /** An index with expiry and the conventional name derived from its keys. */
        public IndexSpec(List<String> keys, boolean unique, Long expireAfterSeconds) {
            this(keys, unique, expireAfterSeconds, null);
        }

        /** An index with no expiry, which is every index but the one the sample history expires on. */
        public IndexSpec(List<String> keys, boolean unique) {
            this(keys, unique, null, null);
        }

        /** The persisted name, or the conventional name derived from the keys. */
        public String indexName() {
            return declaredName == null ? String.join("_", keys) + "_idx" : declaredName;
        }
    }

    /** The GridFS suffixes, in the order the driver creates them. */
    private static final List<String> GRIDFS_SUFFIXES = List.of(".files", ".chunks");
    public static final String SRS_REPLICA_ROWS_RESOURCE_ID = "mongo.cache.srs_replica_rows";
    public static final String SRS_REPLICA_ROWS_NAMESPACE = "sr_*";

    static MongoCollection<Document> replicaRowsOn(MongoDatabase database, io.tapstate.spi.store.SrsReplicaControl mapping) {
        if (!io.tapstate.spi.store.SrsReplicaId.isShortName(mapping.collection())) {
            throw new IllegalArgumentException("replica collection is outside its registered namespace");
        }
        return database.getCollection(mapping.collection());
    }

    private final String collectionName;
    private final Database database;
    private final Class<?> owner;
    private final Strategy strategy;
    private final int introducedIn;
    private final Kind kind;
    private final List<IndexSpec> indexes;

    SystemCollections(String collectionName, Database database, Class<?> owner, Strategy strategy,
            int introducedIn, IndexSpec... indexes) {
        this(collectionName, database, owner, strategy, introducedIn, Kind.COLLECTION, indexes);
    }

    SystemCollections(String collectionName, Database database, Class<?> owner, Strategy strategy,
            int introducedIn, Kind kind, IndexSpec... indexes) {
        this.collectionName = collectionName;
        this.database = database;
        this.owner = owner;
        this.strategy = strategy;
        this.introducedIn = introducedIn;
        this.kind = kind;
        this.indexes = List.of(indexes);
    }

    /**
     * The handle on this collection. The one call to {@code getCollection} in the repository, which is
     * what makes the rows above exhaustive rather than merely well-intentioned.
     */
    public MongoCollection<Document> on(MongoDatabase database) {
        if (kind != Kind.COLLECTION) {
            // Asking a bucket for a plain collection handle would silently give back its metadata half.
            throw new IllegalStateException(collectionName + " is a GridFS bucket; ask for the bucket");
        }
        return database.getCollection(collectionName);
    }

    /** Controlled preparation creates an empty declared collection in its original schema transaction. */
    void prepareCollectionOn(MongoDatabase database, com.mongodb.client.ClientSession session) {
        if (kind != Kind.COLLECTION) throw new IllegalStateException("only plain collections have this preparation path");
        // Schema commands cannot carry their own write concern inside a transaction. Its commit
        // options retain the required durability; the original database handle keeps its URI policy.
        database.withWriteConcern(WriteConcern.ACKNOWLEDGED).createCollection(session, collectionName);
    }

    /** Controlled feature preparation outside document transactions, after its operation is durable. */
    void prepareCollectionOn(MongoDatabase database) {
        if(kind!=Kind.COLLECTION)throw new IllegalStateException("only plain collections have this preparation path");
        database.createCollection(collectionName);
    }

    /**
     * A unique, uncommitted startup probe rather than a collection the product keeps.
     * The connection uses this handle only inside transactions it always aborts.
     */
    static MongoCollection<Document> accessProbeOn(MongoDatabase database, UUID id) {
        return database.getCollection("tapstate_access_probe_" + id.toString().replace("-", ""));
    }

    /** The handle on this GridFS bucket — the one call to {@code GridFSBuckets.create}, for the same reason. */
    public GridFSBucket bucketOn(MongoDatabase database) {
        if (kind != Kind.GRIDFS_BUCKET) {
            throw new IllegalStateException(collectionName + " is a plain collection; ask for the collection");
        }
        return GridFSBuckets.create(database, collectionName);
    }

    /** Explicit schema preparation owns both GridFS physical collections before any upload. */
    void prepareGridFsCollectionsOn(MongoDatabase database, com.mongodb.client.ClientSession session) {
        if (kind != Kind.GRIDFS_BUCKET) throw new IllegalStateException("only GridFS buckets have two physical collections");
        // Both physical collections use the original transaction's commit write concern.
        var schema = database.withWriteConcern(WriteConcern.ACKNOWLEDGED);
        for (String name : physicalNames()) schema.createCollection(session, name);
    }

    /** The chunk handle stays in this registry for indexes and exact unpublished-upload cleanup. */
    public MongoCollection<Document> chunksOn(MongoDatabase database) {
        if (kind != Kind.GRIDFS_BUCKET) {
            throw new IllegalStateException(collectionName + " is a plain collection; it has no chunks");
        }
        return database.getCollection(physicalNames().get(1));
    }

    public String collectionName() {
        return collectionName;
    }

    /** The stable identity binding this declaration to its storage contract inventory. */
    public String resourceId() {
        return switch (this) {
            case ALERT_RULES, ALERT_RECEIVERS, ALERT_SUBSCRIPTIONS, ALERT_SILENCES, ALERT_INSTANCES,
                    ALERT_EPISODES, ALERT_TRANSITIONS, ALERT_NOTIFICATION_SCHEDULES, ALERT_DELIVERY_INTENTS,
                    ALERT_TARGET_LIMITS, ALERT_TEST_QUOTAS, ALERT_NODE_LIFECYCLES -> collectionName;
            default -> "mongo." + database.name().toLowerCase(Locale.ROOT) + "." + collectionName;
        };
    }

    public Class<?> owner() { return owner; }

    public Database database() {
        return database;
    }

    public Kind kind() {
        return kind;
    }

    public Strategy strategy() {
        return strategy;
    }

    public int introducedIn() {
        return introducedIn;
    }

    public List<IndexSpec> indexes() {
        return indexes;
    }

    /**
     * The physical collection names this row accounts for. A GridFS bucket is two of them — the driver
     * creates {@code <name>.files} and {@code <name>.chunks} itself, and a reconciliation that did not
     * expand the row would report the driver's own two collections as undeclared.
     */
    public List<String> physicalNames() {
        return kind == Kind.GRIDFS_BUCKET
                ? GRIDFS_SUFFIXES.stream().map(suffix -> collectionName + suffix).toList()
                : List.of(collectionName);
    }

    /**
     * The collection an index declared on this row lands on: the row's own collection, or — for a
     * bucket — its metadata half, which is the only one anything queries by anything but {@code _id}.
     */
    public String indexTarget() {
        return physicalNames().get(0);
    }

    /**
     * The handle on the collection an index declared on this row lands on. A bucket's metadata half is
     * a physical collection with no row of its own, so this is the only way to reach it without a
     * second place taking a handle.
     */
    public MongoCollection<Document> indexTargetOn(MongoDatabase database) {
        return database.getCollection(indexTarget());
    }

    /** Every physical collection name expected in {@code database}. */
    public static Set<String> physicalNamesIn(Database database) {
        Set<String> names = new LinkedHashSet<>();
        for (SystemCollections row : values()) {
            if (row.database == database) {
                names.addAll(row.physicalNames());
            }
        }
        return names;
    }

    /**
     * The rows as text, for the checked-in rendering that pins them. Declaration order, not sorted: a
     * row is appended when a collection is introduced, so the order is the order they came into being
     * and a re-sort would make every later diff unreadable.
     */
    public static String render() {
        StringBuilder out = new StringBuilder();
        out.append("# collection | database | owner | strategy | introducedIn | indexes\n");
        for (SystemCollections row : values()) {
            out.append(row.collectionName)
                    .append(row.kind == Kind.GRIDFS_BUCKET ? " (gridfs)" : "")
                    .append(" | ").append(row.database.name().toLowerCase(Locale.ROOT))
                    .append(" | ").append(row.owner.getSimpleName())
                    .append(" | ").append(row.strategy.name().toLowerCase(Locale.ROOT).replace('_', '-'))
                    .append(" | ").append(row.introducedIn)
                    .append(" | ").append(renderIndexes(row.indexes))
                    .append('\n');
        }
        return out.toString();
    }

    private static String renderIndexes(List<IndexSpec> indexes) {
        if (indexes.isEmpty()) {
            return "-";
        }
        return indexes.stream()
                .map(index -> java.util.stream.IntStream.range(0, index.keys().size())
                        .mapToObj(i -> index.keys().get(i) + (index.directions().get(i) == -1 ? " (desc)" : ""))
                        .collect(java.util.stream.Collectors.joining("+")) + (index.unique() ? " (unique)" : "")
                        + (index.expireAfterSeconds() == null ? "" : " (ttl " + index.expireAfterSeconds() + "s)")
                        + (index.partialFilterJson() == null ? "" : " (partial " + index.partialFilterJson() + ")"))
                .reduce((a, b) -> a + ", " + b)
                .orElseThrow();
    }
}
